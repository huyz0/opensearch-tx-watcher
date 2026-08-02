#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
#
# Measures the gap between tx-watcher reporting a document searchable and a replica actually being
# able to return it.
#
# searchable mode registers a refresh listener on the primary, so "searchable" means "a refresh on
# the primary copy has covered this operation". Under document replication every copy indexes and
# refreshes on its own, so replicas converge on their own refresh interval. Under segment
# replication replicas do not index at all; they wait for the primary's segments to be copied
# across, which is a different and potentially longer cycle.
#
# For each probe document this indexes it, waits for tx-watcher's event, then immediately asks a
# replica-only search whether it can see it, and if not, polls until it can. The reported lag is
# time spent visible on the primary but not on the replica.

import argparse
import json
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request

EVENT_RE = re.compile(r"tx-watcher event TxEvent\{.*?docId=([^,]+),.*?visibility=([A-Z_]+)")


def request(method, url, body=None, timeout=10):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            raw = response.read().decode()
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as e:
        return json.loads(e.read().decode() or "{}")


class EventTail:
    """Follows the nodes' logs and yields doc ids as tx-watcher reports them searchable."""

    def __init__(self, log_paths):
        self.procs = [
            subprocess.Popen(["tail", "-n", "0", "-F", p], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
            for p in log_paths
        ]
        os.set_blocking(self.procs[0].stdout.fileno(), False)
        for proc in self.procs[1:]:
            os.set_blocking(proc.stdout.fileno(), False)
        self.seen = {}

    def poll(self):
        for proc in self.procs:
            while True:
                line = proc.stdout.readline()
                if not line:
                    break
                match = EVENT_RE.search(line)
                if match:
                    doc_id, visibility = match.group(1), match.group(2)
                    self.seen.setdefault(doc_id, (time.time(), visibility))

    def wait_for(self, doc_id, timeout):
        deadline = time.time() + timeout
        while time.time() < deadline:
            self.poll()
            if doc_id in self.seen:
                return self.seen[doc_id]
            time.sleep(0.01)
        return None

    def close(self):
        for proc in self.procs:
            proc.terminate()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", required=True)
    parser.add_argument("--index", required=True)
    parser.add_argument("--replica-node", required=True)
    parser.add_argument("--logs", nargs="+", required=True)
    parser.add_argument("--docs", type=int, default=25)
    parser.add_argument("--label", default="")
    args = parser.parse_args()

    tail = EventTail(args.logs)
    # A replica-only search is the whole point: the default preference would happily answer from the
    # primary and hide exactly the lag being measured.
    search_url = f"{args.url}/{args.index}/_search?preference=_only_nodes:{args.replica_node}"

    lags = []
    never_visible = 0
    wrong_visibility = 0
    no_event = 0

    for i in range(args.docs):
        doc_id = f"probe-{args.label}-{i}"
        request("PUT", f"{args.url}/{args.index}/_doc/{doc_id}", {"n": i})

        event = tail.wait_for(doc_id, timeout=60)
        if event is None:
            no_event += 1
            continue
        event_time, visibility = event
        if visibility != "SEARCHABLE":
            wrong_visibility += 1
            continue

        query = {"query": {"ids": {"values": [doc_id]}}, "size": 0}
        deadline = time.time() + 30
        lag = None
        while time.time() < deadline:
            hits = request("POST", search_url, query).get("hits", {}).get("total", {}).get("value", 0)
            if hits:
                lag = time.time() - event_time
                break
            time.sleep(0.02)
        if lag is None:
            never_visible += 1
        else:
            lags.append(max(lag, 0.0))

    tail.close()

    print(f"\n--- {args.label} ---")
    print(f"probe documents         : {args.docs}")
    print(f"events observed         : {args.docs - no_event}")
    if no_event:
        print(f"  MISSING EVENTS        : {no_event}")
    if wrong_visibility:
        print(f"  not reported searchable: {wrong_visibility}")
    if never_visible:
        print(f"  never visible on replica within 30s: {never_visible}")

    # Everything downstream is derived from the rounded milliseconds, so this output and the summary
    # written below cannot disagree on a value sitting exactly on the 50ms boundary.
    lags_ms = sorted(round(lag * 1000) for lag in lags)

    if lags_ms:
        ahead = sum(1 for lag in lags_ms if lag > 50)
        print(f"replica lag after the event was emitted:")
        print(f"  min                   : {lags_ms[0]} ms")
        print(f"  median                : {lags_ms[len(lags_ms) // 2]} ms")
        print(f"  max                   : {lags_ms[-1]} ms")
        print(f"  probes where the event led the replica by >50ms: {ahead}/{len(lags_ms)}")

    summary = {
        "label": args.label,
        "docs": args.docs,
        "no_event": no_event,
        "wrong_visibility": wrong_visibility,
        "never_visible": never_visible,
        "lags_ms": lags_ms,
    }
    with open(f"/tmp/segrep-{args.label}.json", "w") as handle:
        json.dump(summary, handle)

    if no_event or wrong_visibility:
        sys.exit(1)


if __name__ == "__main__":
    main()
