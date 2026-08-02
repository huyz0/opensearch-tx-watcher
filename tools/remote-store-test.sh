#!/usr/bin/env bash
#
# SPDX-License-Identifier: Apache-2.0
#
# Runs searchable mode against remote-store-backed indices.
#
# Remote store changes the refresh path in a way that matters here. Segments are uploaded to an
# object store when the primary refreshes, and replicas pull from there rather than from the primary
# directly. tx-watcher's refresh listener hangs off the primary's local ReferenceManager, so an
# event fires on the local refresh, before the upload has necessarily finished. That puts an extra
# round trip between "we said searchable" and "a replica can answer", on top of the local segment
# replication case already measured.
#
# Uses an fs repository on a shared path rather than S3. Both nodes are on the same host, so a
# directory is a legitimate shared blob store and it keeps the harness free of cloud credentials.
# The code path under test is the remote-store refresh and replication cycle, which is the same
# whichever repository implementation sits underneath.
#
# Usage:
#   tools/remote-store-test.sh
#
set -euo pipefail

OPENSEARCH_VERSION="${OPENSEARCH_VERSION:-3.7.0}"
WORK_DIR="${WORK_DIR:-/tmp/txw-remote}"
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NODES=2
PROBES="${PROBES:-20}"
REFRESH_INTERVAL="${REFRESH_INTERVAL:-5s}"
REPO_DIR="$WORK_DIR/repo"

say() { printf '\n=== %s ===\n' "$*"; }
fail() { printf '\nFAILED: %s\n' "$*" >&2; exit 1; }

cleanup() {
  for i in $(seq 1 $NODES); do
    [[ -f "$WORK_DIR/node$i/pid" ]] && kill -9 "$(cat "$WORK_DIR/node$i/pid")" 2>/dev/null || true
  done
}
trap cleanup EXIT

# shellcheck source=tools/lib-preflight.sh
source "$PROJECT_DIR/tools/lib-preflight.sh"
kill_stale_nodes "$WORK_DIR"
require_free_ports 9200 9201 9300 9301

say "Building plugin"
(cd "$PROJECT_DIR" && ./gradlew :tx-watcher:assemble -q >/dev/null)
TX_ZIP=$(ls "$PROJECT_DIR"/tx-watcher/build/distributions/tx-watcher-*.zip)

say "Preparing a $NODES-node remote-store cluster"
TARBALL="${TARBALL:-$WORK_DIR/opensearch-min.tar.gz}"
mkdir -p "$WORK_DIR" "$REPO_DIR"
rm -rf "${REPO_DIR:?}"/*
if [[ ! -f "$TARBALL" ]]; then
  curl -fsSL -o "$TARBALL" \
    "https://artifacts.opensearch.org/releases/core/opensearch/${OPENSEARCH_VERSION}/opensearch-min-${OPENSEARCH_VERSION}-linux-x64.tar.gz"
fi

export OPENSEARCH_JAVA_HOME="${OPENSEARCH_JAVA_HOME:-$JAVA_HOME}"
export OPENSEARCH_JAVA_OPTS="-Xms512m -Xmx512m"

for i in $(seq 1 $NODES); do
  rm -rf "$WORK_DIR/node$i"
  mkdir -p "$WORK_DIR/node$i"
  tar xzf "$TARBALL" -C "$WORK_DIR/node$i" --strip-components=1
  (cd "$WORK_DIR/node$i" && bin/opensearch-plugin install --batch "file://$TX_ZIP" >/dev/null 2>&1)
  cat >> "$WORK_DIR/node$i/config/opensearch.yml" <<EOF

cluster.name: txw-remote
node.name: node$i
network.host: 127.0.0.1
http.port: $((9199 + i))
transport.port: $((9299 + i))
discovery.seed_hosts: ["127.0.0.1:9300", "127.0.0.1:9301"]
cluster.initial_cluster_manager_nodes: ["node1", "node2"]

path.repo: ["$REPO_DIR"]

# Remote store is configured by node attribute, not by an index setting. With these present, new
# indices come up remote-backed automatically, which the run asserts rather than assumes.
node.attr.remote_store.segment.repository: txw-repo
node.attr.remote_store.translog.repository: txw-repo
node.attr.remote_store.state.repository: txw-repo
node.attr.remote_store.repository.txw-repo.type: fs
node.attr.remote_store.repository.txw-repo.settings.location: $REPO_DIR

tx_watcher.mode: searchable
tx_watcher.batch.linger: 100ms
tx_watcher.logging_sink.enabled: true
EOF
  (cd "$WORK_DIR/node$i" && bin/opensearch -d -p pid >/dev/null 2>&1)
done

URL="http://localhost:9200"
for _ in $(seq 1 120); do
  n=$(curl -sf "$URL/_cluster/health" 2>/dev/null | python3 -c "
import json,sys
try: print(json.load(sys.stdin)['number_of_nodes'])
except Exception: print(0)")
  [[ "$n" == "$NODES" ]] && break
  sleep 2
done
if [[ "$n" != "$NODES" ]]; then
  echo "--- node1 log tail ---"
  tail -25 "$WORK_DIR/node1/logs/txw-remote.log" 2>/dev/null || true
  fail "cluster did not form ($n nodes)"
fi
echo "cluster formed with $n nodes"

say "Creating a remote-backed index"
curl -s -XPUT "$URL/orders" -H 'Content-Type: application/json' -d "{
  \"settings\": {
    \"number_of_shards\": 1,
    \"number_of_replicas\": 1,
    \"refresh_interval\": \"$REFRESH_INTERVAL\"
  }
}" > "$WORK_DIR/create.json"
grep -q '"error"' "$WORK_DIR/create.json" && { python3 -m json.tool < "$WORK_DIR/create.json" | head -15; fail "could not create the index"; }
curl -s "$URL/_cluster/health/orders?wait_for_status=green&timeout=90s" >/dev/null

# Asking for remote store and silently getting a plain local index would make the whole run
# meaningless, so this is checked rather than trusted.
eval "$(curl -s "$URL/orders/_settings" | python3 -c "
import json,sys
idx = next(iter(json.load(sys.stdin).values()))['settings']['index']
remote = idx.get('remote_store', {})
print(f\"REMOTE_ENABLED={idx.get('remote_store', {}).get('enabled', 'false')}\")
print(f\"REPL_TYPE={idx.get('replication', {}).get('type', 'DOCUMENT')}\")
print(f\"SEG_REPO={remote.get('segment', {}).get('repository', 'none')}\")
print(f\"TLOG_REPO={remote.get('translog', {}).get('repository', 'none')}\")
")"
echo "index.remote_store.enabled : $REMOTE_ENABLED"
echo "index.replication.type     : $REPL_TYPE"
echo "segment repository         : $SEG_REPO"
echo "translog repository        : $TLOG_REPO"
[[ "$REMOTE_ENABLED" == "True" || "$REMOTE_ENABLED" == "true" ]] || fail "index is not remote-store backed"
[[ "$REPL_TYPE" == "SEGMENT" ]] || fail "remote store should imply segment replication, got $REPL_TYPE"

PRIMARY_NODE=$(curl -s "$URL/_cat/shards/orders?h=prirep,node" | awk '$1=="p"{print $2}')
REPLICA_NODE=$(curl -s "$URL/_cat/shards/orders?h=prirep,node" | awk '$1=="r"{print $2}')
echo "primary on $PRIMARY_NODE, replica on $REPLICA_NODE"

say "Probing replica visibility"
LOGS="$WORK_DIR/node1/logs/txw-remote.log $WORK_DIR/node2/logs/txw-remote.log"
python3 "$PROJECT_DIR/tools/segrep-probe.py" \
  --url "$URL" --index orders --replica-node "$REPLICA_NODE" \
  --logs $LOGS --docs "$PROBES" --label "remote-store"

say "Confirming segments actually reached the repository"
SEG_FILES=$(find "$REPO_DIR" -type f 2>/dev/null | wc -l)
echo "files in the repository    : $SEG_FILES"
[[ "$SEG_FILES" -gt 0 ]] || fail "nothing was uploaded; this was not exercising remote store"

say "Duplicate check"
python3 - "$WORK_DIR" "$PROBES" <<'PY'
import glob, gzip, re, sys
from collections import Counter

pattern = re.compile(r"tx-watcher event TxEvent\{.*?docId=(probe-[^,]+),")
work_dir, expected = sys.argv[1], int(sys.argv[2])

ids = Counter()
files = sorted(glob.glob(f"{work_dir}/node*/logs/txw-remote*.log")) + sorted(glob.glob(f"{work_dir}/node*/logs/txw-remote*.log.gz"))
for path in files:
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt", errors="ignore") as handle:
        for line in handle:
            m = pattern.search(line)
            if m:
                ids[m.group(1)] += 1

dupes = {k: v for k, v in ids.items() if v > 1}
print(f"log files scanned        : {len(files)}")
print(f"probe documents reported : {len(ids)} (expected {expected})")
print(f"duplicated               : {len(dupes)}")
if dupes:
    print(f"  sample                 : {list(dupes.items())[:5]}")
    sys.exit(1)
if len(ids) != expected:
    print("  not seeing the whole stream; the duplicate check cannot be trusted")
    sys.exit(1)
PY

say "Result"
python3 - <<'PY'
import json, os

rows = []
for label in ("segment-replication", "remote-store"):
    path = f"/tmp/segrep-{label}.json"
    if not os.path.exists(path):
        continue
    with open(path) as handle:
        d = json.load(handle)
    lags = sorted(d["lags_ms"])
    if lags:
        rows.append((label, lags[len(lags) // 2], lags[-1], sum(1 for x in lags if x > 50), len(lags)))

for label, median, worst, ahead, n in rows:
    print(f"{label:22s} median {median:5d} ms   max {worst:5d} ms   event led replica by >50ms in {ahead}/{n}")
if len(rows) < 2:
    print("\n(run tools/segrep-visibility-test.sh first to get the local segment replication baseline)")
PY
