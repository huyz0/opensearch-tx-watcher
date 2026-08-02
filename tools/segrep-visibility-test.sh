#!/usr/bin/env bash
#
# SPDX-License-Identifier: Apache-2.0
#
# Checks what searchable mode actually promises under segment replication.
#
# searchable mode registers a refresh listener on the primary shard, so an event means "a refresh on
# the primary copy has covered this write". Under document replication every copy indexes and
# refreshes independently, so a replica converges within its own refresh interval. Under segment
# replication a replica does not index at all: it waits for the primary's segments to be copied,
# which is a separate cycle with its own timing. The event can therefore lead what a replica search
# returns, and a client using the default preference may fail to find a document tx-watcher has
# already reported searchable.
#
# This runs the same probe against both replication types so the difference is measured rather than
# asserted. Two nodes, one shard, one replica, and searches pinned to the replica: the default
# preference would happily answer from the primary and hide the entire effect.
#
# No Kafka here. This is a question about visibility semantics, not delivery, so the built-in
# logging sink is enough and one fewer moving part.
#
# Usage:
#   tools/segrep-visibility-test.sh
#
set -euo pipefail

OPENSEARCH_VERSION="${OPENSEARCH_VERSION:-3.7.0}"
WORK_DIR="${WORK_DIR:-/tmp/txw-segrep}"
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NODES=2
PROBES="${PROBES:-25}"
# Longer intervals separate the two mechanisms: a document-replication replica refreshes on its own
# uncoordinated timer, while a segment-replication replica is pushed segments after the primary
# refreshes. At 1s the two are hard to tell apart.
REFRESH_INTERVAL="${REFRESH_INTERVAL:-1s}"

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

say "Preparing a $NODES-node cluster"
TARBALL="${TARBALL:-$WORK_DIR/opensearch-min.tar.gz}"
mkdir -p "$WORK_DIR"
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

cluster.name: txw-segrep
node.name: node$i
network.host: 127.0.0.1
http.port: $((9199 + i))
transport.port: $((9299 + i))
discovery.seed_hosts: ["127.0.0.1:9300", "127.0.0.1:9301"]
cluster.initial_cluster_manager_nodes: ["node1", "node2"]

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
[[ "$n" == "$NODES" ]] || fail "cluster did not form ($n nodes)"
echo "cluster formed with $n nodes"

LOGS="$WORK_DIR/node1/logs/txw-segrep.log $WORK_DIR/node2/logs/txw-segrep.log"

probe_index() {
  local index=$1 replication=$2 label=$3

  say "$label (index.replication.type: $replication)"
  curl -s -XPUT "$URL/$index" -H 'Content-Type: application/json' -d "{
    \"settings\": {
      \"number_of_shards\": 1,
      \"number_of_replicas\": 1,
      \"refresh_interval\": \"$REFRESH_INTERVAL\",
      \"index.replication.type\": \"$replication\"
    }
  }" > "$WORK_DIR/create-$label.json"
  if grep -q '"error"' "$WORK_DIR/create-$label.json"; then
    echo "could not create $index:"
    python3 -m json.tool < "$WORK_DIR/create-$label.json" | head -12
    return 1
  fi
  curl -s "$URL/_cluster/health/$index?wait_for_status=green&timeout=60s" >/dev/null

  # Confirm the setting actually took. Asking for SEGMENT and silently getting DOCUMENT would make
  # the whole comparison meaningless.
  local actual
  actual=$(curl -s "$URL/$index/_settings" | python3 -c "
import json,sys
d = json.load(sys.stdin)
print(next(iter(d.values()))['settings']['index'].get('replication', {}).get('type', 'DOCUMENT'))")
  echo "effective replication type: $actual"
  [[ "$actual" == "$replication" ]] || fail "$index came up as $actual, not $replication"

  local replica_node
  replica_node=$(curl -s "$URL/_cat/shards/$index?h=prirep,node" | awk '$1=="r"{print $2}')
  local primary_node
  primary_node=$(curl -s "$URL/_cat/shards/$index?h=prirep,node" | awk '$1=="p"{print $2}')
  echo "primary on $primary_node, replica on $replica_node"

  python3 "$PROJECT_DIR/tools/segrep-probe.py" \
    --url "$URL" --index "$index" --replica-node "$replica_node" \
    --logs $LOGS --docs "$PROBES" --label "$label"
}

probe_index "orders-doc" "DOCUMENT" "document-replication"
probe_index "orders-seg" "SEGMENT" "segment-replication"
echo "(refresh_interval was $REFRESH_INTERVAL)"

say "Duplicate check"
python3 - "$WORK_DIR" "$PROBES" <<'PY'
import glob, gzip, re, sys
from collections import Counter

# Under segment replication a replica never indexes, so it should not emit at all. Under document
# replication the origin filter is what stops it. Either way, one event per document.
#
# Rotated logs are included deliberately. log4j rolls the file on a date boundary, and a run that
# straddles midnight would otherwise silently read only part of the stream and report a suspiciously
# low count as a pass.
pattern = re.compile(r"tx-watcher event TxEvent\{.*?docId=(probe-[^,]+),")
work_dir, probes = sys.argv[1], int(sys.argv[2])
expected = probes * 2

ids = Counter()
files = sorted(glob.glob(f"{work_dir}/node*/logs/txw-segrep*.log")) + sorted(glob.glob(f"{work_dir}/node*/logs/txw-segrep*.log.gz"))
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
    print(f"  only {len(ids)} of {expected} probe documents found in the logs; the duplicate check")
    print(f"  cannot be trusted when it is not seeing the whole stream")
    sys.exit(1)
PY

say "Result"
python3 - <<'PY'
import json

for label in ("document-replication", "segment-replication"):
    with open(f"/tmp/segrep-{label}.json") as handle:
        d = json.load(handle)
    lags = d["lags_ms"]
    if not lags:
        print(f"{label}: no measurements")
        continue
    lags.sort()
    ahead = sum(1 for x in lags if x > 50)
    print(f"{label:24s} median {lags[len(lags)//2]:5d} ms   max {lags[-1]:5d} ms   "
          f"event led replica by >50ms in {ahead}/{len(lags)}")
PY
