#!/usr/bin/env bash
#
# SPDX-License-Identifier: Apache-2.0
#
# Kills the node holding a shard's primary, mid-write, on a three-node cluster, and checks the event
# stream across the failover.
#
# This is the realistic production failure, and it reaches code paths nothing else here does. When a
# replica is promoted it resets its engine to the global checkpoint and re-applies everything above
# it from its own translog, under a new primary term. Those operations arrive at
# IndexingOperationListener with origin LOCAL_RESET. The returning node then rejoins as a replica and
# peer-recovers. Sequence numbers are per shard and survive the term change, so a promoted primary
# that re-emitted its replayed operations would produce duplicate (shard, seq_no) pairs that look
# exactly like documents written twice.
#
# Three nodes, not two: killing one of two loses the cluster-manager quorum and nothing gets
# promoted, so the test would pass by doing nothing.
#
# Usage:
#   tools/failover-crash-test.sh [--mutate]
#
#   --mutate   Build with the origin() == PRIMARY guard removed, to confirm the harness can detect
#              the failure it is looking for.
#
set -euo pipefail

OPENSEARCH_VERSION="${OPENSEARCH_VERSION:-3.7.0}"
WORK_DIR="${WORK_DIR:-/tmp/txw-failover}"
KAFKA_CONTAINER="txw-failover-kafka"
TOPIC="tx-failover"
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NODES=3
MUTATE=0
[[ "${1:-}" == "--mutate" ]] && MUTATE=1

say() { printf '\n=== %s ===\n' "$*"; }
fail() { printf '\nFAILED: %s\n' "$*" >&2; exit 1; }

cleanup() {
  for i in $(seq 1 $NODES); do
    [[ -f "$WORK_DIR/node$i/pid" ]] && kill -9 "$(cat "$WORK_DIR/node$i/pid")" 2>/dev/null || true
  done
  docker rm -f "$KAFKA_CONTAINER" >/dev/null 2>&1 || true
  if [[ $MUTATE -eq 1 && -f "$WORK_DIR/SearchableTracker.orig" ]]; then
    cp "$WORK_DIR/SearchableTracker.orig" \
       "$PROJECT_DIR/tx-watcher/src/main/java/org/opensearch/txwatcher/SearchableTracker.java"
    echo "restored SearchableTracker.java"
  fi
}
trap cleanup EXIT

# shellcheck source=tools/lib-preflight.sh
source "$PROJECT_DIR/tools/lib-preflight.sh"
kill_stale_nodes "$WORK_DIR"
require_free_ports 9200 9201 9202 9300 9301 9302

# ---------------------------------------------------------------- build

if [[ $MUTATE -eq 1 ]]; then
  say "MUTATION RUN: removing the origin() == PRIMARY guard"
  mkdir -p "$WORK_DIR"
  TRACKER="$PROJECT_DIR/tx-watcher/src/main/java/org/opensearch/txwatcher/SearchableTracker.java"
  cp "$TRACKER" "$WORK_DIR/SearchableTracker.orig"
  python3 - "$TRACKER" <<'PY'
import sys
p = sys.argv[1]
s = open(p).read()
needle = "            || origin != Engine.Operation.Origin.PRIMARY\n"
assert needle in s, "guard not found; the source moved and this harness needs updating"
open(p, 'w').write(s.replace(needle, ""))
PY
fi

say "Building plugins"
(cd "$PROJECT_DIR" && ./gradlew assemble -q >/dev/null)
TX_ZIP=$(ls "$PROJECT_DIR"/tx-watcher/build/distributions/tx-watcher-*.zip)
KAFKA_ZIP=$(ls "$PROJECT_DIR"/tx-watcher-kafka/build/distributions/tx-watcher-kafka-*.zip)

# ---------------------------------------------------------------- kafka

say "Starting Kafka"
docker rm -f "$KAFKA_CONTAINER" >/dev/null 2>&1 || true
docker run -d --name "$KAFKA_CONTAINER" -p 9092:9092 apache/kafka:3.9.0 >/dev/null
for _ in $(seq 1 40); do
  docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list >/dev/null 2>&1 && break
  sleep 2
done
docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic "$TOPIC" --partitions 1 --replication-factor 1 >/dev/null

# ---------------------------------------------------------------- cluster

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
  (cd "$WORK_DIR/node$i" && bin/opensearch-plugin install --batch "file://$KAFKA_ZIP" >/dev/null 2>&1)
  cat >> "$WORK_DIR/node$i/config/opensearch.yml" <<EOF

cluster.name: txw-failover
node.name: node$i
network.host: 127.0.0.1
http.port: $((9199 + i))
transport.port: $((9299 + i))
discovery.seed_hosts: ["127.0.0.1:9300", "127.0.0.1:9301", "127.0.0.1:9302"]
cluster.initial_cluster_manager_nodes: ["node1", "node2", "node3"]

tx_watcher.mode: searchable
tx_watcher.batch.linger: 200ms
tx_watcher.kafka.bootstrap_servers: ["127.0.0.1:9092"]
tx_watcher.kafka.topic: $TOPIC
tx_watcher.kafka.linger: 50ms
EOF
done

start_node() {
  local i=$1
  (cd "$WORK_DIR/node$i" && bin/opensearch -d -p pid >/dev/null 2>&1)
}

say "Starting nodes"
for i in $(seq 1 $NODES); do start_node "$i"; done

ALIVE_PORT=9200
for _ in $(seq 1 120); do
  n=$(curl -sf "localhost:$ALIVE_PORT/_cluster/health" 2>/dev/null | python3 -c "
import json,sys
try: print(json.load(sys.stdin)['number_of_nodes'])
except Exception: print(0)")
  [[ "$n" == "$NODES" ]] && break
  sleep 2
done
[[ "$n" == "$NODES" ]] || fail "cluster did not form ($n nodes)"
echo "cluster formed with $n nodes"

# One shard keeps the sequence-number analysis about loss rather than about merging shards.
curl -s -XPUT "localhost:$ALIVE_PORT/orders" -H 'Content-Type: application/json' -d '{
  "settings": {"number_of_shards": 1, "number_of_replicas": 1, "refresh_interval": "1s"}
}' >/dev/null
curl -s "localhost:$ALIVE_PORT/_cluster/health/orders?wait_for_status=green&timeout=60s" >/dev/null

PRIMARY_NODE=$(curl -s "localhost:$ALIVE_PORT/_cat/shards/orders?h=prirep,node" | awk '$1=="p"{print $2}')
[[ -n "$PRIMARY_NODE" ]] || fail "could not locate the primary"
VICTIM_IDX="${PRIMARY_NODE#node}"
# Drive writes through a node that is going to survive, so the writer is not knocked over by the
# same kill it is meant to be writing across.
CLIENT_IDX=$(( VICTIM_IDX % NODES + 1 ))
CLIENT_PORT=$((9199 + CLIENT_IDX))
echo "primary on $PRIMARY_NODE (killing node$VICTIM_IDX); writing via node$CLIENT_IDX:$CLIENT_PORT"

# ---------------------------------------------------------------- write across the failover

say "Writing"
: > "$WORK_DIR/confirmed.txt"
(
  i=0
  while true; do
    i=$((i + 1))
    : > "$WORK_DIR/batch.ndjson"
    for j in $(seq 1 25); do
      printf '{"index":{"_index":"orders","_id":"d-%d-%d"}}\n{"n":%d}\n' "$i" "$j" "$j" >> "$WORK_DIR/batch.ndjson"
    done
    curl -s --max-time 5 -XPOST "localhost:$CLIENT_PORT/_bulk" \
      -H 'Content-Type: application/x-ndjson' \
      -H "x-request-id: req-batch-$i" \
      --data-binary "@$WORK_DIR/batch.ndjson" 2>/dev/null \
      | python3 "$PROJECT_DIR/tools/record-confirmed.py" >> "$WORK_DIR/confirmed.txt" 2>/dev/null || true
  done
) &
WRITER=$!

sleep 12
VICTIM_PID=$(cat "$WORK_DIR/node$VICTIM_IDX/pid")
say "SIGKILL to $PRIMARY_NODE (pid $VICTIM_PID) while writing"
kill -9 "$VICTIM_PID"
rm -f "$WORK_DIR/node$VICTIM_IDX/pid"

say "Waiting for the replica to be promoted"
for _ in $(seq 1 60); do
  state=$(curl -s "localhost:$CLIENT_PORT/_cat/shards/orders?h=prirep,state,node" 2>/dev/null | awk '$1=="p" && $2=="STARTED"{print $3}')
  if [[ -n "$state" && "$state" != "$PRIMARY_NODE" ]]; then
    echo "primary promoted onto $state"
    NEW_PRIMARY="$state"
    break
  fi
  sleep 2
done
[[ -n "${NEW_PRIMARY:-}" ]] || fail "no promotion happened; the test would be vacuous"

# Keep writing under the new primary so the stream spans both terms.
sleep 10

say "Restarting $PRIMARY_NODE (rejoins as a replica and peer-recovers)"
start_node "$VICTIM_IDX"
for _ in $(seq 1 90); do
  s=$(curl -s "localhost:$CLIENT_PORT/_cluster/health/orders" 2>/dev/null | python3 -c "
import json,sys
try: print(json.load(sys.stdin)['status'])
except Exception: print('unknown')")
  [[ "$s" == "green" ]] && break
  sleep 2
done
echo "cluster health: $s"

sleep 8
kill "$WRITER" 2>/dev/null || true
wait "$WRITER" 2>/dev/null || true
# Let the tail of the stream reach Kafka.
sleep 10

MAX_SEQ=$(curl -s "localhost:$CLIENT_PORT/orders/_search?size=0" -H 'Content-Type: application/json' \
  -d '{"aggs":{"m":{"max":{"field":"_seq_no"}}}}' 2>/dev/null | python3 -c "
import json,sys
try: print(int(json.load(sys.stdin)['aggregations']['m']['value']))
except Exception: print(-1)")

# ---------------------------------------------------------------- collect and analyse

say "Consuming Kafka"
docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic "$TOPIC" --from-beginning \
  --timeout-ms 20000 --group "verify-$$" 2>/dev/null > "$WORK_DIR/events.json" || true

say "Analysis"
python3 - "$WORK_DIR/confirmed.txt" "$WORK_DIR/events.json" "$MAX_SEQ" <<'PY'
import json, sys
from collections import Counter

confirmed_path, events_path, max_seq = sys.argv[1], sys.argv[2], int(sys.argv[3])

confirmed = {}
for line in open(confirmed_path):
    line = line.strip()
    if not line:
        continue
    seq, doc_id = line.split(' ', 1)
    confirmed[int(seq)] = doc_id

events = []
for line in open(events_path):
    line = line.strip()
    if line.startswith('{'):
        events.append(json.loads(line))

seqs = [e['seq_no'] for e in events if e.get('seq_no', -1) >= 0]
distinct = set(seqs)
terms = Counter(e.get('primary_term') for e in events)
nodes = Counter(e.get('node_id') for e in events)

print(f"client-confirmed writes : {len(confirmed)}")
print(f"events received         : {len(events)}")
print(f"distinct seq_no         : {len(distinct)}")
print(f"index max _seq_no       : {max_seq}")
print(f"primary terms in stream : {dict(sorted(terms.items()))}")
print(f"emitting nodes          : {len(nodes)}")

failures = []

# The failover has to have actually happened, or everything below is vacuous.
if len([t for t in terms if t and t > 0]) < 2:
    failures.append("only one primary term in the stream; no failover was exercised")
if len(nodes) < 2:
    failures.append("only one node emitted; the primary never moved")

# 1. Never duplicated. Sequence numbers survive a term change, so a promoted primary replaying its
#    translog would collide with what the old primary already published.
dupes = len(seqs) - len(distinct)
print(f"\nduplicate seq_no        : {dupes}")
if dupes:
    print(f"  most repeated         : {Counter(seqs).most_common(5)}")
    failures.append(f"{dupes} duplicate events across the failover")

# 2. Never invented.
fabricated = distinct - set(confirmed)
print(f"fabricated events       : {len(fabricated)}")
if fabricated:
    print(f"  sample                : {sorted(fabricated)[:5]}")
    failures.append(f"{len(fabricated)} events for writes that were never confirmed")

# 3. Loss, split by whether the documented detection method can see it.
missing = sorted(set(confirmed) - distinct)
print(f"\nlost events             : {len(missing)}")
if missing:
    highest = max(distinct) if distinct else -1
    interior = [s for s in missing if s < highest]
    tail = [s for s in missing if s > highest]
    print(f"  interior (gap-visible): {len(interior)}")
    print(f"  tail (gap-invisible)  : {len(tail)}")
    print(f"  highest seq_no seen   : {highest}")

if failures:
    print("\nRESULT: FAILED")
    for f in failures:
        print(f"  - {f}")
    sys.exit(1)

print("\nRESULT: PASSED")
print("  failover exercised; no duplicates, no fabricated events")
PY
