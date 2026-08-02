#!/usr/bin/env bash
#
# SPDX-License-Identifier: Apache-2.0
#
# Kills an OpenSearch node with SIGKILL in the middle of a write stream and checks what the event
# stream looks like afterwards.
#
# This covers the two things the in-JVM suite cannot reach:
#
#   1. Translog replay after an unclean stop. A graceful shutdown flushes the engine on shard close,
#      so a normal restart replays nothing and the origin filter is never exercised.
#      InternalTestCluster has no way to produce an unclean stop, so the guard against replay
#      re-emitting an entire shard's history is untested there. SIGKILL leaves uncommitted
#      operations in the translog and forces LOCAL_TRANSLOG_RECOVERY on restart.
#
#   2. Real tail loss. The delivery guarantee says events can be lost but are never duplicated and
#      never invented, and that hole detection cannot see losses at the end of a shard's sequence.
#      Both claims want a genuine crash rather than a simulated one.
#
# Single node, one shard, zero replicas, on purpose. With a replica, a killed primary fails over and
# the returning node peer-recovers, which is a path the in-JVM suite already covers. Alone, the node
# has no choice but to recover from its own translog.
#
# Usage:
#   tools/unclean-stop-test.sh [--mutate]
#
#   --mutate   Build the plugin with the origin() == PRIMARY guard removed. The run should then
#              report duplicates. Use it to confirm the harness can actually detect the failure it
#              is looking for; a test that cannot fail proves nothing.
#
set -euo pipefail

OPENSEARCH_VERSION="${OPENSEARCH_VERSION:-3.7.0}"
WORK_DIR="${WORK_DIR:-/tmp/txw-unclean-stop}"
KAFKA_CONTAINER="txw-unclean-kafka"
TOPIC="tx-unclean"
PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MUTATE=0
[[ "${1:-}" == "--mutate" ]] && MUTATE=1

say() { printf '\n=== %s ===\n' "$*"; }
fail() { printf '\nFAILED: %s\n' "$*" >&2; exit 1; }

cleanup() {
  [[ -f "$WORK_DIR/node/pid" ]] && kill -9 "$(cat "$WORK_DIR/node/pid")" 2>/dev/null || true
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
require_free_ports 9200 9300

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
# One partition: ordering within the topic then mirrors the shard's own order, which makes the
# analysis below about loss rather than about reassembling partitions.
docker exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic "$TOPIC" --partitions 1 --replication-factor 1 >/dev/null

# ---------------------------------------------------------------- node

say "Preparing OpenSearch $OPENSEARCH_VERSION"
rm -rf "$WORK_DIR/node"
mkdir -p "$WORK_DIR/node"
TARBALL="${TARBALL:-$WORK_DIR/opensearch-min.tar.gz}"
if [[ ! -f "$TARBALL" ]]; then
  curl -fsSL -o "$TARBALL" \
    "https://artifacts.opensearch.org/releases/core/opensearch/${OPENSEARCH_VERSION}/opensearch-min-${OPENSEARCH_VERSION}-linux-x64.tar.gz"
fi
tar xzf "$TARBALL" -C "$WORK_DIR/node" --strip-components=1

export OPENSEARCH_JAVA_HOME="${OPENSEARCH_JAVA_HOME:-$JAVA_HOME}"
(cd "$WORK_DIR/node" && bin/opensearch-plugin install --batch "file://$TX_ZIP" >/dev/null 2>&1)
(cd "$WORK_DIR/node" && bin/opensearch-plugin install --batch "file://$KAFKA_ZIP" >/dev/null 2>&1)

cat >> "$WORK_DIR/node/config/opensearch.yml" <<EOF

discovery.type: single-node
network.host: 127.0.0.1
http.port: 9200

tx_watcher.mode: searchable
tx_watcher.batch.linger: 200ms
tx_watcher.kafka.bootstrap_servers: ["127.0.0.1:9092"]
tx_watcher.kafka.topic: $TOPIC
tx_watcher.kafka.linger: 50ms
EOF

start_node() {
  (cd "$WORK_DIR/node" && bin/opensearch -d -p pid >/dev/null 2>&1)
  for _ in $(seq 1 90); do
    curl -sf localhost:9200/_cluster/health >/dev/null 2>&1 && return 0
    sleep 2
  done
  fail "node did not come up"
}

say "Starting node"
start_node

curl -s -XPUT localhost:9200/orders -H 'Content-Type: application/json' -d '{
  "settings": {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "1s"}
}' >/dev/null
curl -s "localhost:9200/_cluster/health/orders?wait_for_status=green&timeout=60s" >/dev/null

# ---------------------------------------------------------------- write until killed

say "Writing until the node is killed"
: > "$WORK_DIR/confirmed.txt"
(
  i=0
  while true; do
    i=$((i + 1))
    # Written to a file rather than a shell variable: $(printf ...) strips trailing newlines, and
    # NDJSON without its final newline is a 400 from _bulk.
    : > "$WORK_DIR/batch.ndjson"
    for j in $(seq 1 25); do
      printf '{"index":{"_index":"orders","_id":"d-%d-%d"}}\n{"n":%d}\n' "$i" "$j" "$j" >> "$WORK_DIR/batch.ndjson"
    done
    curl -s --max-time 5 -XPOST localhost:9200/_bulk \
      -H 'Content-Type: application/x-ndjson' \
      -H "x-request-id: req-batch-$i" \
      --data-binary "@$WORK_DIR/batch.ndjson" 2>/dev/null \
      | python3 "$PROJECT_DIR/tools/record-confirmed.py" >> "$WORK_DIR/confirmed.txt" 2>/dev/null || true
  done
) &
WRITER=$!

sleep 12
PID=$(cat "$WORK_DIR/node/pid")
say "SIGKILL to pid $PID"
kill -9 "$PID"
sleep 1
kill "$WRITER" 2>/dev/null || true
wait "$WRITER" 2>/dev/null || true

CONFIRMED=$(sort -u "$WORK_DIR/confirmed.txt" | wc -l)
echo "client-confirmed writes: $CONFIRMED"
[[ "$CONFIRMED" -lt 100 ]] && fail "too few confirmed writes ($CONFIRMED) for a meaningful run"

# ---------------------------------------------------------------- restart, forcing translog replay

say "Restarting after the unclean stop (translog replay happens here)"
rm -f "$WORK_DIR/node/pid"
start_node
curl -s "localhost:9200/_cluster/health/orders?wait_for_status=green&timeout=120s" >/dev/null
# Let any replayed operation reach Kafka before we look.
sleep 10

curl -s "localhost:9200/orders/_stats/docs?level=shards" > "$WORK_DIR/stats.json"
MAX_SEQ=$(curl -s "localhost:9200/orders/_search?size=0" -H 'Content-Type: application/json' \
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

print(f"client-confirmed writes : {len(confirmed)}")
print(f"events received         : {len(events)}")
print(f"distinct seq_no         : {len(distinct)}")
print(f"index max _seq_no       : {max_seq}")

failures = []

# 1. Never duplicated. This is the one that catches translog replay re-emitting history.
dupes = len(seqs) - len(distinct)
print(f"\nduplicate seq_no        : {dupes}")
if dupes:
    from collections import Counter
    worst = Counter(seqs).most_common(5)
    print(f"  most repeated         : {worst}")
    failures.append(f"{dupes} duplicate events; replay was re-emitted as new writes")

# 2. Never invented. Every event must correspond to a write the client was told succeeded.
fabricated = distinct - set(confirmed)
print(f"fabricated events       : {len(fabricated)}")
if fabricated:
    print(f"  sample                : {sorted(fabricated)[:5]}")
    failures.append(f"{len(fabricated)} events for writes that were never confirmed")

# 3. Loss, split by whether the documented detection method can actually see it.
missing = sorted(set(confirmed) - distinct)
print(f"\nlost events             : {len(missing)}")
if missing:
    highest = max(distinct) if distinct else -1
    interior = [s for s in missing if s < highest]
    tail = [s for s in missing if s > highest]
    print(f"  interior (gap-visible): {len(interior)}")
    print(f"  tail (gap-invisible)  : {len(tail)}")
    print(f"  highest seq_no seen   : {highest}")
    if tail:
        print(f"  -> TxEventGaps.findMissing would report these {len(tail)} as fine.")
        print(f"     highestSeqNo {highest} vs index max_seq_no {max_seq} is what exposes them.")

if failures:
    print("\nRESULT: FAILED")
    for f in failures:
        print(f"  - {f}")
    sys.exit(1)

print("\nRESULT: PASSED")
print("  no duplicates, no fabricated events; any loss is accounted for")
PY
