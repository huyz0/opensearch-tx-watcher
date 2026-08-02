# opensearch-tx-watcher

Reports every document write that landed in OpenSearch, tagged with the `X-Request-Id` of the HTTP
request that caused it.

Each index, update and delete becomes an event carrying the document id, the request id, and the
shard coordinates that let a consumer detect anything the pipeline lost. Events are batched and
handed to sinks contributed by other plugins. A Kafka sink ships here.

Two plugins, no patches to OpenSearch. Both build against published extension points.

| Module | What it is |
| --- | --- |
| `tx-watcher-spi` | The contract. Sink plugins compile against this and nothing else. |
| `tx-watcher` | Captures landed writes, batches them, fans them out to sinks. |
| `tx-watcher-kafka` | A sink that publishes to Kafka. Extends `tx-watcher` over SPI. |

## Install

Order matters. `tx-watcher` must go on first, or the descriptor's `extended.plugins` reference
cannot resolve.

```bash
bin/opensearch-plugin install file:///path/to/tx-watcher-0.1.0.0-SNAPSHOT.zip
```

```bash
bin/opensearch-plugin install file:///path/to/tx-watcher-kafka-0.1.0.0-SNAPSHOT.zip
```

Then in `opensearch.yml`:

```yaml
tx_watcher.mode: acked
tx_watcher.kafka.bootstrap_servers: ["kafka-1:9092", "kafka-2:9092"]
tx_watcher.kafka.topic: opensearch-tx-events
```

On startup the log should show `tx-watcher loaded 1 extension(s)` and
`tx-watcher started with sinks: [kafka]`. If the first line says zero, `extended.plugins` is not
reaching the descriptor, or the `META-INF/services` file is missing from the sink jar.

To check correlation without a broker, set `tx_watcher.logging_sink.enabled: true` and watch the
node log. It writes one line per document written, so treat it as a debugging tool.

## What an event looks like

```json
{
  "request_id": "b3f1c0de-1f2a-4c3d-9a8b-7e6f5d4c3b2a",
  "index": "orders",
  "index_uuid": "8kQ2vX...",
  "shard": 3,
  "doc_id": "order-99213",
  "op": "created",
  "visibility": "acked",
  "seq_no": 41822,
  "primary_term": 2,
  "version": 1,
  "timestamp": 1754063400123,
  "node_id": "kR8..."
}
```

`op` is `created`, `updated`, `deleted`, `not_found`, `noop` or `failed`. `visibility` is `acked`,
`searchable` or `visibility_timed_out`; [docs/capture-modes.md](docs/capture-modes.md) explains
which one you get.

Kafka records are keyed `index/doc_id`, so every event for one document lands in the same partition
and arrives in write order.

## Choosing a mode

`tx_watcher.mode` decides where in the write path an event is captured. The three answers mean
different things, so this is the main decision to make.

| Mode | Fires when | Tells the app |
| --- | --- | --- |
| `acked` (default) | OpenSearch acks the client | The write is durable |
| `searchable` | A refresh makes the write visible on the primary | The write can be found |

Neither mode touches the request. Indexing stays exactly as fast as it was, which is the point: an
observer has no business slowing down what it observes.

Start with `acked`. Move to `searchable` if the app needs to know the document is findable rather
than merely stored, and read [docs/capture-modes.md](docs/capture-modes.md) first, because
"searchable" means searchable on the primary and a replica can still miss it.

A client that sends `?refresh=wait_for` or `?refresh=true` gets `visibility: searchable` on its
events even in `acked` mode, since the ack already implies visibility in that case.

## Settings

| Setting | Default | Notes |
| --- | --- | --- |
| `tx_watcher.enabled` | `true` | Dynamic. |
| `tx_watcher.mode` | `acked` | `acked` or `searchable`. Dynamic. |
| `tx_watcher.indices` | `["*"]` | Index name patterns. Narrow this before enabling on a cluster that also holds high-volume indices you do not care about. Dynamic. |
| `tx_watcher.require_request_id` | `false` | Drop writes that arrived without the header rather than emitting a null request id. Dynamic. |
| `tx_watcher.batch.max_events` | `1000` | Dynamic. |
| `tx_watcher.batch.linger` | `1s` | Latency floor for the whole pipeline. Dynamic. |
| `tx_watcher.queue.max_events` | `100000` | Static. Once full, events are dropped and counted. |
| `tx_watcher.searchable.max_hold` | `30s` | `searchable` mode only. Dynamic. |
| `tx_watcher.logging_sink.enabled` | `false` | Static. |

Kafka sink settings, all static:

| Setting | Default |
| --- | --- |
| `tx_watcher.kafka.enabled` | `true` |
| `tx_watcher.kafka.bootstrap_servers` | none, required when enabled |
| `tx_watcher.kafka.topic` | `opensearch-tx-events` |
| `tx_watcher.kafka.linger` | `100ms` |
| `tx_watcher.kafka.batch_size` | `256kb` |
| `tx_watcher.kafka.acks` | `all` |
| `tx_watcher.kafka.compression_type` | `lz4` |
| `tx_watcher.kafka.max_block` | `5s` |
| `tx_watcher.kafka.buffer_memory` | `64mb` |
| `tx_watcher.kafka.properties.*` | passed straight to the producer, for SASL and TLS |

Batching happens twice and both layers matter. `tx_watcher.batch.linger` controls how fast events
reach the sink; `tx_watcher.kafka.linger` controls how fast the sink puts them on the wire. The
second is what reduces broker request count and improves compression, so leaving it at zero gives
up most of the saving.

## Events can be lost

The pipeline is at-most-once with respect to node crashes. Nothing is spooled to disk, and nothing
makes the Kafka publish atomic with the OpenSearch write. Events are never duplicated and never
invented, so anything you receive is trustworthy, but the stream can have holes.

`TxEventGaps` in the SPI finds them. Read [docs/delivery.md](docs/delivery.md) before relying on it,
because the obvious check misses the kind of loss a crash actually produces.

## Building

JDK 21. Gradle comes from the wrapper.

```bash
./gradlew build                 # compile, unit tests, plugin zips
./gradlew internalClusterTest   # two-node in-process cluster tests
```

Zips land in `tx-watcher/build/distributions/` and `tx-watcher-kafka/build/distributions/`.

[docs/development.md](docs/development.md) covers running a node with the plugin, building against
OpenSearch `main`, the test layout, and the traps worth knowing before changing anything.

## Writing another sink

Implement `TxWatcherExtension`, list it in
`META-INF/services/org.opensearch.txwatcher.spi.TxWatcherExtension`, and declare
`extendedPlugins = ['tx-watcher']`. Depend on `tx-watcher-spi` as `compileOnly` and never bundle it.
[docs/writing-a-sink.md](docs/writing-a-sink.md) has the full recipe and the packaging trap that
costs an afternoon.

## More

- [docs/design.md](docs/design.md) explains why it is built this way, including what was
  considered and rejected.
- [docs/development.md](docs/development.md) is the developer guide: setup, build, test layout,
  gotchas.
- [docs/capture-modes.md](docs/capture-modes.md) explains the two modes and what `searchable`
  actually promises.
- [docs/delivery.md](docs/delivery.md) covers loss, gap detection, and the measured crash numbers.
- [docs/request-id.md](docs/request-id.md) covers what OpenSearch enforces on the header, including
  a documentation error that bites anyone sending UUIDs.
- [docs/testing.md](docs/testing.md) covers the test suite and the crash harnesses.
