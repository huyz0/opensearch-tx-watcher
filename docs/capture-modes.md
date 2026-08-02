# Capture modes

`tx_watcher.mode` decides where in the write path an event is captured. The two modes answer
different questions about the same write: is it durable, or can it be found.

Neither mode modifies the request. There is deliberately no mode that forces a refresh so the ack
implies searchability, because that would put refresh latency on every client write. An observer
should not slow down the thing it observes. A client that wants that guarantee asks for it with
`?refresh=wait_for`, and `acked` reports the stronger visibility when it does.

## acked

An `ActionFilter` on the coordinating node, fired as OpenSearch is about to ack the client. By then
the write has been replicated to the in-sync copies and, under the default
`index.translog.durability: request`, fsynced.

This is the default. It costs nothing beyond building the event, and it is the only mode that sees
per-item failures, because it holds the whole `BulkResponse`. Version conflicts, rejections and
mapping errors all appear here and nowhere else.

It normally says nothing about whether a search will return the document, and reports
`visibility: acked`. The exception is a client that sent `?refresh=true` or `?refresh=wait_for`:
OpenSearch held the response until the write was visible, so the event reports
`visibility: searchable` instead. Per-item `forcedRefresh` is honoured the same way.

Only `indices:data/write/bulk` is intercepted, which is enough to see everything exactly once.
Single-document index and delete route through `TransportSingleItemBulkWriteAction`, update routes
through `client.bulk`, and reindex and update-by-query batch into bulk. All of them re-enter the
filter chain, so watching bulk catches them all. Watching the single-document actions as well would
double count; watching the shard-level `indices:data/write/bulk[s]` would count once per shard copy.

## searchable

A refresh listener on the primary shard, running on the data node. The event is held until a refresh
makes the operation visible to search, then released.

Costs no client latency, but events trail the write by up to `index.refresh_interval`. Three things
are worth knowing before choosing it.

**Visibility is measured on the primary.** A replica-targeted search can miss the document for a
short window after the event fires, so a consumer that reacts by reading back through a load
balancer may not find it. Read from the primary, or tolerate the lag. Measured at a 5s refresh
interval with 20 probes per configuration:

| Replication | Median replica lag | Max | Probes lagging >50ms |
| --- | --- | --- | --- |
| document | 308 ms | 352 ms | 20/20 |
| segment | 9 ms | 51 ms | 1/20 |
| remote store | 10 ms | 63 ms | 1/40 |

Segment replication is the better-behaved of the two, which is the opposite of what you might
expect. It copies the primary's segments straight after the refresh, whereas a document-replication
replica refreshes on its own uncoordinated timer and can trail by a full refresh interval. The
remote-store figure used a local `fs` repository, so treat 10 ms as a floor; a real object store
adds its own round trip.

**A search-idle shard stops refreshing** until a search arrives. Anything held longer than
`tx_watcher.searchable.max_hold` (default 30s) is released as `visibility_timed_out` rather than
held forever or reported as visible when nothing observed it.

**This mode sees the engine, not the client.** A write that reached the engine but whose request
later failed still appears. It really is in the index, so the event is not wrong, but it answers a
different question than `acked` does.

## Why searchable coalesces refresh listeners

`RefreshListeners#addOrNotify` forces a synchronous refresh, on the calling thread, once a shard has
`index.max_refresh_listeners` pending (default 1000). One listener per document would blow through
that on any busy shard and turn every write into a refresh.

Translog locations are monotonic within a shard, so a refresh covering the highest pending location
covers every lower one. `searchable` mode therefore keeps at most one live listener per shard: events
accumulate in a buffer, one listener is armed for the high-water mark, and when it fires everything
at or below that mark is released. Listener count is bounded by shard count, not write rate.

A 200-document bulk in this mode completed in 265 ms, produced all 200 events in a single batch, and
left the shard's total refresh count at 6.

## Why only primary-origin operations are captured

`IndexingOperationListener` fires for four origins and only one is a new write. The others are a
replica applying what the primary already reported, peer recovery rebuilding a copy, and translog
replay after a crash. Each would re-publish history that was already sent, and downstream that is
indistinguishable from the same documents being written twice.

`SearchableTracker` filters on `origin() == PRIMARY`. Removing that line is a one-character change
that leaves most tests passing, so it is covered by a mutation test in both directions. See
[testing.md](testing.md).
