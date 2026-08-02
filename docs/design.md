# Design

## The problem

An application writes documents to OpenSearch and needs to know when a specific write actually
landed, keyed by something it already has: the document id it generated and the request id it sent.
Polling for the document answers "is it there now" but not "which of my requests put it there", and
it costs a search per document.

OpenSearch does not emit write notifications. It has extension points that observe writes, but
nothing that reports them outward, and the two obvious observation points answer different
questions.

## Constraints that shaped everything

**No core changes.** The whole design is pinned to published extension points, so the plugin
survives an OpenSearch upgrade without a fork to rebase.

**Never slow down indexing.** The plugin observes a write path that exists to be fast. Nothing it
does may add latency to a client write, block an indexing thread, or modify a request. This is why
there is no mode that forces a refresh, why `offer()` drops instead of blocking, and why sink work
happens on a separate thread.

**Never lie about what happened.** An event that overstates what OpenSearch guaranteed is worse
than no event, because downstream logic will trust it. Hence `TxVisibility` being a first-class
field rather than an implicit assumption, and `VISIBILITY_TIMED_OUT` existing at all.

## Shape

```
                 coordinating node                        data node
                 ─────────────────                        ─────────
  client ──▶ TransportBulkAction                    IndexShard.index()
                    │                                       │
                    │ acked mode                            │ searchable mode
                    ▼                                       ▼
             AckedWriteFilter                        SearchableTracker
             (ActionFilter)                          (IndexingOperationListener
                    │                                 + IndexEventListener)
                    │                                       │
                    └───────────────┬───────────────────────┘
                                    ▼
                            TxEventDispatcher
                          (bounded queue, batching)
                                    │
                                    ▼
                              TxEventSink
                          (SPI, contributed by
                           another plugin)
```

Capture is per-node. Each node runs its own dispatcher and its own sinks, so a Kafka producer exists
per node rather than per cluster.

## Why two capture points and not one

They answer different questions, and no single point answers both.

`acked` sits on the coordinating node in an `ActionFilter`, so it sees the `BulkResponse`: per-item
results, failures, sequence numbers. It fires when OpenSearch acks the client, which is after
replication and translog fsync. It cannot know whether a search would return the document, because
that depends on a refresh that has not happened yet.

`searchable` sits on the data node holding the primary and hangs a refresh listener off the shard.
It knows exactly when the write became visible, because that is what the callback means. It cannot
see failures the coordinator handled, and it sees operations the engine applied rather than
responses the client received.

Trying to serve both from one point would mean either delaying the coordinator response (rejected,
see the latency constraint) or correlating shard-level callbacks back to a coordinator request
across nodes, which needs state keyed by request across the cluster.

## Why only `indices:data/write/bulk` is intercepted

Every document write funnels through `TransportBulkAction`. Single-document index and delete route
through `TransportSingleItemBulkWriteAction`, update routes through `client.bulk`, and reindex and
update-by-query batch into bulk. All of them re-enter the filter chain via `TransportAction#execute`.

So one interception point sees everything exactly once. Adding the single-document actions would
double count, and intercepting the shard-level `indices:data/write/bulk[s]` would count once per
shard copy.

## Why searchable mode filters on primary origin

`IndexingOperationListener` fires for four origins and only `PRIMARY` is a new write. The others are
a replica applying what the primary already reported, peer recovery rebuilding a copy, translog
replay after an unclean restart, and a promoted replica resetting its engine. Each would republish
history that was already sent.

Downstream this is not a subtle bug. Sequence numbers survive a primary term change, so a replayed
operation collides with one already published and looks exactly like the same document being written
twice. Measured with the check removed: 200 events for 100 documents on a replicated index, and 3550
duplicates after a crash and restart.

One line of code carries all of that, which is why it has mutation tests in both the cluster suite
and two harnesses.

## Why one refresh listener per shard

`RefreshListeners#addOrNotify` forces a synchronous refresh, on the calling thread, once a shard has
`index.max_refresh_listeners` pending (1000 by default). A listener per document would exceed that
on any busy shard and turn every write into a refresh, which is the exact opposite of the latency
constraint.

Translog locations are monotonic within a shard, so a refresh covering the highest pending location
covers every lower one. `SearchableTracker` keeps one live listener per shard, armed for the
high-water mark. When it fires, everything at or below that mark is released and a new listener is
armed for whatever arrived in the meantime. Listener count is bounded by shard count, not write
rate.

## Why the queue drops instead of blocking

`TxEventDispatcher.offer()` is called from transport and indexing threads. If it blocked when full,
a slow or dead Kafka broker would apply backpressure into the write path and stall the cluster. An
export pipeline must not be able to do that. Dropped events are counted and logged, and the gap is
detectable downstream through sequence numbers.

This is the deliberate trade that makes delivery at-most-once. See [delivery.md](delivery.md).

## Why the SPI is a separate module

A sink plugin should compile against the event contract and nothing else. Keeping `TxEvent` free of
OpenSearch types apart from `Settings` means a sink author does not depend on server internals, and
the contract can stay stable while `tx-watcher`'s internals change.

The jar ships inside `tx-watcher`'s own plugin directory rather than the `shared/` directory
OpenSearch offers for exactly this purpose, because `shared/` defines the classes twice and breaks
the extension cast. That is explained in [writing-a-sink.md](writing-a-sink.md).

## What was considered and rejected

**A disk-backed spool** would make delivery at-least-once instead of at-most-once. It is the single
biggest thing missing. It was left out because it adds a durability problem of its own (fsync
policy, corruption, replay on restart) and the sequence-number gap detection covers the detection
half at no cost.

**Reading the translog directly**, the way cross-cluster replication does, would give a durable pull
model immune to node crashes. It cannot carry the request id: the translog stores the operation, not
the HTTP headers that caused it. Correlation is the whole point here, so this was a non-starter.

**An ingest pipeline processor** could stamp the request id into the document, which would survive
into the translog. It does not work for deletes, which have no body, and it changes the user's
documents.

**Emitting from a refresh listener in acked mode**, to get both durability and visibility from one
place, needs the coordinator to wait for shard-level callbacks. That is `wait_for` by another name
and hits the latency constraint.

## Known limits

- Delivery is at-most-once with respect to node crashes.
- `searchable` measures visibility on the primary copy. A replica-targeted search can lag, by a
  median of 308 ms under document replication.
- `searchable` reports what the engine applied, not what the client was told.
- A search-idle shard stops refreshing, so events are released on a timeout rather than a refresh.
- Events for internally generated writes (reindex, update-by-query) inherit the request id of the
  request that triggered them, which may or may not be what a consumer expects.
