# Testing

```bash
./gradlew build internalClusterTest
```

27 tests. Unit tests cover settings parsing, the Kafka wire format, and gap detection.
`TxWatcherIT` and `TxWatcherRecoveryIT` run real two-node clusters.

Most of them exist to defend one line. `IndexingOperationListener` fires for four origins and only
one is a genuine new write; the others are a replica applying what the primary already reported, peer
recovery rebuilding a copy, and translog replay after a restart. The `origin() == PRIMARY` check in
`SearchableTracker` is all that separates a routine shard movement from a replayed event storm, and
downstream that storm looks like real duplicate writes rather than a bug here.

## Mutation results

Two tests were confirmed by deleting that guard and re-running:

- `testSearchableModeDoesNotDuplicateAcrossReplicas`: 200 events for 100 documents.
- `testGrowingReplicaCountDoesNotDuplicateEvents`: the same, via peer recovery, which does push
  recovered operations through the listener.

One was confirmed *not* to catch it, and is documented as such rather than left looking like
coverage it does not provide. `testNodeRestartDoesNotChangeTheEventStream` still passes with the
guard removed, because a graceful shutdown flushes the engine on shard close and recovery from store
replays nothing.

## Harnesses

Cluster tests cannot reach an unclean stop, a real broker, or a failover, so those live in `tools/`
as scripts. They need Docker and a JDK, take a few minutes each, and take `--mutate` to confirm they
can detect the failure they are looking for.

The harnesses all bind 9200+ and 9300+, so they cannot run concurrently.
`tools/lib-preflight.sh` kills anything still running out of a harness's own work directory,
identified by path so it can never touch an unrelated OpenSearch, and refuses to start if the ports
are busy. That collision used to fail dishonestly: a leftover node answered the health check, the run
reported "cluster formed", and the probe then measured a cluster it had not configured.

### tools/unclean-stop-test.sh

SIGKILLs a single node mid-write, restarts it, and reconciles Kafka against what the client was told
succeeded. One shard, zero replicas, so the node must recover from its own translog. This is the only
thing that reaches `LOCAL_TRANSLOG_RECOVERY`.

| | events | duplicates | lost |
| --- | --- | --- | --- |
| with the guard | 4575 | 0 | 725, all tail |
| `--mutate` | 7800 | 3550 | 0 |

Without the guard, restarting a crashed node republishes its entire uncommitted translog as fresh
events. Note the last column: the mutation run reports zero loss, because replay happens to redeliver
what the crash dropped, so a naive "did we lose anything" check would rate the broken build healthier
than the correct one.

### tools/failover-crash-test.sh

Three nodes, one shard with a replica. Kills the node holding the primary while writing, waits for
promotion, keeps writing under the new primary term, then restarts the dead node so it rejoins and
peer-recovers. Three nodes rather than two because killing one of two loses the cluster-manager
quorum, nothing gets promoted, and the test would pass by doing nothing. The run asserts that at
least two primary terms and two emitting nodes appear in the stream.

This is the only thing that reaches `LOCAL_RESET`, the origin a promoted replica uses when it resets
its engine to the global checkpoint and re-applies its translog under the new term.

| | events | duplicates | terms in stream |
| --- | --- | --- | --- |
| with the guard | 49775 | 0 | `{1: 12525, 2: 37250}` |
| `--mutate` | 60701 | 31926 | `{1: 10151, 2: 50550}` |

In the mutation run the earliest sequence numbers appear three times each, so at least three distinct
non-primary paths emit for the same operation in this topology. Because one guard suppresses all of
them, the harness cannot attribute a share of those duplicates to `LOCAL_RESET` specifically. It
proves the guard is load bearing across failover, not the exact contribution of each origin.

### tools/segrep-visibility-test.sh

Two nodes, one shard with a replica, run against both `DOCUMENT` and `SEGMENT` replication. For each
probe document it indexes, waits for the event, then asks a replica-only search whether it can see it
yet. The default search preference would answer from the primary and hide the whole effect.

Results are in [capture-modes.md](capture-modes.md). The short version is that segment replication is
the better-behaved of the two, which corrects an assumption originally written into the code
comments.

Two caveats on those numbers. The document-replication figure depends on how the primary's and
replica's refresh timers happen to line up, so it is this setup rather than a general bound; the worst
case is a full refresh interval. And the probe's own polling searches may influence replica refresh,
so treat the absolute numbers as a floor and the comparison between modes as the result.

### tools/remote-store-test.sh

The same probe against a remote-store-backed index, using an `fs` repository on a shared path rather
than S3. Asserts that `index.remote_store.enabled` came back true, that both repositories are set,
that replication is `SEGMENT`, and that files actually landed in the repository, so a run that quietly
fell back to a local index fails instead of looking like a pass.

Remote store adds no measurable penalty over local segment replication. Since the repository is a
local directory, upload and download are close to free, so treat the figure as a floor rather than a
representative number for a real object store.

## Not covered

A real object-store repository rather than a local directory, and any sustained load or soak test.
