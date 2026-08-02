/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher;

import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.plugins.Plugin;
import org.opensearch.tasks.Task;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.client.Client;
import org.opensearch.txwatcher.spi.TxEvent;
import org.opensearch.txwatcher.spi.TxEventGaps;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;

/**
 * What happens to the event stream when shards move, recover, or come back from a restart.
 *
 * <p>{@code IndexingOperationListener} fires for four origins, and only one of them is a genuine
 * new write. The others are a replica applying what the primary already reported, peer recovery
 * rebuilding a copy, and translog replay after a restart. Each would re-emit history that was
 * already published, and downstream that is indistinguishable from the same documents being written
 * again. The {@code origin() == PRIMARY} check in {@link SearchableTracker} is the only thing
 * standing between a node restart and a replayed event storm.
 *
 * <p>Note on what these prove: OpenSearch chooses between file-based and operation-based recovery
 * depending on the shard's history, so a given run may not exercise translog replay at all. The
 * assertions are written as properties that must hold either way, so they stay meaningful as
 * regression guards even when the underlying path varies.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 2)
public class TxWatcherRecoveryIT extends OpenSearchIntegTestCase {

    private static final String INDEX = "orders";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(CollectingTxWatcherPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        return Settings.builder().put(super.nodeSettings(nodeOrdinal)).put(TxWatcherSettings.BATCH_LINGER.getKey(), "100ms").build();
    }

    @Override
    public void setUp() throws Exception {
        super.setUp();
        CollectingTxWatcherPlugin.reset();
    }

    private String coordinator() {
        return internalCluster().getNodeNames()[0];
    }

    private void createIndex(int replicas) throws Exception {
        assertAcked(
            prepareCreate(INDEX).setSettings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 2)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, replicas)
                    .put("index.refresh_interval", "100ms")
            )
        );
        ensureGreen(INDEX);
    }

    private void setMode(TxWatcherSettings.Mode mode) {
        assertAcked(
            client().admin()
                .cluster()
                .prepareUpdateSettings()
                .setPersistentSettings(
                    Settings.builder().put(TxWatcherSettings.MODE.getKey(), mode.name().toLowerCase(java.util.Locale.ROOT))
                )
        );
    }

    /** Returns the (shard, seqNo) pairs OpenSearch actually wrote, taken from the bulk response. */
    private Set<String> indexDocs(String requestId, int count, String idPrefix) {
        String node = coordinator();
        ThreadContext threadContext = internalCluster().getInstance(ThreadPool.class, node).getThreadContext();
        Client client = internalCluster().client(node);
        BulkResponse response;
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader(Task.X_REQUEST_ID, requestId);
            var bulk = client.prepareBulk();
            for (int i = 0; i < count; i++) {
                bulk.add(client.prepareIndex(INDEX).setId(idPrefix + i).setSource("n", i));
            }
            response = bulk.get();
        }
        assertFalse(response.buildFailureMessage(), response.hasFailures());

        Set<String> written = new HashSet<>();
        for (BulkItemResponse item : response.getItems()) {
            written.add(item.getResponse().getShardId().getId() + ":" + item.getResponse().getSeqNo());
        }
        return written;
    }

    private static Set<String> emittedShardSeqNos(List<TxEvent> events) {
        return events.stream().filter(e -> e.seqNo() >= 0).map(e -> e.shardId() + ":" + e.seqNo()).collect(Collectors.toSet());
    }

    /**
     * Restarting a data node must not republish the history it already reported.
     *
     * <p>Measured honestly, this does not reach {@code LOCAL_TRANSLOG_RECOVERY}. A graceful
     * shutdown flushes the engine when it closes the shard, so recovery from store finds an
     * up-to-date commit and replays nothing. Removing the {@code origin() == PRIMARY} guard leaves
     * this test passing, which was confirmed by running exactly that mutation.
     *
     * <p>It is kept as a cheap guard on the surrounding property, and because the day OpenSearch
     * changes what a restart replays, this is where it shows up. The path it cannot reach is
     * translog replay after an <em>unclean</em> stop, which {@code InternalTestCluster} has no way
     * to produce. See the README for what that leaves unverified.
     */
    public void testNodeRestartDoesNotChangeTheEventStream() throws Exception {
        setMode(TxWatcherSettings.Mode.SEARCHABLE);
        // Zero replicas on purpose. With a replica, the replica's own writes would double the count
        // before the restart even happens, and this test would pass or fail for that reason instead
        // of the one it is named for. No replica means the only way the count can move is local
        // recovery re-applying the shard's own history.
        createIndex(0);

        Set<String> written = indexDocs("req-before-restart", 100, "pre-");
        assertBusy(() -> assertEquals(100, CollectingTxWatcherPlugin.collected().size()));

        String victim = internalCluster().getNodeNames()[1];
        internalCluster().restartNode(victim);
        ensureGreen(INDEX);
        // Recovery is asynchronous; give any replayed operation time to surface rather than
        // passing because we looked too early.
        Thread.sleep(3000);

        List<TxEvent> events = CollectingTxWatcherPlugin.collected();
        assertEquals("a restart must not re-emit already published history", 100, events.size());
        assertFalse("restart produced duplicate (shard, seq_no) pairs", TxEventGaps.hasDuplicates(events));
        assertEquals(written, emittedShardSeqNos(events));
        assertTrue(TxEventGaps.findMissing(events).isEmpty());
    }

    /**
     * Building a replica copies the primary's history to another node. Those operations must not be
     * reported: they are the same writes, already published by the primary.
     *
     * <p>This one genuinely bites. Peer recovery pushes the recovered operations through
     * {@code IndexingOperationListener}, so removing the {@code origin() == PRIMARY} guard turns
     * 100 documents into 200 events here. Confirmed by running that mutation.
     */
    public void testGrowingReplicaCountDoesNotDuplicateEvents() throws Exception {
        setMode(TxWatcherSettings.Mode.SEARCHABLE);
        createIndex(0);

        Set<String> written = indexDocs("req-before-replica", 100, "rep-");
        assertBusy(() -> assertEquals(100, CollectingTxWatcherPlugin.collected().size()));

        assertAcked(
            client().admin()
                .indices()
                .prepareUpdateSettings(INDEX)
                .setSettings(Settings.builder().put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1))
        );
        ensureGreen(INDEX);
        Thread.sleep(3000);

        List<TxEvent> events = CollectingTxWatcherPlugin.collected();
        assertEquals("recovering a replica must not re-emit the primary's history", 100, events.size());
        assertFalse(TxEventGaps.hasDuplicates(events));
        assertEquals(written, emittedShardSeqNos(events));
    }

    /**
     * The property the delivery guarantee rests on: events may be lost, but they are never
     * duplicated and never invented. Anything emitted must correspond to a write that really
     * happened, so a consumer can trust each event even when the stream is incomplete.
     */
    public void testEventsAreNeverDuplicatedOrFabricatedAcrossARestart() throws Exception {
        setMode(TxWatcherSettings.Mode.ACKED);
        createIndex(1);

        Set<String> written = new HashSet<>(indexDocs("req-phase-1", 50, "p1-"));

        internalCluster().restartNode(internalCluster().getNodeNames()[1]);
        ensureGreen(INDEX);

        written.addAll(indexDocs("req-phase-2", 50, "p2-"));
        Thread.sleep(2000);

        List<TxEvent> events = CollectingTxWatcherPlugin.collected();

        assertFalse("no event may be reported twice", TxEventGaps.hasDuplicates(events));
        assertTrue(
            "every emitted event must correspond to a real write",
            written.containsAll(emittedShardSeqNos(events))
        );
        // Nothing should actually be lost here: the restart is graceful and the writes bracket it.
        assertEquals("graceful restart should not lose events", written, emittedShardSeqNos(events));
        assertTrue("a complete stream must have no gaps", TxEventGaps.findMissing(events).isEmpty());
    }
}
