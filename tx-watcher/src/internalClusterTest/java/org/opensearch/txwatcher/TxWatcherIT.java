/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher;

import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.plugins.Plugin;
import org.opensearch.transport.client.Client;
import org.opensearch.tasks.Task;
import org.opensearch.test.OpenSearchIntegTestCase;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.txwatcher.spi.TxEvent;
import org.opensearch.txwatcher.spi.TxOp;
import org.opensearch.txwatcher.spi.TxVisibility;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;

/**
 * Cluster tests for the two behaviours most likely to regress silently.
 *
 * <p>The first is correlation: the {@code X-Request-Id} must reach the event, including after the
 * request has crossed transport to a data node that did not receive the HTTP call.
 *
 * <p>The second, and the reason these tests exist at all, is that a document must be reported
 * exactly once cluster-wide. {@code IndexingOperationListener} fires on every shard copy and on
 * replay during recovery, so {@code searchable} mode leans entirely on an
 * {@code origin() == PRIMARY} check. Delete that one line and every test here still passes except
 * the duplicate assertions. With replicas configured, a regression doubles the event stream, and
 * downstream that looks like real duplicate writes rather than a bug in the watcher.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 2)
public class TxWatcherIT extends OpenSearchIntegTestCase {

    private static final String INDEX = "orders";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(CollectingTxWatcherPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal))
            // Keep the dispatcher responsive so tests do not spend their time waiting on linger.
            .put(TxWatcherSettings.BATCH_LINGER.getKey(), "100ms")
            .build();
    }

    @Override
    public void setUp() throws Exception {
        super.setUp();
        CollectingTxWatcherPlugin.reset();
    }

    /** Two shards with a replica each, so primaries and replicas land on different nodes. */
    private void createReplicatedIndex() throws Exception {
        assertAcked(
            prepareCreate(INDEX).setSettings(
                Settings.builder()
                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 2)
                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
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
                .setPersistentSettings(Settings.builder().put(TxWatcherSettings.MODE.getKey(), mode.name().toLowerCase(java.util.Locale.ROOT)))
        );
    }

    /**
     * The node acting as coordinator for every request in a test.
     *
     * <p>Pinned rather than taken from {@code client()}, which picks a random node per call. The
     * ThreadContext is per node, so putting the header on one node's context and issuing the
     * request through another node's client silently loses it, and the test then fails for a reason
     * that has nothing to do with the plugin.
     */
    private String coordinator() {
        return internalCluster().getNodeNames()[0];
    }

    /**
     * Index a bulk with the given request id in the ThreadContext, mimicking what
     * {@code RestController} does for a real HTTP request. Internal cluster tests use the node
     * client, so the REST layer that would normally copy the header is not in play.
     */
    private BulkResponse bulkWithRequestId(String requestId, int docCount, String idPrefix) {
        String node = coordinator();
        ThreadContext threadContext = internalCluster().getInstance(ThreadPool.class, node).getThreadContext();
        Client client = internalCluster().client(node);
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader(Task.X_REQUEST_ID, requestId);
            var bulk = client.prepareBulk();
            for (int i = 0; i < docCount; i++) {
                bulk.add(client.prepareIndex(INDEX).setId(idPrefix + i).setSource("n", i));
            }
            return bulk.get();
        }
    }

    private List<TxEvent> awaitEvents(int expected) throws Exception {
        assertBusy(() -> assertEquals("expected " + expected + " events", expected, CollectingTxWatcherPlugin.collected().size()));
        // Give any stray duplicate a chance to show up rather than passing on a race.
        Thread.sleep(500);
        return CollectingTxWatcherPlugin.collected();
    }

    public void testAckedModeReportsEachDocumentExactlyOnce() throws Exception {
        setMode(TxWatcherSettings.Mode.ACKED);
        createReplicatedIndex();

        BulkResponse response = bulkWithRequestId("req-acked", 100, "ack-");
        assertFalse(response.hasFailures());

        List<TxEvent> events = awaitEvents(100);

        assertEquals("one event per document, replicas must not contribute", 100, events.size());
        assertEquals("no duplicate document ids", 100, events.stream().map(TxEvent::docId).collect(Collectors.toSet()).size());
        assertTrue(events.stream().allMatch(e -> e.op() == TxOp.CREATED));
        assertTrue(events.stream().allMatch(e -> e.visibility() == TxVisibility.ACKED));
        assertTrue("request id must survive to the event", events.stream().allMatch(e -> "req-acked".equals(e.requestId())));

        // Acked mode emits on the coordinating node, so every event comes from one node even though
        // the primaries are spread across two.
        assertEquals(1, events.stream().map(TxEvent::nodeId).collect(Collectors.toSet()).size());
    }

    /**
     * The regression guard. Without the PRIMARY-origin filter this returns 200 events for 100
     * documents, because the replica copy of every shard fires the listener too.
     */
    public void testSearchableModeDoesNotDuplicateAcrossReplicas() throws Exception {
        setMode(TxWatcherSettings.Mode.SEARCHABLE);
        createReplicatedIndex();

        BulkResponse response = bulkWithRequestId("req-searchable", 100, "srch-");
        assertFalse(response.hasFailures());

        List<TxEvent> events = awaitEvents(100);

        assertEquals("one event per document despite one replica per shard", 100, events.size());
        assertEquals("no duplicate document ids", 100, events.stream().map(TxEvent::docId).collect(Collectors.toSet()).size());
        assertEquals(
            "every event should have been observed searchable, got " + visibilityHistogram(events),
            100,
            events.stream().filter(e -> e.visibility() == TxVisibility.SEARCHABLE).count()
        );
        assertTrue(
            "request id must survive the transport hop to the primary’s node, got "
                + events.stream().map(TxEvent::requestId).distinct().toList(),
            events.stream().allMatch(e -> "req-searchable".equals(e.requestId()))
        );

        // Sequence numbers must be contiguous per shard. A gap means an event was lost; a repeat
        // means a shard copy emitted twice.
        Map<Integer, List<Long>> bySeq = events.stream()
            .collect(Collectors.groupingBy(TxEvent::shardId, Collectors.mapping(TxEvent::seqNo, Collectors.toList())));
        for (Map.Entry<Integer, List<Long>> entry : bySeq.entrySet()) {
            List<Long> seqNos = entry.getValue().stream().sorted().toList();
            assertEquals("shard " + entry.getKey() + " emitted a duplicate seq_no", seqNos.size(), Set.copyOf(seqNos).size());
            for (int i = 1; i < seqNos.size(); i++) {
                assertEquals("gap in seq_no on shard " + entry.getKey(), seqNos.get(i - 1) + 1, (long) seqNos.get(i));
            }
        }
    }

    /**
     * In searchable mode the event is emitted by whichever node holds the primary, which is not
     * necessarily the node that received the request. This is what proves the header rides the
     * transport hop rather than only being readable on the coordinator.
     */
    public void testSearchableModeEmitsFromPrimaryHoldingNodes() throws Exception {
        setMode(TxWatcherSettings.Mode.SEARCHABLE);
        createReplicatedIndex();

        bulkWithRequestId("req-spread", 100, "spread-");
        List<TxEvent> events = awaitEvents(100);

        // Each shard's events must all come from a single node: the one holding its primary.
        Map<Integer, Set<String>> nodesPerShard = events.stream()
            .collect(Collectors.groupingBy(TxEvent::shardId, Collectors.mapping(TxEvent::nodeId, Collectors.toSet())));
        for (Map.Entry<Integer, Set<String>> entry : nodesPerShard.entrySet()) {
            assertEquals("shard " + entry.getKey() + " was reported by more than one node", 1, entry.getValue().size());
        }
        assertEquals("both shards should have been exercised", 2, nodesPerShard.size());
    }

    /**
     * A write that needs a dynamic mapping update runs twice: the first attempt returns
     * MAPPING_UPDATE_REQUIRED with an unassigned sequence number, the mapping is applied, and the
     * operation is retried. It looks like it should produce a duplicate event, and it does not,
     * because IndexShard#applyIndexOperation returns the mapping-update result straight after
     * parsing and never reaches the inner index(...) that fires the listener.
     *
     * <p>That is a load-bearing detail of someone else's code, so it is pinned here rather than
     * assumed. Each document carries a distinct new field, so every one triggers an update.
     */
    public void testDynamicMappingUpdateDoesNotDuplicateEvents() throws Exception {
        setMode(TxWatcherSettings.Mode.SEARCHABLE);
        createReplicatedIndex();

        String node = coordinator();
        ThreadContext threadContext = internalCluster().getInstance(ThreadPool.class, node).getThreadContext();
        Client client = internalCluster().client(node);
        try (ThreadContext.StoredContext ignored = threadContext.stashContext()) {
            threadContext.putHeader(Task.X_REQUEST_ID, "req-mapping");
            for (int i = 0; i < 20; i++) {
                client.prepareIndex(INDEX).setId("map-" + i).setSource("field_" + i, i).get();
            }
        }

        List<TxEvent> events = awaitEvents(20);
        assertEquals("one event per document despite the mapping-update retry", 20, events.size());
        assertEquals(20, events.stream().map(TxEvent::docId).collect(Collectors.toSet()).size());
        // The aborted attempt carries an unassigned sequence number, so a leaked event shows up here.
        assertTrue(
            "no event may carry an unassigned seq_no, got " + events.stream().map(TxEvent::seqNo).sorted().toList(),
            events.stream().allMatch(e -> e.seqNo() >= 0)
        );
        assertTrue(events.stream().allMatch(e -> e.op() == TxOp.CREATED));
    }

    public void testOperationTypesAndMissingRequestId() throws Exception {
        setMode(TxWatcherSettings.Mode.ACKED);
        createReplicatedIndex();

        // No request id in the ThreadContext at all.
        client().prepareIndex(INDEX).setId("no-header").setSource("n", 1).get();
        client().prepareIndex(INDEX).setId("doc-1").setSource("n", 1).get();
        client().prepareDelete(INDEX, "doc-1").get();
        client().prepareDelete(INDEX, "never-existed").get();

        List<TxEvent> events = awaitEvents(4);
        // doc-1 legitimately produces two events, a create and a delete, so this groups rather than
        // collapsing to one event per id.
        Map<String, List<TxOp>> opsById = events.stream()
            .collect(Collectors.groupingBy(TxEvent::docId, Collectors.mapping(TxEvent::op, Collectors.toList())));

        assertEquals(List.of(TxOp.CREATED), opsById.get("no-header"));
        assertEquals(Set.of(TxOp.CREATED, TxOp.DELETED), Set.copyOf(opsById.get("doc-1")));
        assertEquals(List.of(TxOp.NOT_FOUND), opsById.get("never-existed"));

        TxEvent noHeader = events.stream().filter(e -> e.docId().equals("no-header")).findFirst().orElseThrow();
        assertNull("a write with no header must not invent a request id", noHeader.requestId());
    }

    private static String visibilityHistogram(List<TxEvent> events) {
        return events.stream()
            .collect(Collectors.groupingBy(TxEvent::visibility, Collectors.counting()))
            .toString();
    }

    public void testDisablingStopsCapture() throws Exception {
        setMode(TxWatcherSettings.Mode.ACKED);
        createReplicatedIndex();

        bulkWithRequestId("req-before", 10, "before-");
        awaitEvents(10);

        assertAcked(
            client().admin()
                .cluster()
                .prepareUpdateSettings()
                .setPersistentSettings(Settings.builder().put(TxWatcherSettings.ENABLED.getKey(), false))
        );

        bulkWithRequestId("req-after", 10, "after-");
        Thread.sleep(1000);

        assertEquals("disabling must take effect without a restart", 10, CollectingTxWatcherPlugin.collected().size());
        assertTrue(CollectingTxWatcherPlugin.collected().stream().noneMatch(e -> e.docId().startsWith("after-")));
    }
}
