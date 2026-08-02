/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher;

import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.threadpool.TestThreadPool;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.txwatcher.spi.TxEvent;
import org.opensearch.txwatcher.spi.TxEventSink;
import org.opensearch.txwatcher.spi.TxOp;
import org.opensearch.txwatcher.spi.TxVisibility;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Dispatcher behaviour that the cluster tests cannot observe: what happens when the queue fills,
 * when settings change at runtime, and when shutdown races an in-flight drain.
 */
public class TxEventDispatcherTests extends OpenSearchTestCase {

    private ThreadPool threadPool;
    private ClusterService clusterService;
    private ClusterSettings clusterSettings;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        threadPool = new TestThreadPool(getTestName());
    }

    @Override
    public void tearDown() throws Exception {
        ThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS);
        super.tearDown();
    }

    /** A ClusterService is more machinery than these tests need; only settings are used. */
    private ClusterService clusterServiceFor(Settings settings) {
        Set<org.opensearch.common.settings.Setting<?>> registered = new HashSet<>(ClusterSettings.BUILT_IN_CLUSTER_SETTINGS);
        registered.addAll(TxWatcherSettings.all());
        clusterSettings = new ClusterSettings(settings, registered);
        clusterService = new ClusterService(settings, clusterSettings, threadPool);
        return clusterService;
    }

    private static TxEvent event(long seqNo) {
        return TxEvent.builder()
            .index("orders")
            .shardId(0)
            .docId("d" + seqNo)
            .op(TxOp.CREATED)
            .visibility(TxVisibility.ACKED)
            .seqNo(seqNo)
            .build();
    }

    private static final class CollectingSink implements TxEventSink {
        final List<TxEvent> received = new CopyOnWriteArrayList<>();
        final AtomicInteger batches = new AtomicInteger();
        final AtomicInteger concurrentCalls = new AtomicInteger();
        final AtomicBoolean sawConcurrency = new AtomicBoolean();
        volatile CountDownLatch blockOn;

        @Override
        public String name() {
            return "collecting";
        }

        @Override
        public void accept(List<TxEvent> batch) throws Exception {
            if (concurrentCalls.incrementAndGet() > 1) {
                sawConcurrency.set(true);
            }
            try {
                CountDownLatch latch = blockOn;
                if (latch != null) {
                    latch.await(5, TimeUnit.SECONDS);
                }
                received.addAll(batch);
                batches.incrementAndGet();
            } finally {
                concurrentCalls.decrementAndGet();
            }
        }
    }

    public void testEventsReachTheSinkInBatches() throws Exception {
        Settings settings = Settings.builder().put(TxWatcherSettings.BATCH_LINGER.getKey(), "50ms").build();
        CollectingSink sink = new CollectingSink();
        TxEventDispatcher dispatcher = new TxEventDispatcher(settings, threadPool, clusterServiceFor(settings), List.of(sink));
        dispatcher.start();
        try {
            for (int i = 0; i < 50; i++) {
                assertTrue(dispatcher.offer(event(i)));
            }
            assertBusy(() -> assertEquals(50, sink.received.size()));
            assertEquals(50, dispatcher.accepted());
            assertEquals(0, dispatcher.dropped());
            assertEquals(50, dispatcher.dispatched());
        } finally {
            dispatcher.close();
        }
    }

    /**
     * The queue is the only thing standing between a slow sink and the indexing threads, so
     * overflow has to drop rather than block. A test that only checks the happy path would not
     * notice this regressing into a blocking put().
     */
    public void testOverflowDropsAndCountsRatherThanBlocking() throws Exception {
        Settings settings = Settings.builder()
            .put(TxWatcherSettings.QUEUE_MAX_EVENTS.getKey(), 1000)
            // Long linger so nothing drains while the queue is being filled.
            .put(TxWatcherSettings.BATCH_LINGER.getKey(), "1h")
            .build();
        CollectingSink sink = new CollectingSink();
        TxEventDispatcher dispatcher = new TxEventDispatcher(settings, threadPool, clusterServiceFor(settings), List.of(sink));
        dispatcher.start();
        try {
            int accepted = 0;
            for (int i = 0; i < 1500; i++) {
                if (dispatcher.offer(event(i))) {
                    accepted++;
                }
            }
            assertEquals("queue should cap at its configured size", 1000, accepted);
            assertEquals(1000, dispatcher.accepted());
            assertEquals(500, dispatcher.dropped());
        } finally {
            dispatcher.close();
        }
    }

    /**
     * batch.max_events is declared Dynamic. It used to be read from ClusterService#getSettings,
     * which returns the node's settings and never changes, so _cluster/settings updates were
     * silently ignored.
     */
    public void testBatchSizeHonoursDynamicUpdates() throws Exception {
        Settings settings = Settings.builder()
            .put(TxWatcherSettings.BATCH_MAX_EVENTS.getKey(), 10)
            .put(TxWatcherSettings.BATCH_LINGER.getKey(), "50ms")
            .build();
        CollectingSink sink = new CollectingSink();
        TxEventDispatcher dispatcher = new TxEventDispatcher(settings, threadPool, clusterServiceFor(settings), List.of(sink));
        dispatcher.start();
        try {
            for (int i = 0; i < 10; i++) {
                dispatcher.offer(event(i));
            }
            assertBusy(() -> assertEquals(10, sink.received.size()));
            int batchesAtTen = sink.batches.get();

            clusterSettings.applySettings(Settings.builder().put(TxWatcherSettings.BATCH_MAX_EVENTS.getKey(), 500).build());

            sink.received.clear();
            for (int i = 0; i < 200; i++) {
                dispatcher.offer(event(1000 + i));
            }
            assertBusy(() -> assertEquals(200, sink.received.size()));
            // 200 events at a batch cap of 10 would be 20 batches; at 500 it is one or two.
            assertTrue(
                "expected the larger batch size to take effect, batches went from " + batchesAtTen + " to " + sink.batches.get(),
                sink.batches.get() - batchesAtTen <= 5
            );
        } finally {
            dispatcher.close();
        }
    }

    public void testLingerHonoursDynamicUpdates() throws Exception {
        Settings settings = Settings.builder().put(TxWatcherSettings.BATCH_LINGER.getKey(), "1h").build();
        CollectingSink sink = new CollectingSink();
        TxEventDispatcher dispatcher = new TxEventDispatcher(settings, threadPool, clusterServiceFor(settings), List.of(sink));
        dispatcher.start();
        try {
            dispatcher.offer(event(1));
            clusterSettings.applySettings(Settings.builder().put(TxWatcherSettings.BATCH_LINGER.getKey(), "50ms").build());
            assertBusy(() -> assertEquals(1, sink.received.size()));
        } finally {
            dispatcher.close();
        }
    }

    /**
     * close() used to flush and close sinks while a scheduled drain could still be inside accept().
     * Cancelling the scheduled task does not wait for a run already in progress, so the Kafka sink
     * could have its producer closed underneath an in-flight send.
     */
    public void testCloseWaitsForAnInFlightDrain() throws Exception {
        Settings settings = Settings.builder().put(TxWatcherSettings.BATCH_LINGER.getKey(), "50ms").build();
        CollectingSink sink = new CollectingSink();
        CountDownLatch release = new CountDownLatch(1);
        sink.blockOn = release;

        TxEventDispatcher dispatcher = new TxEventDispatcher(settings, threadPool, clusterServiceFor(settings), List.of(sink));
        dispatcher.start();
        dispatcher.offer(event(1));

        // Wait until the drain thread is parked inside accept().
        assertBusy(() -> assertEquals(1, sink.concurrentCalls.get()));

        AtomicBoolean closed = new AtomicBoolean();
        Thread closer = new Thread(() -> {
            dispatcher.close();
            closed.set(true);
        });
        closer.start();

        // close() must not have got past the delivery lock while the sink is still blocked.
        Thread.sleep(300);
        assertFalse("close() overtook an in-flight drain", closed.get());

        release.countDown();
        closer.join(10_000);
        assertTrue(closed.get());
        assertFalse("sink saw concurrent accept() calls", sink.sawConcurrency.get());
    }

    public void testCloseDeliversTheTailAndIsIdempotent() throws Exception {
        Settings settings = Settings.builder().put(TxWatcherSettings.BATCH_LINGER.getKey(), "1h").build();
        CollectingSink sink = new CollectingSink();
        TxEventDispatcher dispatcher = new TxEventDispatcher(settings, threadPool, clusterServiceFor(settings), List.of(sink));
        dispatcher.start();

        List<TxEvent> expected = new ArrayList<>();
        for (int i = 0; i < 25; i++) {
            TxEvent e = event(i);
            expected.add(e);
            dispatcher.offer(e);
        }
        // Nothing has drained yet: the linger is an hour.
        assertEquals(0, sink.received.size());

        dispatcher.close();
        assertEquals("shutdown must not silently discard the queued tail", expected.size(), sink.received.size());

        dispatcher.close();
        assertEquals("second close must not deliver anything twice", expected.size(), sink.received.size());
    }

    public void testOneFailingSinkDoesNotStopTheOthers() throws Exception {
        Settings settings = Settings.builder().put(TxWatcherSettings.BATCH_LINGER.getKey(), "50ms").build();
        TxEventSink failing = new TxEventSink() {
            @Override
            public String name() {
                return "failing";
            }

            @Override
            public void accept(List<TxEvent> batch) {
                throw new IllegalStateException("broker is down");
            }
        };
        CollectingSink healthy = new CollectingSink();
        TxEventDispatcher dispatcher = new TxEventDispatcher(settings, threadPool, clusterServiceFor(settings), List.of(failing, healthy));
        dispatcher.start();
        try {
            dispatcher.offer(event(1));
            assertBusy(() -> assertEquals(1, healthy.received.size()));
            assertBusy(() -> assertTrue(dispatcher.sinkErrors() > 0));
        } finally {
            dispatcher.close();
        }
    }
}
