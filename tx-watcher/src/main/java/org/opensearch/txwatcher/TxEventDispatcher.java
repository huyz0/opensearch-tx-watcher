/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.txwatcher.spi.TxEvent;
import org.opensearch.txwatcher.spi.TxEventSink;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Buffers events and hands them to sinks in batches.
 *
 * <p>The contract that matters: {@link #offer} never blocks and never throws. It is called from
 * transport and indexing threads, and an export pipeline must not be able to slow down, let alone
 * stall, the cluster it is observing. When the queue is full we drop and count. Losing telemetry
 * is recoverable; wedging the write path is not.
 *
 * <p>Batches are cut by {@code tx_watcher.batch.max_events} or {@code tx_watcher.batch.linger},
 * whichever comes first, on a single scheduled task. One drain thread keeps ordering stable per
 * node and means sinks never need to be thread safe.
 */
final class TxEventDispatcher implements Closeable {

    private static final Logger logger = LogManager.getLogger(TxEventDispatcher.class);

    private final BlockingQueue<TxEvent> queue;
    private final List<TxEventSink> sinks;
    private final ThreadPool threadPool;
    private final ClusterService clusterService;

    private final AtomicLong accepted = new AtomicLong();
    private final AtomicLong dropped = new AtomicLong();
    private final AtomicLong dispatched = new AtomicLong();
    private final AtomicLong sinkErrors = new AtomicLong();

    private volatile Scheduler.Cancellable drainTask;
    private volatile TimeValue scheduledLinger;
    private volatile boolean closed;

    TxEventDispatcher(Settings settings, ThreadPool threadPool, ClusterService clusterService, List<TxEventSink> sinks) {
        this.threadPool = threadPool;
        this.clusterService = clusterService;
        this.sinks = List.copyOf(sinks);
        this.queue = new ArrayBlockingQueue<>(TxWatcherSettings.QUEUE_MAX_EVENTS.get(settings));
    }

    void start() {
        reschedule(TxWatcherSettings.BATCH_LINGER.get(clusterService.getSettings()));
        clusterService.getClusterSettings().addSettingsUpdateConsumer(TxWatcherSettings.BATCH_LINGER, this::reschedule);
    }

    private synchronized void reschedule(TimeValue linger) {
        if (closed || linger.equals(scheduledLinger)) {
            return;
        }
        if (drainTask != null) {
            drainTask.cancel();
        }
        scheduledLinger = linger;
        drainTask = threadPool.scheduleWithFixedDelay(this::drain, linger, ThreadPool.Names.GENERIC);
        logger.debug("tx-watcher dispatcher linger set to {}", linger);
    }

    /**
     * Queue an event for dispatch. Returns false if it was dropped because the queue was full.
     * Safe to call from any thread, including the indexing hot path.
     */
    boolean offer(TxEvent event) {
        if (closed) {
            return false;
        }
        if (queue.offer(event)) {
            accepted.incrementAndGet();
            return true;
        }
        long n = dropped.incrementAndGet();
        // Only log on powers of ten so a sustained outage does not itself become the problem.
        if (Long.bitCount(n) == 1 || n % 10_000 == 0) {
            logger.warn("tx-watcher queue full, dropped {} events so far; sinks are not keeping up", n);
        }
        return false;
    }

    private void drain() {
        if (closed) {
            return;
        }
        final int maxEvents = TxWatcherSettings.BATCH_MAX_EVENTS.get(clusterService.getSettings());
        List<TxEvent> batch = new ArrayList<>(Math.min(maxEvents, queue.size()));
        // Loop so that a backlog larger than one batch drains over consecutive batches within the
        // same tick, instead of waiting a full linger interval per batch.
        while (queue.isEmpty() == false && closed == false) {
            batch.clear();
            queue.drainTo(batch, maxEvents);
            if (batch.isEmpty()) {
                return;
            }
            deliver(List.copyOf(batch));
        }
    }

    private void deliver(List<TxEvent> batch) {
        for (TxEventSink sink : sinks) {
            try {
                sink.accept(batch);
                dispatched.addAndGet(batch.size());
            } catch (Exception e) {
                sinkErrors.incrementAndGet();
                logger.warn(() -> "tx-watcher sink [" + sink.name() + "] rejected a batch of " + batch.size(), e);
            }
        }
    }

    boolean hasSinks() {
        return sinks.isEmpty() == false;
    }

    long accepted() {
        return accepted.get();
    }

    long dropped() {
        return dropped.get();
    }

    long dispatched() {
        return dispatched.get();
    }

    long sinkErrors() {
        return sinkErrors.get();
    }

    @Override
    public synchronized void close() {
        if (closed) {
            return;
        }
        closed = true;
        if (drainTask != null) {
            drainTask.cancel();
        }
        // Best effort final drain so a clean shutdown does not silently discard the tail.
        List<TxEvent> tail = new ArrayList<>();
        queue.drainTo(tail);
        if (tail.isEmpty() == false) {
            deliver(List.copyOf(tail));
        }
        for (TxEventSink sink : sinks) {
            try {
                sink.flush();
            } catch (Exception e) {
                logger.warn(() -> "tx-watcher sink [" + sink.name() + "] failed to flush on shutdown", e);
            }
            try {
                sink.close();
            } catch (Exception e) {
                logger.warn(() -> "tx-watcher sink [" + sink.name() + "] failed to close", e);
            }
        }
    }
}
