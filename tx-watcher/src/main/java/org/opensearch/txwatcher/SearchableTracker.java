/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.engine.Engine;
import org.opensearch.index.shard.IndexEventListener;
import org.opensearch.index.shard.IndexShard;
import org.opensearch.index.shard.IndexingOperationListener;
import org.opensearch.index.translog.Translog;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.Scheduler;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.txwatcher.TxWatcherSettings.Mode;
import org.opensearch.txwatcher.spi.TxEvent;
import org.opensearch.txwatcher.spi.TxOp;
import org.opensearch.txwatcher.spi.TxVisibility;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Emits events only once a refresh has made the write searchable on the primary shard.
 *
 * <p>Runs entirely on the data node. {@link IndexEventListener} supplies the {@link IndexShard}
 * object, which is otherwise unreachable from a plugin, and {@link IndexingOperationListener}
 * supplies the {@code Translog.Location} of each operation. Registering a refresh listener for
 * that location gives us a callback at exactly the moment the operation becomes visible to search.
 *
 * <h2>Why the coalescing is not optional</h2>
 *
 * {@code RefreshListeners#addOrNotify} forces a synchronous refresh, on the calling thread, once a
 * shard has {@code index.max_refresh_listeners} listeners pending (default 1000). Registering one
 * listener per document would blow through that on any busy shard and turn every write into a
 * refresh, destroying indexing throughput.
 *
 * <p>Translog locations are monotonic within a shard, so a refresh that covers the highest pending
 * location also covers every lower one. We therefore keep at most one live refresh listener per
 * shard: events accumulate in a buffer, one listener is registered for the high-water mark, and
 * when it fires we release every buffered event at or below the location the listener was
 * registered for. Anything that arrived after registration stays buffered and a fresh listener is
 * registered for the new mark. Listener count is bounded by shard count, not write rate.
 *
 * <h2>Known limits</h2>
 *
 * <ul>
 *   <li>Visibility is measured on the <em>primary</em> copy, and a replica-targeted search can miss
 *       the document for a short window afterwards. This is not the segment replication caveat it
 *       was originally assumed to be. Measured at a 5s refresh interval, a document-replication
 *       replica trailed the event by a median of 308ms and missed on every probe, while a
 *       segment-replication replica trailed by 9ms: segment replication copies the primary's
 *       segments straight after its refresh, whereas a document-replication replica refreshes on
 *       its own uncoordinated timer and can trail by up to a full refresh interval.
 *   <li>A search-idle shard stops refreshing until a search arrives. The sweeper releases anything
 *       held longer than {@code tx_watcher.searchable.max_hold} as
 *       {@link TxVisibility#VISIBILITY_TIMED_OUT} rather than holding it forever or claiming a
 *       visibility we did not observe.
 *   <li>Unlike acked mode, this sees the operation as the engine applied it, not as the client was
 *       answered. A write that reached the engine but whose request later failed will still appear.
 *       It is genuinely in the index, so the event is not wrong, but it is a different question.
 * </ul>
 */
final class SearchableTracker implements IndexingOperationListener, IndexEventListener, Closeable {

    private static final Logger logger = LogManager.getLogger(SearchableTracker.class);

    private final ClusterService clusterService;
    private final TxEventDispatcher dispatcher;
    private final CaptureFilter captureFilter;
    private final ThreadPool threadPool;

    private final Map<ShardId, IndexShard> shards = new ConcurrentHashMap<>();
    private final Map<ShardId, ShardBuffer> buffers = new ConcurrentHashMap<>();

    private volatile Scheduler.Cancellable sweeper;
    private volatile TimeValue maxHold;
    private volatile boolean closed;

    SearchableTracker(ClusterService clusterService, ThreadPool threadPool, TxEventDispatcher dispatcher, CaptureFilter captureFilter) {
        this.clusterService = clusterService;
        this.threadPool = threadPool;
        this.dispatcher = dispatcher;
        this.captureFilter = captureFilter;
    }

    void start() {
        applyMaxHold(TxWatcherSettings.SEARCHABLE_MAX_HOLD.get(clusterService.getSettings()));
        // Registered rather than read on demand. ClusterService#getSettings returns the node's
        // settings, not live cluster settings, so reading it per sweep would silently ignore every
        // _cluster/settings update and make the setting's Dynamic property a lie.
        clusterService.getClusterSettings().addSettingsUpdateConsumer(TxWatcherSettings.SEARCHABLE_MAX_HOLD, this::applyMaxHold);
    }

    /**
     * Sweeps at a quarter of max_hold, so an event is released somewhere between max_hold and
     * 1.25x max_hold rather than needing a timer per event.
     */
    private synchronized void applyMaxHold(TimeValue value) {
        if (closed || value.equals(maxHold)) {
            return;
        }
        maxHold = value;
        if (sweeper != null) {
            sweeper.cancel();
        }
        sweeper = threadPool.scheduleWithFixedDelay(
            this::sweepStale,
            TimeValue.timeValueMillis(Math.max(1000L, value.millis() / 4)),
            ThreadPool.Names.GENERIC
        );
    }

    // ---------------------------------------------------------------- IndexEventListener

    @Override
    public void afterIndexShardStarted(IndexShard indexShard) {
        shards.put(indexShard.shardId(), indexShard);
    }

    @Override
    public void afterIndexShardClosed(ShardId shardId, IndexShard indexShard, Settings indexSettings) {
        shards.remove(shardId);
        ShardBuffer buffer = buffers.remove(shardId);
        if (buffer != null) {
            // The shard is going away and will never refresh again. Release what we have rather
            // than dropping it, flagged so downstream can tell it was not observed visible.
            releaseAll(buffer, TxVisibility.VISIBILITY_TIMED_OUT);
        }
    }

    // ------------------------------------------------------- IndexingOperationListener

    @Override
    public void postIndex(ShardId shardId, Engine.Index index, Engine.IndexResult result) {
        if (shouldSkip(shardId, index.origin())) {
            return;
        }
        TxOp op;
        if (result.getResultType() == Engine.Result.Type.FAILURE) {
            op = TxOp.FAILED;
        } else {
            op = result.isCreated() ? TxOp.CREATED : TxOp.UPDATED;
        }
        record(shardId, index.id(), op, result);
    }

    @Override
    public void postDelete(ShardId shardId, Engine.Delete delete, Engine.DeleteResult result) {
        if (shouldSkip(shardId, delete.origin())) {
            return;
        }
        TxOp op;
        if (result.getResultType() == Engine.Result.Type.FAILURE) {
            op = TxOp.FAILED;
        } else {
            op = result.isFound() ? TxOp.DELETED : TxOp.NOT_FOUND;
        }
        record(shardId, delete.id(), op, result);
    }

    /**
     * No filtering of {@code MAPPING_UPDATE_REQUIRED} is needed, which is not obvious from
     * {@code TransportShardBulkAction}: it applies the mapping and retries the operation, so the
     * write does reach the engine twice. But {@code IndexShard#applyIndexOperation} returns the
     * mapping-update result straight after parsing the document and never calls the inner
     * {@code index(...)}, which is the only thing that fires this listener. The aborted attempt is
     * therefore invisible here. {@code testDynamicMappingUpdateDoesNotDuplicateEvents} pins that.
     */
    private boolean shouldSkip(ShardId shardId, Engine.Operation.Origin origin) {
        // PRIMARY only: this listener also fires on replicas and during peer recovery and translog
        // replay, which would multiply every write by the replica count and replay history on
        // restart. The primary is the single authoritative occurrence.
        return closed
            || origin != Engine.Operation.Origin.PRIMARY
            || captureFilter.enabled() == false
            || captureFilter.mode() != Mode.SEARCHABLE
            || captureFilter.capturesIndex(shardId.getIndexName()) == false;
    }

    private void record(ShardId shardId, String docId, TxOp op, Engine.Result result) {
        final String requestId = threadPool.getThreadContext().getHeader(Task.X_REQUEST_ID);
        if (captureFilter.requireRequestId() && requestId == null) {
            return;
        }

        TxEvent event = TxEvent.builder()
            .requestId(requestId)
            .index(shardId.getIndexName())
            .indexUuid(shardId.getIndex().getUUID())
            .shardId(shardId.getId())
            .docId(docId)
            .op(op)
            .visibility(TxVisibility.SEARCHABLE)
            .seqNo(result.getSeqNo())
            .primaryTerm(result.getTerm())
            .version(result.getVersion())
            .timestampMillis(System.currentTimeMillis())
            .nodeId(clusterService.localNode().getId())
            .failureMessage(result.getFailure() == null ? null : result.getFailure().toString())
            .build();

        final Translog.Location location = result.getTranslogLocation();
        if (location == null) {
            // No translog entry means nothing was written, so there is nothing for a refresh to
            // make visible. NOOPs and failures land here. Emit immediately with honest visibility.
            dispatcher.offer(rewriteVisibility(event, TxVisibility.ACKED));
            return;
        }

        IndexShard shard = shards.get(shardId);
        if (shard == null) {
            // Started listeners have not run yet, or the shard just closed. Do not silently drop.
            dispatcher.offer(rewriteVisibility(event, TxVisibility.VISIBILITY_TIMED_OUT));
            return;
        }

        ShardBuffer buffer = buffers.computeIfAbsent(shardId, k -> new ShardBuffer());
        Translog.Location watermark = null;
        synchronized (buffer) {
            buffer.pending.add(new Pending(event, location));
            if (buffer.oldestMillis == 0L) {
                buffer.oldestMillis = threadPool.relativeTimeInMillis();
            }
            if (buffer.listenerInFlight == false) {
                buffer.listenerInFlight = true;
                watermark = highestPending(buffer);
            }
        }
        if (watermark != null) {
            registerRefreshListener(shard, shardId, buffer, watermark);
        }
    }

    private void registerRefreshListener(IndexShard shard, ShardId shardId, ShardBuffer buffer, Translog.Location watermark) {
        try {
            shard.addRefreshListener(watermark, forced -> onRefreshed(shard, shardId, buffer, watermark));
        } catch (Exception e) {
            // A closing shard throws here. Release rather than leak the buffer.
            logger.debug(() -> "tx-watcher could not register a refresh listener on " + shardId, e);
            synchronized (buffer) {
                buffer.listenerInFlight = false;
            }
            releaseAll(buffer, TxVisibility.VISIBILITY_TIMED_OUT);
        }
    }

    /**
     * A refresh covered {@code watermark}. Release everything at or below it and, if writes arrived
     * while we were waiting, arm a new listener for the new high-water mark.
     */
    private void onRefreshed(IndexShard shard, ShardId shardId, ShardBuffer buffer, Translog.Location watermark) {
        List<TxEvent> ready = new ArrayList<>();
        Translog.Location next = null;
        synchronized (buffer) {
            Iterator<Pending> it = buffer.pending.iterator();
            while (it.hasNext()) {
                Pending pending = it.next();
                if (pending.location.compareTo(watermark) <= 0) {
                    ready.add(pending.event);
                    it.remove();
                }
            }
            if (buffer.pending.isEmpty()) {
                buffer.listenerInFlight = false;
                buffer.oldestMillis = 0L;
            } else {
                next = highestPending(buffer);
                buffer.oldestMillis = threadPool.relativeTimeInMillis();
            }
        }
        for (TxEvent event : ready) {
            dispatcher.offer(event);
        }
        if (next != null) {
            registerRefreshListener(shard, shardId, buffer, next);
        }
    }

    /**
     * Release anything held past {@code tx_watcher.searchable.max_hold}. Without this a shard that
     * goes search-idle, and so stops refreshing, would pin its buffered events indefinitely.
     */
    private void sweepStale() {
        if (closed) {
            return;
        }
        final long holdMillis = maxHold.millis();
        final long now = threadPool.relativeTimeInMillis();
        for (ShardBuffer buffer : buffers.values()) {
            long oldest;
            synchronized (buffer) {
                oldest = buffer.oldestMillis;
            }
            if (oldest != 0L && now - oldest >= holdMillis) {
                releaseAll(buffer, TxVisibility.VISIBILITY_TIMED_OUT);
            }
        }
    }

    private void releaseAll(ShardBuffer buffer, TxVisibility visibility) {
        List<TxEvent> drained = new ArrayList<>();
        synchronized (buffer) {
            for (Pending pending : buffer.pending) {
                drained.add(rewriteVisibility(pending.event, visibility));
            }
            buffer.pending.clear();
            buffer.oldestMillis = 0L;
            // Leave listenerInFlight alone: a listener may still be armed and will find an empty
            // buffer, which is harmless.
        }
        for (TxEvent event : drained) {
            dispatcher.offer(event);
        }
    }

    private static Translog.Location highestPending(ShardBuffer buffer) {
        Translog.Location max = null;
        for (Pending pending : buffer.pending) {
            if (max == null || pending.location.compareTo(max) > 0) {
                max = pending.location;
            }
        }
        return max;
    }

    private static TxEvent rewriteVisibility(TxEvent event, TxVisibility visibility) {
        return TxEvent.builder()
            .requestId(event.requestId())
            .index(event.index())
            .indexUuid(event.indexUuid())
            .shardId(event.shardId())
            .docId(event.docId())
            .op(event.op())
            .visibility(visibility)
            .seqNo(event.seqNo())
            .primaryTerm(event.primaryTerm())
            .version(event.version())
            .timestampMillis(event.timestampMillis())
            .nodeId(event.nodeId())
            .failureMessage(event.failureMessage())
            .build();
    }

    @Override
    public void close() {
        closed = true;
        if (sweeper != null) {
            sweeper.cancel();
        }
        for (ShardBuffer buffer : buffers.values()) {
            releaseAll(buffer, TxVisibility.VISIBILITY_TIMED_OUT);
        }
        buffers.clear();
        shards.clear();
    }

    private record Pending(TxEvent event, Translog.Location location) {}

    private static final class ShardBuffer {
        final List<Pending> pending = new ArrayList<>();
        boolean listenerInFlight;
        /** Relative-clock millis when the buffer became non-empty; 0 when empty. */
        long oldestMillis;
    }
}
