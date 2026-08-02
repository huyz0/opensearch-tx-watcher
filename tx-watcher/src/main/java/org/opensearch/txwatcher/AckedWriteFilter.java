/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.action.ActionRequest;
import org.opensearch.action.DocWriteResponse;
import org.opensearch.action.bulk.BulkAction;
import org.opensearch.action.bulk.BulkItemResponse;
import org.opensearch.action.bulk.BulkRequest;
import org.opensearch.action.bulk.BulkResponse;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.action.support.ActionFilterChain;
import org.opensearch.action.support.ActionRequestMetadata;
import org.opensearch.action.support.WriteRequest;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.ActionResponse;
import org.opensearch.tasks.Task;
import org.opensearch.txwatcher.TxWatcherSettings.Mode;
import org.opensearch.txwatcher.spi.TxEvent;
import org.opensearch.txwatcher.spi.TxOp;
import org.opensearch.txwatcher.spi.TxVisibility;

import java.util.List;

/**
 * Captures writes on the coordinating node, at the moment OpenSearch is about to ack the client.
 *
 * <p>Only {@link BulkAction#NAME} is intercepted, and that is deliberate rather than a limitation.
 * Every document write funnels through {@code TransportBulkAction}: single-document index and
 * delete go through {@code TransportSingleItemBulkWriteAction}, update goes through
 * {@code client.bulk}, and reindex and update-by-query batch into bulk. All of those re-enter the
 * filter chain via {@code TransportAction#execute}. Watching bulk alone therefore sees everything
 * exactly once. Watching the single-document actions as well would double count, and watching the
 * shard-level {@code indices:data/write/bulk[s]} would count once per shard copy.
 *
 * <p>By the time the response listener fires, the write has been replicated to the in-sync copies
 * and, under the default {@code index.translog.durability: request}, fsynced. That is the
 * strongest "it landed" signal available without a core change.
 */
final class AckedWriteFilter implements ActionFilter {

    private static final Logger logger = LogManager.getLogger(AckedWriteFilter.class);

    private final ClusterService clusterService;
    private final TxEventDispatcher dispatcher;
    private final CaptureFilter captureFilter;

    AckedWriteFilter(ClusterService clusterService, TxEventDispatcher dispatcher, CaptureFilter captureFilter) {
        this.clusterService = clusterService;
        this.dispatcher = dispatcher;
        this.captureFilter = captureFilter;
    }

    @Override
    public int order() {
        // Run late so that security and any request-rewriting filters have already had their say,
        // and we observe the request as it will actually be executed.
        return Integer.MAX_VALUE - 100;
    }

    @Override
    public <Request extends ActionRequest, Response extends ActionResponse> void apply(
        Task task,
        String action,
        Request request,
        ActionRequestMetadata<Request, Response> actionRequestMetadata,
        ActionListener<Response> listener,
        ActionFilterChain<Request, Response> chain
    ) {
        final Mode mode = captureFilter.mode();
        if (BulkAction.NAME.equals(action) == false
            || captureFilter.enabled() == false
            || mode == Mode.SEARCHABLE
            || request instanceof BulkRequest == false) {
            chain.proceed(task, action, request, listener);
            return;
        }

        final BulkRequest bulkRequest = (BulkRequest) request;

        // The request is never modified. Forcing a refresh here would make the ack imply
        // searchability, but it would also put refresh latency on every client write, and an
        // observer has no business slowing down the thing it observes. A client that wants that
        // guarantee asks for it, and the line below reports it when they do.
        final boolean clientAskedForVisibility = bulkRequest.getRefreshPolicy() != WriteRequest.RefreshPolicy.NONE;

        // Read the request id here rather than in the callback: TaskManager copies X-Request-Id from
        // the ThreadContext onto the task when it registers, and reading now avoids depending on
        // which thread the response lands on.
        final String requestId = task.getHeader(Task.X_REQUEST_ID);

        if (captureFilter.requireRequestId() && requestId == null) {
            chain.proceed(task, action, request, listener);
            return;
        }

        chain.proceed(task, action, request, ActionListener.wrap(response -> {
            try {
                if (response instanceof BulkResponse bulkResponse) {
                    emit(bulkResponse, requestId, clientAskedForVisibility);
                }
            } catch (Exception e) {
                // Never let telemetry break the response path.
                logger.warn("tx-watcher failed to emit events for request id [" + requestId + "]", e);
            }
            listener.onResponse(response);
        }, listener::onFailure));
    }

    private void emit(BulkResponse response, String requestId, boolean clientAskedForVisibility) {
        final long now = System.currentTimeMillis();
        final String nodeId = clusterService.localNode().getId();
        // refresh=true or refresh=wait_for means OpenSearch held the response until the write was
        // visible, so by the time we see the ack it really is searchable.
        final TxVisibility visibility = clientAskedForVisibility ? TxVisibility.SEARCHABLE : TxVisibility.ACKED;

        for (BulkItemResponse item : response.getItems()) {
            if (captureFilter.capturesIndex(item.getIndex()) == false) {
                continue;
            }
            TxEvent.Builder builder = TxEvent.builder()
                .requestId(requestId)
                .index(item.getIndex())
                .docId(item.getId())
                .timestampMillis(now)
                .nodeId(nodeId);

            if (item.isFailed()) {
                BulkItemResponse.Failure failure = item.getFailure();
                builder.op(TxOp.FAILED)
                    .visibility(visibility)
                    .seqNo(failure.getSeqNo())
                    .primaryTerm(failure.getTerm())
                    .failureMessage(failure.getMessage());
            } else {
                DocWriteResponse docResponse = item.getResponse();
                builder.op(toTxOp(docResponse.getResult()))
                    // forcedRefresh() is set when this write itself triggered a refresh, which is
                    // direct evidence of visibility even when the request did not ask for it.
                    .visibility(docResponse.forcedRefresh() ? TxVisibility.SEARCHABLE : visibility)
                    .indexUuid(docResponse.getShardId().getIndex().getUUID())
                    .shardId(docResponse.getShardId().getId())
                    .seqNo(docResponse.getSeqNo())
                    .primaryTerm(docResponse.getPrimaryTerm())
                    .version(docResponse.getVersion());
            }
            dispatcher.offer(builder.build());
        }
    }

    private static TxOp toTxOp(DocWriteResponse.Result result) {
        return switch (result) {
            case CREATED -> TxOp.CREATED;
            case UPDATED -> TxOp.UPDATED;
            case DELETED -> TxOp.DELETED;
            case NOT_FOUND -> TxOp.NOT_FOUND;
            case NOOP -> TxOp.NOOP;
        };
    }

    /** Exposed for tests. */
    static List<String> watchedActions() {
        return List.of(BulkAction.NAME);
    }
}
