/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher.spi;

/**
 * How much had actually happened at the moment the event was emitted.
 *
 * <p>This is the single most important field on a {@link TxEvent}: it is the difference between
 * "OpenSearch promised the client this write survived" and "a search will now return it". Sinks
 * that feed downstream read-your-writes logic care about the distinction.
 */
public enum TxVisibility {
    /**
     * The write was replicated to the in-sync copies and, under the default
     * {@code index.translog.durability: request}, fsynced, and OpenSearch is about to ack the
     * client. It is durable. It is not necessarily searchable yet.
     */
    ACKED,

    /**
     * A refresh on the primary copy has covered this operation, so a search hitting the primary
     * will return it.
     *
     * <p>This says nothing about the replicas, and the gap is measurable rather than theoretical. A
     * replica-targeted search can still miss the document for a short window after the event, under
     * <em>both</em> replication types. Measured with a 5s refresh interval, a document-replication
     * replica trailed by a median of 308ms and missed on every probe; a segment-replication replica
     * trailed by a median of 9ms. Segment replication is the better-behaved of the two here,
     * because the primary's segments are copied straight after its refresh, whereas a
     * document-replication replica refreshes on its own uncoordinated timer and can in principle
     * trail by a full refresh interval.
     *
     * <p>So a consumer that reacts to this event by immediately reading back through a load
     * balancer may not find the document. Read from the primary, or tolerate the lag.
     */
    SEARCHABLE,

    /**
     * We waited for a refresh to make this operation searchable and gave up after
     * {@code tx_watcher.searchable.max_hold}. The write itself is fine and durable; only our
     * visibility evidence is missing. Emitted rather than dropped so the stream stays complete.
     */
    VISIBILITY_TIMED_OUT
}
