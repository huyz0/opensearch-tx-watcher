/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher.spi;

import java.util.Objects;

/**
 * One document write that landed, tied back to the HTTP request that caused it.
 *
 * <p>Immutable and free of OpenSearch types on purpose: this class crosses the SPI boundary into
 * plugins that extend tx-watcher, and those plugins should not have to compile against server
 * internals. Everything here is a primitive or a String.
 *
 * <p>{@code (index, shardId, seqNo, primaryTerm)} uniquely identifies the write within a shard's
 * history, so downstream consumers can detect gaps by watching for holes in {@code seqNo} per
 * shard. That is the intended way to notice events lost to a node dying between the ack and the
 * sink flush.
 */
public final class TxEvent {

    private final String requestId;
    private final String index;
    private final String indexUuid;
    private final int shardId;
    private final String docId;
    private final TxOp op;
    private final TxVisibility visibility;
    private final long seqNo;
    private final long primaryTerm;
    private final long version;
    private final long timestampMillis;
    private final String nodeId;
    private final String failureMessage;

    private TxEvent(Builder b) {
        this.requestId = b.requestId;
        this.index = Objects.requireNonNull(b.index, "index");
        this.indexUuid = b.indexUuid;
        this.shardId = b.shardId;
        this.docId = b.docId;
        this.op = Objects.requireNonNull(b.op, "op");
        this.visibility = Objects.requireNonNull(b.visibility, "visibility");
        this.seqNo = b.seqNo;
        this.primaryTerm = b.primaryTerm;
        this.version = b.version;
        this.timestampMillis = b.timestampMillis;
        this.nodeId = b.nodeId;
        this.failureMessage = b.failureMessage;
    }

    /**
     * Value of the {@code X-Request-Id} HTTP header on the originating request, or null if the
     * client did not send one. Writes generated internally (reindex, update-by-query) inherit the
     * request id of the request that triggered them, because the header rides the ThreadContext.
     */
    public String requestId() {
        return requestId;
    }

    /** Concrete index name the write resolved to, never an alias or date-math expression. */
    public String index() {
        return index;
    }

    /** Index UUID, which disambiguates an index that was deleted and recreated under the same name. */
    public String indexUuid() {
        return indexUuid;
    }

    public int shardId() {
        return shardId;
    }

    /** Document id. Client-supplied in your setup; auto-generated ids appear here too. */
    public String docId() {
        return docId;
    }

    public TxOp op() {
        return op;
    }

    public TxVisibility visibility() {
        return visibility;
    }

    /** Sequence number, or -2 ({@code UNASSIGNED_SEQ_NO}) for NOOP and failed operations. */
    public long seqNo() {
        return seqNo;
    }

    public long primaryTerm() {
        return primaryTerm;
    }

    public long version() {
        return version;
    }

    /** When the event was emitted, not when the write happened. */
    public long timestampMillis() {
        return timestampMillis;
    }

    /** Node that emitted the event: the coordinator in acked mode, the primary's host in searchable mode. */
    public String nodeId() {
        return nodeId;
    }

    /** Failure reason when {@link #op()} is {@link TxOp#FAILED}, otherwise null. */
    public String failureMessage() {
        return failureMessage;
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public String toString() {
        return "TxEvent{requestId="
            + requestId
            + ", index="
            + index
            + "["
            + shardId
            + "], docId="
            + docId
            + ", op="
            + op
            + ", visibility="
            + visibility
            + ", seqNo="
            + seqNo
            + ", primaryTerm="
            + primaryTerm
            + ", version="
            + version
            + (failureMessage == null ? "" : ", failure=" + failureMessage)
            + "}";
    }

    /** Mutable builder. Not thread safe; build one per event on the producing thread. */
    public static final class Builder {
        private String requestId;
        private String index;
        private String indexUuid;
        private int shardId = -1;
        private String docId;
        private TxOp op;
        private TxVisibility visibility;
        private long seqNo = -2L;
        private long primaryTerm = 0L;
        private long version = -1L;
        private long timestampMillis;
        private String nodeId;
        private String failureMessage;

        public Builder requestId(String v) {
            this.requestId = v;
            return this;
        }

        public Builder index(String v) {
            this.index = v;
            return this;
        }

        public Builder indexUuid(String v) {
            this.indexUuid = v;
            return this;
        }

        public Builder shardId(int v) {
            this.shardId = v;
            return this;
        }

        public Builder docId(String v) {
            this.docId = v;
            return this;
        }

        public Builder op(TxOp v) {
            this.op = v;
            return this;
        }

        public Builder visibility(TxVisibility v) {
            this.visibility = v;
            return this;
        }

        public Builder seqNo(long v) {
            this.seqNo = v;
            return this;
        }

        public Builder primaryTerm(long v) {
            this.primaryTerm = v;
            return this;
        }

        public Builder version(long v) {
            this.version = v;
            return this;
        }

        public Builder timestampMillis(long v) {
            this.timestampMillis = v;
            return this;
        }

        public Builder nodeId(String v) {
            this.nodeId = v;
            return this;
        }

        public Builder failureMessage(String v) {
            this.failureMessage = v;
            return this;
        }

        public TxEvent build() {
            return new TxEvent(this);
        }
    }
}
