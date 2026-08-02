/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher.spi;

/**
 * The outcome of a single document write, mirroring {@code DocWriteResponse.Result}.
 */
public enum TxOp {
    /** Document did not exist and was written. */
    CREATED,
    /** Document existed and was overwritten or partially updated. */
    UPDATED,
    /** Document was removed. */
    DELETED,
    /** Delete targeted a document that was not there. */
    NOT_FOUND,
    /** Update evaluated to no change; nothing was written to the engine. */
    NOOP,
    /** The write failed. {@link TxEvent#failureMessage()} carries the reason. */
    FAILED
}
