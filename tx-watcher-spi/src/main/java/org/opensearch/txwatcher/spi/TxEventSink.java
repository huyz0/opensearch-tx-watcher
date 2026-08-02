/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher.spi;

import java.io.Closeable;
import java.util.List;

/**
 * Destination for landed-write events. Implemented by plugins that extend tx-watcher.
 *
 * <p>tx-watcher owns the batching, so a sink only ever sees whole batches. Batches are cut by
 * whichever of {@code tx_watcher.batch.max_events} or {@code tx_watcher.batch.linger} trips first.
 */
public interface TxEventSink extends Closeable {

    /**
     * Short identifier used in logs, stats, and error messages. Must be unique across sinks.
     */
    String name();

    /**
     * Hand a batch to the sink.
     *
     * <p>Called from tx-watcher's own dispatcher thread, never from an indexing or transport
     * thread, so blocking here does not stall writes. It does apply backpressure to the internal
     * queue, and once that queue fills, events are dropped and counted rather than blocking the
     * cluster. Prefer failing fast over blocking indefinitely.
     *
     * <p>Throwing marks the batch failed and increments the sink's error counter. tx-watcher does
     * not retry: a sink that wants retries owns that policy, because only the sink knows whether
     * its transport is idempotent.
     *
     * @param batch never empty, never null, and must not be retained or mutated after return
     */
    void accept(List<TxEvent> batch) throws Exception;

    /**
     * Flush anything buffered inside the sink. Called on node shutdown before {@link #close()},
     * and may be called periodically.
     */
    default void flush() throws Exception {}

    @Override
    default void close() throws java.io.IOException {}
}
