/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher;

import org.opensearch.common.settings.Settings;
import org.opensearch.txwatcher.spi.TxEvent;
import org.opensearch.txwatcher.spi.TxEventSink;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * Test plugin that captures events instead of shipping them anywhere.
 *
 * <p>The collector is static, which is what makes the replica tests possible: an internal cluster
 * runs every node in one JVM, so a static queue aggregates across all of them. Each event carries
 * its own {@code nodeId}, so a test can still tell which node emitted what and assert that a
 * document was reported exactly once cluster-wide rather than once per shard copy.
 */
public class CollectingTxWatcherPlugin extends TxWatcherPlugin {

    private static final ConcurrentLinkedQueue<TxEvent> COLLECTED = new ConcurrentLinkedQueue<>();

    @Override
    protected List<TxEventSink> builtInSinks(Settings settings) {
        return List.of(new CollectingSink());
    }

    static void reset() {
        COLLECTED.clear();
    }

    static List<TxEvent> collected() {
        return new ArrayList<>(COLLECTED);
    }

    private static final class CollectingSink implements TxEventSink {
        @Override
        public String name() {
            return "collecting";
        }

        @Override
        public void accept(List<TxEvent> batch) {
            COLLECTED.addAll(batch);
        }
    }
}
