/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher.kafka;

import org.opensearch.common.settings.Setting;
import org.opensearch.plugins.Plugin;
import org.opensearch.txwatcher.spi.TxEventSink;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Plugin B: a Kafka destination for tx-watcher's landed-write events.
 *
 * <p>Carries no capture logic of its own. Everything it does flows through the
 * {@link org.opensearch.txwatcher.spi.TxWatcherExtension} SPI, which is the whole point of the
 * split: tx-watcher decides what "landed" means and when to emit, this plugin decides where the
 * events go. Another sink (S3, a webhook, an audit index) is a sibling of this plugin, not a fork
 * of tx-watcher.
 *
 * <p>Requires {@code extended.plugins=tx-watcher}, which the Gradle
 * {@code opensearchplugin { extendedPlugins = ['tx-watcher'] }} block writes into the descriptor.
 * Without it, the SPI classes are not on this plugin's classloader and the node fails to start.
 */
public class KafkaSinkPlugin extends Plugin {

    /** Sinks handed out to tx-watcher, tracked so shutdown can close them if tx-watcher did not. */
    private final List<TxEventSink> sinks = new CopyOnWriteArrayList<>();

    @Override
    public List<Setting<?>> getSettings() {
        return KafkaSinkSettings.all();
    }

    void registerSink(TxEventSink sink) {
        sinks.add(sink);
    }

    @Override
    public void close() throws IOException {
        // tx-watcher closes sinks it owns during its own shutdown. This is belt and braces for the
        // case where tx-watcher failed to start after our sinks were already constructed, which
        // would otherwise leak the producer's network threads.
        for (TxEventSink sink : sinks) {
            sink.close();
        }
        sinks.clear();
    }
}
