/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher.kafka;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.common.settings.Settings;
import org.opensearch.txwatcher.spi.SinkContext;
import org.opensearch.txwatcher.spi.TxEventSink;
import org.opensearch.txwatcher.spi.TxWatcherExtension;

import java.util.List;

/**
 * Registers the Kafka sink with tx-watcher.
 *
 * <p>Found through {@code META-INF/services/org.opensearch.txwatcher.spi.TxWatcherExtension}, which
 * OpenSearch's {@code PluginsService} reads using this plugin's classloader once
 * {@code extended.plugins=tx-watcher} is declared in the plugin descriptor.
 *
 * <p>The single-argument constructor is the form {@code PluginsService#createExtension} supports:
 * exactly one public constructor, taking either nothing or the extending plugin's own class.
 * Anything else fails node startup with a fairly blunt error, so do not add a second constructor.
 */
public class TxWatcherKafkaExtension implements TxWatcherExtension {

    private static final Logger logger = LogManager.getLogger(TxWatcherKafkaExtension.class);

    private final KafkaSinkPlugin plugin;

    public TxWatcherKafkaExtension(KafkaSinkPlugin plugin) {
        this.plugin = plugin;
    }

    @Override
    public List<TxEventSink> createSinks(SinkContext context) {
        Settings settings = context.settings();

        if (KafkaSinkSettings.ENABLED.get(settings) == false) {
            logger.info("tx-watcher kafka sink is installed but disabled by tx_watcher.kafka.enabled");
            return List.of();
        }

        List<String> bootstrap = KafkaSinkSettings.BOOTSTRAP_SERVERS.get(settings);
        if (bootstrap.isEmpty()) {
            // Fail loudly rather than starting a node that silently exports nothing. An operator
            // who wants the plugin present but inert should set tx_watcher.kafka.enabled: false.
            throw new IllegalArgumentException(
                "tx_watcher.kafka.bootstrap_servers must be set when tx_watcher.kafka.enabled is true"
            );
        }

        logger.info(
            "tx-watcher kafka sink publishing to topic [{}] via {}",
            KafkaSinkSettings.TOPIC.get(settings),
            bootstrap
        );
        KafkaTxEventSink sink = new KafkaTxEventSink(settings);
        plugin.registerSink(sink);
        return List.of(sink);
    }
}
