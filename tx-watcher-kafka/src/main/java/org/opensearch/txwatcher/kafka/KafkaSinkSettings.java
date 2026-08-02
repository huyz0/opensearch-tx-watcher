/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher.kafka;

import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Setting.Property;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.common.unit.ByteSizeUnit;
import org.opensearch.core.common.unit.ByteSizeValue;

import java.util.List;

/**
 * Settings for the Kafka sink.
 *
 * <p>All static rather than dynamic: changing a producer's bootstrap servers or security config at
 * runtime means tearing down and rebuilding the producer mid-stream, and the failure modes of
 * doing that are worse than requiring a rolling restart.
 */
public final class KafkaSinkSettings {

    private KafkaSinkSettings() {}

    public static final Setting<Boolean> ENABLED = Setting.boolSetting("tx_watcher.kafka.enabled", true, Property.NodeScope);

    /** Kafka bootstrap servers, {@code host:port}. Required when the sink is enabled. */
    public static final Setting<List<String>> BOOTSTRAP_SERVERS = Setting.listSetting(
        "tx_watcher.kafka.bootstrap_servers",
        List.of(),
        s -> s,
        Property.NodeScope
    );

    public static final Setting<String> TOPIC = Setting.simpleString(
        "tx_watcher.kafka.topic",
        "opensearch-tx-events",
        Property.NodeScope
    );

    /**
     * How long the producer waits to fill a batch. This stacks on top of
     * {@code tx_watcher.batch.linger}: tx-watcher's linger controls how fast events reach the sink,
     * this one controls how fast the sink puts them on the wire. Both are cost levers.
     */
    public static final Setting<TimeValue> LINGER = Setting.timeSetting(
        "tx_watcher.kafka.linger",
        TimeValue.timeValueMillis(100),
        TimeValue.ZERO,
        Property.NodeScope
    );

    public static final Setting<ByteSizeValue> BATCH_SIZE = Setting.byteSizeSetting(
        "tx_watcher.kafka.batch_size",
        new ByteSizeValue(256, ByteSizeUnit.KB),
        Property.NodeScope
    );

    /** {@code all} by default: an export stream that silently loses records is worse than a slow one. */
    public static final Setting<String> ACKS = Setting.simpleString("tx_watcher.kafka.acks", "all", Property.NodeScope);

    public static final Setting<String> COMPRESSION_TYPE = Setting.simpleString(
        "tx_watcher.kafka.compression_type",
        "lz4",
        Property.NodeScope
    );

    /**
     * Upper bound on how long {@code send()} may block when the producer's buffer is full. Bounded
     * deliberately: an unbounded block here would back up into tx-watcher's dispatcher thread and,
     * eventually, its queue.
     */
    public static final Setting<TimeValue> MAX_BLOCK = Setting.timeSetting(
        "tx_watcher.kafka.max_block",
        TimeValue.timeValueSeconds(5),
        TimeValue.timeValueMillis(100),
        Property.NodeScope
    );

    public static final Setting<ByteSizeValue> BUFFER_MEMORY = Setting.byteSizeSetting(
        "tx_watcher.kafka.buffer_memory",
        new ByteSizeValue(64, ByteSizeUnit.MB),
        Property.NodeScope
    );

    /**
     * Escape hatch passed straight to the Kafka producer, for anything not modelled above:
     * {@code tx_watcher.kafka.properties.security.protocol}, {@code ...sasl.mechanism}, and so on.
     * Applied first so the modelled settings above always win.
     */
    public static final Setting<Settings> PASSTHROUGH = Setting.groupSetting("tx_watcher.kafka.properties.", Property.NodeScope);

    public static List<Setting<?>> all() {
        return List.of(
            ENABLED,
            BOOTSTRAP_SERVERS,
            TOPIC,
            LINGER,
            BATCH_SIZE,
            ACKS,
            COMPRESSION_TYPE,
            MAX_BLOCK,
            BUFFER_MEMORY,
            PASSTHROUGH
        );
    }
}
