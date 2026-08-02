/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher;

import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Setting.Property;
import org.opensearch.common.unit.TimeValue;

import java.util.List;
import java.util.Locale;

/**
 * Node settings for tx-watcher.
 *
 * <p>Everything except the queue size is dynamic, so an operator can change capture mode or stop
 * capture entirely without a restart. The queue is sized once at startup because resizing a live
 * bounded queue under load is not worth the complexity.
 */
public final class TxWatcherSettings {

    private TxWatcherSettings() {}

    /**
     * Where in the write path an event is emitted.
     *
     * <p>Neither mode touches the request. tx-watcher observes the write path and never slows it
     * down, so there is deliberately no mode that forces a refresh to make the ack imply
     * searchability. A client that wants that can send {@code ?refresh=wait_for} itself, and
     * {@link Mode#ACKED} reports the stronger visibility when it does.
     */
    public enum Mode {
        /**
         * Coordinating-node {@code ActionFilter}, fired as OpenSearch acks the client. Cheapest,
         * and the only mode that observes per-item failures.
         *
         * <p>Normally says nothing about searchability, and reports {@code ACKED}. When the client
         * asked for {@code refresh=true} or {@code refresh=wait_for}, the ack already implies the
         * write is visible, so the event reports {@code SEARCHABLE} instead.
         */
        ACKED,

        /**
         * Data-node refresh listener on the primary shard. Events are held until a refresh makes
         * them searchable, then released as a batch. Adds no latency to the client write, but
         * events trail the write by up to {@code index.refresh_interval}.
         */
        SEARCHABLE;

        static Mode parse(String s) {
            try {
                return Mode.valueOf(s.trim().toUpperCase(Locale.ROOT));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("unknown tx_watcher.mode [" + s + "], expected one of acked, searchable");
            }
        }

        String settingValue() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    public static final Setting<Boolean> ENABLED = Setting.boolSetting(
        "tx_watcher.enabled",
        true,
        Property.NodeScope,
        Property.Dynamic
    );

    public static final Setting<Mode> MODE = new Setting<>(
        "tx_watcher.mode",
        Mode.ACKED.settingValue(),
        Mode::parse,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Index name patterns to capture, simple {@code *} globbing. Defaults to everything. Narrow
     * this before you turn the plugin on in a cluster that also holds high-volume indices you do
     * not care about, because filtering here is far cheaper than filtering in the sink.
     */
    public static final Setting<List<String>> INDICES = Setting.listSetting(
        "tx_watcher.indices",
        List.of("*"),
        s -> s,
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Drop writes that arrived without an {@code X-Request-Id} header instead of emitting them
     * with a null request id. Off by default so the stream stays complete; turn it on if the downstream
     * consumer keys strictly on request id.
     */
    public static final Setting<Boolean> REQUIRE_REQUEST_ID = Setting.boolSetting(
        "tx_watcher.require_request_id",
        false,
        Property.NodeScope,
        Property.Dynamic
    );

    /** Cut a batch once it reaches this many events. */
    public static final Setting<Integer> BATCH_MAX_EVENTS = Setting.intSetting(
        "tx_watcher.batch.max_events",
        1000,
        1,
        Property.NodeScope,
        Property.Dynamic
    );

    /** Cut a batch after this long even if it is short. The latency floor for the whole pipeline. */
    public static final Setting<TimeValue> BATCH_LINGER = Setting.timeSetting(
        "tx_watcher.batch.linger",
        TimeValue.timeValueSeconds(1),
        TimeValue.timeValueMillis(10),
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Bound on events awaiting dispatch. Once full, new events are dropped and counted rather than
     * blocking the write path. A slow sink must never be able to stall indexing.
     */
    public static final Setting<Integer> QUEUE_MAX_EVENTS = Setting.intSetting(
        "tx_watcher.queue.max_events",
        100_000,
        1_000,
        Property.NodeScope
    );

    /**
     * In {@code searchable} mode, how long to wait for a refresh before giving up and emitting the
     * event as {@code VISIBILITY_TIMED_OUT}. Guards against a search-idle shard, which stops
     * refreshing entirely until a search arrives and would otherwise pin events forever.
     */
    public static final Setting<TimeValue> SEARCHABLE_MAX_HOLD = Setting.timeSetting(
        "tx_watcher.searchable.max_hold",
        TimeValue.timeValueSeconds(30),
        TimeValue.timeValueSeconds(1),
        Property.NodeScope,
        Property.Dynamic
    );

    /**
     * Add a built-in sink that logs every event. For proving out a deployment or debugging
     * correlation without standing up a broker. Writes one log line per document written, so it is
     * not something to leave on in production.
     */
    public static final Setting<Boolean> LOGGING_SINK = Setting.boolSetting(
        "tx_watcher.logging_sink.enabled",
        false,
        Property.NodeScope
    );

    public static List<Setting<?>> all() {
        return List.of(
            ENABLED,
            MODE,
            INDICES,
            REQUIRE_REQUEST_ID,
            BATCH_MAX_EVENTS,
            BATCH_LINGER,
            QUEUE_MAX_EVENTS,
            SEARCHABLE_MAX_HOLD,
            LOGGING_SINK
        );
    }
}
