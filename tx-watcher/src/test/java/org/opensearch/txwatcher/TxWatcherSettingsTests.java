/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher;

import org.opensearch.common.settings.Settings;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.txwatcher.TxWatcherSettings.Mode;

import java.util.List;

/**
 * Settings parsing, which is worth pinning because a bad value here fails node startup and the
 * error message is the only thing an operator has to work from.
 */
public class TxWatcherSettingsTests extends OpenSearchTestCase {

    public void testModeDefaultsToAcked() {
        assertEquals(Mode.ACKED, TxWatcherSettings.MODE.get(Settings.EMPTY));
    }

    public void testModeAcceptsEveryDocumentedValue() {
        for (Mode mode : Mode.values()) {
            String value = mode.name().toLowerCase(java.util.Locale.ROOT);
            Settings settings = Settings.builder().put(TxWatcherSettings.MODE.getKey(), value).build();
            assertEquals("round trip failed for " + value, mode, TxWatcherSettings.MODE.get(settings));
        }
    }

    public void testModeIsCaseAndWhitespaceInsensitive() {
        Settings settings = Settings.builder().put(TxWatcherSettings.MODE.getKey(), "  SeArChAbLe ").build();
        assertEquals(Mode.SEARCHABLE, TxWatcherSettings.MODE.get(settings));
    }

    public void testUnknownModeNamesTheValidOptions() {
        Settings settings = Settings.builder().put(TxWatcherSettings.MODE.getKey(), "eventually").build();
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> TxWatcherSettings.MODE.get(settings));
        // The operator needs to see both what they typed and what was allowed.
        assertTrue(e.getMessage(), e.getMessage().contains("eventually"));
        assertTrue(e.getMessage(), e.getMessage().contains("acked"));
        assertTrue(e.getMessage(), e.getMessage().contains("searchable"));
    }

    public void testCaptureDefaultsAreSaneWithNoConfiguration() {
        assertTrue(TxWatcherSettings.ENABLED.get(Settings.EMPTY));
        assertEquals(java.util.List.of("*"), TxWatcherSettings.INDICES.get(Settings.EMPTY));
        // Off by default: a null request id should surface as an event, not be silently dropped.
        assertFalse(TxWatcherSettings.REQUIRE_REQUEST_ID.get(Settings.EMPTY));
        assertFalse(TxWatcherSettings.LOGGING_SINK.get(Settings.EMPTY));
    }

    public void testQueueCannotBeSizedIntoUselessness() {
        Settings settings = Settings.builder().put(TxWatcherSettings.QUEUE_MAX_EVENTS.getKey(), 10).build();
        expectThrows(IllegalArgumentException.class, () -> TxWatcherSettings.QUEUE_MAX_EVENTS.get(settings));
    }

    public void testOnlyObservingModesExist() {
        // Deliberately no mode that forces a refresh. tx-watcher observes the write path and must
        // not add latency to it.
        assertEquals(List.of(Mode.ACKED, Mode.SEARCHABLE), List.of(Mode.values()));
    }

    public void testAllSettingsAreRegisteredForThePlugin() {
        // A setting missing from all() is accepted in opensearch.yml but never readable, which is a
        // silent misconfiguration rather than an error.
        assertTrue(TxWatcherSettings.all().contains(TxWatcherSettings.MODE));
        assertTrue(TxWatcherSettings.all().contains(TxWatcherSettings.LOGGING_SINK));
        assertEquals(9, TxWatcherSettings.all().size());
    }
}
