/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher.spi;

import org.opensearch.common.settings.Settings;

import java.nio.file.Path;
import java.util.Objects;

/**
 * What tx-watcher hands a {@link TxWatcherExtension} when it asks for sinks.
 *
 * <p>Deliberately thin. Extensions are full plugins in their own right, so anything richer than
 * this (a client, the cluster service, a thread pool) is something they should obtain through the
 * normal {@code Plugin#createComponents} path and stash on themselves before
 * {@link TxWatcherExtension#createSinks} is called.
 */
public final class SinkContext {

    private final Settings settings;
    private final Path configDir;
    private final String nodeName;

    public SinkContext(Settings settings, Path configDir, String nodeName) {
        this.settings = Objects.requireNonNull(settings, "settings");
        this.configDir = Objects.requireNonNull(configDir, "configDir");
        this.nodeName = nodeName;
    }

    /** Full node settings, including any settings the extending plugin registered. */
    public Settings settings() {
        return settings;
    }

    /** The node's config directory, for sinks that need to read credentials or keystores from disk. */
    public Path configDir() {
        return configDir;
    }

    public String nodeName() {
        return nodeName;
    }
}
