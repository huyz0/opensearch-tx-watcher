/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher.spi;

import java.util.List;

/**
 * The plugin point tx-watcher exposes to other plugins.
 *
 * <p>To extend tx-watcher, a plugin must do three things:
 *
 * <ol>
 *   <li>declare {@code extended.plugins=tx-watcher} in its {@code plugin-descriptor.properties},
 *       which the {@code opensearchplugin { extendedPlugins = ['tx-watcher'] }} Gradle block
 *       generates;
 *   <li>ship a {@code META-INF/services/org.opensearch.txwatcher.spi.TxWatcherExtension} file
 *       naming its implementation;
 *   <li>give that implementation exactly one public constructor, taking either no arguments or a
 *       single argument of the extending plugin's own class. OpenSearch's {@code PluginsService}
 *       enforces this and will fail node startup otherwise.
 * </ol>
 *
 * <p>The single-argument form is usually what you want: it lets the extension reach back into its
 * own plugin for anything wired up during {@code createComponents}.
 */
public interface TxWatcherExtension {

    /**
     * Build this extension's sinks. Called once per node, during tx-watcher's own component
     * creation, before any events flow.
     *
     * <p>Return an empty list to stay loaded but inactive, which is the right response to being
     * installed but disabled by settings. Throwing here fails node startup, so only do that for
     * genuine misconfiguration the operator must fix.
     */
    List<TxEventSink> createSinks(SinkContext context);
}
