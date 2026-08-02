/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.action.support.ActionFilter;
import org.opensearch.cluster.metadata.IndexNameExpressionResolver;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Setting;
import org.opensearch.core.common.io.stream.NamedWriteableRegistry;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.env.Environment;
import org.opensearch.env.NodeEnvironment;
import org.opensearch.index.IndexModule;
import org.opensearch.node.Node;
import org.opensearch.plugins.ActionPlugin;
import org.opensearch.plugins.ExtensiblePlugin;
import org.opensearch.plugins.Plugin;
import org.opensearch.repositories.RepositoriesService;
import org.opensearch.script.ScriptService;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.client.Client;
import org.opensearch.txwatcher.TxWatcherSettings.Mode;
import org.opensearch.txwatcher.spi.SinkContext;
import org.opensearch.txwatcher.spi.TxEventSink;
import org.opensearch.txwatcher.spi.TxWatcherExtension;
import org.opensearch.watcher.ResourceWatcherService;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.Supplier;

/**
 * Reports every document write that landed, tied to the {@code X-Request-Id} of the HTTP request
 * that caused it, and hands those events to sinks contributed by other plugins.
 *
 * <p>The request id needs no plumbing of our own. OpenSearch already registers {@code X-Request-Id}
 * as a copied REST header in {@code ActionModule}, validates it against
 * {@code http.request_id.max_length}, copies it into the {@code ThreadContext}, propagates it over
 * transport to data nodes, and stamps it onto every {@code Task}. We only have to read it.
 *
 * <p>Where the event is captured depends on {@code tx_watcher.mode}; see
 * {@link TxWatcherSettings.Mode}.
 */
public class TxWatcherPlugin extends Plugin implements ActionPlugin, ExtensiblePlugin {

    private static final Logger logger = LogManager.getLogger(TxWatcherPlugin.class);

    /** Must match {@code opensearchplugin.name}, and what extending plugins put in {@code extended.plugins}. */
    public static final String PLUGIN_NAME = "tx-watcher";

    private final List<TxWatcherExtension> extensions = new ArrayList<>();

    private volatile ClusterService clusterService;
    private volatile CaptureFilter captureFilter;
    private volatile TxEventDispatcher dispatcher;
    private volatile SearchableTracker searchableTracker;

    @Override
    public List<Setting<?>> getSettings() {
        return TxWatcherSettings.all();
    }

    @Override
    public void loadExtensions(ExtensionLoader loader) {
        // Called once, after every extending plugin has been constructed and before any other
        // method on this plugin. Sinks cannot be built yet because we have no Settings here, so we
        // only collect the extensions and instantiate their sinks in createComponents.
        extensions.addAll(loader.loadExtensions(TxWatcherExtension.class));
        logger.info("tx-watcher loaded {} extension(s)", extensions.size());
    }

    @Override
    public Collection<Object> createComponents(
        Client client,
        ClusterService clusterService,
        ThreadPool threadPool,
        ResourceWatcherService resourceWatcherService,
        ScriptService scriptService,
        NamedXContentRegistry xContentRegistry,
        Environment environment,
        NodeEnvironment nodeEnvironment,
        NamedWriteableRegistry namedWriteableRegistry,
        IndexNameExpressionResolver indexNameExpressionResolver,
        Supplier<RepositoriesService> repositoriesServiceSupplier
    ) {
        this.clusterService = clusterService;
        this.captureFilter = new CaptureFilter(clusterService);

        SinkContext context = new SinkContext(
            environment.settings(),
            environment.configDir(),
            Node.NODE_NAME_SETTING.get(environment.settings())
        );

        List<TxEventSink> sinks = new ArrayList<>(builtInSinks(environment.settings()));
        for (TxWatcherExtension extension : extensions) {
            List<TxEventSink> created = extension.createSinks(context);
            if (created != null) {
                sinks.addAll(created);
            }
        }

        if (sinks.isEmpty()) {
            // Not an error. tx-watcher on its own is a capture engine with nowhere to send, which
            // is the normal state when no sink plugin is installed or all sinks are disabled.
            logger.info("tx-watcher started with no sinks; events will be captured and discarded");
        } else {
            logger.info("tx-watcher started with sinks: {}", sinks.stream().map(TxEventSink::name).toList());
        }

        this.dispatcher = new TxEventDispatcher(environment.settings(), threadPool, clusterService, sinks);
        this.dispatcher.start();

        this.searchableTracker = new SearchableTracker(clusterService, threadPool, dispatcher, captureFilter);
        this.searchableTracker.start();

        return List.of(dispatcher, searchableTracker);
    }

    @Override
    public List<ActionFilter> getActionFilters() {
        // Node builds the ActionModule after running createComponents, so the dispatcher is already
        // wired by the time this is called. The null guard covers unit tests that construct the
        // plugin directly.
        if (dispatcher == null || captureFilter == null || clusterService == null) {
            return List.of();
        }
        return List.of(new AckedWriteFilter(clusterService, dispatcher, captureFilter));
    }

    @Override
    public void onIndexModule(IndexModule indexModule) {
        if (searchableTracker == null) {
            return;
        }
        // Registered unconditionally rather than only for Mode.SEARCHABLE. Index modules are built
        // when indices are created, long before an operator might flip the mode at runtime, and the
        // listeners short-circuit cheaply when the mode is something else.
        indexModule.addIndexEventListener(searchableTracker);
        indexModule.addIndexOperationListener(searchableTracker);
    }

    /**
     * Sinks this plugin provides itself, before any contributed through the SPI.
     *
     * <p>Overridable because integration tests run nodes in-process and never go through
     * {@code PluginsService}'s SPI discovery, so a test has no other way to observe events. A
     * subclass can add a collecting sink here.
     */
    protected List<TxEventSink> builtInSinks(org.opensearch.common.settings.Settings settings) {
        return TxWatcherSettings.LOGGING_SINK.get(settings) ? List.of(new LoggingSink()) : List.of();
    }

    /** Package-private seam for tests. */
    Mode currentMode() {
        return captureFilter == null ? null : captureFilter.mode();
    }

    @Override
    public void close() throws IOException {
        if (searchableTracker != null) {
            searchableTracker.close();
        }
        if (dispatcher != null) {
            dispatcher.close();
        }
    }
}
