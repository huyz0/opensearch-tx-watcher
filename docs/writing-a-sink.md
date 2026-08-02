# Writing a sink

A sink is a normal OpenSearch plugin that contributes a `TxEventSink` to `tx-watcher` over SPI.
`tx-watcher-kafka` is a worked example.

## Gradle

```groovy
apply plugin: 'opensearch.opensearchplugin'

opensearchplugin {
  name = 'my-sink'
  classname = 'com.example.MySinkPlugin'
  extendedPlugins = ['tx-watcher']   // writes extended.plugins into the descriptor
}

dependencies {
  compileOnly project(':tx-watcher-spi')
}
```

`compileOnly`, never `api`. The SPI classes arrive at runtime from `tx-watcher`'s classloader, which
is your plugin's parent by virtue of `extendedPlugins`. Bundling a second copy gives the JVM two
definitions of every SPI type and the extension cast fails at startup.

## The extension

Implement `TxWatcherExtension`, list it in
`META-INF/services/org.opensearch.txwatcher.spi.TxWatcherExtension`, and give it exactly one public
constructor taking either nothing or your own plugin class. `PluginsService` enforces that shape and
fails node startup otherwise.

```java
public class MyExtension implements TxWatcherExtension {
    private final MySinkPlugin plugin;

    public MyExtension(MySinkPlugin plugin) {
        this.plugin = plugin;
    }

    @Override
    public List<TxEventSink> createSinks(SinkContext context) {
        return List.of(new MySink(context.settings()));
    }
}
```

Returning an empty list is the right response to being installed but disabled by settings. Throwing
fails node startup, so reserve it for misconfiguration an operator has to fix.

## The sink

`accept(List<TxEvent>)` is called from tx-watcher's dispatcher thread, never from an indexing or
transport thread, so blocking there does not stall writes. It does apply backpressure to the
internal queue, and once that fills, events are dropped and counted. Prefer failing fast over
blocking indefinitely.

Throwing marks the batch failed and increments the sink's error counter. tx-watcher does not retry,
because only the sink knows whether its transport is idempotent.

## The packaging trap

OpenSearch supports a `shared/` directory in a plugin zip, which `opensearch-plugin install` puts in
`plugins/lib/<name>/` and which then becomes the only surface extending plugins see. It looks like
the right home for an SPI jar. It is not.

`PluginsService.Bundle` adds the `lib/` jars to the plugin's own URL set *and* builds a separate
lib-only classloader from the same jars. Both define the SPI classes independently, so the extending
plugin implements one copy while the extensible plugin asks for the other, and
`PluginsService#createExtension` fails the cast.

Shipping the SPI jar in the plugin's own directory leaves `libUrls` empty, `PluginsService` falls
back to the full classloader, and every SPI class has one definition. Every in-tree extensible plugin
does it this way. The cost is that extending plugins can also see `tx-watcher`'s internals.
