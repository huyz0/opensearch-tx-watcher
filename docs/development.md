# Development

## Prerequisites

JDK 21. OpenSearch 3.x refuses to compile on anything older, and the Gradle build checks. Gradle
comes from the wrapper, so `./gradlew` is the only entry point you need.

```bash
java -version   # must report 21
./gradlew --version
```

Docker is only needed for the crash harnesses under `tools/`, not for the build or tests.

## Build and test

```bash
./gradlew build                 # compile, unit tests, jar hell, plugin zips
./gradlew internalClusterTest   # two-node in-process cluster tests
./gradlew assemble              # zips only, no tests
```

`build` does not run the cluster tests. They live in their own source set and take about a minute,
so they are a separate task, and CI runs both.

Zips land in `tx-watcher/build/distributions/` and `tx-watcher-kafka/build/distributions/`.

## Which OpenSearch version you build against

The build targets the latest published release, set by `opensearch_version` in
`gradle.properties`. That is deliberate: `build-tools` and the server jar are only published for
releases, never for `main`, so a snapshot build fails to resolve.

To build against `main`, publish it locally first:

```bash
cd /path/to/OpenSearch && ./gradlew publishToMavenLocal
```

```bash
./gradlew build -Popensearch_version=3.8.0-SNAPSHOT
```

Every OpenSearch API this project uses exists in both, so the released version is a faithful check.

## Running a node with the plugin

```bash
./gradlew assemble
tar xzf opensearch-min-3.7.0-linux-x64.tar.gz -C /tmp/os --strip-components=1
cd /tmp/os
bin/opensearch-plugin install file:///path/to/tx-watcher/build/distributions/tx-watcher-0.1.0.0-SNAPSHOT.zip
```

Add to `config/opensearch.yml`:

```yaml
discovery.type: single-node
tx_watcher.logging_sink.enabled: true
tx_watcher.batch.linger: 200ms
```

The logging sink writes one line per event to the node log, which is the quickest way to see what
the plugin is doing without a broker. Then:

```bash
curl -XPUT localhost:9200/orders/_doc/1 -H 'Content-Type: application/json' \
  -H 'x-request-id: dev-1' -d '{"n":1}'
```

## Test layout

| Where | What | Runs in CI |
| --- | --- | --- |
| `src/test` | Unit tests, no cluster | yes, via `build` |
| `src/internalClusterTest` | Real two-node clusters, in-process | yes, via `internalClusterTest` |
| `tools/*.sh` | Crash, failover and replication harnesses | no, shellcheck only |

Cluster tests must be named `*IT` and live in `src/internalClusterTest`. The `test` task only
collects `*Tests` classes, so an `*IT` under `src/test` is silently skipped and the build still
reports success. That failure mode is quiet enough to waste an afternoon.

The harnesses need Docker, a real OpenSearch tarball and several minutes each, so CI lints them
rather than running them. Run them by hand when touching the capture path. See
[testing.md](testing.md).

## Gotchas worth knowing before you change things

**The test JVM needs the OpenSearch java agent.** `test:framework` depends on the 3.x agent's
bootstrap classes as `compileOnly`, so an out-of-tree project has to supply them itself or every
test dies in a static initialiser with a `NoClassDefFoundError` that says nothing useful. The agent
jar also declares `Boot-Class-Path` entries resolved relative to its own directory, so it has to be
staged next to them rather than referenced in the Gradle cache. All of that is
`gradle/opensearch-test-agent.gradle`; do not inline it back into the module builds.

**Settings marked `Dynamic` must be registered, not read on demand.**
`ClusterService#getSettings()` returns the node's settings, not live cluster settings, so reading a
setting through it ignores every `_cluster/settings` update while still looking correct. Use
`clusterService.getClusterSettings().addSettingsUpdateConsumer(...)` and hold the value in a
`volatile` field. `CaptureFilter`, `TxEventDispatcher` and `SearchableTracker` all do this, and
`TxEventDispatcherTests` has regression tests for the two that were previously wrong.

**Never bundle the SPI jar into a sink plugin.** Depend on it `compileOnly`. Two copies on two
classloaders means the extension cast fails at node startup. See
[writing-a-sink.md](writing-a-sink.md).

**The plugin must not slow down or alter a write.** No mode modifies the request, `offer()` never
blocks, and sink work happens on the dispatcher thread. If a change would put work on an indexing
or transport thread, it needs a much better reason than convenience.

## Code style

The build applies OpenSearch's own spotless configuration through `opensearch.opensearchplugin`.
Formatting failures are build failures.

```bash
./gradlew spotlessApply
```

Several checks that make sense in-tree are disabled for an out-of-tree project:
`dependencyLicenses`, `thirdPartyAudit`, `loggerUsageCheck`, `validateNebulaPom` and
`forbiddenApis`. They expect license metadata and dependency manifests this repo does not carry.

## Releasing

Version comes from `tx_watcher_version` in `gradle.properties` and always has the OpenSearch
version appended, because OpenSearch refuses to load a plugin whose descriptor version does not
match the node. Bump `tx_watcher_version`, rebuild, and the zips are named accordingly.
