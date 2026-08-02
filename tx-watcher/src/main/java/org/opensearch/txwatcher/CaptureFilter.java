/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher;

import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.regex.Regex;
import org.opensearch.txwatcher.TxWatcherSettings.Mode;

import java.util.List;

/**
 * Live view of the dynamic settings that decide what gets captured.
 *
 * <p>Exists so the hot paths read a volatile field instead of re-parsing settings per document.
 * Values are refreshed by cluster settings update consumers, so a change takes effect on the next
 * write without a restart.
 */
final class CaptureFilter {

    private volatile boolean enabled;
    private volatile Mode mode;
    private volatile boolean requireRequestId;
    private volatile String[] indexPatterns;
    private volatile boolean matchAllIndices;

    CaptureFilter(ClusterService clusterService) {
        var settings = clusterService.getSettings();
        setEnabled(TxWatcherSettings.ENABLED.get(settings));
        setMode(TxWatcherSettings.MODE.get(settings));
        setRequireRequestId(TxWatcherSettings.REQUIRE_REQUEST_ID.get(settings));
        setIndexPatterns(TxWatcherSettings.INDICES.get(settings));

        var clusterSettings = clusterService.getClusterSettings();
        clusterSettings.addSettingsUpdateConsumer(TxWatcherSettings.ENABLED, this::setEnabled);
        clusterSettings.addSettingsUpdateConsumer(TxWatcherSettings.MODE, this::setMode);
        clusterSettings.addSettingsUpdateConsumer(TxWatcherSettings.REQUIRE_REQUEST_ID, this::setRequireRequestId);
        clusterSettings.addSettingsUpdateConsumer(TxWatcherSettings.INDICES, this::setIndexPatterns);
    }

    private void setEnabled(boolean v) {
        this.enabled = v;
    }

    private void setMode(Mode v) {
        this.mode = v;
    }

    private void setRequireRequestId(boolean v) {
        this.requireRequestId = v;
    }

    private void setIndexPatterns(List<String> patterns) {
        this.matchAllIndices = patterns.size() == 1 && "*".equals(patterns.get(0));
        this.indexPatterns = patterns.toArray(new String[0]);
    }

    boolean enabled() {
        return enabled;
    }

    Mode mode() {
        return mode;
    }

    boolean requireRequestId() {
        return requireRequestId;
    }

    boolean capturesIndex(String index) {
        return matchAllIndices || Regex.simpleMatch(indexPatterns, index);
    }
}
