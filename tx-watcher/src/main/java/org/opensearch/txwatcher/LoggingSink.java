/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.txwatcher.spi.TxEvent;
import org.opensearch.txwatcher.spi.TxEventSink;

import java.util.List;

/**
 * Built-in sink that writes every event to the log.
 *
 * <p>For proving out a deployment and for debugging correlation problems: it is the quickest way to
 * confirm that the request id you are sending actually reaches the event, without standing up a
 * broker. Off by default, and not something to leave on in production, where it will happily write
 * one log line per document written.
 */
final class LoggingSink implements TxEventSink {

    private static final Logger logger = LogManager.getLogger(LoggingSink.class);

    @Override
    public String name() {
        return "logging";
    }

    @Override
    public void accept(List<TxEvent> batch) {
        logger.info("tx-watcher batch of {}", batch.size());
        for (TxEvent event : batch) {
            logger.info("tx-watcher event {}", event);
        }
    }
}
