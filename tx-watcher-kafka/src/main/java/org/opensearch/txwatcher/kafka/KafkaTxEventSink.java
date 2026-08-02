/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.SpecialPermission;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.xcontent.XContentFactory;
import org.opensearch.core.xcontent.XContentBuilder;
import org.opensearch.txwatcher.spi.TxEvent;
import org.opensearch.txwatcher.spi.TxEventSink;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.AccessController;
import java.security.PrivilegedAction;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Publishes landed-write events to Kafka as one JSON record per event.
 *
 * <p>Batching happens twice on purpose. tx-watcher batches events into the {@code accept} call, and
 * the Kafka producer batches records onto the wire via {@code linger.ms} and {@code batch.size}.
 * The second layer is what actually saves broker cost, because it is what controls request count
 * and compression ratio, so leaving {@code tx_watcher.kafka.linger} at zero defeats most of the
 * point of this plugin.
 *
 * <p>Records are keyed by {@code index/docId}. That puts every event for a given document in the
 * same partition, so a consumer sees that document's CREATED, UPDATED and DELETED events in the
 * order they happened. Keying by request id instead would group a bulk request together but lose
 * per-document ordering across requests, which is the more useful guarantee here.
 *
 * <h2>Delivery</h2>
 *
 * {@code send} is asynchronous and failures surface in the callback, so a batch can be reported
 * accepted and still fail to reach the broker. This sink is at-most-once with respect to node
 * crashes: nothing is spooled to disk. Consumers that need to detect loss should watch for holes
 * in {@code seqNo} per {@code (index, shardId)}, which are contiguous in a shard's history.
 */
final class KafkaTxEventSink implements TxEventSink {

    private static final Logger logger = LogManager.getLogger(KafkaTxEventSink.class);

    private final Producer<String, byte[]> producer;
    private final String topic;

    private final AtomicLong sent = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();

    KafkaTxEventSink(Settings settings) {
        this.topic = KafkaSinkSettings.TOPIC.get(settings);
        this.producer = createProducer(buildProducerConfig(settings));
    }

    private static Properties buildProducerConfig(Settings settings) {
        Properties props = new Properties();

        // Passthrough first so the modelled settings below always take precedence.
        Settings passthrough = KafkaSinkSettings.PASSTHROUGH.get(settings);
        for (String key : passthrough.keySet()) {
            props.put(key, passthrough.get(key));
        }

        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, String.join(",", KafkaSinkSettings.BOOTSTRAP_SERVERS.get(settings)));
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, KafkaSinkSettings.ACKS.get(settings));
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, KafkaSinkSettings.COMPRESSION_TYPE.get(settings));
        props.put(ProducerConfig.LINGER_MS_CONFIG, KafkaSinkSettings.LINGER.get(settings).millis());
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, (int) KafkaSinkSettings.BATCH_SIZE.get(settings).getBytes());
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, KafkaSinkSettings.BUFFER_MEMORY.get(settings).getBytes());
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, KafkaSinkSettings.MAX_BLOCK.get(settings).millis());
        props.put(ProducerConfig.CLIENT_ID_CONFIG, "opensearch-tx-watcher");
        return props;
    }

    /**
     * Kafka's client opens sockets, registers MBeans and resolves config classes reflectively, none
     * of which a plugin may do on the caller's stack. The context classloader swap is required
     * because {@code KafkaProducer} resolves serializer classes through it, and the calling thread
     * belongs to OpenSearch, not to this plugin.
     */
    @SuppressWarnings("removal")
    private static Producer<String, byte[]> createProducer(Properties props) {
        SecurityManager sm = System.getSecurityManager();
        if (sm != null) {
            sm.checkPermission(new SpecialPermission());
        }
        ClassLoader restore = Thread.currentThread().getContextClassLoader();
        try {
            Thread.currentThread().setContextClassLoader(KafkaTxEventSink.class.getClassLoader());
            return AccessController.doPrivileged((PrivilegedAction<Producer<String, byte[]>>) () -> new KafkaProducer<>(props));
        } finally {
            Thread.currentThread().setContextClassLoader(restore);
        }
    }

    @Override
    public String name() {
        return "kafka";
    }

    @Override
    @SuppressWarnings("removal")
    public void accept(List<TxEvent> batch) throws Exception {
        SecurityManager sm = System.getSecurityManager();
        if (sm != null) {
            sm.checkPermission(new SpecialPermission());
        }
        // One doPrivileged around the whole batch rather than per record: the privileged block is
        // not free, and every send in the batch needs the same permissions.
        AccessController.doPrivileged((PrivilegedAction<Void>) () -> {
            for (TxEvent event : batch) {
                final byte[] value;
                try {
                    value = serialize(event);
                } catch (IOException e) {
                    failed.incrementAndGet();
                    logger.warn(() -> "tx-watcher could not serialize " + event, e);
                    continue;
                }
                producer.send(new ProducerRecord<>(topic, key(event), value), (metadata, exception) -> {
                    if (exception == null) {
                        sent.incrementAndGet();
                    } else {
                        long n = failed.incrementAndGet();
                        if (Long.bitCount(n) == 1) {
                            logger.warn("tx-watcher kafka send failed, " + n + " failures so far", exception);
                        }
                    }
                });
            }
            return null;
        });
    }

    // package-private so tests can pin the wire contract: the key decides partitioning, and the
    // JSON is what every downstream consumer parses.
    static String key(TxEvent event) {
        return event.index() + "/" + event.docId();
    }

    static byte[] serialize(TxEvent event) throws IOException {
        try (XContentBuilder builder = XContentFactory.jsonBuilder()) {
            builder.startObject();
            builder.field("request_id", event.requestId());
            builder.field("index", event.index());
            builder.field("index_uuid", event.indexUuid());
            builder.field("shard", event.shardId());
            builder.field("doc_id", event.docId());
            builder.field("op", event.op().name().toLowerCase(java.util.Locale.ROOT));
            builder.field("visibility", event.visibility().name().toLowerCase(java.util.Locale.ROOT));
            builder.field("seq_no", event.seqNo());
            builder.field("primary_term", event.primaryTerm());
            builder.field("version", event.version());
            builder.field("timestamp", event.timestampMillis());
            builder.field("node_id", event.nodeId());
            if (event.failureMessage() != null) {
                builder.field("failure", event.failureMessage());
            }
            builder.endObject();
            return builder.toString().getBytes(StandardCharsets.UTF_8);
        }
    }

    @Override
    @SuppressWarnings("removal")
    public void flush() {
        AccessController.doPrivileged((PrivilegedAction<Void>) () -> {
            producer.flush();
            return null;
        });
    }

    @Override
    @SuppressWarnings("removal")
    public void close() {
        AccessController.doPrivileged((PrivilegedAction<Void>) () -> {
            producer.close();
            return null;
        });
        logger.info("tx-watcher kafka sink closed after {} sent, {} failed", sent.get(), failed.get());
    }
}
