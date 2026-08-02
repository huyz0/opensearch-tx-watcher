/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher.kafka;

import org.opensearch.common.xcontent.json.JsonXContent;
import org.opensearch.core.xcontent.NamedXContentRegistry;
import org.opensearch.core.xcontent.DeprecationHandler;
import org.opensearch.core.xcontent.XContentParser;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.txwatcher.spi.TxEvent;
import org.opensearch.txwatcher.spi.TxOp;
import org.opensearch.txwatcher.spi.TxVisibility;

import java.nio.charset.StandardCharsets;
import java.util.Map;

/**
 * Pins the wire format.
 *
 * <p>The JSON and the record key are the contract with every downstream consumer, and neither is
 * covered by a compiler check. Renaming a field or changing the key is a breaking change that would
 * otherwise ship silently and only surface as a consumer quietly dropping records.
 */
public class KafkaTxEventSinkTests extends OpenSearchTestCase {

    private static TxEvent sampleEvent() {
        return TxEvent.builder()
            .requestId("11111111-2222-4333-8444-555555555555")
            .index("orders")
            .indexUuid("2EXdd1FOTDSeryLsWXRBxg")
            .shardId(3)
            .docId("order-99213")
            .op(TxOp.CREATED)
            .visibility(TxVisibility.ACKED)
            .seqNo(41822)
            .primaryTerm(2)
            .version(1)
            .timestampMillis(1754063400123L)
            .nodeId("kR8abc")
            .build();
    }

    private static Map<String, Object> parse(byte[] json) throws Exception {
        try (
            XContentParser parser = JsonXContent.jsonXContent.createParser(
                NamedXContentRegistry.EMPTY,
                DeprecationHandler.THROW_UNSUPPORTED_OPERATION,
                new String(json, StandardCharsets.UTF_8)
            )
        ) {
            return parser.map();
        }
    }

    public void testSerializedFieldNamesAndValues() throws Exception {
        Map<String, Object> doc = parse(KafkaTxEventSink.serialize(sampleEvent()));

        assertEquals("11111111-2222-4333-8444-555555555555", doc.get("request_id"));
        assertEquals("orders", doc.get("index"));
        assertEquals("2EXdd1FOTDSeryLsWXRBxg", doc.get("index_uuid"));
        assertEquals(3, doc.get("shard"));
        assertEquals("order-99213", doc.get("doc_id"));
        assertEquals("created", doc.get("op"));
        assertEquals("acked", doc.get("visibility"));
        assertEquals(41822, doc.get("seq_no"));
        assertEquals(2, doc.get("primary_term"));
        assertEquals(1, doc.get("version"));
        assertEquals(1754063400123L, doc.get("timestamp"));
        assertEquals("kR8abc", doc.get("node_id"));

        // A clean event must not carry a failure key at all, so consumers can treat its presence
        // as the failure signal rather than having to check for null.
        assertFalse(doc.containsKey("failure"));
    }

    public void testOpAndVisibilityAreLowercasedForEveryValue() throws Exception {
        for (TxOp op : TxOp.values()) {
            Map<String, Object> doc = parse(
                KafkaTxEventSink.serialize(
                    TxEvent.builder().index("i").docId("d").op(op).visibility(TxVisibility.ACKED).build()
                )
            );
            assertEquals(op.name().toLowerCase(java.util.Locale.ROOT), doc.get("op"));
        }
        for (TxVisibility visibility : TxVisibility.values()) {
            Map<String, Object> doc = parse(
                KafkaTxEventSink.serialize(
                    TxEvent.builder().index("i").docId("d").op(TxOp.CREATED).visibility(visibility).build()
                )
            );
            assertEquals(visibility.name().toLowerCase(java.util.Locale.ROOT), doc.get("visibility"));
        }
    }

    public void testFailureIsIncludedOnlyWhenPresent() throws Exception {
        TxEvent failed = TxEvent.builder()
            .index("orders")
            .docId("d")
            .op(TxOp.FAILED)
            .visibility(TxVisibility.ACKED)
            .failureMessage("version conflict")
            .build();
        assertEquals("version conflict", parse(KafkaTxEventSink.serialize(failed)).get("failure"));
    }

    public void testMissingRequestIdSerializesAsNullRatherThanBeingOmitted() throws Exception {
        TxEvent event = TxEvent.builder().index("orders").docId("d").op(TxOp.CREATED).visibility(TxVisibility.ACKED).build();
        Map<String, Object> doc = parse(KafkaTxEventSink.serialize(event));
        // Present-but-null, so a consumer can distinguish "no header sent" from a truncated record.
        assertTrue(doc.containsKey("request_id"));
        assertNull(doc.get("request_id"));
    }

    /**
     * The key decides partitioning, and partitioning is what gives per-document ordering. Keying by
     * request id instead would group a bulk together but scatter a document's own history.
     */
    public void testRecordKeyIsIndexAndDocIdSoOneDocumentStaysInOnePartition() {
        assertEquals("orders/order-99213", KafkaTxEventSink.key(sampleEvent()));

        TxEvent created = TxEvent.builder().index("orders").docId("x").op(TxOp.CREATED).visibility(TxVisibility.ACKED).build();
        TxEvent deleted = TxEvent.builder().index("orders").docId("x").op(TxOp.DELETED).visibility(TxVisibility.ACKED).build();
        assertEquals(
            "a document's create and delete must share a key or their order is not guaranteed",
            KafkaTxEventSink.key(created),
            KafkaTxEventSink.key(deleted)
        );

        TxEvent otherIndex = TxEvent.builder().index("customers").docId("x").op(TxOp.CREATED).visibility(TxVisibility.ACKED).build();
        assertNotEquals("same doc id in different indices must not collide", KafkaTxEventSink.key(created), KafkaTxEventSink.key(otherIndex));
    }
}
