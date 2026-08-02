/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher;

import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.txwatcher.spi.TxEvent;
import org.opensearch.txwatcher.spi.TxEventGaps;
import org.opensearch.txwatcher.spi.TxOp;
import org.opensearch.txwatcher.spi.TxVisibility;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The loss-detection contract consumers are told to rely on, including the part where it does not
 * work.
 */
public class TxEventGapsTests extends OpenSearchTestCase {

    private static TxEvent event(String index, int shard, long seqNo) {
        return TxEvent.builder()
            .index(index)
            .shardId(shard)
            .docId("d" + seqNo)
            .op(TxOp.CREATED)
            .visibility(TxVisibility.ACKED)
            .seqNo(seqNo)
            .build();
    }

    private static List<TxEvent> contiguous(String index, int shard, long from, long toInclusive) {
        List<TxEvent> events = new ArrayList<>();
        for (long i = from; i <= toInclusive; i++) {
            events.add(event(index, shard, i));
        }
        return events;
    }

    public void testCompleteStreamHasNoGaps() {
        assertTrue(TxEventGaps.findMissing(contiguous("orders", 0, 0, 99)).isEmpty());
    }

    public void testSingleMissingSequenceNumberIsFound() {
        List<TxEvent> events = new ArrayList<>(contiguous("orders", 0, 0, 10));
        events.removeIf(e -> e.seqNo() == 4);

        Map<TxEventGaps.ShardRef, List<Long>> missing = TxEventGaps.findMissing(events);
        assertEquals(1, missing.size());
        assertEquals(List.of(4L), missing.get(new TxEventGaps.ShardRef("orders", 0)));
    }

    public void testGapsAreTrackedPerShardNotGlobally() {
        List<TxEvent> events = new ArrayList<>();
        events.addAll(contiguous("orders", 0, 0, 5));
        events.addAll(contiguous("orders", 1, 0, 5));
        // Shard 1 loses two in the middle; shard 0 is intact. Sequence numbers restart per shard,
        // so treating them as one stream would report nonsense.
        events.removeIf(e -> e.shardId() == 1 && (e.seqNo() == 2 || e.seqNo() == 3));

        Map<TxEventGaps.ShardRef, List<Long>> missing = TxEventGaps.findMissing(events);
        assertEquals(1, missing.size());
        assertEquals(List.of(2L, 3L), missing.get(new TxEventGaps.ShardRef("orders", 1)));
    }

    public void testSameShardNumberInDifferentIndicesDoesNotCollide() {
        List<TxEvent> events = new ArrayList<>();
        events.addAll(contiguous("orders", 0, 0, 3));
        events.addAll(contiguous("customers", 0, 7, 9));
        assertTrue("two indices' shard 0 must not be merged into one sequence", TxEventGaps.findMissing(events).isEmpty());
    }

    public void testUnassignedSequenceNumbersAreIgnored() {
        List<TxEvent> events = new ArrayList<>(contiguous("orders", 0, 0, 3));
        // NOOPs and failures carry UNASSIGNED_SEQ_NO. They never occupied a slot, so counting them
        // would invent a gap at the bottom of every shard.
        events.add(
            TxEvent.builder().index("orders").shardId(0).docId("noop").op(TxOp.NOOP).visibility(TxVisibility.ACKED).seqNo(-2).build()
        );
        assertTrue(TxEventGaps.findMissing(events).isEmpty());
        assertFalse(TxEventGaps.hasDuplicates(events));
    }

    /**
     * The blind spot, asserted rather than left as a footnote. A crash loses the events still in
     * flight, which are the newest ones, so the loss lands exactly where hole detection cannot see
     * it. Anyone relying on {@code findMissing} alone will conclude a truncated stream is complete.
     */
    public void testTailLossIsInvisibleToGapDetection() {
        List<TxEvent> full = contiguous("orders", 0, 0, 99);
        List<TxEvent> truncated = new ArrayList<>(full.subList(0, 90));

        assertTrue("hole detection cannot see a stream that simply stops early", TxEventGaps.findMissing(truncated).isEmpty());

        // Which is why highestSeqNo exists: compared against the shard's real max_seq_no of 99,
        // a highest of 89 exposes the ten that never arrived.
        assertEquals(Long.valueOf(89L), TxEventGaps.highestSeqNo(truncated).get(new TxEventGaps.ShardRef("orders", 0)));
    }

    public void testDuplicateDetectionIsSeparateFromGapDetection() {
        List<TxEvent> events = new ArrayList<>(contiguous("orders", 0, 0, 5));
        assertFalse(TxEventGaps.hasDuplicates(events));

        events.add(event("orders", 0, 3));
        assertTrue("a repeated (shard, seq_no) is a duplicate, not a gap", TxEventGaps.hasDuplicates(events));
        assertTrue(TxEventGaps.findMissing(events).isEmpty());
    }
}
