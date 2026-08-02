/*
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.txwatcher.spi;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

/**
 * Detects events that never arrived, by looking for holes in each shard's sequence numbers.
 *
 * <p>tx-watcher is at-most-once: a node dying between the ack and the sink flush loses whatever was
 * in flight, and nothing is spooled to disk. Sequence numbers are assigned contiguously within a
 * shard, so a consumer that has seen seq_no 5 and 7 on the same shard knows 6 existed and did not
 * reach it. This is the intended way to notice that.
 *
 * <h2>What this cannot see</h2>
 *
 * <p>Hole detection only finds losses that are <em>bracketed</em> by events that did arrive. If the
 * last few events for a shard are lost, the sequence simply stops early and there is no hole to
 * find. That is exactly the shape a crash produces, because the events still in flight are the most
 * recent ones.
 *
 * <p>So a clean result here means "no gap between what I received", not "I received everything".
 * To close that off, compare {@link #highestSeqNo} against the shard's real
 * {@code max_seq_no} from the index stats API. Anything below it is tail loss.
 */
public final class TxEventGaps {

    private TxEventGaps() {}

    /** Identifies one shard of one index. */
    public record ShardRef(String index, int shard) {}

    /**
     * Sequence numbers that must have existed but were never seen, per shard.
     *
     * <p>Shards with nothing missing are left out, so an empty map means no interior gaps. Events
     * with an unassigned sequence number, which is what NOOPs and failures carry, are ignored:
     * they never occupied a slot in the shard's history.
     */
    public static Map<ShardRef, List<Long>> findMissing(Collection<TxEvent> events) {
        Map<ShardRef, TreeSet<Long>> seen = groupSeqNos(events);
        Map<ShardRef, List<Long>> missing = new HashMap<>();

        for (Map.Entry<ShardRef, TreeSet<Long>> entry : seen.entrySet()) {
            List<Long> holes = new ArrayList<>();
            Long previous = null;
            for (Long seqNo : entry.getValue()) {
                if (previous != null) {
                    for (long candidate = previous + 1; candidate < seqNo; candidate++) {
                        holes.add(candidate);
                    }
                }
                previous = seqNo;
            }
            if (holes.isEmpty() == false) {
                missing.put(entry.getKey(), holes);
            }
        }
        return missing;
    }

    /**
     * Highest sequence number seen per shard. Compare against the shard's {@code max_seq_no} to
     * detect the tail loss that {@link #findMissing} is blind to.
     */
    public static Map<ShardRef, Long> highestSeqNo(Collection<TxEvent> events) {
        Map<ShardRef, Long> highest = new HashMap<>();
        groupSeqNos(events).forEach((shard, seqNos) -> highest.put(shard, seqNos.last()));
        return highest;
    }

    /**
     * True if any event was reported twice for the same shard and sequence number. A duplicate is a
     * different failure from a gap: it means a shard copy emitted when it should not have, and
     * downstream it looks like a write that happened twice.
     */
    public static boolean hasDuplicates(Collection<TxEvent> events) {
        long assigned = events.stream().filter(e -> e.seqNo() >= 0).count();
        long distinct = events.stream()
            .filter(e -> e.seqNo() >= 0)
            .map(e -> new ShardRef(e.index(), e.shardId()) + ":" + e.seqNo())
            .distinct()
            .count();
        return assigned != distinct;
    }

    private static Map<ShardRef, TreeSet<Long>> groupSeqNos(Collection<TxEvent> events) {
        Map<ShardRef, TreeSet<Long>> seen = new HashMap<>();
        for (TxEvent event : events) {
            // Negative means UNASSIGNED_SEQ_NO: nothing was written, so there is no slot to miss.
            if (event.seqNo() < 0) {
                continue;
            }
            seen.computeIfAbsent(new ShardRef(event.index(), event.shardId()), k -> new TreeSet<>()).add(event.seqNo());
        }
        return seen;
    }
}
