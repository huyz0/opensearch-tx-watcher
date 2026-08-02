# Delivery guarantees

The pipeline is at-most-once with respect to node crashes. Nothing is spooled to disk, and nothing
makes the Kafka publish atomic with the OpenSearch write.

What holds: an event is never duplicated and never invented. Anything you receive corresponds to a
write the client was told had succeeded. What does not hold: you may not receive all of them.

Events can be lost in three places.

1. The node dies between the ack and the dispatcher flush.
2. The internal queue fills because a sink is too slow, and events are dropped. This is deliberate.
   An export pipeline must never be able to stall indexing. Dropped events are counted and logged.
3. A Kafka `send` fails asynchronously after the batch was reported accepted.

Batching to save cost widens window 1 in proportion to the linger.

## Finding what was lost

`TxEventGaps` in the SPI does this. Sequence numbers are contiguous within a shard's history, so
`findMissing` returning `{orders[1]: [4093]}` is unambiguous evidence that one event did not arrive.

**Do not rely on `findMissing` alone. Against a real crash it detects nothing.** Hole detection only
finds losses bracketed by events that did arrive. If the last events for a shard are lost, the
sequence stops early and there is no hole to find, which is exactly the shape a crash produces
because the events still in flight are the newest ones.

Measured by `tools/unclean-stop-test.sh`, which SIGKILLs a node mid-write:

```
client-confirmed writes : 5300
events received         : 4575
lost events             : 725
  interior (gap-visible): 0
  tail (gap-invisible)  : 725
```

Every lost event was tail loss. `findMissing` returns clean while 14% of the stream is missing.

The shape flips when the cluster survives. `tools/failover-crash-test.sh` kills the primary's node
on a three-node cluster, a replica is promoted, and writing continues:

```
client-confirmed writes : 51550
events received         : 49775
lost events             : 1775
  interior (gap-visible): 1775
  tail (gap-invisible)  : 0
```

Writes resumed on the new primary, so the lost window ends up bracketed by later events and becomes
interior holes. Here `highestSeqNo` reaches 51549, exactly the index's `max_seq_no`, so the tail
check reports nothing wrong while `findMissing` catches all 1775.

Neither check is a fallback for the other. Each one is blind to what the other catches, and which
one fires depends on a failure mode you do not get to choose:

| | `findMissing` | `highestSeqNo` vs `max_seq_no` |
| --- | --- | --- |
| crash, writes stop | sees nothing | catches all 725 |
| crash with failover | catches all 1775 | sees nothing |

Run both. `TxEventGaps.hasDuplicates` covers the opposite failure, a shard copy emitting when it
should not have, which downstream looks like a write that happened twice rather than one that went
missing.

## If you need to prevent loss rather than detect it

That requires a disk-backed spool, which is not implemented here.
