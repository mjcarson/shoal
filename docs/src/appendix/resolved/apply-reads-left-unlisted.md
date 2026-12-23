# 504. A partition an apply read for a write that wrote nothing stayed off its shard's eviction list

## Symptom

Found building [O227](../optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call) (2026-12-23), by asking what lists a copy the loader decoded for
an apply once it lands. A cluster's apply that reads a partition no copy of which is resident leaves it resident and
off its shard's eviction list when the write then writes nothing: a refused insert-if-absent, a conditional write
whose condition fails, an update of a row that is not there. Since [item 453](key-named-for-every-table.md) every
insert reads its evicted partition first, so any refused insert does it. The partition stays resident, counted in
the shard's memory and in what the node's floor judges, until a later write to it is compacted and marked. Nothing
evicts it before, and a node past its budget evicts other partitions in its place.

## Cause

**An apply's read releases nothing where it lands, so nothing lists its partition again.**

- A read's landing (`load_partition`, sorted and unsorted alike) takes the partition off the eviction list "until any
  blocked queries have completed". A get's read is listed again by the `MarkEvictable` its landing sends after the
  queries parked on it replay (`PartitionLoad::Loaded`).
- An apply's read (`request_load`, from `ApplyStep::NeedsLoad`) parks nothing on the table: its batch waits in its
  group, which resumes it after the landing (`resume_parked`). The landing releases nothing (`PartitionLoad::Idle`)
  and sends no `MarkEvictable`.
- An apply that writes is listed later all the same: its intent is compacted, and the compactor's `MarkEvictable`
  names the partition. One that writes nothing logs no intent, so nothing names it.

O227 would have made it costlier for a sorted table. An apply's read is decoded since O227 and lands as a loaded copy,
larger than one held in place. A copy held in place, which a get's replay had listed, is decoded for an apply and
replaced off the list, where a refused write used to leave it listed.

## Evidence

**Reproduced on the engine before the fix** (`8afc7fd8`, with the two rows below): a cluster of one, its large
document merged into pieces and the node started again so nothing is resident, one other partition read to list
it, then an insert-if-absent of an archived row, refused `RowExists`. A second later the shard's eviction list
named the one partition read before and not the one the apply read:

```text
thread 'a_partition_an_apply_read_for_a_refused_write_stays_evictable' (1411671) panicked at shoal/tests/piece_merges.rs:714:5:
assertion `left == right` failed: the document the refused write read is evictable beside the 1 listed before
  left: 1
 right: 2
```

and the unsorted row the same (`row_bound.rs:672`, a note, `left: 1 right: 2`). With O227's change and before this
fix, the sorted row failed the same way. The records are in
`../shoal-benchmarks/shoal-spike-scan/results/o227/` (`i504-*.txt`).

## The fix

**A landing that releases no query lists its partition there, if nothing it holds is newer than its archive.**

- `list_if_evictable`, in both tables, puts a resident partition on the list at its size when it is evictable at
  the flushed generation (`MaybeLoaded::is_evictable`): a copy held in place always, and a loaded one at a
  generation already compacted, as a copy the loader decoded is, at generation zero.
- The sorted table calls it from `release_loaded`'s `Idle` arm, which every landing goes through; the unsorted
  table from its landing's.
- A resumed apply that writes takes the partition off again, as every write does before it changes a partition.
  Nothing evicts it between the landing and that write: the shard resumes the apply's batch in the same handler as
  the landing (`ServerMsg::Partition`, then `resume_parked`), and an eviction runs on the loop between messages.

Both rows pass after it.

## Alternatives rejected

- **The group lists what its resumed batch read.** It would have to carry which partitions it parked on and whether
  each was written. The landing already knows that nothing waits.
- **A landing leaves the partition listed.** A get's landing takes it off so the queries replaying on it, which are
  messages on the loop's queue behind others, are not left with nothing; an eviction can run between them.
- **An apply's read parks the batch on the table, as a get's does.** An apply is not a query, and replaying its batch
  through `Released` would change the order a group applies in.

## Invariants to uphold

- **A landing that releases no query lists its partition if it is evictable**; one that releases queries leaves the
  listing to the `MarkEvictable` after their replay.
- **Every write takes its partition off the eviction list before it changes it**, which is what makes a listing at
  the landing safe for an apply that then writes.
- **A landing and the resumption of the apply batch that asked for it run in one handler**, with no eviction between.

## Still open

- Nothing known. A read made stale by a snapshot install is asked again and releases nothing, and is listed when the
  read asked again lands.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `piece_merges::a_partition_an_apply_read_for_a_refused_write_stays_evictable` | the sorted document a refused insert-if-absent's apply read is not listed: one partition where two |
| `row_bound::an_unsorted_partition_an_apply_read_for_a_refused_write_stays_evictable` | the unsorted note the same |

## Related

- [O227](../optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call), whose change found it and fixes it.
- [Resolved #121](resident-copy-collision.md), which made a query park behind an apply's read (`loading`).
- [Resolved #338](resident-floor-reserve.md): a node's floor is judged by what eviction could free, which a partition
  off the list never is.
