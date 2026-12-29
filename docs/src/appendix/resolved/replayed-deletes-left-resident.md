# 492. A sorted partition whose deletes a start replayed stayed resident past it

## Symptom

Found by [O203](../optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)'s
`a_count_of_archived_sorted_rows_reads_no_record` (2026-12-13), and filed then as a possible defect, since it is about
what a node holds. A standalone node at `resources.memory = 1` was given readings deleted from two archived sensors,
one of a record and one in pieces, then stopped and started. After that start's merge, a scan of every reading read
those two sensors from memory and the other 42 from their archives, every 100 ms for 30 s: they never left memory.
With new readings and no deletes, none stayed resident. A third start, whose log held nothing of them, read every
sensor from its archives, and O203's row restarted a third time to get there. An unsorted table's deletes left
nothing resident.

What such a copy costs is small but lasting: it is memory no counter names, it holds no row, and every read of it
merges its archive under it. A count of it reads its record, where O203 counts an archived partition from its index
slot, and a get of it misses and reads its archive.

## Cause

**The marking's sweep left the copy holding no row and charged nothing, so no budget ever pressed its shard to
evict it.**

- A start replays a delete of a sorted partition that isn't resident without reading it: it starts the partition as
  new rows over its archive ([`SortedPartition::new`](code:shoal-core/src/server/tables/partitions.rs::SortedPartition::new), `check_disk`, charged nothing) and tombstones the deleted key
  (`replay_intent`). Such a copy holds tombstones alone, charged their keys and tree nodes.
- The start's merge folds the deletes into the archive, and its `MarkEvictable` names the partition at a generation
  that covers it. `mark_evictable` sweeps its tombstones, since the archive behind them no longer holds their rows
  ([Resolved #196](row-charge-undercount.md)). That takes back what they were charged and leaves a copy with no row,
  charged nothing, which it listed at a size of nothing.
- A shard evicts only when something presses it: its rows past its own budget, or the process past `node_memory`
  (`Shard::over_memory`). A shard whose only resident partitions were such copies counted no rows, so at a budget of
  one byte it was never past it again, and with no `node_memory` nothing else pressed. Its list named the copies,
  and no pass ever ran to take them.
- A replayed insert takes the same path but holds its row, so its shard stays past its budget and evicts it. A shard
  holding one evicts the empty copies beside it, since a pass takes the whole list at a budget of one byte. The
  sensors O203's row deleted from were dealt to a shard of their own, and its inserts to the other.
- An unsorted delete replays as a tombstone partition charged its 17 bytes, which no marking sweeps, so its shard is
  past a budget of one byte and evicts it.

## Evidence

**Reproduced** on the engine before the fix (`d2902e63`) by `a_sorted_partition_whose_deletes_a_start_replayed_is_evicted`:
readings deleted from two archived sensors, one of a record and one in pieces, and nothing else, then a restart. A scan
still read a resident partition at the end of the wait's 10 s:

```text
test a_sorted_partition_whose_deletes_a_start_replayed_is_evicted ... FAILED
thread 'a_sorted_partition_whose_deletes_a_start_replayed_is_evicted' (2325297) panicked at shoal/tests/scan_aggregates.rs:748:9:
the readings never left memory
```

The test's first form passed on that tree. It deleted from one sensor and wrote new readings over two others, and
its deleted sensors shared a shard with an inserted one. O203's own sequence failed every time, with its counts left
out, its deletes first or eight sensors where forty, so the order didn't matter but the shards the keys were dealt
to did.

Probes on the replay, the marking, the shard's eviction pass and the walk's capture (taken out again) showed where.
Both sensors' copies were marked evictable at the start's generation. The other shard marked its inserted sensors
and evicted them at once. On this shard no pass ran after the marking, and every scan captured both copies with no
row:

```text
I492-PROBE evict_data shard=1 pressure=Budget need=759 lru_len=0 usage=1896
I492-PROBE mark table=Reading key=10976192804827761718 gen=1 present=true evictable=true
I492-PROBE mark table=Reading key=16527012690861734930 gen=1 present=true evictable=true
I492-PROBE walk-captured table=Reading key=10976192804827761718 gen=1 rows=0
I492-PROBE walk-captured table=Reading key=16527012690861734930 gen=1 rows=0
... the same two captures at every scan for 10 s, and no evict_data on shard 1
```

`SortedPartition::new` starts a partition at a size of 0, and `drop_tombstones` takes back what its tombstones'
keys and nodes were charged, so the shard's 1,896 bytes, the two copies' tombstones, came to nothing at the
marking.

## The fix

**A partition a marking's sweep leaves with no row is dropped at the marking, not listed.**

- [`PersistentSortedTable::mark_evictable`](code:shoal-core/src/server/tables/persistent/sorted.rs::PersistentSortedTable::mark_evictable) sweeps each evictable partition's tombstones as before. A loaded copy
  the sweep leaves holding no row, with no read, decode or parked query waiting on it (`loading`, `decoding`,
  `stale`, `blocked`), goes to `drop_emptied` rather than onto the list.
- `drop_emptied` drops each as an eviction drops its victims: out of `partitions`, its charge off the shard's
  counter, off the eviction list in case an earlier marking put it there, freed through `free_evicted` (O229),
  and the index's buckets shrunk once most of a tablet's are empty. The marking's event counts them (`dropped`).
- A read of its key after that finds its archive, which the marking says holds every write the copy held: it is a
  cache miss, as after any eviction. ~~A copy something waits on is listed as before, and its landing takes it.~~
  A copy something waits on is neither swept nor listed since [Resolved #506](tombstones-swept-under-a-read.md), since the read it waits
  on may hold the archive from before the merge; the marking after that read lands takes it.

O203's row restarts once again before its last wait, as it first meant to.

## Alternatives rejected

- **Charge an empty partition what it holds** (its struct, its tree and its map entry), so its shard stays past a
  small budget. It moves every partition's charge, Resolved #196's model and every memory figure with it, and a
  shard under a real budget would still keep the copies, which hold nothing a read can use.
- **Leave an overlay's tombstones unswept.** They stay charged, so a pass takes them under pressure, but until then
  they are held and merged by every read, which Resolved #196's sweep exists to stop.
- **Evict whatever the list names whether or not the shard is pressed.** A shard under its budget keeps what it
  holds, as a cache does. That is right for partitions that hold rows, and changing it changes every node.
- **Have a start read a partition before it replays a delete into it**, as a live delete reads one since
  [item 453](key-named-for-every-table.md). That is a read at every start for every partition a log deletes from, and
  the whole copy it made would be listed, held and charged like any other until a pass took it.

## Invariants to uphold

- **A partition a marking leaves with no row is dropped at that marking**, unless a read, a decode or a parked query
  waits on it; such a copy holds nothing its archive lacks. Since [Resolved #506](tombstones-swept-under-a-read.md) a marking passes a copy
  something waits on over whole, unswept and unlisted.
- **What a marking drops leaves the shard's counter and the eviction list together**, as an eviction's victims do.
- **A marking drops only partitions evictable at its generation**, whose archive holds every write they held.
- **An encode step looks each planned partition up again** and takes one gone as gone ([`encode_batch`](code:shoal-core/src/server/tables/walk.rs::encode_batch)), so to a
  page a drop is an eviction between two messages.

## Still open

- ~~[Item 506](tombstones-swept-under-a-read.md), a sorted delete lost across a restart on XFS, is about the same replay and merge, and
  this leaves it as it was.~~ Fixed as [Resolved #506](tombstones-swept-under-a-read.md): the same replay and merge, whose marking swept the
  tombstones of a copy a read from before the merge was in flight for.
- An unsorted partition's tombstone stays listed at 17 bytes after its merge until a pass takes it. It is charged,
  so a pass does take it, and nothing known is wrong with it.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| [`scan_aggregates::a_sorted_partition_whose_deletes_a_start_replayed_is_evicted`](code:shoal/tests/scan_aggregates.rs::a_sorted_partition_whose_deletes_a_start_replayed_is_evicted) | the two sensors whose deletes the start replayed stay resident: `the readings never left memory` after 10 s |
| [`scan_aggregates::a_count_of_archived_sorted_rows_reads_no_record`](code:shoal/tests/scan_aggregates.rs::a_count_of_archived_sorted_rows_reads_no_record) | its last wait fails the same way, since it no longer restarts a third time |

## Related

- [O203](../optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot), whose row found it.
- [Resolved #196](row-charge-undercount.md), the marking's sweep of a partition's tombstones.
- [Resolved #504](apply-reads-left-unlisted.md): a partition left resident and off the list, the other way round.
- [Resolved #338](resident-floor-reserve.md): a node's floor is judged by what eviction could free.
- [O210](../optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive),
  a partition written fresh starting whole where the map rules its key out.
