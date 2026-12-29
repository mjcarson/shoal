# 506. A delete merged under a read in flight came back until the next start

## Symptom

Found by [O227](../optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call)'s
`writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy`, which failed in every workspace run from
O227's (2026-12-23) to I503's (2026-12-28), and filed then as a possible defect. **High: an acknowledged delete was
lost.** A standalone node at a record bound of 64 KiB held a sorted partition of 2,000 lines of 420 bytes in pieces. A
client deleted one of its archived lines, the delete was answered, and every read after it agreed the line was gone.
The node was stopped and started, and the line was back: a get found it, and the partition counted 2,000 lines. An
update and inserts written beside the delete, in one bundle or not, were still there.

It needed the test's directory on XFS. The workspace run's directory (`CARGO_TARGET_TMPDIR` under
`/optane/shoal-target`) is on the Optane's XFS and the repository's (`target/`) on btrfs, and the same binary, its
directory moved by a symlink, lost the delete on XFS and kept it on btrfs, both ways round.

The item said more than was so. **The line was back only until the node stopped again**: the merged pieces on disk
never held it, and a third start counted 1,999 lines. And **the delete's log was not merged by the node that wrote
it**: a stop syncs its active log and never rotates it, so in every variant the restarted node merged it, right after
its start. What the investigation's hold (`faults::hold_merges` from the delete through the restart) changed was the
order: the restarted node's first read landed before the merge did.

## Cause

**A merge's marking swept the tombstones of a partition a read was in flight for, and that read had looked the
partition up before the merge landed, so it landed with the line and nothing over it to hide it.**

- **The start.** A start replays every intent log ([`read_intents`](code:shoal-core/src/server/tables/storage/fs.rs::FileSystem::read_intents)) and then
  rotates the active one, queueing its merge (`compact_if_needed(true)` in `PersistentSortedTable::new`). A delete
  of a partition in pieces that isn't resident is replayed without reading it: new rows over its archive
  (`check_disk`) holding the line's tombstone, at the generation it was replayed in.
- **The read.** A get of the partition right after the start finds rows held over the archive, so it asks the loader
  for a merge read and parks on it (`blocked`, O201). The loader looks the partition up in the map and reads its
  pieces (`read_with_retries`), then checks and decodes them a step each and sends them to the shard.
- **The merge.** The compactor merges the rotated log: it writes the piece without the line, changes the map,
  removes the log and sends `MarkEvictable` at that generation. [`mark_evictable`](code:shoal-core/src/server/tables/persistent/sorted.rs::PersistentSortedTable::mark_evictable) found the partition
  evictable at it and swept its tombstones ([Resolved #196](row-charge-undercount.md)), since the archive behind them
  no longer held their rows, and then, since a query waited on it, listed it rather than dropping it
  ([Resolved #492](replayed-deletes-left-resident.md)).
- **The landing.** A read looked up before the map changed lands with the pieces as they were, the line in them, under
  a copy that no longer holds the tombstone: `merge_counted` replays nothing over the line, and the partition counts
  2,000 lines again. Nothing writes the line, so the archive never holds it: the next start reads the merged pieces
  and finds it gone.
- **Only deletes.** A sweep takes tombstones alone, so an update or an insert replayed beside the delete is a row the
  copy still holds, which wins over the read's: the bundle's update of line 20 and insert of line 2,005 stayed.
- **The listing.** A copy listed while its read is in flight can be evicted before the read lands. The read then lands
  on no copy and is held as it came, so every write the merged log made is gone from it, not only its deletes. This
  half was read from the source and not reproduced: it needs an eviction in the window.

**Why XFS.** Nothing about the filesystem is wrong; it decides who wins the race. On the Optane's XFS the start's merge
landed and was marked about 2 ms after the start returned, while the get's read, looked up at 0.8 ms, was reading its
pieces. On btrfs the merge took about 13.5 ms and was marked after the read had landed at 10.4 ms, so the sweep found
a copy the read had already merged under its tombstone. The planning session's reading of why the merge is so much
quicker on XFS (glommio aligns direct I/O to the device's logical block of 512 bytes, which XFS does direct and btrfs
in its page cache, behind its slower syncs) was not measured; the merge's time on each was. The plan's guess that a
direct write and a read were reordered in a way the page cache hides was wrong.

## Evidence

**Reproduced.** The row as first planned, which waited for the start's merge to remove its log before its first
read, passed on the Optane's XFS at `f77c647d`: so the merged pieces were right, and the loss was in what the
restarted node served. With a read asked at once (a temporary variant, `i506_held_delete_merged` with
`I506_EARLY`) the line was back right after the restart and once the merge had landed, and gone at the start after:

```text
REPORT after the delete: [(9, Some("big:bbbb")), (10, None), (11, Some("big:bbbb"))], 1999 lines
REPORT right after the restart: [(9, Some("big:bbbb")), (10, Some("big:bbbb")), (11, Some("big:bbbb"))], 2000 lines
REPORT once the restart merged: [(9, Some("big:bbbb")), (10, Some("big:bbbb")), (11, Some("big:bbbb"))], 2000 lines
REPORT third start: [(9, Some("big:bbbb")), (10, None), (11, Some("big:bbbb"))], 1999 lines
```

Probes on the loader's lookup and read, the compactor's merge, `mark_evictable` and the landing (taken out again),
microseconds of the wall clock, after the restart on XFS:

```text
I506 52490727 restarted
I506 52491500 loader looks up 6432392250277145011 merge true
I506 52492831 compactor merged generation 1, removing its log
I506 52493042 mark_evictable gen 1 partition 6432392250277145011 rows 1 check_disk true loading false decoding false stale false blocked true
I506 52495213 loader read bytes of 6432392250277145011 merge true
I506 52500549 load lands under loaded partition 6432392250277145011: resident rows 0 check_disk true counted true, disk rows 2000
```

and the same binary with its directory on btrfs:

```text
I506 65692056 restarted
I506 65692735 loader looks up 6432392250277145011 merge true
I506 65696525 loader read bytes of 6432392250277145011 merge true
I506 65702417 load lands under loaded partition 6432392250277145011: resident rows 1 check_disk true counted true, disk rows 2000
I506 65705594 compactor merged generation 1, removing its log
I506 65705752 mark_evictable gen 1 partition 6432392250277145011 rows 2000 check_disk false loading false decoding false stale false blocked false
```

With the fix reverted, the row reading at once fails on the Optane's XFS and passes on btrfs:

```text
test a_delete_merged_into_pieces_holds_across_a_restart ... FAILED
thread 'a_delete_merged_into_pieces_holds_across_a_restart' (1226293) panicked at shoal/tests/piece_merges.rs:516:5:
assertion `left == right` failed: the deleted line right after a restart
  left: Some("big:bbbbbbbb…")
 right: None
```

and the row that holds the order fails on both, here on btrfs:

```text
test a_read_looked_up_before_a_merge_lands_under_the_deletes_it_merged ... FAILED
thread 'a_read_looked_up_before_a_merge_lands_under_the_deletes_it_merged' (1227210) panicked at shoal/tests/piece_merges.rs:625:5:
assertion `left == right` failed: the document's lines, read from before the merge
  left: 2000
 right: 1999
```

In its first arrangement that row asserted the listing first, and failed there on XFS (*partitions listed while a read
from before their merge is in flight*, *left: 1, right: 0*). O227's row failed as in the workspace runs. Every log is
in `../shoal-benchmarks/shoal-spike-scan/results/o227/i506-localized-*.txt` and `i506-rows-unfixed.txt`.

## The fix

**A marking passes over a partition a read is in flight for; the read's landing marks it.**

- [`PersistentSortedTable::mark_evictable`](code:shoal-core/src/server/tables/persistent/sorted.rs::PersistentSortedTable::mark_evictable) leaves a partition [`read_in_flight`](code:shoal-core/src/server/tables/persistent/sorted.rs::PersistentSortedTable::read_in_flight) names (an
  apply's read, `loading`; a held copy's decode, `decoding`; a read an install made stale, `stale`; a query's
  read, `blocked`) as it is: its tombstones unswept and off the eviction list. The marking's event counts them
  (`passed`).
- What lands is the archive from before the merge under a copy that still holds every intent of the merged log, so
  the merge on the shard is right. The queries the landing releases are marked at the flushed generation once they
  replay, which sweeps and lists the partition; a landing that releases none lists it ([item 504](apply-reads-left-unlisted.md)'s
  `list_if_evictable`).
- [`fail_partition`](code:shoal-core/src/server/tables/persistent/sorted.rs::PersistentSortedTable::fail_partition) lists the partition if it is evictable, since a failed read is followed by no
  marking and the marking it waited out passed it over.
- Item 492's drop of a copy its sweep leaves with no row needs no test of its own for what is in flight, since such a
  copy is never swept now.
- A fault, [`faults::hold_read_landings`](code:shoal-core/src/server/faults.rs::hold_read_landings), holds a table's partition reads once they have read their
  records, before they are checked and land (`wait_read_landings` in `loader::read_partition`), so a test can have
  a merge land and be marked between a read and its landing on any filesystem. Unarmed it costs one atomic load a
  read.

Checked since: both rows and O227's pass on the Optane's XFS and on btrfs, `piece_merges` whole on each (15 of 15),
`shoal-core`'s tables unit tests (427), `cargo check --workspace --all-targets` and the two recursion-limit checks.
The workspace run in `/optane/shoal-target` (2026-12-28, I506 in [flaky tests](../flaky-tests.md#runs)) counted
4,090 tests, 4,089 passing: the one failure is [item 501](../known-issues.md#501-a-leader-that-lost-an-archive-still-counts-a-copy-quarantined-just-after-the-map-lifts-its-quarantine-under-the-workspaces-load)'s
row, which fails alone two times in three as it did before the change.

## Alternatives rejected

- **Ask the read again from the new map**, as a read a snapshot install made stale is (`stale`, F43). Right, but a
  read of every piece again for every read a merge overtakes, and at a start under load that is most of them; the
  copy on the shard already holds everything the old read lacks.
- **Sweep the tombstones once the read lands but list the copy at the marking.** The listing half stays: evicted
  before its read lands, the copy is gone and the read held as it came, with no write of the merged log over it.
- **Merge a start's replayed logs before it serves.** Every start would wait for every merge, and the race is not a
  start's: a read in flight across any merge of its partition meets it, at any rotation under load.
- **Hold a merge's marking, or the merge, until reads in flight land.** A marking names a log's every partition, so one
  long read would hold the eviction of all of them, and the compactor would wait on the loader.
- **Have the loader's lookup and read see one map**, retrying a read whose chain the map replaced meanwhile. The map
  has no version a chain read could be checked against, and the copy already makes the old read right.

## Invariants to uphold

- **A tombstone is swept only once the merge of its delete has landed and no read looked up before that landing is
  in flight** for its partition. [`SortedPartition::drop_tombstones`](code:shoal-core/src/server/tables/partitions.rs::SortedPartition::drop_tombstones) says only the first half; its caller
  keeps the second.
- **A marking never lists a partition a read, a decode or a parked query is in flight for**, since evicted before the
  read lands, the read is held as it came.
- **Every read's landing or failure leaves its partition listed if it is evictable**: the released queries' marking,
  `list_if_evictable` where none were parked, and `fail_partition`'s listing.
- **The compactor changes the map before it sends the marking**, so a read looked up after a marking reads the merged
  archive.
- **A merge landing under a read is right only because the copy holds every intent of the merged log**: anything that
  drops a copy's rows before its read lands (an eviction, a sweep, item 492's drop) must look at `read_in_flight`.

## Still open

- **An unsorted table's marking lists a partition a read is in flight for**, as before. It holds no tombstones to
  sweep, and its writes park behind a read in flight (`block_on_load`), so no copy is known to be written over one;
  this was not reproduced and is left as it was.
- **A copy passed over whose read lands with nothing parked is listed unswept.** Its tombstones stay until it is
  evicted, charged as before ([Resolved #196](row-charge-undercount.md)).
- **`a_delete_merged_into_pieces_holds_across_a_restart` passed unfixed on btrfs**, where the merge lands after the
  read; `a_read_looked_up_before_a_merge_lands_under_the_deletes_it_merged` holds the order everywhere.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| [`piece_merges::a_delete_merged_into_pieces_holds_across_a_restart`](code:shoal/tests/piece_merges.rs::a_delete_merged_into_pieces_holds_across_a_restart) | on the Optane's XFS: *the deleted line right after a restart*, *left: Some("big:bbbb…"), right: None*; it passed unfixed on btrfs |
| [`piece_merges::a_read_looked_up_before_a_merge_lands_under_the_deletes_it_merged`](code:shoal/tests/piece_merges.rs::a_read_looked_up_before_a_merge_lands_under_the_deletes_it_merged) | on any filesystem: *the document's lines, read from before the merge*, *left: 2000, right: 1999*, and after it the listing, *partitions listed while a read from before their merge was in flight*, *left: 1, right: 0* |
| [`piece_merges::writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy`](code:shoal/tests/piece_merges.rs::writes_into_a_partition_held_in_place_land_in_order_on_its_decoded_copy) | on the Optane's XFS: *the deleted line after a restart*, *left: Some("big:bbbb…"), right: None*, as in every workspace run from O227's to I503's |

## Related

- [Resolved #196](row-charge-undercount.md): the sweep of a partition's tombstones at its marking.
- [Resolved #492](replayed-deletes-left-resident.md): the drop of a copy its sweep leaves with no row, beside which
  this was found, from the same replay and merge.
- [Resolved #504](apply-reads-left-unlisted.md): a landing that releases no query lists its partition.
- [Resolved #5](resurrected-deletes.md): a tombstone evicted before its delete was compacted, the first form of this
  loss.
- [O201](../optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call):
  the merge read a get asks for a partition in pieces under rows held over its archive.
- [O227](../optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call):
  the row that found it.
- [F43](../../features/node-recovery.md): the `stale` reads a snapshot install asks again.
