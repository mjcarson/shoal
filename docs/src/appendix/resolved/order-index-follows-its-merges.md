# 436. A declared table's order index fell behind its archives across a merge that died, a repair's re-handed segments and a retried refusal

## Symptom

A declared table keeps an order index beside its archives, changed in the same apply as its rows
([F164](../../features/order-index-at-apply.md)). A delete removes its partition's entry, which it reads from the
partition's row: the apply loads the partition from its archives when it is not resident. Four ways left an entry the
archives no longer held, or kept out an entry they did:

1. **A merge that died after its archives were seen.** A segment's or an intent log's merge wrote its records, synced
   them and repointed its map, and only then committed the index through its generation. A crash between the two left
   archives without a deleted partition and an index whose delta held the delete's removal unwritten. The start
   replays the frames the job had not reported done, and the replayed delete loads its partition to learn its entry,
   **which the merge had already taken out of the archives**, so it removes nothing: the index kept the entry for
   good, and an ordered scan handed out a partition that does not exist.
2. **A repair's re-handed segments.** An install re-hands its group's sealed segments past its boundary to the
   compactor while the group replays the same frames (`rehand_segments`), so a merge may archive a delete before the
   group applies it, which then finds no row, the same way.
3. **A write over a row its index had lost.** An insert or an update whose cover was the row's put no entry
   (`Unchanged`), so an index behind its rows stayed behind whatever was written to them.
4. **A retried refusal.** A collision or an entry past its bound is refused at apply, and its frame kept out of every
   archive (`wal.exclude`), since a compactor judges no index. A retry of that write under the same identity is a frame
   of its own, answered as the first was (`ApplyOutcome::Duplicate`), and was never excluded: **the compactor folded
   the refused row**, over the other key's partition for a collision. A stripe commit refused `Placement` had the same
   gap.

## Cause

The index's commit was placed where F164's design put it, "after its archives hold their rows", on the reading that an
index ahead of its archives is the danger. It is the other way: an index ahead is mended by the replay, which applies
the same writes again over the archives as they stood, and an index behind is not, since a replayed delete learns its
entry from a row the merge removed. A delete's command carries only its partition's identity, so nothing else can name
the entry. The `Unchanged` skips saved a put an apply could not tell it needed. And the exclusion of a refused frame was
written in the arm that applies a command, which a repeat never reaches.

## Evidence

**Reproduced before the fix**, the first and the fourth; the second and the third were found by reading the source,
in M27's review (2026-11-22).

`a_merge_that_dies_after_its_archives_leaves_the_index_with_them` writes 400 readings, stops cleanly, starts again and
deletes them with a crash point armed once a merge's archives are synced and its map repointed (`MergeSynced`), then
starts on what the child left. With the job's commit after its sync, as it was:

```text
thread 'a_merge_that_dies_after_its_archives_leaves_the_index_with_them' panicked at shoal/tests/ordered_index.rs:605:5:
OrderCheck { declared: true, partitions: 382, entries: 391, missing: 0, extra: 9, wrong: 0 }
```

Nine entries named partitions the archives no longer held.

`a_declared_tables_copies_keep_their_indexes_at_apply` sends a colliding insert twice under one pinned identity. With
the repeat not excluded, a copy's index never agreed with its rows:

```text
Error: NotReady("node 2's order index never agreed with 118 partitions: {\"declared\":true,\"entries\":119,\"extra\":1,\"missing\":0,\"partitions\":118,\"wrong\":0}")
```

## The fix

- **A merge makes the index follow what it merged, and commits it before its archives are seen**
  (`Compactor::commit_merged_order`, `fs/compactor.rs`). For a declared table the merge reads the old copy of every
  partition it deletes, and for every partition it writes puts the entry its record holds and removes the one its old
  copy held, if it holds none or another, **at the job's generation**, then commits through that generation, before
  `sync_job` and the map's repoint (`follow_merged_order`, then the commit). The following gives its core up once it
  has held it 20 µs, the index's own step, since a merge writes thousands of partitions; its entries are kept in two
  buffers reused from job to job (`MergedOrder`), so a warm job allocates nothing for them. An apply of the same frames
  before or after the merge, as a re-handed segment's
  replay is, lands in the same generation's maps later and outranks it; a write of any later generation outranks it by
  its generation.
- **An applied insert or update always puts its entry** (`judge_insert`, `judge_update`), so an index that fell behind
  is mended by the next write to the row.
- **A repeat of a refusal no compactor judges is excluded as the refusal was**: `KeyCollision`, `OrderEntry` and
  `Placement` (`shard/groups.rs`).
- A crash point, `MergeSynced`, where a merge's archives are seen and its job is not done.

## Alternatives rejected

- **Reconciling a tablet after each re-handed job**, as an install does ([F165](../../features/order-index-carried.md)).
  Correct, but a whole tablet's diff of index and archives for each segment a repair re-hands, where the merge already
  holds every row it changed.
- **Carrying a delete's entry in its command.** A wire change of every table's delete to name what a merge has in hand,
  and no help to a delete written before it.
- **A durable mark for every job**, F165's pending mark, so a crash rebuilds the tablets it touched: a write and a sync
  for every job, and a rebuild for every crash.
- **Keeping O150's skip for a declared table**, so a replaced partition is never read: its delete would then have no
  row to name its entry. Only a partition the job deletes is read; a live row's encoding is its key's, the same before
  and after, since a collision never reaches an archive.

## Invariants to uphold

- **A merge's index commit comes before its archives' sync and its map's repoint**, never after.
- **A merge puts and removes entries at its job's generation**, which every apply of a later generation outranks and
  every apply of its own, coming later, outranks too.
- **A declared table's merge reads the old copy of every partition it deletes** (`IntentReadSupport::deletes`).
- **A merge's following gives its core up every 20 µs**, never puts a job's partitions in one step.
- **Every frame refused for a reason a compactor cannot judge is excluded, its repeats too.**
- **An applied declared write puts its entry whatever its index holds.**

## Still open

- ~~**A key refused as a collision is still answered as the other key** by a get, an update or a delete, whose commands
  carry only the identity: item 441.~~ [Resolved #441](key-named-beside-its-identity.md) (2026-11-23): every query of a
  declared table names its key beside its identity, and a write of another key's row is refused `KeyCollision`, its
  frame excluded as this page's refused repeats are.
- **A declared table's merge reads every partition it deletes**, which O150 skipped: what that costs a delete-heavy
  load is not measured.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_merge_that_dies_after_its_archives_leaves_the_index_with_them` (`shoal/tests/ordered_index.rs`) | A merge that dies past its sync leaves entries of deleted partitions, 9 of 391 |
| `a_declared_tables_copies_keep_their_indexes_at_apply` (`shoal/tests/cluster_fixture.rs`) | A repeat of a refused collision reaches an archive, a copy's index an entry past its rows |
| `the_index_and_its_rows_change_in_one_apply` (`ordered_index.rs`) | A crash between an apply and a flush, whichever jobs it caught, leaves the index and its rows apart |

## Related

- [F164](../../features/order-index-at-apply.md), the index at apply, whose commit this moved.
- [F165](../../features/order-index-carried.md), the reconcile an install makes, which a merge now no longer needs.
- [O150](../optimizations.md#o150-a-merge-reads-the-archived-record-of-every-partition-an-insert-replaces-whole), the
  read a declared table's delete gives back.
- [Resolved #159](map-ahead-of-archive.md), the map's own order against its archives.
