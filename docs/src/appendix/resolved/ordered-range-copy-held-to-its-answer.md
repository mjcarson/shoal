# 462. A pool's first ordered range read could hold its core past 100 µs on its own cpu

## Symptom

An ordered page of entries reads its tablet's order index 256 entries a step (`OrderIndex::range`) and hands them out
into the chunk being gathered ([F166](../../features/ordered-pages.md)). After
[Resolved #461](ordered-entries-handed-out-in-place.md) its hand-out was about 3 µs of a resident step's 24 on europa
and its range read about 21. But a run's first resident read could still hold its core past W12's 100 µs on its own
cpu with its range read alone: in #461's attribution, twice in 24 reads, at 100.1 and 101.7 µs, one hold with 32 minor
faults and the other with none. W12's step clause, which M27's exit judges beside an ordered read of entries, holds
no scan step past 100 µs.

## Cause

**A range copied five times what it could answer from the delta.** A range's first step (`begin_range`) copies each
delta map's share of the range before it awaits anything, so an apply, a commit or a merge under it changes nothing it
reads. That share was `limit + REMOVALS_A_RANGE` entries, 256 + 1,024 = **1,280 a map**, whatever the entries were:
room for the live entries the range answers and for every removal it may pass over, together. A range of a delta of
live entries copied 1,280 of them into `copied_keys`, `copied_covers` and `copied`, sorted and deduplicated them by key,
then merged its 256 out. The other 1,024 were copied and sorted for nothing.

**Each page grew its buffers from empty.** `read_ordered` made a fresh `RangeRead` and `OrderedChunks` for every page,
so each page's first step grew the copy's buffers, about 66 KiB for a map's 1,280 entries, through every doubling. On
a process's first page those are fresh pages of its heap, which a step faults in on its own cpu, and the two holds
past the bound took 32 and 35 minor faults; the faults were not attributed to a buffer one by one. Later pages took
the allocator's freed pages back, so the cost was a pool's first read's, and a resident read's alone: after a restart
the delta is empty and a range reads only its runs' pages (87.8 µs at most).

**And a range made its run cursors anew** (`finish_range`'s `cursors`, collected into a fresh vector at every step),
the one allocation a warmed range read still made.

## Evidence

**Reproduced first**, on the tree at `77ff88c0` with only the tests and a test's accessor of the copy's length
(`RangeRead::copied_len`) and of a thread's allocation count (`alloc_count::made`) added:

```text
running 3 tests
test server::tables::storage::fs::order_index::tests::a_ranges_copy_of_its_delta_is_held_to_what_it_can_answer ... FAILED
test server::tables::storage::fs::order_index::tests::a_warmed_range_read_allocates_nothing ... FAILED
test server::tables::storage::fs::order_index::tests::a_range_over_a_newer_maps_removals_answers_the_whole_range ... ok

---- server::tables::storage::fs::order_index::tests::a_ranges_copy_of_its_delta_is_held_to_what_it_can_answer stdout ----
thread '...a_ranges_copy_of_its_delta_is_held_to_what_it_can_answer' (3188683) panicked at shoal-core/src/server/tables/storage/fs/order_index/tests.rs:432:9:
a range of 256 over one map of 2,000 copied 1280 of its entries

---- server::tables::storage::fs::order_index::tests::a_warmed_range_read_allocates_nothing stdout ----
thread '...a_warmed_range_read_allocates_nothing' (3188684) panicked at shoal-core/src/server/tables/storage/fs/order_index/tests.rs:523:9:
assertion `left == right` failed: a warmed range of 256 over a map and a run allocated 1 times
  left: 1
 right: 0
```

`a_range_over_a_newer_maps_removals_answers_the_whole_range` is the fix's guard, and passes on both trees.

**Measured** (2026-11-26) by item 450's timing, `what_an_index_step_costs` (release, europa, `taskset -c 12-15`, which
placed its client alone, its two shards on cpus 16 and 1 beside the tmdb node's executors
([Resolved #472](timings-placed-off-pinned-cores.md); the figures stand as europa's), the
governor at powersave, the index on the Optane, locked memory unlimited, the host's tmdb node up), each run three reads
of a sensor's 50,000 days in pages of 4,096 resident in the index's delta and three after a restart. The tree before
(`77ff88c0`, a worktree beside the repository) and after ran in the order before, after, after, before, four times:
eight runs a side, 7 s each, the load average 2.0 to 8.3. A run's first read of each kind is set apart from its later
ones:

| Reads, eight a side for a run's first, sixteen for its later | Tree | Index steps a read | Mean step on its own cpu, µs, median [lo, hi] | Past 100 µs on their own cpu | Longest by the wall, µs |
| --- | --- | ---: | ---: | ---: | ---: |
| Resident, a run's first | before (`77ff88c0`) | 331 to 334 | 18.6 [17.9, 26.3] | **1** | 59.5 to 169.3 |
| Resident, a run's first | after | 331 | 11.4 [11.2, 11.9] | 0 | 29.1 to 111.6 |
| Resident, later | before | 331 to 333 | 17.4 [16.2, 18.2] | 0 | 59.5 to 169.3 |
| Resident, later | after | 331 | 10.9 [9.3, 11.6] | 0 | 29.1 to 116.5 |
| After a restart, a run's first | before | 331 to 485 | 15.7 [11.6, 19.0] | 0 | 96.4 to 255.6 |
| After a restart, a run's first | after | 331 to 332 | 11.5 [10.8, 12.2] | 0 | 71.0 to 115.3 |
| After a restart, later | before | 331 to 783 | 8.9 [6.6, 14.5] | 0 | 96.4 to 255.6 |
| After a restart, later | after | 331 to 828 | 8.8 [7.0, 14.3] | 0 | 71.0 to 115.3 |

- **The kept timing alone reproduced the item** on the tree before: one hold past 100 µs on its own cpu in 48 reads, in a
  run's first resident read. The tree after had none.
- **A resident step's own cpu fell by more than a third**, 17.4 to 10.9 µs on average, its ranges disjoint, a run's
  first read with it. After a restart the delta is empty and the copy was never there: a later read is the same on both
  trees, and a run's first read after its restart is cheaper by its cursors and its page's buffers alone.
- The longest holds past 100 µs by the wall are past it by the wall alone, switched out inside them: the timing's own
  client threads share cpus 12 to 15 with the node's shards.

**What each hold was.** A throwaway print, not kept, of every index hold's own cpu and its range read's (the thread's
cpu clock read around `OrderIndex::range`), patched into both trees and run in the same order again, eight runs a
side; the holds of a run's first read are set apart:

| Tree | Holds | Mean on its own cpu, µs | 99th, µs | 99.9th, µs | Longest, µs | Past 100 µs on their own cpu |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| before | 19,944 | 14.5 | 38.7 | 60.7 | 107.2 | **2** |
| after | 19,769 | 9.9 | 27.7 | 33.4 | 56.0 | 0 |

| | before | after |
| --- | ---: | ---: |
| A run's first resident read, its longest hold on its own cpu, µs | 107.2 | 51.2 |
| A run's first read after a restart, its longest hold on its own cpu, µs | 97.7 | 56.0 |
| A later read's longest hold on its own cpu, µs | 62.5 | 46.0 |
| A resident hold that read a range (4,704 a side), mean, µs | 27.0 | 14.3 |
| Its range read, mean, µs | 23.8 | 11.3 |
| Its range read, 99th, µs | 37.1 | 16.5 |
| Its range read, longest, µs | 98.7 | 39.6 |

- **The two holds past 100 µs before were the item's**: each a run's first resident read, at 107.2 and 102.9 µs, its
  range read 98.7 and 94.8 µs of it, with 32 and 35 minor faults, the copy's fresh buffers.
- **A resident range read is less than half what it was**, its copy of each map 256 entries in place of 1,280, and its
  longest a third.

## The fix

**A map's copy is held to what the range can use** (`begin_range`,
`shoal-core/src/server/tables/storage/fs/order_index/mod.rs`): each map is copied until it has given as many live
entries as the range hands back or as many removals as it passes over, whichever it reaches first. `begin_range` takes
the range's removals bound beside its limit: `range` gives it `REMOVALS_A_RANGE` and `snapshot` no bound, so a
snapshot still copies its whole range. The horizon rule is what it was: a map that stopped with more of the range past
it bounds what the range answers to the last encoding it copied, and the range says where to resume.

**A range keeps its run cursors** in the caller's buffers (`RangeRead::cursors`), taken at a range's second step and
given back emptied, so no run nor page is held past the range. A range read into buffers a range as large filled
before asks the allocator for nothing.

**A page's range read and chunks are its shard thread's** (`OrderedScratch`,
`shoal-core/src/server/tables/walk/ordered.rs`): `read_ordered` takes the pair the thread's last ordered page gave
back, or fresh ones, and gives it back as it ends, whichever way it ends, emptied of its entries, its body's last
encodings and the device its reads took places on (`RangeRead::reset`, `OrderedChunks::reset`). Two pages at once on a
shard make two, and the larger is kept; a pair grown past 512 KiB (`SCRATCH_KEPT_BYTES`), by long encodings or wide
covers, is let go as every page's was. Its marker holds it to its thread, as a capture's kept scratch is
([F136](../../features/capture-allocates-nothing.md)).

No archived byte, frame or figure moved.

## Alternatives rejected

- **Fewer entries a step while the index is cold**, the item's second direction. A resident range read's own cost
  fell by more than half with its copy held to its answer, and a run's first read's longest hold from 107.2 to 51.2 µs;
  a cold step would have had to be told apart from a warm one, by a cost learned as an encode step's is
  (`EncodeCosts`), for a cost the copy no longer has.
- **Only the buffers kept from page to page**, the item's first direction alone. It takes a page's first step's
  growth away from every page but a shard's first, and a pool's first read is a shard's first page: the cold read the
  item is about would have been left as it was, and every range would still copy 1,280 entries of a map.
- **A merge of the maps' copies in place of their sort.** Each map's copy is in key order already, so a merge of them
  would save the sort. With each copy held to 256 entries the sort of one map's copy is short, and of several is a few
  runs; ~~it is not where a step's time goes now~~. **Taken since by [Resolved #486](ordered-range-merged-over-its-maps.md)**: right after a load,
  six to nine open maps made the sort most of a range's first step on titan, 324.6 µs for nine maps' 2,304 entries
  against 12.7 µs for one map's 256, and hundreds of maps made it milliseconds.
- **A share of removals counted on the merged answer, copying a map lazily as the merge reaches its end.** It would
  copy no more than the merge takes, but a copy made after an await sees an apply or a commit under it, which is what
  the copy before any await exists to prevent.

## Invariants to uphold

- **A map's copy is never more than the range can use, and a map stopped short bounds the range.** Since
  [Resolved #486](ordered-range-merged-over-its-maps.md) both are of the maps' merged copy: it stops at the range's `limit` live entries or
  `max_removed` removals counted over every map, and stopped with more of the range in a map, it bounds the range at
  its last encoding. A range answers at
  most `limit` live entries and passes over at most `max_removed` removals, so a map's `limit` live entries or
  `max_removed` removals are all of it the range can take; a map with more of the range past its copy sets the horizon,
  and the range stops there and says where to resume. Dropping the horizon for a map that stopped at its live entries
  answers a run's entry the map's uncopied entry shadows; `a_range_over_a_newer_maps_removals_answers_the_whole_range`
  and `a_range_stops_at_its_share_and_resumes` fail.
- **A snapshot copies its whole range**: `snapshot` gives `begin_range` no bound on either, since a scrub's check reads
  every entry whatever it passes over.
- **A range's cursors are emptied as it ends.** A kept cursor holds its run and its page: a buffer kept from page to
  page would hold a retired run's file open.
- **A kept scratch holds nothing of its page's but room**: no entry, no last encoding a body held, no device or watch
  its reads took places on. A page that reads its index unpaced after a paced one would otherwise take the last page's
  device; `RangeRead::reset` and `OrderedChunks::reset` empty them on every way out.
- **A scratch never leaves its thread**, which its marker holds it to: a pair kept by another shard's thread would be
  another shard's buffers.

## Still open

- ~~**No lab figure.** The Zen1 hosts are slower than europa;
  [M27's exit again](../../future-work/scans/m27-exit.md#before-m27-is-delivered) reads the index steps on the lab.~~
  **Read on the lab** by [M27's exit again](../../future-work/scans/m27-exit-again.md#the-scan-steps) (2026-11-28): on titan and hyperion 0.35% to 1.9% of
  an ordered read's index steps passed 100 µs on their own cpu, on europa under 0.015%
  ([item 468](../resolved/ordered-index-steps-by-their-cost.md)), ~~whose part of a step is not known~~ **resolved** by [#468](ordered-index-steps-by-their-cost.md): the range's merge searched every run's page for every entry it took, and a step now takes what 50 µs holds at what a key has cost. ~~A resident index of hundreds of open generations still copies every map's share ([item 486](../known-issues.md#486-a-range-over-an-index-of-many-open-generations-copies-every-maps-share-past-100-µs-a-step-from-a-few-maps-on-a-zen1-core)).~~ Since [Resolved #486](ordered-range-merged-over-its-maps.md) a range copies its maps merged, about what it can answer whatever its maps.
- **A shard's first ordered page still grows its buffers**, once a shard's life, and a page beside another on the same
  shard grows its own.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_ranges_copy_of_its_delta_is_held_to_what_it_can_answer` (`shoal-core/src/server/tables/storage/fs/order_index/tests.rs`) | A range of 256 copies more of a map than it can answer (1,280 of one map before the fix), or two maps' copies answer other entries |
| `a_range_over_a_newer_maps_removals_answers_the_whole_range` (`order_index/tests.rs`) | A map's copy held to its live entries loses a run's or an older map's entry, or answers one a newer map's removal shadows, or a range stops without moving on, at a limit of 1, 10, 256 or 4,096 |
| `a_warmed_range_read_allocates_nothing` (`order_index/tests.rs`) | A range into warmed buffers allocates: its run cursors made anew (once before the fix) |
| `a_shards_next_ordered_page_takes_the_last_ones_buffers` (`shoal-core/src/server/tables/walk/ordered.rs`) | A page's buffers are not kept for the next, are kept holding its entries or its body's last, the smaller of two kept, or a pair past the bound kept |
| `a_range_stops_at_its_share_and_resumes`, `a_range_is_its_live_entries_in_order_wherever_they_lie`, `a_snapshot_reads_its_entries_as_they_stood` (`order_index/tests.rs`) | A range or a snapshot answers other entries than the model's |
| `ordered_pages.rs`, `ordered_page_sheds.rs`, `ordered_scans.rs`, `ordered_steps.rs`, `ordered_index.rs` (`shoal/tests/`) | A page's entries out of order, its position not the last it covered, a page taking another's buffers with their entries or pace, or an index's check of its rows wrong |
| `what_an_index_step_costs` (`ordered_steps.rs`, ignored) | A timing: what an index step holds its core for, resident and after a restart, a run's first read included |

## Related

- [Resolved #461](ordered-entries-handed-out-in-place.md), whose attribution found it, and whose *Still open* named both
  of its directions.
- [Item 450](ordered-index-steps-counted.md), whose figures and timing measure it.
- [Resolved #438](ordered-page-steps-held-to-their-work.md), the removals a range passes over counted as its page's
  work, which a range held to its copy keeps.
- [F162](../../features/order-index-storage.md), the index and its range read, and
  [F166](../../features/ordered-pages.md), the ordered page.
- [F136](../../features/capture-allocates-nothing.md) and [item 353](capture-allocations.md), a capture's scratch kept
  by its thread the same way, and the counting allocator.
