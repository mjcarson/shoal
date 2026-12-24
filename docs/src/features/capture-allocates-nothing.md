# F136. A capture that allocates nothing

A walk page's capture takes its tablet's resident partitions and its archive map's view of their range
in one step of its shard's loop. Since [item 353](../appendix/resolved/capture-allocations.md) every
collection it made was sized once, so a capture allocated a fixed number of times: two for its keys and
its captured partitions, four for its view, one more for the page's reader figures, and one for each
fragment or piece of a chained partition in the delta's copy. Each was a call into the allocator on the
loop, and on the lab's Zen1 hosts the allocator's slow paths inside them were what still held a capture
of `Big` past 100 µs, about once in 900.

Now a capture asks the allocator for nothing once its thread has captured before. Its collections come
from buffers its thread keeps from earlier pages, and what its view can make later is made at its first
read, off the loop.

## Context

[O154](../appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop) was filed when
item 353's fix closed (2026-11-02), decided with the user: after the fix, the Zen1 hosts' `Big` captures
passed 100 µs on their own cpu 11.4 times a 10,000, against `Keyword`'s 0.6. Of those 65, 39 were held
by their view: 26 by its copy of the delta's entries and 13 by its run cursors, with the same 9 or 10
entries and 2 or 3 runs as every other capture (`shoal-spike-scan/results/m23-i353f-fixed/`). Each was an
allocator event, not the view's work. It is one of the scans plan's
[After M23, optional](../future-work/scans/whats-left-todo.md#the-whole-plan) boxes, built with the
others on 2026-11-08.

The entry named two ways to an allocation-free view: a delta kept as a snapshot a scan shares rather
than copies, and a scan's cursors and merge made at its first read. The first would make every write to
the delta pay for every scan. This page builds the second, and keeps the copy, which the delta's
semantics need, in a buffer that is already there.

## What it does

### The view

- **The delta's values are `Rc<Change>`** (`PagedIndex::delta`, `tables/storage/fs/index/mod.rs`).
  `apply` wraps each change once, on the compactor that makes it, and every reader derefs it. A scan's
  copy takes a count of each entry rather than cloning it, so a chain's pieces and fragments are never
  copied on the loop. A source hands an entry out by value at the read (`Rc::unwrap_or_clone`), off it.
- **The copy goes into a buffer the thread kept** (`DeltaCopy`): an ended scan's copy is emptied and
  kept, up to `DELTA_POOL_BUFFERS` (8) a thread, each holding room for at most `DELTA_POOL_ENTRIES`
  (256). A copy of nothing takes no buffer. A copy larger than a kept buffer holds is made fresh, and
  the kept ones are left for the scans they hold.
- **The runs are taken at the start, their cursors made at the first read** (`ScanStart`,
  `Scan::merge`). The start takes the runs as they stand by their `Rc`, and the first `next` makes
  every run's cursor over one shared copy of the ranges, the sources and the merge's heads, all off
  the loop.
- **A walk's range is held inline** (`PagedIndex::scan_one`, which `ArchiveMap::scan_range` and
  `scan_all` call), so no vector of one range is made. `scan` keeps its vector of ranges for the
  scans of several tablets, which no capture takes.

### The capture

- **Its keys go into a scratch the thread kept** (`KeyScratch`, `tables/walk.rs`): emptied, given room
  for every key the tablet holds, drained as the capture plans them, and kept again with its room, up
  to `CAPTURE_KEYS_KEPT` (65,536 keys, 512 KiB). A tablet of more keys has its scratch made fresh and
  leaves the kept one.
- **Its captured partitions go into a deque the thread kept** (`Resident`): the page holds it as
  `PendingWalk::resident` and gives it back, emptied, when the page ends, off the loop. A thread keeps
  `RESIDENT_POOL_BUFFERS` (4), each with room for at most `RESIDENT_POOL_ENTRIES` (1,024) partitions.
- **A page's reader figures are made with its first wave** (`PageReads::figures`), not with the page,
  so a page that reads no archive makes none.

## Design choices

- **The copy stays at the start.** A compactor's `apply` can change the delta between a page's capture
  and its first read, and a view that saw that change would describe another moment than its capture
  ([F87](tablet-walk.md)). Only the runs can be taken by a count, since a run never changes once made.
- **Pools are per thread, not per index.** A shard's thread holds every one of its tables' scans, so one
  pool serves them all and a scan needs no handle back to the index it came from. A buffer never leaves
  its thread: `Resident` carries a `!Send` marker, and the scan holds `Rc`s already.
- **The pools are bounded twice**, by how many buffers and by how much room each keeps. At the bounds a
  shard thread keeps at most about 1.3 MiB, of which the key scratch is half, and nothing a page held
  outlives it: every buffer is emptied before it is kept.
- **A buffer is kept on drop, not handed back by the caller.** A page ends on every way out, a
  cancelled walk's included, and its drop is the one place that sees all of them.

## Alternatives rejected

- **A persistent map, or the whole delta in an `Rc` slice made again when it changes.** A scan would
  share a snapshot rather than copy its range. Every change to the delta would then pay: a persistent
  map's nodes on every `apply`, or a copy of up to 16,384 entries at a compactor's commit, on the same
  thread as the loop. No persistent map is in the lockfile either, and a new one would be a crate the
  engine depends on for this alone.
- **Deferring the delta's copy with the cursors.** That breaks F87, above.
- **An arena a page owns.** Its buffers would be freed with the page as today, and the next page would
  allocate again: an arena saves allocations within a step, never across steps.
- **Bigger caps.** A thread's scans rarely hold more than a few pages at once (a scan's
  `pages_in_flight`, two by default, and a driver's), and a buffer past 256 delta entries or 1,024
  partitions is a capture that is long for its copying, not its allocator.

## Limitations

- **A thread's first captures allocate**, as many as before, until its pools hold a buffer for each
  page it holds at once.
- **Past the caps a capture allocates once a collection**: a tablet of more than 65,536 resident keys,
  a page of more than 1,024 captured partitions, a range of more than 256 delta entries, or more than
  eight scans held at once on a thread.
- **The drops still free**, off the loop: a page's end returns its buffers, and a chained partition's
  fragments are cloned at its read if the delta still holds it.
- **Only the capture's step is held to nothing.** The rest of `read_page` around it, the page's encoder
  and its flight's entry among them, allocates outside the step's clock as it did. Since
  [O202](../appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps) (2026-12-13) a
  planned partition's encode step writes its copies into room its thread keeps too (`StepCopy`), given
  back when its page is done with them, so a warmed step asks the allocator for none of them. Since
  [O230](../appendix/optimizations.md#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps) (2026-12-24) a page in rows writes each chunk's root into room
  its thread keeps as well (`KeptRoot`), given back to that room by whichever thread drops the page's answer. Since
  [O205](../appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions) a scan page's capture step also encodes its small tablets' planned partitions after its
  captures: their copies in the same room, each tablet's answers in a deque its thread keeps (`HeldAnswers`),
  and their keys and answers in its shard's own scratch.
- **`view_runs_ns` now times the runs taken**, a count and an `Rc`, so a capture's view is almost never
  held by its runs part; their cursors' cost moved to the page's first read.

## Invariants to uphold

- **A warmed capture's step allocates nothing within its thread's pools' bounds, and past them at most
  once a collection, whatever its tablet's keys, its map's runs and its delta's entries.** The two
  `alloc_count` tests hold it after a warm-up. This replaces item 353's *a fixed number of times*.
- **A scan's start copies the delta's entries in its range and takes the runs; nothing else of the index
  is read later.** Its cursors are made at its first read over the runs as they stood at its start,
  never as they stand then, and a run a commit merges away is still read through the handle the scan
  holds.
- **The delta's values are shared, never changed**: a change is a new `Rc` in place of the old.
- **A pooled buffer is emptied before it is kept and never leaves its thread.**
- **Nothing a capture's step makes is grown as it fills on the loop**, as item 353 had it: every
  collection is given its room before it is filled.

## Performance

**In process** (`cargo test`, europa, debug builds), on the tree before and after:

| | Before | After, warmed |
| --- | --- | --- |
| A capture of 3, 40, and 40 keys selected to 10 | 2 allocations each | 0 |
| A scan's start, 1 run and 2 delta entries | 4 | 0 |
| A scan's start, 4 runs and 200 entries | 4 | 0 |
| The same, each entry a chain of a piece and a fragment | 405 | 0 |
| A capture past 65,536 keys | 2 | 1 |

On the lab the benchmark is O154's own: the long `Big` captures a 10,000 by the part that held them,
beside the cell's inserts a second, on M23's side cluster, six side-rounds a side in the order A B B A
(2026-11-08, `535837d8` against `270a1000`, the Zen1 hosts at `performance`,
`shoal-spike-scan/results/o154/`). Summed over each side's rounds of `Big` scanned alone:

| Zen1 hosts | Before | After |
| --- | --- | --- |
| Captures | 36,428 | 35,992 |
| Past 100 µs on their own cpu | 21 (5.8 a 10,000) | 1 (0.28) |
| Held by their keys, plan, view, rest | 3, 3, 9, 6 | 0, 1, 0, 0 |
| A round's figure, median [range] | 7.26 [0, 8.64] | 0 [0, 1.67] |

The rounds' ranges overlap, since one round before had none and one after had one, so by the scans plan's
rule this is work removed with no figure lost rather than a disjoint result. The scan's rate, its cpu a
partition, and the cell's inserts a second and read p99 beside it did not move (O154's entry has them).

## Tests

| Test | Where | Breaks if |
| --- | --- | --- |
| `a_capture_allocates_alike_whatever_its_keys` | `shoal-core/src/server/tables/walk.rs` | A warmed capture allocates, a capture past the scratch's bound allocates more than once, or a large one takes the kept scratch with it |
| `an_ended_pages_resident_deque_is_kept_within_its_bounds` | `shoal-core/src/server/tables/walk.rs` | An ended page's deque is not kept emptied, one past its bound is kept, or more than four are |
| `a_scans_start_allocates_alike_whatever_its_runs_and_entries` | `shoal-core/src/server/tables/storage/fs/index/mod.rs` | A warmed scan's start allocates, chained entries' pieces or fragments are cloned at its start, or what it hands out is not what the index held |
| `an_ended_scans_delta_copy_is_kept_within_its_bounds` | `shoal-core/src/server/tables/storage/fs/index/mod.rs` | A copy of nothing takes a buffer, an ended copy is not kept emptied, a large copy takes or leaves a kept one, or more than eight are kept |
| `a_range_scan_is_the_map_as_it_stood` | `shoal-core/src/server/tables/storage/fs/tests.rs` | A view's cursors read the runs as they stand at its first read, after a commit merged the run it took and removed its file |
| `a_scan_counts_and_times_what_its_view_took` | `shoal-core/src/server/tables/storage/fs/index/mod.rs` | A scan's count of delta entries and runs, or the copy's time |

## Related

[Item 353](../appendix/resolved/capture-allocations.md), whose fix this finishes;
[F76](paged-archive-map.md), the index whose scan this changes; [F87](tablet-walk.md), the as-it-stood
rule the copy keeps; [F130](loop-steps-by-kind.md), whose capture parts it moves;
[F137](encode-steps-together.md), built beside it on the pages it plans; and
[O202](../appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps), which keeps an
encode step's copies as this keeps a capture's collections.
