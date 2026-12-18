# O214 in process: a map commit's delta and footer taken out in steps

[O214](../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)
on europa, 2026-12-18. `inproc.sh` is O192's harness again ([`what_a_merge_holds`](code:shoal/tests/merge_holds.rs::what_a_merge_holds) in `shoal/tests/merge_holds.rs`,
one release binary, a cluster of one of four shards, new 1 KiB partitions 32 and 256 in flight, a 10 s warmup and a
30 s window, every compaction poll timed by its own cpu). Two sides of one binary, the first moving on by one a round:

- **`on`**: the tree as built. A flush takes what it wrote out of the delta 64 entries a step, and every run is paged
  (a standalone node), its directory and filter written a 64 KiB block a step, built from its writer.
- **`mapheld`**: [`faults::hold_map_commit_steps`](code:shoal-core/src/server/faults.rs::hold_map_commit_steps), the commit as at `86a58ca8`: the delta taken out in one loop,
  every run written whole and read back. The rest of the merge is stepped as on `on`.

`shoal-tmdb`, the maintenance timers and the governor were held for every run and put back after each (the
`summary.txt` beside the data); `reef.service` was never touched and stayed active throughout. The data is in
`../shoal-benchmarks/shoal-spike-scan/results/o214/inproc/`.

| Run | Commit | What |
| --- | --- | --- |
| `quick` | `dcaaff56` | one short round, every arm |
| `runs` | `dcaaff56` | **the A/B**: eight rounds at both depths, 05:29 to 05:52 UTC ([report](inproc-report.md)) |
| `diag` | `dcaaff56` and changes | two rounds at 256, each step naming its call site |
| `diag2` | `dcaaff56` and changes | the same with temporary marks that never yield inside a merge's loop, `on` only |
| `diag3` | `dcaaff56` and changes | the marks again, and an item's time off its cpu taken out of it |
| `confirm` | `2e7a704d` | two rounds at both depths, the measure as committed ([report](confirm-report.md)) |
| `collect-*` | `2e7a704d` | `on` at 256, two rounds at the node's collection ceiling and two at mimalloc's default, twice in turn |
| `ceiling` | `2e7a704d` | **the A/B at the node's allocator setting**: four rounds at 256 ([report](ceiling-report.md)) |

**Every run up to `confirm` ran at mimalloc's default heap collection**, every 10,000 slow allocations, as O192's
harness did, and no deployed node does: every unit `shoaladm` renders has set `MIMALLOC_GENERIC_COLLECT=1000000`
since [O194](../../../docs/src/appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations)
(2026-12-09). Each collection walks the shard's whole heap, about 0.6 ms on average and up to 3.8 ms, inside whatever
poll allocates. `inproc.sh` sets the ceiling unless told otherwise since `collect-*`, and every line of
`summary.txt` since says which it ran at. [At the node's setting](#at-the-nodes-allocator-setting), below, is the
figure a node meets.

## The A/B

At mimalloc's default collection. Medians and ranges of eight runs a side, `on` over `mapheld`:

| Depth | Figure | `mapheld` | `on` | Ratio, ranges apart |
| ---: | --- | ---: | ---: | --- |
| 32 | settle polls past 1 ms | 5.5 [1, 15] | 0.5 [0, 2] | 0.091, no |
| 32 | longest settle poll, µs | 1,085 [1,006, 2,609] | 923 [577, 1,922] | 0.851, no |
| 32 | inserts a second | 52,218 [50,230, 53,305] | 52,491 [50,361, 53,307] | 1.005, no |
| 32 | insert p99.9, ms | 5.89 [5.59, 6.19] | 5.77 [5.42, 6.77] | 0.979, no |
| 32 | a merge job, ms | 167 [162, 171] | 168 [164, 171] | 1.004, no |
| 256 | settle polls past 1 ms | 89 [42, 112] | 11 [7, 19] | **0.124, yes** |
| 256 | longest settle poll, µs | 1,714 [1,474, 2,346] | 1,843 [1,389, 13,880] | 1.075, no |
| 256 | inserts a second | 114,359 [107,455, 117,666] | 114,203 [108,848, 119,307] | 0.999, no |
| 256 | insert p99.9, ms | 11.9 [11.4, 24.4] | 15.2 [11.1, 30.9] | 1.279, no |
| 256 | a merge job, ms | 301 [295, 328] | 299 [289, 334] | 0.992, no |

- **The commit's long polls fell by eight to nine in ten.** Settle's polls past 1 ms of their own cpu fell to 0.12
  of `mapheld`'s at 256 in flight, the ranges apart, and to 0.09 at 32. The confirmation at `2e7a704d` agreed: 85
  [69, 101] to 13 [9, 17] at 256 and 9 [5, 13] to 1 [0, 2] at 32, the ranges apart at both.
- **What is left is at the rest's rate, and below it.** Settle's polls past 1 ms a 10,000 of its polls past 100 µs
  went from 57.8 to 7.8 at 256, below every other stepped phase of the same runs (apply 13, repoint 71, write 158,
  read 519), and from 14.0 to 1.6 at 32 (read 26.7, load 28.9).
- **Its longest did not fall.** The longest settle poll is a stall's, below, on both sides (1.8 against 1.7 ms at
  256, the ranges overlapping; one `on` run's 13.9 ms and the confirmation's 5.4 ms are such stalls).
- **Nothing was paid.** Inserts a second, their tails and a merge job's wall are the same, every range overlapping.

## What held the polls

**The measure as first built could not tell.** Each step of a merge marks the clock (a vDSO read) while polls are
timed, and a poll past 1 ms whose longest item, the wall between two steps, passed the 500 µs goal was counted as
one item's (`past_1ms_long_item`), to set apart O215's polls, read as a step run on past a late timer with every
item short. In the A/B every long poll of every phase on both sides counted as one item's, O215's included: read
3,674 of 3,674 on `on` at 256, write 1,594 of 1,594, settle 98 of 98.

**Taking the poll's time off its cpu out of the item changed nothing** (`diag3`): an item counts only if its wall,
less the whole poll's wall minus its cpu, passes the goal, and still every long poll did. They are one item past the
goal on the thread's own clock (`CLOCK_THREAD_CPUTIME_ID`).

**The steps say where.** Each step keeps its call site (`#[track_caller]`), and a long poll names the two steps its
longest item ran between (`long_items`):

| Side, depth 256 | Phase | Between | Polls in two runs | Longest item |
| --- | --- | --- | ---: | ---: |
| `mapheld` (`confirm`) | settle | the poll's start and its end, no step | 149 | 1.4 ms |
| `mapheld` (`confirm`) | settle | two steps of a merge of runs (`index/mod.rs:1230`) | 12 | 1.2 ms |
| `on` (`confirm`) | settle | two steps of a merge of runs | 11 | 1.3 ms |
| `on` (`confirm`) | read | two frames' steps (`compactor.rs:2459`) | 1,036 | 55 ms |
| `on` (`confirm`) | write | two partitions' steps (`compactor.rs:1966`) | 351 | 3.4 ms |
| `on` (`diag2`) | settle | around a page's encode (`RunWriter::write_page`) | 3 and 13 | 1.3 ms |
| `on` (`diag2`) | settle | a cursor's read to the end of its 16 pages' decode | 2 and 1 | 1.3 ms |

- **`mapheld`'s are the take-out.** Its long settle polls are nearly all a poll with no step in it, the delta's
  16,384 entries taken out in one loop, which O214 steps, once a flush (the runs do not count flushes, so how many of
  them passed 1 ms is not known).
- **`on`'s are a merge's page encode and a cursor's decode**, split apart by temporary marks that never yield
  (`diag2`, taken out after): encoding one 4 KiB page, which takes microseconds, held 1.1 to 1.4 ms of the thread's
  cpu, as did a cursor's decode of a 16-page read, which takes some hundreds.
- **Every other phase's are the same kind**: one frame's decode, one partition's write, one entry's repoint, each a
  millisecond or more where it takes microseconds, the same polls O215 has read as late timers.

**They are mostly mimalloc's heap collection**, below: at the node's ceiling a phase's polls past 1 ms fell by nine
in ten and more. Ordinary per-item work allocates, so the collection lands in it, as M27's bpftrace found it inside
the order index's (`mi_heap_collect_ex`).

**Interrupts were the first lead, and are not ruled out for what is left.** `CONFIG_IRQ_TIME_ACCOUNTING` is not set on
7.0.0-48-generic (`/boot/config-*`, `CONFIG_HZ=1000`, no `nohz_full`), so the hardirq and softirq time spent on a
shard's cpu while its thread runs is on that thread's cpu clock, inside whatever item it landed in; and `getrusage`'s
user and system split for a thread is its lifetime's tick ratio laid over its exact runtime, so a 1 ms poll's split
says nothing of that poll (O192's "88% user" among it). Neither is established as the cause of what is left at the node's setting.

## At the node's allocator setting

**`on` at 256 in flight, the ceiling against mimalloc's default**, two rounds of each, twice in turn
(`collect-ceiling-1`, `collect-default-1`, `collect-ceiling-2`, `collect-default-2`), polls past 1 ms a run:

| Phase | Default, 4 runs | Ceiling, 4 runs |
| --- | --- | --- |
| settle | 9, 10, 10, 12 | 0, 1, 1, 2 |
| write | 201, 207, 212, 215 | 2, 3, 5, 11 |
| repoint | 6, 11, 11, 13 | 0, 0, 0, 0 |
| read | 382, 407, 414, 416 | 4, 30, 54, 485 |
| load | 0, 0, 5, 10 | 0, 5, 11, 86 |
| apply | 4, 4, 4, 4 | 4, 4, 4, 4 |
| inserts a second | 113,619 to 115,344 | 119,160 to 123,221 |

The ceiling's 485 and 86 are its first run, whose longest poll was 52 ms. apply's four are one a shard in every run
of every side and setting.

**O214's A/B at the node's setting** (`ceiling`, four rounds at 256, [report](ceiling-report.md)), `on` over
`mapheld`:

| Figure | `mapheld` | `on` | Ratio, ranges apart |
| --- | ---: | ---: | --- |
| settle polls past 1 ms | 83 [63, 101] | 0.5 [0, 2] | **0.006, yes** |
| merge polls past 1 ms | 96.5 [74, 109] | 13.5 [11, 24] | 0.140, yes |
| longest settle poll, µs | 1,241 [1,091, 1,408] | 1,046 [521, 1,284] | 0.843, no |
| inserts a second | 114,965 [112,305, 117,369] | 118,133 [114,982, 121,583] | 1.028, no |
| insert p99.9, ms | 11.73 [11.14, 11.99] | 11.74 [11.14, 12.01] | 1.001, no |
| a merge job, ms | 294.2 [287.3, 300.2] | 289.1 [283.4, 299.1] | 0.983, no |

- **At the node's setting `mapheld`'s long settle polls are nearly all the take-out**, 63 to 101 a run, and `on`
  leaves 0, 2, 0 and 1.
- **Those three are each a settle poll with no step in it**, 1.09 to 1.28 ms, their time mostly system by
  `getrusage` (2,535 of 3,608 µs), whose split a millisecond's poll barely samples. Not attributed: what of settle runs after its last step is the manifest's save,
  whose temporary file is removed by a blocking `std::fs::remove_file`, and the old runs' drop, whose free can come
  as a purge (O195).
- **`on`'s other polls past 1 ms** are apply's four, write's 2 to 4 and read's 3 to 15 a run.

## The predictions

[`predictions.md`](predictions.md), committed at `dcaaff56` before any round:

1. **Missed.** On `on` 0 to 2 settle polls a run at 32 and 7 to 19 at 256 still counted as one item's. The measure
   counts every long poll so, in every phase; it cannot set O215's apart, and the criterion cannot be met by O214.
2. **Held at 256, missed at 32.** `mapheld` gave 89 [42, 112] a run at 256, as O192's 91; at 32 it gave 5.5, not 15
   to 30, its longest 1.1 ms, not 1.5 to 3.5.
3. **Held**, and by the measure's fault as much as anything: all of them, and its longest settle item 3.7 to 4.0 ms.
4. **Held.** The take-out held most of `mapheld`'s, about one long poll a flush, and `on` took out 88 and 91% of
   them; the whole footer's own share is not separated (a flush's run of 16,384 entries has a filter of 20 KiB).
5. **Held for the count, missed for the items.** `on` left 0.12 and 0.09 of `mapheld`'s, under a quarter; its long
   items passed the goal, and its longest settle item, a wall, was 3.6 and 4.4 ms (medians). The risk named, the manifest's save, was
   not where they were.
6. **Held.** Inserts a second 1.005 and 0.999, a merge job 1.004 and 0.992, every tail's range overlapping.

At the node's setting, prediction 1 is missed by 0.5 [0, 2] a run, and prediction 5's quarter is 0.006.

## Related

[O192's harness](../o192/README.md), whose `on500` `mapheld` reproduces;
[O215](../../../docs/src/appendix/optimizations.md#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard),
which this record changes.
