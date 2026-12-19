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
| `attribute` | `8475dfbc` and changes | `on` at 256, eight rounds, every await of a map's commit marked |
| `attribute2` | `8475dfbc` and changes | the same with a merge's filter zeroed in steps, as committed after |
| `attribute2-purge-off` | `8475dfbc` and changes | the same, mimalloc's purge off, a diagnostic's setting and no node's ([report](attribution-report.md) of all three) |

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
  `getrusage` (2,535 of 3,608 µs), whose split a millisecond's poll barely samples. ~~Not attributed: what of settle runs after its last step is the manifest's save,
  whose temporary file is removed by a blocking `std::fs::remove_file`, and the old runs' drop, whose free can come
  as a purge (O195).~~ [Attributed](#the-last-settle-polls-attributed) since: a merge's filter zeroed whole, and
  the allocator's purge and first touches wherever they land; the manifest's save held none.
- **`on`'s other polls past 1 ms** are apply's four, write's 2 to 4 and read's 3 to 15 a run.

## The last settle polls, attributed

`attribute`, `attribute2` and `attribute2-purge-off` (12:46 to 13:12 UTC, `on` alone at 256, eight rounds each at
the node's collection ceiling, one after the other; [report](attribution-report.md), its sides named `filter-whole`,
`filter-stepped` and `filter-stepped-purge-off`). Every await of a map's commit is marked
([`steps::mark_step`](code:shoal-core/src/server/steps.rs::mark_step)), so a settle poll names the stretch between
two of them, and each long-item poll's tally carries what `getrusage` says its thread used across it: user and
system time and minor faults. `attribute2`'s tree is the one committed after it, and `attribute2-purge-off`'s that
tree and a test.

Settle's polls past 1 ms, all of them one item's, by the stretch that held them, each side's eight runs summed (the
longest poll, the system time and the minor faults of the stretch's polls):

| Stretch | Filter zeroed whole | Filter in steps | In steps, purge off |
| --- | --- | --- | --- |
| A merge's writer made: its filter zeroed whole ([`Bloom::new`](code:shoal-core/src/server/tables/storage/fs/index/bloom.rs::Bloom::new)) | **6** (1.9 ms; 8.1 ms system; 2,129 faults) | - | - |
| One step of a merge's filter zeroed ([`Bloom::new_in_steps`](code:shoal-core/src/server/tables/storage/fs/index/bloom.rs::Bloom::new_in_steps)) | - | 1 (1.9 ms; 1.8; 137) | 2 (7.0 ms; 7.5; 65) |
| A merge's end: its run built, its writer and cursors let go | **5** (1.3 ms; 5.1; 16) | the cursors 4 (1.6 ms; 7.2; 50), the writer 1 (1.4 ms, mostly user) | - |
| A retired run let go | 1 (1.2 ms; 1.2; 0) | - | - |
| A merge's 64 entries, begun at a read or a step | 3 (3.1 ms; 4.1; 88) | 8 (9.3 ms; 26.8; 188) | 1 (1.0 ms; 0.8; 87) |
| A run's page written, begun at a read or a step | 1 (1.1 ms; 1.1; 65) | 1 (1.3 ms; 1.1; 65) | 1 (1.1 ms; 0.7; 1) |
| A step of the delta's collection, 1,024 entries | - | 2 (1.2 ms; 2.3; 56) | - |
| A rotation's commit, begun as its log closed | 1 (1.1 ms; 1.3; 4) | 1 (4.5 ms; 4.6; 4) | 1 (1.0 ms; 0.9; 1) |
| **All** | **17**, 1 [0, 8] a run | **18**, 2 [0, 5] | **5**, 0 [0, 4] |

- **The commit's own stretch was a merge's filter.** [`RunWriter::create`](code:shoal-core/src/server/tables/storage/fs/index/run.rs::RunWriter::create) zeroed the filter, sized for both runs' keys
  at 10 bits a key (1.2 MiB a million keys), in one poll, and the faults say why it was long: about 350 a poll, some
  1.4 MiB of pages, consistent with what mimalloc's purge had returned to the kernel faulting back in as the
  allocator zeroed it. **Zeroed 64 KiB a step** since, that
  stretch is gone; one step passed 1 ms once in eight runs, and twice with the purge off.
- **The rest is the allocator's, landing where it lands.** The merge's cursors let go held 1.2 to 1.6 ms of system
  time with few faults, four times, as a free that touches a segment whose purge delay has run out does: it returns
  the segment's whole expired range,
  [O195](../../../docs/src/appendix/optimizations.md#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds)'s
  burst, and the cursors' buffers, grown as a merge begins, are freed at its end. **With the purge off**, none of
  those, nor a retired run's, nor most of the merge's entries: settle's polls past 1 ms fell from 18 in eight runs to
  5, four of them in the first round at 1.00 to 1.06 ms. The manifest's save held none on any side.
- **What the purge off leaves is the kernel's first touch.** Its longest settle poll was one 64 KiB step of a filter's
  zeroing, 7.0 ms of mostly system time with 64 faults. On europa transparent huge pages are on where asked
  (`madvise`), and so is their defrag; mimalloc asks for them over its arenas, so a fault there may compact memory to
  find one. The host had stalled on compaction 406,649 times since boot (78% failed), its swap 7.3 of 8 GiB used.
  Consistent with that, not traced: it is
  [O218](../../../docs/src/appendix/optimizations.md#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds)'s
  stall, whose cause is not established either.
- **The host was noisier than the morning's.** read's polls past 1 ms were 960 and 1,051 in eight runs with the
  purge on and 314 with it off, against 4 to 54 a run in `collect-ceiling-*` but for its first run's 485, nearly all
  system time, so settle's counts here are not comparable to `ceiling`'s 0.5 a run, and the sides, run one after the other, are no A/B: inserts a second 121,087, 116,007 and 123,427 a run,
  every range overlapping.
- **So the criterion stays unmet, and no stretch of the commit's own work holds a poll.** What does is the
  allocator's returns and first touches, O195's and O218's;
  [O219](../../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget), a purge spent from a
  budget, is the lever for the first. ~~**O214 is kept open, blocked on O219**~~ (decided with the user, 2026-12-18):
  once O219 lands, `on` runs again here at the node's setting, eight rounds at 256, and the criterion is judged on
  that run. **It landed on 2026-12-19, and the criterion is met** [with its budget](#with-o219s-purge-budget-2026-12-19).

## With O219's purge budget (2026-12-19)

[O219](../../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget) was deployed on
2026-12-19: every unit `shoaladm` renders spends its allocator's purges from a budget of 50 µs. The criterion was
judged on this run, as decided with the user on 2026-12-18. It was eight rounds at 256 at the node's setting, the
budget included, at `916ea7e0` ([report](budget-report.md)).

| Figure | `mapheld` | `on` | Ratio, ranges apart |
| --- | ---: | ---: | --- |
| settle polls past 1 ms | 90.5 [58, 107] | **0 [0, 10]** | 0.000, yes |
| merge polls past 1 ms | 129.5 [95, 194] | 28 [21, 1,103] | 0.216, no |
| longest settle poll, µs | 1,492 [1,140, 3,410] | 542.6 [520.9, 10,629] | 0.364, no |
| inserts a second | 119,484 [110,921, 123,351] | 119,908 [114,725, 124,838] | 1.004, no |
| insert p99.9, ms | 12.03 [11.64, 13.33] | 12.3 [11.36, 33.37] | 1.023, no |
| a merge job, ms | 289.8 [273.6, 303.6] | 290.3 [277, 319.7] | 1.002, no |

- **Rounds 2 to 8 of `on` left no settle poll past 1 ms**, their longest settle poll 521 to 954 µs. Before the
  budget, the ceiling's four rounds left 0, 1, 1 and 2.
- **Round 1, the session's first run, left 10.** They were mostly system time: the 7 attributed ones took 16.8 ms of
  system time against 1.9 ms of user time, with 414 faults. The longest was 10.6 ms. That run's read phase made 912
  polls past 1 ms, where the other rounds made 12 to 40, and its load phase 143, where the others made 1 to 6.
  `mapheld`'s round 1, the second run, made 113 in read. So the host was slow under every phase at the session's
  start, as the ceiling's first run was (485 and 86), and its settle polls were no stretch of the commit's own.
- **The criterion is met at the median**: 0 a run, the metric's `at-most: 0`. Its first round is recorded here, not
  hidden.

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
