# O231: what holds a count's slow run of small archived partitions

[O231](../../../docs/src/appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow),
2026-12-24, on europa, in process. Since [O204](../o204/README.md) an archived count of 400,000 ticks walks a tablet
65,536 entries at a time (`AGGREGATE_WALK_LIMIT`), and its slowest run of three took 1.107 times the commit before's,
disjoint, with no device waited on and, by O204's profile, no more shard cpu. This record places what held it, in two
steps, and takes out the part of it that a node's allocator shows.

**In short:**
- **The slow run is the first of each round's three, every round, on both sides.** The harness runs on the system's
  malloc, and since O204 its shards fault about 23,560 pages in every run of the archived count and 40,000 in the
  first, against none after side A's first. On mimalloc they fault nothing, but spend 19% more cpu a run.
- **Two allocations of the walk's 65,536 entries made both.** Each was grown a doubling at a time on the shard and
  dropped after its walk, which glibc gives back to the kernel and faults in again:
  - the page's vector of `WalkedPartition`s, about 8 MiB a walk, one pushed for each partition the walk counted at
    its capture or from its entry, only for the aggregate's fold to read its rows;
  - the wave's queue of partitions looked ahead to (`VecDeque<Ahead>` in `PendingWalk::plan_reads`), about 10 MiB a
    walk, since a count's wave looks ahead through partitions counted from their entries, which plan no read, with
    nothing to stop it but the page's limit.
- **O231 took out the first** (`9f83a701`, decided with the user): a counted partition adds its live rows to a running
  count on the walk's page and pushes nothing. **On mimalloc that meets the criterion**: the slowest run 0.125 s
  [0.124, 0.127] against side A's 0.127 [0.125, 0.128], the shards' cpu back to A's. **On the system's malloc, the
  criterion's set, it halves the excess and no more**: 0.136 s [0.135, 0.148] against 0.129 [0.128, 0.131], 1.054
  times, disjoint, since every fault left is the look-ahead's.
- **The look-ahead is filed as [O248](../../../docs/src/appendix/optimizations.md#o248-a-counts-wave-looks-ahead-through-every-partition-its-entries-count),
  not built.** The question of building it went unanswered for two hours, and the user's rule for O231, set before
  the first A/B, was to change the engine only for a tail that shows under mimalloc.

## How it was measured

- **The harness** (`1c4bbea0`): [`what_a_count_of_small_partitions_costs`](code:shoal/tests/scan_aggregates.rs::what_a_count_of_small_partitions_costs) (`shoal/tests/scan_aggregates.rs`, ignored)
  prints, besides each way's row over its runs, a line for every run in the order it ran: its seconds; its node's
  shard threads' cpu, run-queue wait and minor faults, from `/proc/self/task/<tid>/schedstat` and `stat`; the
  process's minor faults and system and user time (`getrusage`); and its walks' figures. `SHOAL_AGGREGATE_ALLOCATOR`
  picks the binary's allocator, the system's unless `mimalloc` (as `page_holds.rs` does), and `SHOAL_AGGREGATE_RUNS`
  its runs a way (three unless set).
- **The sides**, each a release test binary at the workspace's codegen units, built one after the other in worktrees
  under `target/lab/o231-ab/`:
  - **A**: the commit before O204 with O231's harness cherry-picked (`032831ad` on `babef75b`, never merged). It
    builds against today's glommio and openraft forks, as every side does.
  - **B**: O231's harness at the tip (`1c4bbea0`).
  - **C**: O231's fix (`9f83a701`).
- **The rounds** ([inproc.sh](inproc.sh), [run-inproc.sh](run-inproc.sh)): each round a process of three runs a way,
  its data directory on the Optane wiped first, two shards on cpus 8 and 9 and the client under `taskset -c 12-14`,
  the `powersave` governor as O204's and O228's sets ran, europa's tmdb node held for the rounds and started again
  after, reef.service never touched. The first set ran A and B twelve rounds a side in the order A B B A B A A B B A
  A B; the second A, B and C twelve rounds a side, each side in each place of a three equally often (`ABC=1`). Each
  set ran on the system's malloc and again on mimalloc at a node's setting (`MIMALLOC_PURGE_DELAY=100`,
  `MIMALLOC_GENERIC_COLLECT=1000000`, `MIMALLOC_PURGE_BUDGET=50`, which side A's stock mimalloc ignores). Each
  round's file ends with `/proc/vmstat`'s compaction and huge-page counters around it, and the host's free 2 MiB
  blocks before it.
- **The reports** ([inproc-report.py](inproc-report.py)) give each figure as its median over a side's rounds and its
  range; a difference is a result only where the ranges are disjoint.
  - First set: [system malloc](inproc-system-report.md), [mimalloc](inproc-mimalloc-report.md).
  - Second set: [system malloc](abc-system-report.md), [mimalloc](abc-mimalloc-report.md).
  - The raw rounds are in `../shoal-benchmarks/shoal-spike-scan/results/o231/`.

## The first A/B: which run, and what it spends

The archived tick count, A against B, twelve rounds a side:

| Figure | Malloc | A | B | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| Slowest run of three, s | system | 0.129 [0.128, 0.131] | 0.142 [0.139, 0.143] | 1.101 | yes |
| Median run, s | system | 0.121 [0.121, 0.121] | 0.117 [0.116, 0.121] | 0.967 | no |
| Shards' cpu, a later run, ms | system | 104.8 | 150 | 1.43 | yes |
| Shards' minor faults, first run | system | 4,818 | 40,560 | | yes |
| Shards' minor faults, a later run | system | 0 | 23,560 | | yes |
| Slowest run of three, s | mimalloc | 0.1275 [0.126, 0.128] | 0.130 [0.129, 0.138] | 1.020 | yes |
| Median run, s | mimalloc | 0.1195 | 0.116 | 0.971 | yes |
| Shards' cpu, a run, ms | mimalloc | 104.6 to 108.3 | 124.7 to 128.9 | 1.19 | yes |

- **The slow run is always the first.** Run 1 was the slowest of its round's three in every round of both sides, on
  both allocators. It follows the rows scan of the same table.
- **On the system's malloc B's shards fault on every run**, about 23,560 pages (92 MiB) in each, and their process
  spends 33 to 49 ms of system time a run against A's 4 to 10, while A's shards fault nothing after the first run.
  The faults stand in all of B's shard cpu above A's. No round stalled in compaction, with about 1,160 free 2 MiB
  blocks before each.
- **On mimalloc the faults go**, under 1,600 in the first run either side, but B's shards still spend 19% more cpu a
  run, its merges' 109.5 ms against 92.3, and its slowest run is 1.020 times A's, disjoint by a millisecond.
- **O204's profile missed it** because it profiled cycles over the whole harness, where the shards' extra 45 ms a
  run is about the size of its 2% of noise.

**The first placement**, by reading: a count's walk of 65,536 counted partitions pushed a whole `WalkedPartition`
(about 128 bytes, its key, its rows, empty bytes and two empty vectors) for each into `page.partitions`, grown from
nothing a doubling at a time: about 8 MiB a walk on the shard, which the aggregate's fold read only the rows of.
**That placement was half right**, as the second set shows.

## The fix, and the predictions it was held to

Decided with the user (2026-12-24, "Fold counts as running"): a partition a count's walk counts and does not copy,
at its capture ([O184](../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy))
or from its entry ([O185](../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows)),
adds its live rows to [`WalkRows::counted`](code:shoal-core/src/server/tables/walk.rs::WalkRows::counted) ([`CountedPartitions`](code:shoal-core/src/server/tables/walk.rs::CountedPartitions)) and pushes nothing. A count's walk reserves room only
for the resident partitions it hands out. The walk's bound of partitions, a wave's plan and a count's figures count
the counted ones as they counted them; the scan's aggregate folds the count as it folded those partitions
([`AggregateBody::fold_counted`](code:shoal-core/src/server/tables/walk/aggregate.rs::AggregateBody::fold_counted)), and a page answered in rows or partitions that is handed any is refused as internal.

[The predictions](predictions.md) were written before it was built (`eb50d83a`).

## The second A/B: A, B and C

The archived tick count, twelve rounds a side:

| Figure | Malloc | A | B | C | C/A | C/B |
| --- | --- | --- | --- | --- | --- | --- |
| Slowest run of three, s | system | 0.129 [0.128, 0.131] | 0.1425 [0.14, 0.156] | 0.136 [0.135, 0.148] | 1.054, disjoint | 0.954 |
| Median run, s | system | 0.121 [0.12, 0.122] | 0.1175 [0.115, 0.138] | 0.1165 [0.115, 0.13] | 0.963 | 0.991 |
| Shards' cpu, run 2, ms | system | 105.2 [102.2, 107.4] | 152.1 [146.8, 173.5] | 136.9 [134.3, 162.3] | 1.302, disjoint | 0.900 |
| Shards' minor faults, run 2 | system | 0 | 24,230 | 23,560 | disjoint | 0.973 |
| Merge cpu, a run, ms | system | 93.28 | 142.8 | 131.7 | 1.411, disjoint | 0.922 |
| Aggregate task cpu, a run, ms | system | 2.155 | 2.455 | 0.07 | 0.032, disjoint | 0.029, disjoint |
| Slowest run of three, s | mimalloc | 0.127 [0.125, 0.128] | 0.129 [0.127, 0.132] | 0.125 [0.124, 0.127] | 0.984 | 0.969 |
| Median run, s | mimalloc | 0.119 [0.116, 0.12] | 0.116 [0.115, 0.118] | 0.114 [0.113, 0.115] | 0.958, disjoint | 0.983 |
| Shards' cpu, run 2, ms | mimalloc | 104.6 [103.2, 110.1] | 124.3 [122.4, 127.6] | 107.8 [107.3, 109.7] | 1.031 | 0.867, disjoint |
| Merge cpu, a run, ms | mimalloc | 92.22 [90.77, 98.26] | 109.3 [108, 112.4] | 96.4 [94.71, 97.82] | 1.045 | 0.882, disjoint |

- **On mimalloc C is A**: its slowest run overlaps A's, its median is 0.958 times A's, disjoint, and its shards' cpu
  and its merges' are back within A's ranges, 13% under B's, disjoint. Its first run is 0.969 times B's, disjoint.
- **On the system's malloc C's faults are B's to the page**, 23,560 in each later run, and its slowest run is still
  disjoint from A's, at about half of B's excess. Its shards' cpu fell a tenth, overlapping B's.
- **The fold of a count's page costs almost nothing now**: its task's cpu 0.07 ms a run against 2.4, since it folds
  ten counts where it walked 400,000 partitions.
- **Every other way** is within B's range or faster. The resident tick count runs 0.927 times B's (0.1075 s against
  0.116, disjoint, on the system's malloc), its fold's cpu 0.065 ms a run against 1.86, and both sales counts' merges
  and folds are cheaper, their times within range. Every total was every row in every run of every side, which the
  harness asserts.

## The second placement: the wave's look-ahead

A frame-pointer build of side C (`-C force-frame-pointers=yes`, `target/lab/o231-ab/target-fp`) ran one round on the
system's malloc under `perf record -e minor-faults -c 1 -g`, every minor fault with its stack (the runbook is in
`commands.md` under O231). Its archived count faulted 38,413, 23,562 and 23,562 pages on its shards in its three
runs, 85,537 in all. The profile puts **85,539 shard faults in [`PendingWalk::plan_reads`](code:shoal-core/src/server/tables/walk/reads.rs::PendingWalk::plan_reads)**:
- 74,374 in `VecDeque<Ahead>::grow` called from `plan_reads`, as the copy of each doubling touches its new room;
- 11,165 in `plan_reads` itself, writing each new `Ahead` into it.

(perf names the grow as `RawVec<(Staged, Vec<Label>, usize)>::grow_one`, a function of the same layout the linker
folded into it.) An `Ahead` is a key, a `ChainEntry` and a `ReadState`, about 150 bytes, and a count's wave looks
ahead to every partition of its walk: a partition its entry counts takes `ReadState::Counted` and plans no read, so
the wave's `planned` stays at nothing and its bound of a device's second never applies, and only the page's limit,
65,536, stops it. That is about 10 MiB a walk, grown on the shard, dropped with the walk and faulted in again by the
next. Side A's walks of 18 a run, about 22,000 entries each, kept their look-ahead within what glibc held on to.

This part shows only on the system's malloc: on mimalloc, which keeps the memory, side C's shards fault nothing after
the first run and spend A's cpu. So by the rule the user set before the first A/B, O231 changes nothing more. The
look-ahead is [O248](../../../docs/src/appendix/optimizations.md#o248-a-counts-wave-looks-ahead-through-every-partition-its-entries-count),
with the lever this placement points to: a wave looks through a bounded window of partitions counted from their
entries, and plans again when its merge reaches the end of it.

## How the predictions fared

1. **The criterion**: met on mimalloc, 0.125 s [0.124, 0.127] against 0.127 [0.125, 0.128]; **not met on the
   system's malloc**, 0.136 [0.135, 0.148] against 0.129 [0.128, 0.131], disjoint. Wrong for the criterion's set.
2. **No fault after the first run on the system's malloc: wrong.** C faulted B's 23,560 pages a run, and 41,360 in
   its first against A's 5,201. The vector was not what faulted; the look-ahead was.
3. **The shards' cpu, less than B's and disjoint, at least half of B's rise gone**: right on mimalloc (107.8 ms
   against 124.3, the rise from 19.7 ms to 3.2); wrong on the system's malloc (136.9 against 152.1, overlapping).
4. **Its walks, pages and map reads B's**: right, 10, 4 and 176 a run in every round.
5. **Its median no slower than B's**: right, 0.1165 s against 0.1175, and 0.114 against 0.116.
6. **No other way slower than on B**: right. Only a sum's task cpu rose (+0.08 ms, a way C does not touch), and on
   mimalloc the archived count's waits for its device's pace (54 ms a run against 37), its merge running faster.
7. **The resident tick count and both sales counts keep their walks, none slower**: right, and the resident tick
   count 0.927 times B's, disjoint.
8. **Every total every row**: right.

## Files

- [predictions.md](predictions.md): written before the fix was built.
- [inproc.sh](inproc.sh), [run-inproc.sh](run-inproc.sh): the rounds, `ABC=1` for three sides.
- [inproc-report.py](inproc-report.py): the reports, any of sides A, B and C.
- [faults-by-frame.py](faults-by-frame.py): the fault profile's shard faults by first engine frame, or a frame's
  callers.
- [inproc-system-report.md](inproc-system-report.md), [inproc-mimalloc-report.md](inproc-mimalloc-report.md): the
  first set.
- [abc-system-report.md](abc-system-report.md), [abc-mimalloc-report.md](abc-mimalloc-report.md): the second.
- `../shoal-benchmarks/shoal-spike-scan/results/o231/`: every round's output (`quick-*`, `inproc-*`, `abc-*`) and its
  sets' logs, the fault profile's summary (`perf/`: the round's own output, its faults by first frame, and the grow's
  callers), and O231's workspace run (`workspace.log`: 3,953 tests, 3,952 passing, item 506's row failing as it does
  every time on the Optane's XFS).
