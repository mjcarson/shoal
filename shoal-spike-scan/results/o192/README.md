# O192: a segment's merge gives its shard up between items

## What was measured

[O192](../../../docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll)
is X21's finding that a segment's merge held its shard's thread for milliseconds a poll: 16 to 33 ms in process and
42 to 138 ms on the lab's Zen1 hosts, every write on the shard waiting behind it. Planned on 2026-12-07 with the user,
and built in this order:

1. **O192's acceptance** put on its reef node before any code.
2. **The harness, side A**, committed alone (`5f71ec1f`). [`what_a_merge_holds`](code:shoal/tests/merge_holds.rs::what_a_merge_holds) in `shoal/tests/merge_holds.rs`
   is X21's writes leg in the product's own tree: a cluster of one in process, every insert a new partition through
   a tablet group's apply, every merge a segment's. [`faults::time_merge_polls`](code:shoal-core/src/server/faults.rs::time_merge_polls) times every poll of every compaction
   job by its own cpu, under the phases it ran in, each compactor marking its phase as it goes. Its quick pass on side
   A reproduced X21's holds and named the phases holding them (below).
3. **[The predictions](predictions.md)**, written before any run of side B, and a second part before the full runs.
4. **The change**, with its test and the docs swept (the design is on the
   [Compaction](../../../docs/src/storage/compaction.md#a-merge-gives-its-shard-up-between-items) page):
   - **a queue a merge runs in**, `MergePriority`, at medium's 500 shares and the write queue's 500 µs goal, since
     medium's 100 ms goal made no yield real;
   - **a step** ([`steps::merge_step`](code:shoal-core/src/server/steps.rs::merge_step)) after every frame, partition, fields record and repointed entry, and every 64
     keys of the map's `lookup_many`, stage and run merges;
   - **a segment read in spans of 512 KiB**, since a buffered read's kernel copy runs in the poll that submits it;
   - **the sort by keys** in runs of 2,048, merged by a heap as the write loop takes them.

   [`faults::hold_merge_yields`](code:shoal-core/src/server/faults.rs::hold_merge_yields) runs a node as it was: its compactor in medium, no step taken, a segment in one read
   and its keys in one sort.
5. **In process on europa**, side B against its steps held in one binary (`inproc.sh`).
6. **On the lab**, the reference cell's `insert100`, an A/B of two builds (`../m23-lab.sh`, `CELL_ONLY=1`).

The raw runs are in `../shoal-benchmarks/shoal-spike-scan/results/o192/`: `inproc-sideA/` (side A's quick pass),
`inproc-quick/` (side B's), `inproc/` (the goals' A/B), `inproc-kernel/` (the long polls split by the kernel's
counts), `inproc-final/` (the final A/B) and `lab/`.

## In process on europa

`inproc.sh`: a cluster of one of four shards kept off physical cores 12 to 15, the client on cpus 12 to 15, as X21's
writes leg ran; each run a fresh node on the Optane's XFS, mimalloc with a purge delay of 100 ms, new 1 KiB
partitions 32 and 256 in flight through a 10 s warmup and a 30 s window; europa's tmdb node, the maintenance timers
and the governor held for the runs (`performance`) and put back after, `reef.service` untouched. Every merge poll is
timed by its own cpu, a merge's whole (`polls`) and every job's long polls under the phases they ran in.

### Side A: what held a shard

The quick pass at `5f71ec1f` (one round, an 8 s window): at 256 in flight 4,293 of 8,804 merge polls past 100 µs,
177 past 1 ms and 29 past 10 ms, the longest 18.0 ms; at 32, 59 past 1 ms and the longest 14.0 ms. A job held 36,700
partitions and took 167 ms. By phase, at 256:

- **the read**: one poll a job decoded every frame of its segment, the longest 18 ms;
- **the apply, the sort and the first writes**: one poll a job, the longest 11.5 ms;
- **the repoint and the map's commit**: one poll a job, the longest 3.3 ms, and the commit's own stage and merges of
  runs 89 more past 1 ms;
- **the load**, `lookup_many` over 36,000 keys in one poll, the longest 1.7 ms.

So every part of a merge held, not only the write loop O192's entry named, and the compactor's queue had no goal a
yield could end a poll at.

### The goal: 100 µs against 500 µs

The first full A/B (08:57 to 09:32 UTC, `inproc/`) ran the merge queue at the scan queue's 100 µs goal (`on` in its
runs) and at the write queue's 500 µs (`on500`) beside the steps held, eight rounds. Its held side still read in
spans and sorted in runs, so it was not yet the tree before O192, and its held figures are not quoted as such.
Medians, each side over held:

| Depth | Figure | 100 µs | 500 µs |
| ---: | --- | ---: | ---: |
| 32 | insert p99 | 0.636 | 0.869 |
| 32 | insert p99.9 | 0.760 | 0.771 |
| 32 | a merge job's wall | 1.357 | 1.107 |
| 256 | inserts a second | 0.944 | 1.006 |
| 256 | insert p50 | 1.150 | 1.049 |
| 256 | insert p99 | 0.875 | 0.825 |
| 256 | insert p99.9 | 0.775 | 0.702 |
| 256 | a merge job's wall | 2.156 | 1.302 |

100 µs fired the preempt timer five times as often while a merge ran, preempting the write queue's own polls sooner
than its 500 µs goal, and cost a saturated shard 5.6% of its inserts and 15% on their p50. **The user took 500 µs**
(2026-12-07). The held side was then made faithful, its segment in one read and its keys in one sort, and the A/B
run again.

### The final A/B: held against on, at 500 µs

16:23 to 16:46 UTC (`inproc-final/`), at `5f71ec1f` with the change in the tree (its diff's sha256 `5cff5f98…`, the
change's commit below), eight rounds a side, held and on alternating. Medians and ranges
([every figure and phase](inproc-report.md); the goals' A/B's in [inproc-goals-report.md](inproc-goals-report.md)):

| Depth | Figure | Held | On | On / held | Disjoint |
| ---: | --- | ---: | ---: | ---: | --- |
| 32 | inserts a second | 51,932 [51,391, 53,455] | 53,119 [51,518, 53,741] | 1.023 | no |
| 32 | insert p50, ms | 0.537 [0.531, 0.542] | 0.538 [0.534, 0.547] | 1.002 | no |
| 32 | insert p99, ms | 2.50 [2.28, 2.61] | 2.29 [2.22, 2.33] | 0.917 | no |
| 32 | insert p99.9, ms | 11.54 [10.35, 12.42] | 5.78 [5.57, 6.18] | 0.501 | yes |
| 32 | insert max, ms | 40.7 [35.5, 46.8] | 29.0 [20.7, 34.3] | 0.711 | yes |
| 32 | merge polls past 1 ms | 258.5 [240, 276] | 32.5 [4, 43] | 0.126 | yes |
| 32 | merge polls past 10 ms | 44 [44, 44] | 0 [0, 0] | 0 | yes |
| 32 | longest merge poll, µs | 17,997 [16,815, 20,353] | 1,236 [1,037, 2,342] | 0.069 | yes |
| 32 | a merge job, ms | 140.6 [134.6, 143.8] | 163.7 [160.3, 168.6] | 1.164 | yes |
| 32 | merged over inserted | 1.026 | 1.016 | 0.990 | no |
| 256 | inserts a second | 114,705 [111,443, 120,329] | 118,276 [111,311, 125,114] | 1.031 | no |
| 256 | insert p50, ms | 1.63 [1.55, 1.75] | 1.77 [1.67, 1.92] | 1.087 | no |
| 256 | insert p99, ms | 10.71 [9.78, 11.53] | 7.18 [6.54, 7.53] | 0.670 | yes |
| 256 | insert p99.9, ms | 32.81 [31.64, 50.29] | 10.66 [10.00, 11.05] | 0.325 | yes |
| 256 | insert max, ms | 65.2 [54.8, 218.7] | 53.3 [39.8, 66.7] | 0.817 | no |
| 256 | merge polls past 1 ms | 911 [874, 972] | 679 [541, 857] | 0.745 | yes |
| 256 | merge polls past 10 ms | 99.5 [93, 104] | 0 [0, 2] | 0 | yes |
| 256 | longest merge poll, µs | 28,515 [25,902, 104,926] | 2,843 [1,816, 28,356] | 0.100 | no |
| 256 | a merge job, ms | 217.3 [215.4, 233.3] | 307.0 [288.6, 315.6] | 1.413 | yes |
| 256 | merged over inserted | 1.011 | 1.010 | 1.000 | no |

- **A write's tail is a merge's no longer**: the inserts' p99.9 halved at 32 in flight and fell to a third at 256,
  the ranges apart, and no merge poll passed 10 ms in fifteen of sixteen runs, where held passed it 44 and 100 times
  a run.
- **Nothing was paid in throughput**: inserts a second 1.02 and 1.03 of held's, the ranges overlapping, and p50 the
  same at 32; at 256 it rose 9%, the ranges overlapping.
- **A merge takes longer, and keeps up**: a job 1.16 and 1.41 times held's wall, its partitions merged a window the
  same share of those inserted (1.02 and 1.01).
- **What is left past 1 ms**: at 32, only the map's commit (`settle`, 237 polls in eight runs, the longest 2.3 ms),
  filed as [O214](../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll);
  at 256 also the read (2,895), the writes (1,656) and the map's commit (789). The diagnostic run (`inproc-kernel/`,
  one round at 256, each poll past 1 ms split by the thread's `getrusage`) found them 1.0 to 1.5 ms, 88% user time,
  about one involuntary switch each: a step past the goal that ran on until something entered the kernel. Filed as
  [O215](../../../docs/src/appendix/optimizations.md#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard),
  with the rare outlier (one run a depth, 28 ms at 256).

### The predictions

Held: 4 (p99.9 lower, disjoint; at 256 to a third, not the 10 ms predicted), 5 (p50 the same at 32, p99 lower),
6 (inserts a second within 5%), 7 at 256 (1.41) and the keeping up, 8, 9 (the 500 µs goal's cost), 10 at 32 (500 µs's
p99.9 between held's and 100 µs's, by 0.01). Missed: 1 (the longest under 1 ms: 1.24 and 2.84 ms), 2 (polls past
1 ms under a hundredth: 0.126 and 0.745), 3 (polls rose 2.1 and 2.2 times, not eight to twelve, at the 500 µs goal),
7 at 32 (1.16, not within 10%).

## On the lab

`../m23-lab.sh` with `CELL_ONLY=1 CELL_ARMS=insert100` (2026-12-07, 17:54 to 18:41 UTC), the reference cell's inserts as
an A/B of two builds:

- **The builds**: side A at the harness's commit `5f71ec1f` (node `25fe6cb1…`), side B at the change's `238e5801`
  (`5ba6ec7f…`), each a worktree under `target/lab/o192` built for znver1 into its own target dir, one after the
  other.
- **The cluster**: M23's side cluster `m23` on the lab's three hosts at M23's cores, a factor of three, 6 GiB a node,
  every setting its default, the WAL's segments 40 MiB.
- **The side-rounds**: eight, A B B A A B B A, each on a cluster bootstrapped fresh: the cell's first 100,000 rows
  preloaded, then `insert100` (32 in flight) warmed 100 s past the 970 EVOs' change of flush and measured 120 s, every
  member's own figures read each second.
- **The hosts**: the tmdb node stopped on each, the maintenance timers held and the governors at `performance`, all
  put back after (`m23-host-changes.txt`); every host identical to its snapshot after the rounds (`verify`).
- **A quick pass** first, one side-round a side with 15 s arms, ran every step; too short for a merge to land in.

Medians over the four side-rounds a side, the range beside each ([every figure](lab-report.md), from
`cell-ab-report.py` over the slimmed captures):

| Figure | Side A | Side B | B / A | Disjoint |
| --- | ---: | ---: | ---: | --- |
| inserts a second | 3,655 [3,616, 3,669] | 3,661 [3,649, 3,671] | 1.002 | no |
| insert p50, ms | 8.56 [8.55, 8.66] | 8.59 [8.58, 8.63] | 1.003 | no |
| insert p99, ms | 17.19 [17.12, 17.38] | 16.95 [16.85, 17.10] | 0.986 | yes |
| insert p99.9, ms | 31.64 [30.91, 32.58] | 21.14 [20.94, 21.30] | 0.668 | yes |
| peak resident MiB, europa | 2,177 [2,158, 2,202] | 2,008 [1,998, 2,041] | 0.922 | yes |
| peak resident MiB, hyperion | 2,120 [2,105, 2,140] | 1,998 [1,987, 2,026] | 0.943 | yes |
| peak resident MiB, titan | 2,160 [2,148, 2,211] | 2,006 [1,979, 2,030] | 0.929 | yes |
| compacting segments, mean, hyperion | 0.042 [0.034, 0.042] | 0.064 [0.051, 0.076] | 1.50 | yes |
| compacting segments, mean, titan | 0.056 [0.034, 0.068] | 0.093 [0.008, 0.094] | 1.68 | no |
| compacting segments, most, titan | 1.5 [1, 2] | 3.5 [1, 5] | 2.33 | no |
| WAL segments, mean, europa / hyperion / titan | 17.1 / 16.6 / 16.5 | 17.2 / 16.6 / 16.6 | 1.00 | no |
| WAL syncs a second, hyperion | 674 | 673 | 0.999 | no |

- **The cell's p99.9 fell a third**, 31.6 to 21.1 ms, the ranges well apart. It is the Zen1 hosts' merges'
  holds that the cell's slowest inserts waited behind, as X21's side cluster found.
- **Nothing else a client sees moved**: the rate, p50 and syncs the same, and p99 1.4% lower, a shade apart.
- **The nodes peaked 6 to 8% lower in memory**, not predicted and not attributed: by reading, a merge no longer moves
  every partition it writes into one vector to sort, nor reads its segment into one 40 MiB buffer.
- **A merge takes longer and keeps up**: a Zen1 host had a segment compacting half as often again (0.064 against
  0.042 on hyperion), but the WAL retained the same segments and synced at the same rate, so no merge fell behind.

## O192's criteria

1. Met: [`a_merge_ends_its_polls_at_its_goal`](code:shoal/tests/merge_holds.rs::a_merge_ends_its_polls_at_its_goal), a debug build's longest 0.71 ms on and 23.6 ms held.
2. Unmet: the longest poll 1.24 and 2.84 ms, past 1 ms at both depths (O214, O215).
3. Unmet: polls past 1 ms 0.126 and 0.745 of held's, not a hundredth (O214, O215).
4. Met: insert p99.9 0.501 and 0.325 of held's, the ranges apart.
5. Met: insert p99 0.917 and 0.670 of held's.
6. Met: inserts a second at 256 1.031 of held's.
7. Met: a merge job 1.164 and 1.413 times held's.
8. Met: the cell's p99.9 0.668 of side A's, the ranges apart.
9. Unmet as written: p99 and the rate held, but compacting segments rose on the Zen1 hosts (a mean of 0.064 against
   0.042 on hyperion, the ranges apart), the merge taking longer; the WAL's retained segments the same.
