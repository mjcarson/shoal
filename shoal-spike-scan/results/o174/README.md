# O174's before and after: a page's small tablets captured several to a step

## What was measured

[O174](../../../docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything)
said a scan's page reads each tablet as a walk of its own, each a capture step of its loop's second inbox. A busy
loop takes one such step every 10 ms. As decided with the user, it was measured in process before it was applied.

- **Side A** is the commit before (`6813df03`, the harness and `faults::force_idle_steps`).
- **Side B** is O174 (`13e7d83d`). A capture step of a page's tablet also captures up to 16 of the page's next small
  tablets ahead of their walks, and each of those walks starts its reads with no second-inbox step of its own.

[The predictions](predictions.md) were written before either side ran in release. The raw runs are in
`../shoal-benchmarks/shoal-spike-scan/results/o174/`: `inproc/` for the first A/B, `inproc-diag/` for the second.

**The decision rule, set with the user before either side ran.** The candidate is applied only if all three hold:

1. An archived sparse scan beside a busy loop is faster, the ranges disjoint.
2. Every idle-loop scan is no slower beyond its ranges.
3. The busy runs' foreground get p99, and the captures past 100 µs on their own cpu, are no worse.

Otherwise the result goes to the user. **The third clause failed:** the foreground's p99 rose while the archived busy
scan ran. As decided with the user, what held the gets was measured before deciding, in a second A/B. With that in
hand, the user chose to keep O174.

## How it was run

Both A/Bs ran `what_a_sparse_scan_costs` (`shoal/tests/scan_pages.rs`, ignored), and `inproc-report.py` turned the
runs into the tables.

- **The data.** An unsorted table of one row in each of 256 tablets, each row the first id met in its tablet. The
  table is scanned whole in partitions at a page's default bounds, resident, then archived after two restarts and a
  third at `memory = 1` once every row was evicted.
- **The loops.** Each state is scanned on an idle loop and on a busy one. On the busy loop every second-inbox step is
  paced as a never-idle loop paces it (`faults::force_idle_steps`), beside four tasks each keeping a get of an empty
  table in flight. A way's figure is the median of three runs.
- **The host.** Europa, release, the one shard on cpu 8 (`SHOAL_O174_EXCLUDE_CORES=0,...,7`), the client on 12 to
  14, storage on the Optane. The cpus were on their `powersave` governor, as for O185's and O186's runs. The tmdb node
  was stopped for the rounds and `reef.service` left alone.
- **The rounds.** Four a side, in the order A B B A B A A B, the data directory wiped before each.
- **The second A/B** (`b030d78b`, applied to both sides, `adaaf7fb` and `f9970847`) added four things:
  - a control of the foreground alone, half a second with no scan;
  - each run's scan cpu on its shard by part, and its merges', readers' and tasks' polls past each bound;
  - each busy run's gets' p99.9 and longest;
  - the same gets read over a fixed 6 s window holding the scan, longer than either side's scan.

## What it did ([the first A/B](inproc-report.md))

| State | Loop | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- |
| archived | busy | seconds | 2.5624 [2.5623, 2.5625] | 0.1601 [0.1600, 0.1601] | 0.062 | yes |
| archived | busy | capture steps | 256 | 16 | 0.062 | yes |
| archived | busy | foreground p99 while it ran, µs | 63.6 [63.4, 63.8] | 89.3 [80.0, 89.6] | 1.405 | yes |
| archived | busy | foreground gets a second while it ran | 86,481 [86,227, 86,618] | 83,846 [83,773, 83,910] | 0.970 | yes |
| resident | busy | seconds | 5.1233 [5.1224, 5.1235] | 2.7214 [2.7212, 2.7216] | 0.531 | yes |
| resident | busy | pages | 2 | 1 | 0.500 | yes |
| resident | busy | capture and encode steps | 256 and 256 | 16 and 256 | | yes |
| resident | busy | foreground p99 while it ran, µs | 62.9 [62.6, 63.1] | 63.0 [62.8, 63.1] | 1.001 | no |
| archived | idle | seconds | 0.0535 [0.0533, 0.0545] | 0.0539 [0.0521, 0.0554] | 1.006 | no |
| resident | idle | seconds | 0.0027 [0.0027, 0.0028] | 0.0024 [0.0024, 0.0025] | 0.897 | yes |

- **Nothing passed 100 µs.** No capture or step did so, by the wall or on its own cpu, in any way on either side.
- **Every taken tablet was read.** Side B took 240 tablets ahead a run in every way, every one read and none let go:
  256 tablets at 16 a step.
- **The rest held.** Every row was handed out once. Archive reads (256) and encode steps (256 resident) were the same
  on both sides.

## What held the gets ([the second A/B](inproc-diag-report.md))

| Archived, busy | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| foreground p99 while the scan ran, µs | 63.3 [63.1, 63.5] | 89.8 [85.5, 91.9] | 1.419 | yes |
| foreground p99.9 while the scan ran, µs | 84.7 [84.0, 85.8] | 127.7 [117.4, 135.0] | 1.508 | yes |
| foreground's longest get, µs | 242.4 [171.3, 1,158.6] | 250.0 [213.7, 268.9] | 1.031 | no |
| over 6 s holding the scan: p99, µs | 61.7 [61.5, 61.8] | 60.8 [60.4, 61.0] | 0.986 | yes |
| over 6 s holding the scan: p99.9, µs | 75.2 [75.0, 76.3] | 73.0 [72.6, 73.6] | 0.971 | yes |
| over 6 s holding the scan: gets a second | 87,543 [87,125, 87,813] | 87,326 [87,210, 87,785] | 0.998 | no |
| the scan's own cpu on its shard, ms | 4.60 [4.40, 4.64] | 3.32 [3.26, 3.42] | 0.722 | yes |
| of it, capture steps, ms | 0.41 [0.39, 0.42] | 0.14 [0.14, 0.14] | 0.335 | yes |
| of it, merges and readers, ms | 3.73 [3.57, 3.77] | 2.75 [2.69, 2.83] | 0.736 | yes |
| the scan's cpu over its own run, % | 0.2 | 2.2 | | yes |
| merges', readers' and tasks' polls past 100 µs | 0 | 0 | | no |

The foreground alone, with no scan, had a p99 of 60.0 to 60.5 µs on both sides.

**So the tail is the scan's work concentrated, not more of it.** Side B's scan spent less of its shard's cpu, 0.72
times side A's. None of its steps or polls passed 100 µs, and the longest get was the same. But it did that work in a
sixteenth of the time, 2.2% of the shard over 0.15 s against 0.2% over 2.55 s. About one get in fifty sent while it
ran landed behind one of its short polls, which is enough to move the p99 and not the median. Over one window holding
the whole scan, side B's tail was slightly lower than side A's, at the same rate.

The resident busy scan's foreground was within range on the first A/B. It came out 1.009 times on the second, disjoint
by 0.2 µs: its encode steps still pace it.

## The predictions, held or missed

1. **Held.** Side A's busy scans took 256 capture steps archived in about 2.56 s, and 256 captures and 256 encodes
   resident in about 5.12 s, the first page ending at its deadline.
2. **Held, the archived gain better than expected.**
   - Archived: 16 capture steps, as predicted. It took 0.160 s, 16 times faster where about 12 was expected, since
     its reads took less than the predicted 40 ms.
   - Resident: 16 captures and 256 encodes in 2.72 s, 1.88 times faster, in one page.
3. **Held.** The archived idle scan was within side A's range. The resident one was 0.897 times as long, disjoint,
   more than the few percent expected.
4. **Held.** Every row was handed out once, with the same archive reads and encode steps.
5. **Held in its conclusion, missed in its figure.** None of side B's steps passed 100 µs. Its capture step held its
   loop less than predicted: about 9 µs of its own cpu archived, where 30 to 55 µs were expected.
6. **Missed in its size.** The resident foreground was within range, as predicted. The archived foreground's p99 rose
   41%, where 5 to 10% was expected, and rule 3 failed. The second A/B placed it as above.
7. **Held.** Tablets taken ahead equalled those read plus those let go: 240, 240 and 0.

## What was decided

The user kept O174 (2026-12-03), with the clause that failed and why on record. O174's node marks the foreground's
p99 criterion unmet as written, with the window's figures beside it.

The resident half, a sparse resident tablet's encode step folded into its capture step, is filed as
[O205](../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions).
