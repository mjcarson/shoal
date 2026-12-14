# O205's before and after: a capture step encodes its small tablets' planned partitions

[O205](../../../docs/src/appendix/optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions)
was the half O174 left. O174 took a scan page's small tablets several to a capture step, but each resident tablet still
took an encode step of its own in the loop's second inbox, which a busy loop takes one every 10 ms. As decided with the
user, it was measured in process before it was applied, as O174 was.

- **Side A** is the commit before, with O205's predictions (`e6589754`); its code is O204's last (`a2d4aa46`).
- **Side B** is O205 (`4c19c07c`). After its captures, a capture step encodes the planned partitions of its own small
  tablet and of each tablet it took ahead, within one encode step's room summed over the step, and holds the answers
  for their walks' merges. Those of the tablets taken ahead are drawn for at the step.

[The predictions](predictions.md) were written before either side was built. The raw runs are in
`../shoal-benchmarks/shoal-spike-scan/results/o205/` (`inproc/`, `inproc-cgu1/`), each set's report beside this page.

**The decision rule, set with the user before either side ran.** The candidate is applied only if all three hold:

1. A resident scan of the sparse table beside a busy loop is faster than side A, the ranges disjoint.
2. No scan on an idle loop is slower than side A beyond its ranges.
3. No more capture steps or polls past 100 µs than side A, and the foreground's get p99 over the fixed 6 s window
   holding the busy scan no worse than side A's beyond its ranges.

Otherwise the result goes to the user. **In the first set the second clause failed by its letter**: the archived idle
scan, which O205's code returns from at its first check, ran 1.036 times side A's, disjoint. As decided with the user,
both sides were built again at one codegen unit and run again, to be applied if it overlapped there. It did, and every
other clause held again, so O205 is applied.

## How it was run

Both sets ran [`what_a_sparse_scan_costs`](../../../shoal/tests/scan_pages.rs) (ignored), as O174 ran it, and
`inproc-report.py` (O174's, with the partitions a capture step encoded) turned the runs into the tables.

- **The data.** An unsorted table of one row in each of 256 tablets, scanned whole in partitions at a page's default
  bounds: resident, then archived after two restarts and a third at `memory = 1` once every row was evicted.
- **The loops.** Each state on an idle loop and on a busy one: every second-inbox step paced as a never-idle loop's
  ([`faults::force_idle_steps`](code:shoal-core/src/server/faults.rs::force_idle_steps)), beside four tasks each keeping a get in flight, its gets read over the scan's own run
  and over a fixed 6 s window holding it. A control of the foreground alone first.
- **The host.** Europa, release, the one shard on cpu 8 (`SHOAL_O174_EXCLUDE_CORES=0,...,7`), the client on 12 to 14,
  storage on the Optane, the `powersave` governor as for O174 and O204. The tmdb node was stopped for the rounds and
  started after, and `reef.service` left alone on cpu 15.
- **Two sets**, each four rounds a side in the order A B B A B A A B, the data directory wiped before each run, a
  round's figure its median of three runs:

| Set | Build | Report |
| --- | --- | --- |
| First | the workspace's codegen units (`build.sh`, `inproc.sh`) | [inproc-report.md](inproc-report.md) |
| One codegen unit | `CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1` (`build-cgu1.sh`, `inproc-cgu1.sh`) | [inproc-cgu1-report.md](inproc-cgu1-report.md) |

## What it did

Each figure is a side's median over its rounds and its range.

| State | Loop | Figure | Set | A | B | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- | --- |
| resident | busy | seconds | first | 2.7142 [2.7140, 2.7143] | 0.1507 [0.1506, 0.1507] | 0.056 | yes |
| resident | busy | seconds | one unit | 2.7140 [2.7140, 2.7142] | 0.1506 [0.1506, 0.1507] | 0.056 | yes |
| resident | busy | capture and encode steps | both | 16 and 256 | 16 and 0 | | yes |
| resident | busy | partitions its capture steps encoded | both | none counted | 256 | | |
| resident | busy | foreground p99 over the 6 s window, µs | first | 62.1 [62.0, 62.6] | 61.1 [60.7, 61.2] | 0.985 | yes |
| resident | busy | foreground p99 over the 6 s window, µs | one unit | 61.0 [60.6, 61.1] | 59.9 [59.8, 60.3] | 0.982 | yes |
| resident | busy | foreground p99 while it ran, µs | first | 63.5 [63.4, 64.0] | 67.1 [65.5, 71.0] | 1.058 | yes |
| resident | busy | foreground p99.9 while it ran, µs | first | 75.3 [74.8, 77.3] | 178.4 [175.1, 182.0] | 2.368 | yes |
| resident | busy | the scan's own cpu on its shard, ms | first | 2.26 [2.16, 2.33] | 1.00 [0.95, 1.01] | 0.441 | yes |
| resident | busy | a capture step's own cpu, µs | first | 13.2 [9.9, 14.0] | 18.2 [16.1, 18.6] | 1.381 | yes |
| resident | idle | seconds | first | 0.00243 [0.00239, 0.00247] | 0.00169 [0.00165, 0.00172] | 0.697 | yes |
| resident | idle | seconds | one unit | 0.00245 [0.00239, 0.00248] | 0.00165 [0.00163, 0.00165] | 0.674 | yes |
| archived | idle | seconds | first | 0.00237 [0.00235, 0.00239] | 0.00245 [0.00244, 0.00248] | 1.036 | yes |
| archived | idle | seconds | one unit | 0.00238 [0.00235, 0.00241] | 0.00240 [0.00235, 0.00243] | 1.010 | no |
| archived | idle | the scan's own cpu on its shard, ms | one unit | 1.56 [1.52, 1.66] | 1.56 [1.53, 1.59] | 0.994 | no |
| archived | busy | seconds | first | 0.1505 [0.1505, 0.1505] | 0.1505 [0.1505, 0.1505] | 1.000 | no |
| archived | busy | the scan's own cpu on its shard, ms | first | 1.78 [1.73, 1.83] | 1.85 [1.85, 1.94] | 1.040 | yes |
| archived | busy | the scan's own cpu on its shard, ms | one unit | 1.76 [1.74, 1.84] | 1.77 [1.75, 1.79] | 1.004 | no |

No capture step, encode step, merge, reader or task poll passed 100 µs on either side in either set, by the wall or on
its own cpu, and every tablet taken ahead was read (240 a run).

## How the predictions held

1. **Side A repeated O174's side B**: 2.714 s resident busy against O174's 2.7214, 16 capture steps and 256 encode
   steps; archived busy 0.1505 s against 0.1601. Held.
2. **Side B's resident busy scan took 16 steps and 0.151 s**, every one of its 256 partitions encoded by a capture
   step, 0.056 times side A's. Held, and rule 1 with it.
3. **Archived unchanged.** Its time and steps held, but in the first set its idle scan ran 1.036 times side A's and
   its busy scan's cpu 1.040 times, both disjoint, on a path where O205's code returns at its first check. At one
   codegen unit both overlapped (1.010 and 1.004), so they were the build's layout, as O204 found of its controls.
4. **The idle runs.** The resident idle scan fell to 0.697 and 0.674 times, its 256 encode steps' messages and
   dispatches gone, more than predicted ("a little below"). Rule 2 failed by its letter in the first set on the
   archived scan only, and held at one codegen unit.
5. **The capture steps held their loop longer** by their encodes, 13.2 µs of their own cpu to 18.2 a step, about
   0.3 µs a partition, none near 100 µs. Held.
6. **The foreground.** Over the scan's own run its p99 rose 1.058 times and its p99.9 2.37 times, the same work in an
   eighteenth of the time beside the gets, as O174's archived scan's did. Over the 6 s window it fell, 0.985 and
   0.982 times, disjoint. Held, and rule 3 with it, judged over the window.
7. **Every run handed out every row once**, and every tablet taken ahead was read. Held.
