# O204's before and after: a count's walk sized by its work, not its answer

[O204](../../../docs/src/appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer) asked
whether an aggregate's walk should be sized by its page's work rather than by the 1 MiB answer bound it never fills.
As decided with the user (2026-12-14), only a page that counts its rows alone, no filter and no term, walks by its work:
it holds almost nothing of what it walks, and its draw stays `read_chunk`, at most its answer bound. A sum's or a
filtered count's walk holds what it walks until it is folded, and keeps its answer bound.

[The predictions](predictions.md) were written before either side was built in release. The raw runs are in
`../shoal-benchmarks/shoal-spike-scan/results/o204/` (`inproc/`, `inproc-cgu1/`, `inproc-waits/`), each set's
report beside this page.

## How it was measured

[`what_a_count_of_small_partitions_costs`](../../../shoal/tests/scan_aggregates.rs) (ignored) writes 400,000 ticks, an
unsorted row of a `u64` key and a `u32`, packed into tablets 0 to 3, about 100,000 a tablet. Since `4337eb6e` it also
writes 44,000 sales packed into tablets 0 to 3 of their own table, about 11,000 a tablet. It reads them resident, then
archived after a restart at `memory = 1`: a rows scan of the ticks (the control), a count and a sum of the ticks, and a
count and a sum of the sales' units. Each figure is a way's median of three runs.

- **The host.** Europa, release, two shards on cpus 8 and 9 (`SHOAL_AGGREGATE_EXCLUDE_CORES=0,...,7`), the client on
  12 to 14, storage on the Optane, the `powersave` governor as for O185 to O203. The tmdb node was stopped and
  `reef.service` left alone on cpu 15.
- **Three sets**, each alternating sides with the data directory wiped before each run:

| Set | Sides | Build | Rounds | Report |
| --- | --- | --- | --- | --- |
| First | A `4337eb6e` (the harness), B `5a0f2775` (O204) | the workspace's codegen units | four a side, A B B A B A A B | [inproc-report.md](inproc-report.md) |
| One codegen unit | the same | `CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1` | four a side | [inproc-cgu1-report.md](inproc-cgu1-report.md) |
| Waits | A `babef75b` (the waits harness cherry-picked onto `4337eb6e`, never merged), B `5fad1501` | the workspace's | six a side, A B B A B A A B B A A B | [inproc-waits-report.md](inproc-waits-report.md) |

The second set was run as decided with the user, after two ways O204 does not touch moved disjointly in the first. The
third, also decided with the user, added each way's slowest run, the node's devices' waits and the merges' cpu
(`5fad1501`), after side B's archived tick count showed slow runs in both earlier sets.

## What O204 does to a count

| Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| archived tick count | walks a run | 18 | 10, 4 ended at [`AGGREGATE_WALK_LIMIT`](code:shoal-core/src/server/shard/walk.rs::AGGREGATE_WALK_LIMIT) | 0.556 | yes |
| archived tick count | pages a run | 4 | 4 | 1.000 | no |
| archived tick count | map reads a run | 183 | 176 | 0.962 | yes |
| archived tick count | seconds, first set | 0.1215 [0.121, 0.123] | 0.121 [0.119, 0.132] | 0.996 | no |
| archived tick count | seconds, one codegen unit | 0.1215 [0.120, 0.122] | 0.135 [0.120, 0.158] | 1.111 | no |
| archived tick count | seconds, waits set | 0.122 [0.120, 0.123] | 0.121 [0.118, 0.136] | 0.992 | no |
| archived tick count | slowest of three runs, waits set | 0.1305 [0.129, 0.132] | 0.1445 [0.142, 0.157] | 1.107 | yes |
| archived sales count | walks a run | 18 | 6 | 0.333 | yes |
| archived sales count | map reads a run | 30 | 19 | 0.633 | yes |
| archived sales count | seconds, first set | 0.020 [0.020, 0.021] | 0.014 [0.014, 0.014] | 0.700 | yes |
| archived sales count | seconds, one codegen unit | 0.0205 [0.020, 0.021] | 0.014 [0.013, 0.015] | 0.683 | yes |
| resident sales count | walks a run | 20 | 11, 4 ended at [`CAPTURE_KEYS_MAX`](code:shoal-core/src/server/tables/walk.rs::CAPTURE_KEYS_MAX) | 0.550 | yes |
| resident sales count | captures past 100 µs a run | 16.5 [16, 17] | 5.5 [5, 6] | 0.333 | yes |
| resident sales count | capture cpu µs each | 196.9 [194.3, 212.7] | 358.2 [347.2, 362.3] | 1.819 | yes |
| resident sales count | seconds | 0.009 | 0.009 | 1.000 | no |

Walks, pages and map reads were the same in every round of a side, in every set.

- **Every sum kept its walks**, 43 resident and 18 archived for the ticks, 21 and 18 for the sales, as did the rows
  control's 403, in every set.
- **A resident tick count's captures were unmoved**, 43 a run each of about 1,220 µs. Its captures end at 10,000
  resident keys on both sides.

## What the waits set found

Side B's archived tick count took its median time, but the slowest of its three runs was slow in every round. Each
figure below is a run's, from the waits set:

| Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| pages' takes waiting for their device's pace | 101 [99, 105] | 19.5 [9, 24] | 0.193 | yes |
| their wait, ms | 69.4 [66.8, 70.1] | 13.8 [5.4, 15.6] | 0.199 | yes |
| reads waiting for a place in flight | 0 | 0 | - | no |
| the merges' cpu, ms | 94.9 [93.7, 95.7] | 143.3 [139.4, 161.2] | 1.510 | yes |
| the pages' tasks' cpu, ms | 1.99 [1.96, 2.12] | 2.32 [2.19, 2.35] | 1.166 | yes |

**It does not wait on its device.** Its pages waited for their device's pace a fifth as often and as long.

**Its shards spend no more cpu.** The merges' cpu rose half again, so a profile of one run a side was taken:
`perf record -e cycles -F 4000 -k mono`, through `sudo -n perf record -- sudo -n -u mcarson`, every way of the
harness.

- **Total cycles: within 2%.** The restarted node's two shards (`unnamed-4` and `unnamed-5`) took 9,299 samples
  against 9,461 in their 400 heaviest symbols.
- **What fell on side B** was the per-walk work of more, smaller walks:
  - [`PendingWalk::finish`](code:shoal-core/src/server/tables/walk.rs::PendingWalk::finish)'s merge closure, −106;
  - `resolve_kept`, −76;
  - the map view's [`ArchivedWalk::try_next`](code:shoal-core/src/server/tables/walk.rs::ArchivedWalk::try_next) and its entries' collection, −97.
- **What rose on side B:**
  - `fold_piece::<RecordBytes>`, +197, for which the archived ways' reads are as many on both sides; not followed;
  - [`MergeCursor::try_next`](code:shoal-core/src/server/tables/storage/fs/index/mod.rs::MergeCursor::try_next), +71.
- **So the merge-cpu rise is mostly work that moved.** A walk of 65,536 entries plans its view inside its merge, where
  eighteen smaller walks spent it in more captures and set-ups.

**What holds side B's slowest run is not known.** It is off the shards' cpu and not a pace wait. It may be a cold
first run, a walk of 65,536 entries reading its map's runs with less overlap, but that is not shown, since the harness
prints a way's median and slowest run, not which run was slow. It is filed as
[O231](../../../docs/src/appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow).

## The predictions, held or missed

1. **Held: the archived tick count took at most 10 walks a run**, 10 against 18. Four of them ended at
   [`AGGREGATE_WALK_LIMIT`](code:shoal-core/src/server/shard/walk.rs::AGGREGATE_WALK_LIMIT), and its pages stayed 4.
2. **Held in its letter, with a tail: its time was no worse.** Its median overlapped side A's in all three sets (0.996,
   1.111 and 0.992 times), but side B's slowest run of three was 1.107 times side A's, disjoint. Its round medians
   were slow too in one of four rounds in the first set (0.132) and three of four at one codegen unit (0.135, 0.158,
   0.135), where every side-A round took 0.120 to 0.123. Filed as O231.
3. **Missed in its letter: the resident sales count took 0.55 of side A's walks**, 11 against 20, not at most half.
   Its captures end at [`CAPTURE_KEYS_MAX`](code:shoal-core/src/server/tables/walk.rs::CAPTURE_KEYS_MAX)'s 10,000 keys, not at its work. A sale stands in its capture at under 420
   bytes, not the 476 the prediction read from side A's average walk, which counted its tablets' short last walks.
   - **Each capture's own cpu rose 1.82 times, not about four.** That is the mean over its eleven captures, four of
     10,000 keys.
   - **Held: it stayed well under a tick count's 10,000-key capture**, 358 µs against 1,223 in the same runs.
   - Its captures past 100 µs fell to a third, and its time did not move.
4. **Held: the archived sales count took a third of side A's walks**, 6 against 18. Its time was 0.70 and 0.683 times
   side A's, disjoint in both builds.
5. **Missed at the workspace's codegen units, held at one: nothing else moved.**
   - **At sixteen units** the resident tick count and sum ran 0.987 and 0.980 times side A's, disjoint, with the same
     walks, pages and captures.
   - **At one unit** both overlapped (0.987, 0.997), as did every other way in every set. Their move was the build's
     layout, as O203 saw.
6. **Held: every total was every row**, counted once and summed to the client's own, in every run.
