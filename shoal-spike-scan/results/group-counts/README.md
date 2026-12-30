# What a count by group costs

[F191](../../../docs/src/features/grouped-aggregates.md) and [F194](../../../docs/src/features/group-by-several-fields.md) were built on jove, which is no lab host,
and measured here on 2026-12-25. [The predictions](predictions.md) were written before any release build. The raw runs are in
`../shoal-benchmarks/shoal-spike-scan/results/group-counts/`, and [the report](report.md) reads them side against side. The pairs' directories there, and the scripts' arms, keep the names they
were run under, `f175` and `f178`: the features are F191 and F194 since ShoalCtlImprovements' numbers moved, as it was put onto
ScanSupport (2026-12-30).

## How it was measured

- **The host.** titan (Ryzen V1756B, Zen1), in process: two shards on cpus 2 and 4, the client on 6 and 7, storage on the 970 EVO under `/opt/shoal`, the
  `performance` governor, its tmdb node stopped.
- **The builds.** Release test binaries for `znver1` at one codegen unit ([build.sh](build.sh)), each side in a target dir of its own.
- **The pairs.**

| Pair | A | B | Timing |
| --- | --- | --- | --- |
| F191 | `2dabdb1d` | `f0f6f190` | [`what_an_aggregate_costs_beside_a_scan_of_rows`](code:shoal/tests/scan_aggregates.rs::what_an_aggregate_costs_beside_a_scan_of_rows) (`scan_aggregates.rs`), 200,000 sales and 100,000 readings |
| F194 | `d416b23d` | `2a21af9d` | [`what_a_count_by_group_costs`](code:shoal/tests/scan_groups.rs::what_a_count_by_group_costs) (`scan_groups.rs`), 200,000 visits and 100,000 events, the same patch on both sides (`harness.patch` beside the runs) |

- **The rounds.** Six a side in the order A B B A A B B A A B B A, the data directory wiped before each, a round's figure the median of three runs. Each pair was then
  run again whole, B first.
- **Why each was run again.** F194's because two ways were slower with disjoint ranges, which the predictions had said beforehand. F191's was not called for by that rule: its
  archived sorted count overlapped through one round of side A's alone (1.149 times), and it is what the criterion judges. In the second set it ran 0.977 times.

## What came of the predictions

1. **Held: F191's plain ways do not move.** Every one overlaps in both sets.
2. **Missed in part: F194's group by one field.** Over the unsorted table, by integers, strings and uuids, it overlaps in both sets. The sorted table's group by strings was slower,
   disjointly, in both (1.026 and 1.030 times, resident), and so was the exact distinct count (1.038 and 1.058). Filed as
   [O258](../../../docs/src/appendix/optimizations.md#o258-a-group-by-one-field-a-few-percent-slower-since-it-may-be-by-several).
3. **Held resident, missed archived: a group by few values within 1.25 times a sum.** 1.05 and 1.06 times resident, 1.63 to 1.65 archived.
4. **Held resident, missed archived: a group by many values at least 1.5 times one by few.** 1.55 and 1.52 times resident, 1.39 archived, in 24 pages against 10.
5. **Held resident: an exact distinct count costs no more than the group by its field**, 0.88 and 0.91 times it. Archived the two are the same, 1.01 times. The estimate
   costs less than the exact count everywhere.
6. **Held: two fields within 1.25 times one**, 1.07 to 1.13 times.
7. **Missed: archived, a group is not nearer a sum but further from one.** It makes 969 archive reads a run where the sum makes 291, for the same rows. Filed as
   [O257](../../../docs/src/appendix/optimizations.md#o257-an-archived-group-reads-in-walks-cut-by-groups-it-never-makes).

## What to know before running it again

- **Never build two sides into one target dir.** The first build did, and the second side's binary was the first's, byte for byte: cargo names a workspace's crates by their
  path inside it, and judges them by file times. `build.sh` now refuses two sides with one digest.
- **etcd was restarting on titan throughout** (its peers are gone; a restart about every 100 s). It fell on both sides and was left alone.
- **`status` was not read after the runs.** titan's node was seen active and winning elections with a quorum.
