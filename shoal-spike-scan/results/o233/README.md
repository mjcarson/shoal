# O233: a parked get shares its filter and keeps its lookup

[O233](../../../docs/src/appendix/optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition)
was found by O207's harness (2026-12-14), and filed earlier, argued only, as
[O12](../../../docs/src/appendix/optimizations.md#o12-to_blocked-clones-the-whole-filter-set-per-blocked-partition).
A get parks once for each partition it must read from disk. Each park copied the get for that one partition, its whole
filter with it, and each replay built or searched its filter again, since the lookup
[O207](../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row)
builds on a get's first execution was dropped when it parked.

The decision rule and the predictions were written before either side ran: [predictions.md](predictions.md). The data
is in `../shoal-benchmarks/shoal-spike-scan/results/o233/`.

## The candidate

`085e402d`:

- **The filter is shared.** `UnsortedGet`, `UnsortedExists`, `SortedGet` and `SortedExists` hold their filter as
  `Option<Arc<R::Filters>>`. It is archived inline by rkyv's `Unshare` (`#[rkyv(with = Map<Unshare>)]`), so every
  archived type and every byte on the wire stay as they were: `queries_and_intents_archive_to_frozen_bytes` passes
  unchanged, and no wire version or fingerprint moves.
  - A park's copy (`to_blocked`), a narrowed copy (`for_partitions`) and a share of a get split across shards clone a
    count.
  - The builders still take a plain filter, and the derive's conversions wrap it once.
- **The lookup is kept.**
  - `PendingGet` keeps the table's `FilterSet` beside the rows a parked get has found (`take_set`, `keep_set`).
  - A sorted exists's park keeps it beside the partitions it waits on (`ParkedExists`).
  - So every replay reads the lookup the first execution built. A first execution that built none, a get of one row,
    keeps none, and its replay searches in a line as before.
- **Dead code gone.** `UnsortedExists::to_blocked` had no caller, since an unsorted exists parks a clone of itself.
  The clone now costs a count too.

## The A/B

**Applied** (2026-12-24), all three clauses of [the rule](predictions.md#the-decision-rule) holding.

**How it ran.**

- [`what_a_parked_get_costs`](code:shoal/tests/scan_cpu.rs::what_a_parked_get_costs) (`shoal/tests/scan_cpu.rs`,
  ignored), on one shard of an unsorted table of 200,000 items, 64 B bodies.
- Europa, release, both sides built as one codegen unit, on mimalloc, the `powersave` governor.
- Side A is `e6c864aa`, the harness's commit; side B is `085e402d`, O233's.
- The shard ran on cpu 8 and the client on 12 to 14, with storage on the Optane and the tmdb node stopped;
  `reef.service` was left alone.
- Four rounds a side, A B B A B A A B. Each round's figure is its median of three runs by the shard's cpu.
- The scripts are [build-a.sh](build-a.sh), [build-b.sh](build-b.sh), [inproc.sh](inproc.sh) and
  [run-inproc.sh](run-inproc.sh). Every figure is in [the report](inproc-cgu1-report.md).

The shard's cpu in ms a get, median [least, greatest] over the rounds. A resident get names 10,000 items and never
parks; an archived get names 1,000, each read from disk, so its figure in ms is also its cost in µs a park:

| Way | A | B | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| resident, 3 titles | 3.924 [3.903, 3.939] | 3.830 [3.739, 3.955] | 0.976 | no |
| resident, 3,000 titles | 4.001 [3.859, 4.077] | 3.878 [3.852, 4.053] | 0.969 | no |
| archived, 3 titles | 9.306 [9.225, 9.380] | 9.106 [9.054, 9.173] | 0.979 | yes |
| **archived, 3,000 titles** | **46.728 [46.220, 47.719]** | **9.240 [9.156, 9.276]** | **0.198** | yes |

**The rule's three clauses.**

1. **Met.** On side B the archived gets by 3,000 titles cost 1.015 times the gets by 3, their ranges overlapping
   (9.156 to 9.276 against 9.054 to 9.173). On side A they cost 5.022 times, disjoint. This is O233's acceptance
   criterion.
2. **Met.** Side B's archived gets by 3,000 titles cost 0.198 times side A's, disjoint.
3. **Met.** No way is slower on side B. Besides the archived 3,000 titles, each way is 0.969 to 0.979 times side A by its
   shard's cpu and 0.975 to 0.980 by its wall time.

**What a park cost the long filter.** On side A a park under 3,000 titles cost its shard 37.4 µs more than under 3
(46.7 against 9.3). That covers the 3,000 strings cloned and freed for the copy, and the line search of 3,000 titles
for the replayed row (6.4 µs in O207's `what_a_lookup_costs`); they were not split. On side B it costs 0.13 µs more
(9.24 against 9.11), within the ranges. A run of twenty archived gets went from 0.940 s to 0.189 s of wall time.

**The same rows kept on both sides,** sixty a run in every way.

**Side B is cheaper even where the filter is short.** The archived gets by 3 titles cost 0.979, disjoint. Part of
that is the three strings each park no longer clones. As O207's A/B found, one codegen unit also inlines the two trees
differently, and the resident ways, which never park, moved by about as much (0.976 and 0.969, overlapping).

## Against the predictions

| | Predicted | Measured |
| --- | --- | --- |
| Archived, 3,000 titles | 0.1 to 0.35, disjoint | 0.198, disjoint |
| Archived, 3 titles | 0.95 to 1.02 | 0.979, disjoint |
| Resident, both ways | within A's ranges | 0.976 and 0.969, overlapping |
| Clause 1 on side B, 3,000 against 3 | 1.00 to 1.03 | 1.015 |
| Rows kept | sixty a run in every way | sixty |

## Not measured

- **A sorted get and a sorted exists.** Both keep their lookup the same way, but the harness's table is unsorted.
  `a_get_of_thousands_of_values_keeps_what_they_name` (`shoal/tests/filter_lookups.rs`) holds what each parked path
  keeps under 3,000 values; nothing times them. A sorted replay of a whole partition used to build the lookup again
  (about 7.4 µs at 3,000 titles, O207's build).
- **A get split across shards.** Each share now clones a count rather than the filter, but the harness runs one shard.
  Each destination still deserializes the whole filter off the wire, as
  [archive-routed requests](../../../docs/src/features/archive-routed-requests.md#limitations) record.
- **A Zen1 host.** This is an in-process A/B on europa at `powersave`, like O207's and O232's.
