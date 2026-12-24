# O207: a filter of many values looked up, not searched in a line

[O207](../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row)
was found by reading while O176's harness was built. A table's filter holds every value each of its fields may
take, and the derive matched a row against them by a line search, so a scan or a get under a filter of thousands
of values compared every row with every one.

The decision rule and the predictions were written before either side ran: [predictions.md](predictions.md).
Scans, gets and conditions are in scope, and the A/B runs on mimalloc alone, as decided with the user
(2026-12-14). The data is in `../shoal-benchmarks/shoal-spike-scan/results/o207/`.

## The candidate

- **A set beside each filter.** The derive gives each table a `{Row}FilterSet`. It holds an `Option<Lookup>` for
  each filter field of a type the derive knows by name: `String` and the integer primitives
  (`shoal-proto/src/shared/filters.rs`).
- **A lookup holds positions.** A [`Lookup`](code:shoal-proto/src/shared/filters.rs::Lookup) is an open addressed table of positions in the filter's own values, at
  least twice their count. It clones and borrows nothing.
  - A string is hashed by gxhash and an integer by a multiply, and the archived form hashes alike.
  - A match is confirmed by the line search's own `==`.
- **Built once.**
  - A scan builds the set once a page, beside its spec ([`HeldSpec`](code:shoal-core/src/server/tables/walk/spec.rs::HeldSpec)).
  - A get builds it once on each shard it reaches ([`filter_set_for`](code:shoal-core/src/server/tables/partitions.rs::filter_set_for)).
  - A get of one row, an unsorted exists and a conditional write judge one row, so they keep the line search.

## The cut-over

`what_a_lookup_costs` (`shoal-proto/src/shared/filters.rs`, ignored) times a line search and a lookup over 100,000
archived rows that match no value, which is a line search's worst case, and a lookup's build.

- **Conditions.** Release, `taskset -c 8` on europa, 2026-12-14. Each figure is the median of five runs, in ns a row
  for the searches and ns a value for the build.
- **The rows.** The titles are `item 100000` to `item 199999`, eleven bytes like the harness's, and the values are
  of the same length.
- **Raw data.** The run is `cut-over.txt` in the data directory.

| Values | Titles: line | Titles: lookup | Titles: build a value | `u32`: line | `u32`: lookup | `u32`: build a value | `u64`: line | `u64`: lookup |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 2.20 | 8.44 | 8.25 | 0.39 | 0.71 | 6.91 | 0.31 | 0.82 |
| 2 | 4.13 | 10.69 | 5.06 | 0.60 | 0.90 | 3.85 | 0.52 | 0.93 |
| 3 | 6.09 | 8.41 | 3.95 | 0.80 | 0.75 | 2.67 | 0.74 | 0.80 |
| 4 | 8.06 | 11.80 | 3.37 | 1.02 | 0.78 | 2.35 | 0.96 | 0.92 |
| 6 | 12.82 | 9.99 | 3.66 | 1.54 | 0.71 | 1.52 | 1.39 | 0.81 |
| 8 | 17.79 | 12.24 | 3.38 | 1.99 | 0.70 | 1.28 | 1.84 | 0.89 |
| 12 | 26.40 | 8.73 | 3.41 | 2.97 | 0.85 | 1.75 | 2.71 | 0.83 |
| 16 | 34.93 | 11.82 | 3.10 | 3.96 | 0.96 | 1.41 | 3.59 | 0.94 |
| 32 | 69.17 | 12.90 | 2.52 | 8.41 | 0.89 | 0.98 | 7.63 | 0.90 |
| 64 | 137.84 | 13.75 | 2.20 | 16.18 | 0.92 | 0.81 | 14.57 | 0.95 |
| 256 | 551.98 | 13.58 | 2.11 | 66.06 | 0.89 | 0.69 | 58.79 | 0.94 |
| 3,000 | 6447.24 | 10.55 | 2.46 | 746.21 | 0.77 | 0.66 | 652.37 | 0.83 |
| 15,000 | 32335.28 | 14.63 | 3.68 | 3804.20 | 0.88 | 0.71 | 3253.23 | 0.87 |

- **Titles.** A line search costs about 2 ns a value, and a lookup 8 to 14 ns a row whatever the count. The line
  search is faster through 4 values and slower from 6, so a string's `LISTED_MOST` is 4.
- **Integers.** A line search costs about 0.25 ns a value, and a lookup 0.7 to 0.95 ns a row. The line search is
  faster through 2 values, so an integer's `LISTED_MOST` is 2; `u128` and the pointer sized integers take it
  unmeasured.
- **The build.** About 2.5 ns a title and 0.7 ns an integer. Built for one row it costs a little more than the line
  search it replaces, which is why a get of one row, an unsorted exists and a condition never build one.

## The A/B

**Applied** (2026-12-14), all three clauses of [the rule](predictions.md#the-decision-rule) holding.

**How it ran.**

- [`what_a_spec_costs`](code:shoal/tests/scan_cpu.rs::what_a_spec_costs) (`shoal/tests/scan_cpu.rs`, ignored) on europa, in release, both sides built as one codegen
  unit, on mimalloc.
- Side A is `eae75aec`, the harness's commit; side B is `bf6f1e9b`, O207's.
- The shard ran on cpu 8 and the client on 12 to 14, with storage on the Optane and the tmdb node stopped.
- Four rounds a side, A B B A B A A B. Each round's figure is its median of three runs by the shard's cpu.
- The scripts are [build-a.sh](build-a.sh), [build-b.sh](build-b.sh), [inproc.sh](inproc.sh) and
  [run-inproc.sh](run-inproc.sh). Every figure is in [the report](inproc-cgu1-report.md).

A filtered scan of the 200,000 items is 8 pages, so its page holds 25,000 rows. The shard's cpu, in ms a page, or a
get for the get ways, as median [least, greatest] over the rounds:

| Way | A | B | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| 3 titles alone | 14.793 [14.752, 14.827] | 14.559 [14.507, 14.603] | 0.984 | yes |
| 30 titles alone | 15.730 [15.687, 16.149] | 15.529 [15.501, 15.951] | 0.987 | no |
| 300 titles alone | 23.034 [22.753, 23.364] | 15.293 [15.237, 15.357] | 0.664 | yes |
| **3,000 titles alone** | **102.683 [100.783, 105.031]** | **15.612 [15.570, 15.662]** | **0.152** | yes |
| 10,000 kinds | 67.897 [67.804, 67.998] | 14.838 [14.737, 14.969] | 0.219 | yes |
| one kind | 15.027 [14.950, 15.205] | 14.753 [14.695, 14.778] | 0.982 | yes |
| one kind, 300 titles | 14.959 [14.874, 15.441] | 14.629 [14.608, 14.643] | 0.978 | yes |
| one kind, 3,000 titles | 15.633 [15.581, 15.644] | 14.797 [14.742, 14.906] | 0.947 | yes |
| aggregate, one kind, 3,000 titles | 22.280 [22.102, 22.573] | 21.852 [21.793, 21.927] | 0.981 | yes |
| no filter (201 pages) | 0.905 [0.902, 0.916] | 0.890 [0.878, 0.894] | 0.983 | yes |
| gets by 3 titles | 3.919 [3.909, 3.932] | 3.737 [3.727, 3.859] | 0.953 | yes |
| gets by 3,000 titles | 10.556 [10.526, 10.578] | 4.074 [4.032, 4.106] | 0.386 | yes |

**The rule's three clauses.**

1. **Met.** 3,000 titles alone cost side B 0.152 times side A, the ranges disjoint.
2. **Met.** No way is slower on side B, by its shard's cpu or its wall time. Every way is 0.947 to 0.987 times side
   A, disjoint but for 30 titles alone, which overlaps, and so is each wall time.
3. **Met.** Against a short filter, by the medians:

| Long | Short | A | B |
| --- | --- | --- | --- |
| 3,000 titles alone | 3 titles alone | 6.941 | **1.072** |
| 300 titles alone | 3 titles alone | 1.557 | 1.050 |
| 30 titles alone | 3 titles alone | 1.063 | 1.067 |
| 10,000 kinds | one kind | 4.518 | **1.006** |
| gets by 3,000 titles | gets by 3 titles | 2.693 | 1.090 |

**The same pages, walks and specs read on both sides,** and the same spec bytes.

**Side B is cheaper even where it changes nothing.** No filter costs 0.983 and 3 titles alone, whose filter is still
searched in a line, 0.984, each disjoint. One codegen unit inlines the two trees differently, as O176's A/B found. So
about 1.5 to 2% of every way's gain is the build, not the lookup.

## Against the predictions

| | Predicted | Measured |
| --- | --- | --- |
| 3,000 titles alone | 0.05 to 0.2 | 0.152 |
| 300 titles alone | 0.3 to 0.7 | 0.664 |
| 30 titles alone | 0.8 to 1.0 | 0.987 |
| 3 titles alone | within A's ranges | 0.984, disjoint: the build |
| 10,000 kinds | 0.2 to 0.6 | 0.219 |
| O176's five ways | within A's ranges | 0.947 to 0.983, disjoint: the build, and the 3,000-title way's lookup |
| gets by 3,000 titles | 0.05 to 0.3 | **0.386**: a get still reads its 3,000-title filter off the wire every time |
| gets by 3 titles | within A's ranges | 0.953, disjoint: the build |
| Long against short on B | 1.00 to 1.08 | 1.072 and 1.006; the gets 1.090 |

## In place, a lookup costs more than in isolation

`what_a_lookup_costs` measured a lookup at about 10 ns a row over archived titles that lie side by side. In the
scan it costs more:

- **Side B against its own 3 titles:** 30, 300 and 3,000 titles alone, each looked up, cost its shard 7.7, 5.8 and
  8.4 ms more a scan of 200,000 rows. That is 29 to 42 ns a row.
- **In the loop's steps,** where every resident row is held to the filter (`held_row`):
  - side A: 32.7 ms for 3 titles, 39.8 for 30, 678 for 3,000;
  - side B: 31.2, 38.8 and 38.9.
- **At 30 titles** a lookup costs about what a line search of 30 does in place (0.987, overlapping, against the
  build's 0.984).

**Not placed.** The likely cause is the row's own bytes. A resident row's title is an allocation of its own, which a
lookup reads to hash for every row. A line search skips it by length whenever no value has the row's length, and the
3 titles here are shorter than most rows'.

If so, the cut-over of 4 set in isolation is low for resident rows whose titles no value's length matches, and a
lookup could skip by length as a line search does. Filed as
[O234](../../../docs/src/appendix/optimizations.md#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation).
It slowed no way of this harness.

**Placed by O234** (2026-12-24, [its record](../o234/README.md#the-cause-placed)). It was the row's bytes: a resident
title read for its hash costs about 35 ns a row, which a line search pays only for a value of the row's length. Since
O234 a string's lookup passes over a row of a length none of its values has before hashing it, and the cut-over,
measured again over resident rows, stays 4.
