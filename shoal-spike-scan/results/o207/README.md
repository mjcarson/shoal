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
- **A lookup holds positions.** A `Lookup` is an open addressed table of positions in the filter's own values, at
  least twice their count. It clones and borrows nothing.
  - A string is hashed by gxhash and an integer by a multiply, and the archived form hashes alike.
  - A match is confirmed by the line search's own `==`.
- **Built once.**
  - A scan builds the set once a page, beside its spec (`HeldSpec`).
  - A get builds it once on each shard it reaches (`filter_set_for`).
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
