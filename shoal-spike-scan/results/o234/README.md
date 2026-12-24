# O234: a string filter's lookup skips a row by its length

[O234](../../../docs/src/appendix/optimizations.md#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation)
was found by [O207](../o207/README.md#in-place-a-lookup-costs-more-than-in-isolation)'s A/B (2026-12-14). A title's
lookup cost a resident scan's row 29 to 42 ns, against the 10 ns `what_a_lookup_costs` had measured over archived
titles lying side by side. So a filter of 5 to about 30 strings might cost a resident scan more looked up than it did
searched in a line.

The decision rule and the predictions were written before either side ran: [predictions.md](predictions.md). The
fix, the way the line search is measured in place and the shape of the titles were decided with the user
(2026-12-24). The data is in `../shoal-benchmarks/shoal-spike-scan/results/o234/`.

## The cause, placed

**A lookup read every row's title; the line search reads it only for a value of its length.** A resident row's
title is an allocation of its own, apart from the row. The lookup hashed it, so it read those bytes for every row.
The derive's line search compares a row's length with each value's first, and reads its bytes only for a value of
the same length.

**In place** ([`what_a_title_lookup_costs`](code:shoal/tests/scan_cpu.rs::what_a_title_lookup_costs), one run of
three a way at the harness's commit `eabed140`, release at one codegen unit, mimalloc, the shard on cpu 8, the tmdb
node running; `placement-A.txt`). The items look their titles up past 4; the line items, the same rows under a
title of a type the derive never looks up, search. The items' cost a row less the line items':

| Titles | Of lengths the rows lack | Of the rows' lengths |
| --- | --- | --- |
| 3 (both search) | 0.2 ns | 0.8 ns |
| 5 | **37.2 ns** | 5.2 ns |
| 10 | **36.9 ns** | −6.8 ns |
| 20 | **33.4 ns** | −13.4 ns |
| 30 | **36.0 ns** | −12.2 ns |

- **By titles of lengths the rows lack,** the line search compares lengths alone, and the lookup cost 33 to 37 ns a
  row more. That is the read of the title and its hash.
- **By titles of the rows' lengths,** both read the title. The line search then compares it with each value of its
  length, about half of the absent ones. So the lookup is dearer by 5 titles and cheaper from 10.
- **By 3 titles both tables search,** and cost alike: the twin table costs what the items do.
- **The read itself.** By 5 titles the line items cost 0.87 ms a page more by titles of the rows' lengths than by
  lengths they lack, 35 ns a row: the cost of reading a resident title, inside the 29 to 42 ns O207 measured.

**In isolation** (`what_a_resident_lookup_costs`, `shoal-proto/src/shared/filters.rs`, ignored): 200,000 boxed
rows whose titles were allocated apart from them, read in a scattered order, `taskset -c 8`, the median of five runs
(`resident-lookup-A.txt`). Here the titles fit in the cpu's last level cache, so a title's read costs about 4 ns,
not 35. But the shape is the same: a lookup cost 13 to 19 ns a row whatever its titles' lengths, and a line search of
titles of a length the rows lack 5 to 15 ns through 32 values.

## The candidate

`df25f986`:

- **A lookup knows its values' lengths.** [`Lookup`](code:shoal-proto/src/shared/filters.rs::Lookup) keeps a mask,
  a bit a length under 63 and the top bit shared by every length past it.
- **A row of a length no value has is passed over before its hash.** `holds` and `holds_archived` test the row's
  length's bit first, for a type whose
  [`LookedUp::BY_LENGTH`](code:shoal-proto/src/shared/filters.rs::LookedUp) is true: `String` alone. An integer's
  test compiles away.
- **Nothing a match needs is skipped.** Equal strings have equal lengths, so the mask never drops a match, and a long
  row shares the top bit with every long value and goes on to its hash.

## The cut-over

`what_a_resident_lookup_costs` at the candidate, ns a row, the median of five runs, beside the harness's commit
(`resident-lookup-B.txt`, `resident-lookup-A.txt`). The line search is the same code on both sides, so its column is
side A's:

| Values | Rows' length: line | lookup, A | lookup, B | Length lacked: line | lookup, A | lookup, B |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 9.06 | 14.36 | 14.78 | 4.96 | 14.00 | 2.76 |
| 2 | 10.91 | 16.56 | 16.77 | 5.97 | 15.97 | 3.09 |
| 3 | 12.03 | 13.85 | 14.23 | 6.60 | 14.69 | 3.32 |
| 4 | 12.84 | 17.44 | 19.04 | 7.41 | 17.53 | 3.34 |
| 5 | 14.38 | 14.04 | 14.39 | 7.78 | 13.50 | 2.70 |
| 6 | 17.58 | 15.46 | 15.65 | 8.41 | 14.52 | 2.72 |
| 8 | 20.38 | 18.39 | 18.62 | 8.72 | 17.78 | 2.81 |
| 10 | 23.99 | 12.94 | 13.08 | 9.01 | 13.22 | 2.86 |
| 12 | 28.13 | 14.37 | 14.88 | 9.43 | 15.49 | 3.27 |
| 16 | 37.00 | 18.05 | 18.03 | 10.58 | 18.18 | 2.84 |
| 20 | 42.30 | 13.26 | 13.79 | 11.51 | 13.05 | 2.96 |
| 24 | 49.76 | 14.82 | 15.08 | 12.62 | 14.61 | 3.17 |
| 32 | 64.37 | 19.16 | 19.42 | 14.68 | 17.55 | 2.86 |
| 256 | 500.49 | 20.40 | 21.78 | 55.74 | 19.01 | 3.20 |
| 3,000 | 5835.12 | 19.41 | 20.54 | 624.81 | 16.84 | 3.45 |

- **Titles of a length the rows lack:** a lookup costs 2.7 to 3.5 ns a row at every count, its mask passing over
  every row, where it cost 13 to 19.
- **Titles of the rows' length:** the line search is faster through 4 values, the two alike at 5 (14.53 against
  14.39), and the lookup faster from 6.
- **So `String::LISTED_MOST` stays 4.** `what_a_lookup_costs`, over archived titles, agreed at the candidate: a line
  search 9.07 ns at 4 values against a lookup's 13.47, and 13.35 against 11.52 at 6.
- **Found on the way:** the lookup is 4 to 5 ns dearer at 4, 8, 16, 32 and 256 values than beside them. Its table is
  twice its values rounded up to a power of two, so at a power of two it is half full. A probe that misses passes more
  values of the row's length, each confirmed by `==`. Filed as
  [O249](../../../docs/src/appendix/optimizations.md#o249-a-lookup-of-a-power-of-two-values-probes-a-table-half-full).

## The A/B

**Applied** (2026-12-24), by the user's decision. Clauses 1 and 2 of [the rule](predictions.md#the-decision-rule)
held; clause 3 did not as written, on four ways the candidate does not reach (below).

**How it ran.**

- [`what_a_title_lookup_costs`](code:shoal/tests/scan_cpu.rs::what_a_title_lookup_costs), then
  [`what_a_spec_costs`](code:shoal/tests/scan_cpu.rs::what_a_spec_costs) on a node of its own, each round.
- Europa, release, both sides built as one codegen unit, on mimalloc.
- Side A is `eabed140`, the harness's commit; side B is `df25f986`, O234's.
- The shard ran on cpu 8 and the client on 12 to 14, with storage on the Optane and the tmdb node stopped;
  `reef.service` was left alone.
- Four rounds a side, A B B A B A A B. Each round's figure is its median of three runs by the shard's cpu.
- The scripts are [build-a.sh](build-a.sh), [build-b.sh](build-b.sh), [inproc.sh](inproc.sh) and
  [run-inproc.sh](run-inproc.sh). Every figure is in [the report](inproc-cgu1-report.md).

A filtered scan of the 200,000 rows is 8 pages of 25,000. The shard's cpu, in ms a page, median [least, greatest]
over the rounds.

**Looked up against searched, on side B** (clause 1):

| Titles | Shape | Items | Line items | Items/line |
| --- | --- | --- | --- | --- |
| 5 | rows' lengths | 14.502 [14.449, 15.389] | 14.333 [14.317, 15.218] | 1.012 |
| 5 | lengths lacked | 13.516 [13.475, 13.899] | 13.459 [13.439, 13.888] | 1.004 |
| 10 | rows' lengths | 14.508 [14.444, 15.395] | 14.526 [14.513, 15.464] | 0.999 |
| 10 | lengths lacked | 13.521 [13.485, 13.890] | 13.485 [13.467, 13.899] | 1.003 |
| 20 | rows' lengths | 14.524 [14.482, 15.430] | 14.755 [14.740, 15.697] | 0.984 |
| 20 | lengths lacked | 13.527 [13.473, 13.878] | 13.530 [13.503, 13.939] | 1.000 |

On side A the items by titles of lengths the rows lack cost 1.070 to 1.077 times the line items at every count past
3, each disjoint.

**The items, side against side:**

| Way | A | B | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| 5 titles, lengths lacked | 14.389 [14.138, 14.847] | 13.516 [13.475, 13.899] | 0.939 | yes |
| **10 titles, lengths lacked** | **14.391 [14.132, 14.594]** | **13.521 [13.485, 13.890]** | **0.940** | yes |
| **20 titles, lengths lacked** | **14.383 [14.130, 15.038]** | **13.527 [13.473, 13.878]** | **0.941** | yes |
| 30 titles, lengths lacked | 14.723 [14.301, 15.058] | 13.571 [13.490, 13.892] | 0.922 | yes |
| 5 to 30 titles, rows' lengths | | | 1.005 to 1.012 | no |

**O207's ways** (`what_a_spec_costs`):

| Way | A | B | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| 30 titles | 14.231 [14.189, 14.281] | 13.957 [13.853, 14.103] | 0.981 | yes |
| 300 titles | 14.064 [13.975, 14.086] | 13.876 [13.800, 13.995] | 0.987 | no |
| 3,000 titles | 14.368 [14.319, 14.385] | 14.152 [14.062, 14.574] | 0.985 | no |
| gets, 3,000 titles (ms a get) | 4.042 [4.024, 4.061] | 3.978 [3.956, 3.984] | 0.984 | yes |
| 3 titles, 10,000 kinds, one kind, O176's ways, no filter, gets by 3 titles | | | 0.988 to 1.026 | one kind with 300 titles, higher |

**The rule's three clauses.**

1. **Met.** On side B, by 5, 10 and 20 titles of each shape, the items' ranges overlap the line items'. By 5 titles of
   the rows' lengths the items' median is 1.2% over, about the 5 ns a row the placement found: a hash where the line
   search compares one value's bytes. Its ranges overlap because round 2 ran high on every way.
2. **Met.** By 10 and 20 titles of lengths the rows lack, side B's items cost 0.940 and 0.941 times side A's, disjoint.
3. **Not met as written.** Four ways are slower on side B beyond side A's ranges, by the shard's cpu and by wall time:
   - the line items by 3 titles of the rows' lengths, 1.007;
   - the items by 3 titles of the rows' lengths, 1.009 (wall time overlapping);
   - the line items by 5 titles of lengths the rows lack, 1.006;
   - `what_a_spec_costs`'s one kind with 300 titles, 1.006.

   None of the four runs the mask. A line item's title is never looked up, 3 titles are searched on both sides, and
   one kind with 300 titles looks a title up for one row in a hundred. Round 2 (side B) ran 0.3 to 0.9 ms a page high
   on every way, which put side B's greatest past side A's; without it the ways the candidate does not reach are
   about 0.5% higher on side B. This is the build's own effect, which moved every way 1.5 to 2% the other way in
   O207's A/B and 2 to 3% in O233's. The user applied the candidate on that reading (2026-12-24).

**The same pages, 8 a scan, and the same 3 rows kept a way, on both sides.**

## Against the predictions

| | Predicted | Measured |
| --- | --- | --- |
| A: 3 titles, items against line items | overlapping | 1.002 and 0.999, overlapping |
| A: lengths lacked, items over line items | 0.5 to 1.0 ms a page, disjoint | 0.95 to 1.05 ms, disjoint |
| A: rows' lengths, items over line items | 0 to 0.2 ms by 5, alike by 10, lower by 20 and 30 | 0.20, −0.02, −0.19, −0.53 ms, all overlapping |
| B/A: items, lengths lacked | 0.94 to 0.97, disjoint | 0.922 to 0.941, disjoint |
| B/A: items, rows' lengths | within A's ranges | 1.005 to 1.012, overlapping |
| B/A: line items and 3 titles | within A's ranges, or 1 to 2% lower | 0.993 to 1.015, three disjoint **higher** |
| B/A: O207's 30, 300, 3,000 titles | about 0.97, disjoint | 0.981 to 0.987, one disjoint |
| B/A: gets by 3,000 titles | 0.92 to 1.0 | 0.984, disjoint |
| B/A: O207's other ways | within A's ranges | 0.988 to 1.026; one kind with 300 titles disjoint higher |
| Clause 1, lengths lacked | items at or below line items | 1.000 to 1.004, overlapping |
| Clause 1, rows' lengths by 5 | up to 0.15 ms over, unless the cut-over moved | 0.17 ms over, overlapping; the cut-over stayed 4 |
