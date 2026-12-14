# O207's A/B: a filter of many values looked up, not searched in a line

Written 2026-12-14, before the candidate was built, and before either side ran in release.

## What is being tested

[O207](../../../docs/src/appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row)
was found by reading while building O176's harness.

**The tree today (side A).**

- **A filter holds every value its field may take.** Each `#[shoal(filter)]` field of a table's filter is an
  `Option<Vec<T>>`, and the derive matches a row against it by a line search (`filter_vals.iter().any(..)` in
  `is_filtered` and `is_filtered_archived`).
- **A long filter is searched for every row.** A scan's spec holds up to 64 KiB, about 3,000 short titles or 15,000
  integers. A scan whose filter names that many compares every row it reads against every one of them, and so does
  a get.

Side A is the commit with the harness's new ways and no change to any path.

**The candidate (side B).**

- **Looked up past a cut-over.** A filter field of a type the derive knows by name (`String` and the integer
  primitives) holds its values for lookup once they are more than its type's cut-over. The lookup is an
  open-addressed table of their positions, hashed once.
- **Built once.** A scan builds it once a page, when its spec is read (O176). A get builds it once on each shard it
  reaches.
- **One row, one line search.** A conditional write and an unsorted exists judge one row, so they keep the line
  search.

The cut-over is measured before side B is committed (`what_a_lookup_costs`).

## The decision rule

Set with the user before either side ran. Both sides are built as one codegen unit and run on mimalloc, four rounds
a side, A B B A B A A B, each round's figure the median of its three runs. The candidate is applied only if all three
hold:

1. **Faster where it should be.** In the 3,000-titles-alone way, side B's shard cpu a page is lower than side A's, the
   ranges disjoint.
2. **Slower nowhere.** No way, scan or get, is slower than side A beyond its ranges, by its shard's cpu or its wall
   time.
3. **A long filter costs about what a short one does.** On side B, the 3,000-titles-alone way costs its shard at most
   1.1 times what the 3-titles-alone way does a page, by their medians. The 10,000-kinds way costs at most 1.1 times
   the one-kind way.

Otherwise the result goes to the user before anything is applied.

## In process

**The harness.** [`what_a_spec_costs`](code:shoal/tests/scan_cpu.rs::what_a_spec_costs) (`shoal/tests/scan_cpu.rs`, ignored), on one shard. The table is unsorted:
200,000 items, each a partition of its own, with 64 B bodies spread over every tablet. Each run is one JSON line:
its wall time, its pages, the specs its node read, and the shard thread's cpu.

- **O176's five ways, as they were.** No filter; one kind; one kind with 300 titles; one kind with 3,000 titles; and a
  sum under the last. Their titles are checked only for the kind's rows, one in a hundred.
- **O207's ways.**
  - **Titles alone: 3, 30, 300 and 3,000**, checked for every row. Each names the same three titles the table holds,
    and the rest are titles past its last item, so every count keeps the same three rows.
  - **10,000 kinds:** the one kind and 9,999 kinds no item has, which keeps the one kind's 2,000 rows.
  - **Gets: twenty gets** of the table's first 10,000 items, by 3 titles alone and by 3,000.

**Where.**

- europa, release, one codegen unit.
- The shard on cpu 8, the client on 12 to 14.
- Storage on the Optane (`/optane/o207`), wiped before each run.
- The tmdb node stopped for the rounds; reef.service untouched.

## What each way is expected to do, B against A

These are predictions from reading the code, not measurements.

1. **3,000 titles alone: 0.05 to 0.2 times, disjoint.**
   - Side A compares each of the 200,000 rows' titles with 3,000 others, most of the same length, for several
     microseconds a row and over a second a scan.
   - Side B hashes each title once and probes a table of 8,192 slots. That is tens of nanoseconds a row, beside the
     page's own cost, about O176's one-kind way's.
2. **300 titles alone: 0.3 to 0.7 times, disjoint.** One tenth of the line search, the same lookup.
3. **30 titles alone: 0.8 to 1.0 times.** Near the cut-over; whether 30 is looked up depends on what
   `what_a_lookup_costs` finds.
4. **3 titles alone: within side A's ranges.** Under any cut-over, so the same line search.
5. **10,000 kinds: 0.2 to 0.6 times, disjoint.** An integer compare is cheaper than a string's, so side A pays less a
   value than the titles do. Side B's lookup multiplies once and probes.
6. **O176's five ways: within side A's ranges.**
   - Their kind is one value, under any cut-over.
   - Their titles are 300 and 3,000 values, looked up on side B, but checked for one row in a hundred, so the saving
     is a few percent at most of the 3,000-title ways.
   - The 3,000-title ways may come out a little lower, disjoint or not.
7. **Gets by 3,000 titles: 0.05 to 0.3 times, disjoint.** Each get matches 10,000 rows against its filter and builds
   its lookup once.
8. **Gets by 3 titles: within side A's ranges.**
9. **Clause 3 on side B.**
   - 3,000 titles alone: 1.00 to 1.08 times 3 titles alone. Both read every row; the long filter adds a hash and a
     probe a row where the short one compares three titles.
   - 10,000 kinds: 1.00 to 1.08 times one kind.
10. **The same pages, rows and specs read on both sides.** No spec's bytes change.
