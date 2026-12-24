# O233's A/B: a parked get shares its filter and keeps its lookup

Written 2026-12-24, before either side ran in release, with the candidate planned but not yet built.

## What is being tested

[O233](../../../docs/src/appendix/optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition)
was found by O207's harness (2026-12-14). It was filed earlier, argued only, as
[O12](../../../docs/src/appendix/optimizations.md#o12-to_blocked-clones-the-whole-filter-set-per-blocked-partition).

**The tree today (side A).**

- **Each park copies the whole filter.** A get parks once for each partition it must read from disk. Each park makes
  a copy of the get for that one partition (`to_blocked`, through `for_partitions`), and the copy clones the get's
  whole filter. A get that parks on N partitions under a filter of V values clones N × V values.
- **Each replay starts its lookup over.** The lookup O207 builds on a get's first execution is dropped when the get
  parks. So each replay of one partition either searches the filter in a line (an unsorted get, one row) or builds
  the lookup again (a sorted get of a whole partition).

Side A is the commit with the harness and no change to any path.

**The candidate (side B).**

- **The filter is shared.** A get's and an exists's filter is an `Arc`, archived inline by rkyv's `Unshare`, so
  every byte on the wire stays the same. A park's copy, and a share of a get split across shards, clone a count.
- **The lookup is kept.** The lookup a get's first execution built is kept with what the get parked
  ([`PendingGet`](code:shoal-core/src/server/tables/persistent.rs::PendingGet)), and so is a sorted exists's. Every replay reads it rather than building or searching again.

## The decision rule

Set with the user, in the plan they approved, before either side ran. Both sides are built as one codegen unit and
run on mimalloc, four rounds a side, A B B A B A A B, each round's figure the median of its three runs. The candidate
is applied only if all three hold:

1. **A long filter costs a parked get about what a short one does.** On side B, the archived gets by 3,000 titles
   cost the shard no more cpu a get than the archived gets by 3 titles, their ranges overlapping. This is O233's
   acceptance criterion.
2. **Faster where it should be.** Side B's archived gets by 3,000 titles cost the shard less cpu a get than side A's,
   the ranges disjoint.
3. **Slower nowhere.** No way is slower on side B than on side A beyond its ranges, by its shard's cpu or its wall
   time.

Otherwise the result goes to the user before anything is applied.

## In process

**The harness.** [`what_a_parked_get_costs`](code:shoal/tests/scan_cpu.rs::what_a_parked_get_costs)
(`shoal/tests/scan_cpu.rs`, ignored), on one shard. The table is unsorted: 200,000 items, each a partition of its
own, with 64 B bodies. Each run is one JSON line: its wall time, its gets and the items they named, the rows they
kept, and the shard thread's cpu.

- **The filters.** Titles alone, 3 and 3,000. Each get's filter names three of its own items' titles and the rest
  past the table's last item, so every get keeps three rows.
- **Resident, two ways.** Twenty gets of the table's first 10,000 items by each filter, every partition in memory:
  O207's get ways, which never park.
- **Archived, two ways.**
  - The node is restarted twice, then at a memory of one byte, and waited on until no item is resident.
  - Each run sends twenty gets of 1,000 items of their own, items 0 to 19,999, by each filter. Every partition a get
    names is read from disk, so a run parks 20,000 times.
  - The items are waited out of memory again before each run.
- **The order.** The ways take turns run by run, three runs a way.

**Where.**

- europa, release, one codegen unit, mimalloc.
- The shard on cpu 8, the client on 12 to 14.
- Storage on the Optane (`/optane/o233`), wiped before each round.
- The tmdb node stopped for the rounds and started again after; reef.service untouched.

## What each way is expected to do, B against A

These are predictions from reading the code and from the debug smoke run, not measurements.

1. **Archived gets by 3,000 titles: 0.1 to 0.35 times, disjoint.**
   - In the debug smoke run (5,000 items, the system allocator), a park cost the shard about 298 µs by 3,000 titles
     against 30 µs by 3, so the long filter's share of a park is about nine tenths.
   - Side A's share in release: 3,000 strings allocated, copied and freed for each park. Then a line search of 3,000
     titles for the replayed row, which O207's `what_a_lookup_costs` put at 6.4 µs.
   - Side B's share: two changes of a count and one probe of a lookup already built.
2. **Archived gets by 3 titles: 0.95 to 1.02 times.** Three strings cloned and searched against a count changed. Near
   side A's range, perhaps a little lower.
3. **Resident gets, by 3 titles and by 3,000: within side A's ranges.** A resident get never parks. Side B allocates
   its filter's `Arc` once a get when the shard reads the query back, beside the 10,000 rows the get reads.
4. **Clause 1 on side B: the archived gets by 3,000 titles cost 1.00 to 1.03 times the gets by 3.** What is left is
   one lookup a get built over 3,000 titles (about 7 µs, O207's build) and a probe a row where the short filter
   compares three titles.
5. **The same rows kept on both sides.** Sixty a run in every way.
