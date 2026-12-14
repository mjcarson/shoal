# O204's A/B: a count's walk sized by its work, not its answer

Written 2026-12-14, before any round and before the change was built.

[O204](../../../docs/src/appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer) was
filed from O186's plan. An aggregate's page answers no body, yet each of its walks of a tablet is sized by
[`ScanAsk::read_chunk`](code:shoal-core/src/server/shard/scan.rs::ScanAsk::read_chunk), the fewer of its answer left and its work left. Its client always sends it at the default
1 MiB answer bound, which it never fills. Since [item 479](../../../docs/src/appendix/resolved/aggregate-pages-read-on-to-their-work.md)
a walk full of that bound is read on from, so the page ends at its work, but a tablet is read in about four walks
where its work, 4 MiB, would allow one.

**What the candidate does, as decided with the user (2026-12-14).** A page that counts its rows alone, no filter and
no term, sizes each walk by its work left. Its draw from the scan budget stays `read_chunk`, at most its answer bound,
since it holds almost nothing of what it walks: resident partitions are counted where they lie (O184), and archived
ones from their entries (O185, O203). Anything it does hold past that draw is drawn as it is held. A sum or a filtered
count holds what it walks until it folds it, and keeps walks of its answer bound.

- **Side A** is the commit before, with the harness below (`4337eb6e`).
- **Side B** is O204.

## In process

[`what_a_count_of_small_partitions_costs`](code:shoal/tests/scan_aggregates.rs::what_a_count_of_small_partitions_costs) (`shoal/tests/scan_aggregates.rs`, ignored), as O186 and item 479 ran it.
Since `4337eb6e` it also writes 44,000 sales packed into tablets 0 to 3 of their own table, about 11,000 a tablet,
more than a page's 4 MiB of work, and reads them as a count and a sum of their units, resident and archived.

- **The host.** Europa, release, two shards on cpus 8 and 9 (`SHOAL_AGGREGATE_EXCLUDE_CORES=0,...,7`), the client on
  12 to 14 and storage on the Optane. The tmdb node is stopped and `reef.service` left alone on cpu 15.
- **The rounds.** Four a side, in the order A B B A B A A B, the data directory wiped before each. Each round's
  figure is the median of three runs.

**What reading the code expects**, with side A's figures from one smoke run of the harness on its tree:

- **The archived tick count.** Side A's walks meet the 1 MiB at about 25,000 ticks, of about 42 bytes a counted
  entry: 18 walks a run, 4 pages. Side B's walk runs to [`AGGREGATE_WALK_LIMIT`](code:shoal-core/src/server/shard/walk.rs::AGGREGATE_WALK_LIMIT), 65,536 ticks (about 2.75 MiB),
  before its work, and the next reads the rest of the tablet or of the page's work: about two walks a tablet.
- **The resident tick ways.** Their captures take at most 10,000 resident keys ([`CAPTURE_KEYS_MAX`](code:shoal-core/src/server/tables/walk.rs::CAPTURE_KEYS_MAX)) on both sides,
  about 420 KB of ticks, short of either bound: 43 walks a run, each capture about 1,220 µs of its own cpu.
- **The resident sales count.** A sale stands in its capture at about 476 bytes, so side A's captures meet the 1 MiB
  at about 2,200 sales: 20 walks a run, each capture about 195 µs. Side B's run to the page's 4 MiB of work at about
  8,800 sales, before 10,000 keys, so each capture holds its loop for about four times the keys.
- **The archived sales count.** A sale stands in its walk at its record's size, about 430 bytes: side A's walks hold
  about 2,400, 18 a run, and side B's about 9,800.

## Predictions

1. **The archived tick count takes at most 10 walks a run on side B, against side A's 18.** Most of side B's walks end
   at their limit of partitions or at the page's work. Its pages stay within one of side A's 4.
2. **The archived tick count's time is no worse than side A's: within its range, or below it.** About 8 fewer walks
   a run is a small share of counting 400,000 entries from about 180 map reads.
3. **The resident sales count takes at most half side A's walks**, about 8 a run against 20. Each capture's own cpu
   rises about fourfold, to well under a resident tick count's 10,000-key capture in the same runs.
4. **The archived sales count takes at most half side A's walks**, about 6 a run against 18, its time within side A's
   range or below it.
5. **Nothing else moves.** Both sums (ticks and sales), every resident tick way and the rows controls take as many
   walks as side A's, their times within its range.
6. **Every total is every row**, counted once and summed to the client's own, as the benchmark asserts.

No lab leg, as decided with the user: [`Big`](code:shoal-spike-scan/src/lib.rs::Big)'s tablets hold about 730 partitions, under 1 MiB, so each is one walk on
either side.
