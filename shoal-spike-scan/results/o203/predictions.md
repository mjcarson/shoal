# O203's A/B: a sorted count takes each archived partition's live rows from its index slot

Written 2026-12-13, before any round and before the change was built.

[O203](../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot) is
[O185](../o185/predictions.md)'s sorted half. Every chain a sorted table's merge writes keeps its live rows, those of
its base and pieces, in its index slot. A page holding a counted chain lays every slot out at 32 bytes in place of
28, so a sorted table's map pages hold 127 bare entries in place of 145. A page that counts its rows alone takes a
partition with no fragment and nothing resident over it from its slot, as O185 takes an unsorted one, and reads
nothing. A partition in pieces past the page's bytes is counted whole, never cut. Side A is the commit before, with
the harness's sorted gets (`7158c7f4`). Side B is O203.

## In process

[`what_an_aggregate_costs_beside_a_scan_of_rows`](code:shoal/tests/scan_aggregates.rs::what_an_aggregate_costs_beside_a_scan_of_rows) (`shoal/tests/scan_aggregates.rs`, ignored), which since `7158c7f4`
also gets every sensor back after the sorted count, its own get each. Europa, release, two shards on cpus 8 and 9
(`SHOAL_AGGREGATE_EXCLUDE_CORES=0,...,7`), the client on 12 to 14, storage on the Optane, the tmdb node stopped. Four
rounds a side, A B B A B A A B, each round the median of three runs.

O203's entry said the harness's sorted table had new rows over every partition. Measured on side A's tree before
anything was built, it has none: after the harness's one restart a count of its 10,000 sensors read every one from
its archives, none resident, 8,150 archive reads a run, the same after a second restart. At O185 the sorted count took
2.002 s archived, 24,450 archive reads over three runs.

1. **The archived count of the sorted table takes at most half side A's time, the ranges disjoint.** Expected well
   under 0.5 s: its 10,000 partitions are counted from about 80 map pages, with no record read.
2. **Its archive reads fall to zero.** Its map reads rise by no more than the wider slots' share: 10,000 entries take
   about 69 pages at 145 a page and 79 at 127.
3. **Its pages stay as many as side A's**, since a counted entry stands in its page's bound at its records' size.
4. **Every other way stays within side A's ranges**, resident and archived, its archive reads unmoved. These are the
   rows scan, two sums and a filter's count of the sales, whose map is unsorted and keeps 28-byte slots, and the
   sorted table's rows scan, which reads every record as before.
5. **The sorted gets stay within side A's range.** A get's lookup reads the page that holds its key, and the sorted
   table's map is about an eighth more pages, all of which its page cache holds after the first run.
6. **Every count comes to every row**, as the benchmark asserts.

## On the lab

M23's harness and its side cluster `m23`, as [O185's](../o185/README.md#on-the-lab) was: `BIG_ONLY=1 AB_SIDES=1`,
eight side-rounds ABBA twice, a fresh cluster preloaded each round and restarted so every row starts from its
archives. Both sides count through client pages (`AB_A_BENCH="--scan-path count"`, `AB_B_BENCH="--scan-path count"`),
every scan setting at its default. The plan named `KEYWORD_ONLY=1`, but that capture scans Keyword beside the cell
with its paced inserts. `Big`'s capture scans `Big` and [`Keyword`](code:shoal-spike-scan/src/lib.rs::Keyword) each alone (`--scan-tables Big,Keyword`), which is
where O185's `Keyword` figure came from. Each side's worktree is beside the repo, built for znver1 one after the
other. Each side's bootstrap activates its own wire, 26 on side A and 27 on side B. `ab-report.py big` reads the
rounds, and a difference is a result only when the sides' ranges are disjoint.

At O185 a count of `Keyword` alone read 176,563 partitions a second on side A and 180,197 on side B, as O203 leaves
it. `Keyword` is 1,005,240 rows in 58,418 partitions. Nine tenths are preloaded, and the rest go in at 200 a second by
the paced inserts beside the cell's arms, which run before the scan-alone arms. Those inserts reach about 13,600
partitions in the first 64,000 rows and 17,600 in all of them. Every partition they reach is read whatever its slot
says: it is resident over its archive, or a fragment over it once merged.

7. **`Keyword` alone: side B reads at least 1.5 times side A's partitions a second, disjoint.** Expected two to three
   times. About three quarters of its partitions are counted from their slots, and the rest are read as before.
8. **`Big` alone, unsorted, stays within side A's range.** Its map keeps 28-byte slots and every one of its partitions
   is counted from its entry on both sides.
9. **The cell keeps its budget beside the count.** Its read p99, insert p99 and inserts a second stay within side A's
   ranges, or better. `Cell` is unsorted, so its pages are the bytes they were.
10. **Every row is counted once**: 3,000,000 a whole count of `Big` on both sides, and `Keyword`'s count the same on
    both sides in each round.
11. **Every node's cpu a 1,000 partitions of `Keyword` alone falls**, since a node reads and verifies no record it
    counts from its slot.
