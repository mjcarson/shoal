# O185's A/B: an unsorted count takes each archived partition's one row from its index entry

Written 2026-12-02, before any round and before the change was built.

[O185](../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows)
was filed from F156's measurement: a page that counts its rows alone read every archived record from its device, at
the scan class's pace, to count the rows of a record its merge already knew. Side B counts an unsorted table's archived
partition from its index entry. An unsorted partition is one row, never fragments or pieces, and a merge prunes one
that was deleted rather than archiving its tombstone. So a live entry is one row, and its record is never read. Side A
is the commit before, with the same harness. A sorted table still reads its records
([O203](../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)).

A counted entry stands in its page's bound at its record's size, as O184's counted resident partitions do. A count's
pages therefore end where they did. Its index pages are still read, paced and drawn as before.

## In process

`what_an_aggregate_costs_beside_a_scan_of_rows` (`shoal/tests/scan_aggregates.rs`, ignored), which since this commit
prints each way's archive reads and map reads a run's three runs together. Europa, release, two shards on cpus 8 and 9
(`SHOAL_AGGREGATE_EXCLUDE_CORES=0,...,7`), the client on 12 to 14, storage on the Optane, the tmdb node stopped. Four
rounds a side, alternating which goes first, each round the median of three runs.

F156 measured the archived count of 200,000 sales at 2.652 s and the rows scan at 2.771 s, both at about 27 MB a second
of records. The sales' index is about 200,000 entries at about 145 a page, some 1,400 pages of 4 KiB, under 6 MB.

1. **The archived count of 200,000 sales takes at most half side A's time, the ranges disjoint.** Expected well under
   0.5 s: its device bytes fall from about 73 MB of records to the index alone.
2. **Its archive reads fall to zero**, and its map reads stay within side A's.
3. **Its pages stay as many as side A's**, since a counted entry stands at its record's size.
4. **Every other way stays within side A's ranges**, resident and archived, its archive reads unmoved: the rows scan,
   two sums, a filter's count, and the sorted table's rows and count. The two sums and the filter's count read every
   row, and the sorted table's partitions are sorted.
5. **Every count comes to every row**, as the benchmark asserts.

## On the lab

M23's harness and its side cluster `m23`: `BIG_ONLY=1 AB_SIDES=1`, eight side-rounds ABBA twice, a fresh cluster
preloaded each round and restarted so every row starts from its archives. Both sides count `Big` through client pages
(`AB_A_BENCH="--scan-path count"`, `AB_B_BENCH="--scan-path count"`), every scan setting at its default. Each side's
worktree beside the repo, built for znver1 one after the other. `ab-report.py big` reads the rounds, and a difference is
a result only when the sides' ranges are disjoint.

At F156 (2026-11-17) a count of `Big` alone read 94,128 partitions a second, held by the 970 EVOs' scan share of device
time: 75 ms a second, both Zen1 hosts at it. The record bytes it read were most of that time. Since O181 the Zen1
members' map reads come to about 0.07 bytes a byte of `Big`'s data.

6. **Big alone: side B reads at least 1.5 times side A's partitions a second, disjoint**; expected about twice or
   more. What holds side B is not known before the run: the map reads' pace, the pages' round trips, or europa's share.
7. **Pages a million partitions stay within side A's range**, by the same rule as 3.
8. **The whole scan beside the cell takes less time on side B, disjoint.**
9. **The cell keeps its budget beside the count**: its read and insert p99 and its inserts a second within side A's
   ranges, or better.
10. **Every row is counted once**: 3,000,000 a whole scan on both sides, by its event's done mark.
11. **Every node's cpu a 1,000 partitions falls**, since a Zen1 shard verifies no record it counts.
