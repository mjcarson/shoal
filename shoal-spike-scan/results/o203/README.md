# O203's before and after: a sorted count from its index slots

[O203](../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)
keeps the live rows of a sorted partition's base and pieces in its index slot, so a page that counts its rows alone
takes a partition with no fragment and nothing resident over it from the slot and reads none of its records. Side A
is the commit before, with the harness's sorted gets (`7158c7f4`); side B is O203 (`d4c68a9f`).
[The predictions](predictions.md) were written before either ran. The raw runs are in
`../shoal-benchmarks/shoal-spike-scan/results/o203/` (`inproc/`, `inproc-cgu1/` and `m23/`).

## In process

[The figures](inproc-report.md), from `inproc-report.py`: `what_an_aggregate_costs_beside_a_scan_of_rows` on europa,
release, two shards on cpus 8 and 9, the client on 12 to 14, storage on the Optane, its tmdb node stopped. Four rounds
a side in the order A B B A B A A B, each round the median of three runs (2026-12-13, `inproc.sh`), then the same
again with both sides built at one codegen unit (`inproc-cgu1.sh`). The reads are three runs' together.

| Way, archived | A, seconds | B, seconds | B/A | Disjoint | Archive reads, A to B |
| --- | --- | --- | --- | --- | --- |
| the sorted table's count | 1.977 [1.971, 1.988] | 0.0195 [0.018, 0.022] | 0.010 | yes | 24,450 to 33 |
| the same at one codegen unit | 1.969 [1.964, 1.977] | 0.021 [0.018, 0.022] | 0.011 | yes | |
| the sorted table's rows | 1.049 [1.049, 1.049] | 1.049 [1.049, 1.049] | 1.000 | no | 2,464 to 2,478 |
| the sorted gets | 0.8115 [0.807, 0.814] | 0.818 [0.816, 0.822] | 1.008 | yes | |
| the same at one codegen unit | 0.808 [0.800, 0.811] | 0.802 [0.798, 0.807] | 0.993 | no | |
| a count of 200,000 sales | 0.0555 [0.054, 0.058] | 0.055 [0.054, 0.060] | 0.991 | no | 0 to 0 |

Every other way, resident and archived, overlapped at the workspace's codegen units, its reads unmoved. The sorted
table's rows scan read 8 map pages a run for 6, resident and archived alike: its 10,000 entries are 79 pages of
counted slots for 69. At one codegen unit the sorted gets overlapped and a resident count of a filter over the
unsorted sales ran 1.029 times side A's, disjoint, where it had overlapped at sixteen: a way O203 cannot reach, whose
map keeps its plain slots.

## The predictions, held or missed

1. **Held: the archived count of the sorted table took at most half side A's time**, 0.010 times, disjoint, "well
   under 0.5 s" at 0.0195 s.
2. **Missed, in its letter: its archive reads fell to 33 over three runs, not to none.** 24,450 to 33, 24 to 42 a
   round, about eleven partitions a run. Its map reads were none on both sides, the rows scan before it having cached
   the pages. Which partitions were read was not followed: likely sensors a fragment lies over, whose readings
   straddled an intent log's rotation in the harness's write, which a count reads by design.
3. **Held: its pages stayed as many**, 26 a run on both sides.
4. **Missed, in its letter, in each build by a different way.** At sixteen codegen units the sorted gets ran 1.008
   times side A's, disjoint, and at one unit they overlapped; at one unit a resident filter count of the unsorted
   sales, which O203 does not touch, ran 1.029 times, disjoint, having overlapped at sixteen. Every other way overlapped
   in both. Neither miss is O203's by this: each moved with the build, as [O176's A/B](../o176/README.md) found two
   builds a change apart inline differently at sixteen. The rows scan's map reads rose by the wider slots' share, as the tradeoff says.
5. **Held at one codegen unit, missed at sixteen: the sorted gets**, as 4 says.
6. **Held: every count came to every row**, as the benchmark asserts.

## On the lab

[The report](report.md), from `ab-report.py big` over `m23/`, which since O203 also reads `Keyword` scanned alone: M23's
harness and its side cluster `m23`, europa on the Optane and titan and hyperion on their 970 EVOs. Both sides counted
through client pages (`--scan-path count`, [`lab-env.sh`](lab-env.sh)), every scan setting at its default, each side's
bootstrap activating its own wire, 26 and 27. Eight side-rounds A B B A A B B A, each a fresh cluster preloaded and
restarted so every row starts from its archives (2026-12-13, its quick pass in a LAB of its own first). Every host was
identical to its snapshot after.

| Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| `Keyword` alone (sorted), partitions a second | 426,000 [412,500, 437,800] | 3,220,000 [2,524,000, 3,708,000] | 7.56 | yes |
| `Keyword` alone, partitions a second over its arm | 420,400 [413,600, 439,700] | 3,269,000 [2,552,000, 3,680,000] | 7.78 | yes |
| Every node's cpu ms a 1,000 partitions, `Keyword` alone | 11.77 [11.52, 11.95] | 1.976 [1.766, 2.368] | 0.168 | yes |
| The Zen1 hosts' partitions a device read, `Keyword` alone | 53.3 [50.7, 71.2] | 867.9 [624.1, 1,053] | 16.3 | yes |
| `Keyword` alone, pages a million partitions | 112.5 [109.6, 114.6] | 109.0 [107.0, 110.9] | 0.969 | no |
| `Big` alone (unsorted), partitions a second | 1,202,000 [1,196,000, 1,209,000] | 1,207,000 [1,202,000, 1,224,000] | 1.004 | no |
| The whole count of `Big` beside the cell, s | 3.85 [3.6, 4.3] | 4.2 [3.9, 4.3] | 1.09 | no |
| The cell's read p99 beside the count, ms | 2.929 [1.779, 3.499] | 3.017 [2.897, 3.179] | 1.03 | no |
| The cell's insert p99 beside the count, ms | 32.04 [19.07, 33.89] | 31.98 [31.57, 33.15] | 1.00 | no |
| The cell's inserts a second beside the count | 1,709 [1,655, 3,248] | 1,732 [1,687, 1,750] | 1.01 | no |

What holds side B's `Keyword` count was not followed. Its Zen1 hosts read about 868 partitions a device read, their
maps and the partitions a count still reads, and its range is wide, 2.5 to 3.7 million a second, where side A's is
within 3%.

## The predictions on the lab, held or missed

7. **Held: `Keyword` alone read at least 1.5 times side A's partitions a second**, disjoint, at 7.56 times: far past
   the "two to three times" expected. The expectation took about a quarter of `Keyword`'s partitions to be read, new
   rows over them from the paced inserts; how many the count read was not followed, and whatever it was cost far
   less than a quarter of side A's time.
8. **Held: `Big` alone stayed within side A's range**, 1.004 times, its map's plain slots unmoved.
9. **Held: the cell kept its budget beside the count**: its read p99, insert p99 and inserts a second, and the cell
   alone's, all overlapped side A's.
10. **Held for `Big`, not checkable for `Keyword` here: every row counted once.** Each round's whole count of `Big`
    beside the cell came to 3,000,000 on both sides. `Keyword` grows by its paced inserts, and an arm's rows over the
    scans begun in its minute cut both edges, 921,197 to 951,961 a scan on side A and 932,340 to 934,903 on side B,
    overlapping; the exact check is `a_count_of_archived_sorted_rows_reads_no_record`'s and the in-process benchmark's.
11. **Held: every node's cpu a 1,000 partitions of `Keyword` alone fell**, to 0.168 of side A's, disjoint.
