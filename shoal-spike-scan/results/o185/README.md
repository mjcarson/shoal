# O185's before and after: an unsorted count from its archive's index entries

[O185](../../../docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows)
has a page that counts its rows alone take an unsorted table's archived partition's one row from its index entry,
never reading its record. Side A is the commit before (`d9295008`, with the harness's archive and map reads); side B is
O185 (`baa5eff1`). [The predictions](predictions.md) were written before either run. The raw runs are in
`../shoal-benchmarks/shoal-spike-scan/results/o185/` (`inproc/` and `m23/`).

## In process

[The figures](inproc-report.md), from `inproc-report.py` over `inproc/`: `what_an_aggregate_costs_beside_a_scan_of_rows`
on europa, release, two shards on cpus 8 and 9, the client on 12 to 14, storage on the Optane, its tmdb node stopped.
Four rounds a side in the order A B B A B A A B, each round the median of three runs (2026-12-02).

| Way, archived | A, seconds | B, seconds | B/A | Disjoint | Archive reads a run, A to B |
| --- | --- | --- | --- | --- | --- |
| count of 200,000 sales | 2.561 [2.554, 2.567] | 0.064 [0.063, 0.064] | 0.025 | yes | 61,060 to 0 |
| rows handed out | 2.699 [2.689, 2.720] | 2.695 [2.685, 2.707] | 0.999 | no | 63,150 to 63,150 |
| two sums | 2.564 [2.553, 2.570] | 2.556 [2.551, 2.564] | 0.997 | no | 61,060 to 61,060 |
| a filter's count | 2.562 [2.551, 2.567] | 2.564 [2.547, 2.570] | 1.001 | no | 61,060 to 61,060 |
| the sorted table's count | 2.002 [1.996, 2.008] | 1.992 [1.988, 2.004] | 0.995 | no | 24,450 to 24,440 |

Every resident way overlapped too. The archived count's map reads (264 a run) and pages (18 a run) were the same on
both sides.

## On the lab

[The report](report.md), from `ab-report.py big` over `m23/`: M23's harness and its side cluster `m23`, europa on the
Optane and titan and hyperion on their 970 EVOs. Both sides counted `Big` through client pages (`--scan-path count`),
every scan setting at its default. Eight side-rounds ABBA twice, each a fresh cluster preloaded and restarted so every
row starts from its archives (2026-12-02). Every host was identical to its snapshot after.

| Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| `Big` alone, partitions a second | 108,050 [107,100, 108,500] | 836,600 [814,000, 845,200] | 7.74 | yes |
| The whole count of `Big` beside the cell, s | 47.05 [46.1, 49.1] | 9.75 [9.2, 11.6] | 0.207 | yes |
| Every node's cpu ms a 1,000 partitions, `Big` alone | 45.82 [45.51, 46.13] | 6.86 [6.79, 7.10] | 0.150 | yes |
| The Zen1 hosts' partitions a device read, `Big` alone | 33.25 [33.23, 33.39] | 503.7 [500.3, 507.1] | 15.1 | yes |
| Europa's share of the pages, `Big` alone | 0.590 [0.587, 0.594] | 0.732 [0.724, 0.733] | 1.24 | yes |
| Pages a million partitions, `Big` alone | 253.7 [253.5, 253.9] | 254.4 [254.2, 254.5] | 1.003 | yes |
| `Keyword` alone (sorted), partitions a second | 176,563 [171,614, 187,216] | 180,197 [171,801, 186,717] | 1.02 | no |
| The cell's read p99 beside the count, ms | 3.32 [3.26, 3.43] | 3.10 [3.07, 3.18] | 0.93 | yes |
| The cell's insert p99 beside the count, ms | 32.58 [32.34, 33.60] | 32.52 [31.97, 33.18] | 1.00 | no |
| The cell's inserts a second beside the count | 1,697 [1,680, 1,709] | 1,696 [1,686, 1,707] | 1.00 | no |

What holds side B was not followed. Its Zen1 hosts read only their maps, about 58 bytes a partition, and europa
answered three quarters of the pages, so the count is no longer held by the 970 EVOs' share of device time.

## The predictions, held or missed

1. **Held: the archived count took at most half side A's time**, 0.025 times, disjoint, "well under 0.5 s" at 0.064 s.
2. **Held: its archive reads fell to zero**, 61,060 a run to none, its map reads the same (264).
3. **Held: its pages stayed as many**, 18 a run on both sides.
4. **Held: every other way stayed within side A's ranges**, resident and archived, its archive reads unmoved.
5. **Held: every count came to every row**, as the benchmark asserts.
6. **Held: `Big` alone read at least 1.5 times side A's partitions a second**, disjoint, at 7.74 times: far past the
   "about twice or more" expected. The prediction left open what would hold side B, and it was not the device.
7. **Missed, in its letter: pages a million partitions rose 0.26%**, 254.4 against 253.7, the ranges just disjoint.
   A counted entry stands in its page's bound at its record's size, so the pages end about where they did. Why 0.26%
   more was not followed: europa answered more of them, and its share of a scan's pages is its own.
8. **Held: the whole count beside the cell took less time**, 9.75 s against 47.05, disjoint.
9. **Held: the cell kept its budget beside the count.** Its inserts a second and insert p99 overlapped, and its read
   p99 fell, 3.10 ms against 3.32, disjoint.
10. **Held: every row was counted once**, 3,000,000 in each round's whole count beside the cell, on both sides.
11. **Held: every node's cpu a 1,000 partitions fell**, to 0.15 of side A's, disjoint.

`Keyword`, sorted, read as before: its partitions a second overlapped, as
[O203](../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot) leaves it.
