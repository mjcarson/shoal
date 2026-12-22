# O224 in process: page_holds at the timer alone and a 40 µs poll budget

Written by `python3 -I shoal-spike-scan/results/o224/report.py ../shoal-benchmarks/shoal-spike-scan/results/o224/page-holds`
from four runs at `22e9d4c6` (2026-12-22, europa, governor powersave, the shard on cpu 8, the harness on 9 to 14,
storage on the Optane, mimalloc at a purge delay of 100 ms, europa's tmdb node running on its own cpus), the budgets'
order A B B A by run. Each cell is the median of the four runs with their range.

Runs: r1-0,40.txt, r2-40,0.txt, r3-40,0.txt, r4-0,40.txt

## client

| Figure | timer alone | poll budget 40 µs | Ranges |
| --- | --- | --- | --- |
| Pages beside the gets | 774 [731, 774] | 774 [731, 774] | overlapping |
| A page's cost on its shard's cpu, µs | 10,094 [9,970, 10,645] | 10,071 [9,998, 10,680] | overlapping |
| Merge polls past 100 µs | 729 [697, 739] | 226 [194, 679] | disjoint |
| Task polls past 100 µs | 42 [31, 47] | 1 [0, 1] | disjoint |
| Longest merge poll, µs | 144 [142, 150] | 154 [141, 160] | overlapping |
| Longest task poll, µs | 152 [148, 160] | 108 [68, 140] | disjoint |
| Long merge polls recorded | 714 [690, 730] | 198 [178, 605] | disjoint |
| Long task polls recorded | 38 [31, 46] | 1 [0, 1] | disjoint |
| Long polls with a get across their end (scan-long-polls-with-a-get) | 705 [675, 712] | 173 [168, 579] | disjoint |
| A merge's waiting get had waited, median µs | 104 [104, 104] | 104 [104, 105] | overlapping |
| A merge's waiting get had waited, p99 µs | 116 [114, 118] | 122 [120, 125] | disjoint |
| A task's waiting get had waited, median µs | 112 [105, 114] | 110 [105, 140] | overlapping |
| Gets across a long poll's end | 692 [670, 704] | 173 [168, 579] | disjoint |
| Their p50, µs | 148 [146, 148] | 149 [147, 151] | overlapping |
| Their p99, µs | 254 [253, 300] | 192 [190, 198] | disjoint |
| Every other get beside | 274,106 [265,516, 276,504] | 272,899 [268,825, 278,803] | overlapping |
| Every other get's p50, µs | 26 [25, 28] | 26 [25, 28] | overlapping |
| Every other get's p99, µs | 63 [61, 66] | 82 [75, 85] | disjoint |
| Every other get's max, µs | 706 [672, 754] | 658 [623, 753] | overlapping |
| Every get beside, p99 µs | 70 [70, 71] | 96 [87, 98] | disjoint |
| Every get beside, max µs | 706 [672, 754] | 658 [623, 753] | overlapping |
| Gets beside past 1 ms | 0 [0, 0] | 0 [0, 0] | overlapping |

Long merges held most by, run by run: timer alone: fit 704, look 1, fit 724, fit 689, look 1, fit 728, look 2; poll budget 40 µs: fit 196, fit 177, look 1, fit 597, look 8, fit 200, look 1

Long tasks held most by, run by run: timer alone: chunk 31, chunk 46, chunk 42, chunk 35; poll budget 40 µs: chunk 1, chunk 1, chunk 1, none

## walk

| Figure | timer alone | poll budget 40 µs | Ranges |
| --- | --- | --- | --- |
| Pages beside the gets | 31 [31, 31] | 31 [31, 31] | overlapping |
| A page's cost on its shard's cpu, µs | 256,041 [254,787, 256,428] | 256,103 [254,518, 256,239] | overlapping |
| Merge polls past 100 µs | 1,302 [1,301, 1,302] | 0 [0, 0] | disjoint |
| Task polls past 100 µs | 0 [0, 0] | 0 [0, 0] | overlapping |
| Longest merge poll, µs | 157 [152, 167] | 90 [84, 93] | disjoint |
| Longest task poll, µs | 0 [0, 0] | 0 [0, 0] | overlapping |
| Long merge polls recorded | 1,302 [1,300, 1,302] | 0 [0, 0] | disjoint |
| Long task polls recorded | 0 [0, 0] | 0 [0, 0] | overlapping |
| Long polls with a get across their end (scan-long-polls-with-a-get) | 1,258 [1,257, 1,260] | 0 [0, 0] | disjoint |
| A merge's waiting get had waited, median µs | 114 [113, 116] | - | - |
| A merge's waiting get had waited, p99 µs | 138 [136, 141] | - | - |
| Gets across a long poll's end | 656 [651, 656] | 0 [0, 0] | disjoint |
| Their p50, µs | 260 [258, 263] | - | - |
| Their p99, µs | 297 [286, 303] | - | - |
| Every other get beside | 294,237 [288,814, 295,605] | 295,136 [287,833, 295,925] | overlapping |
| Every other get's p50, µs | 25 [25, 25] | 25 [25, 26] | overlapping |
| Every other get's p99, µs | 40 [37, 43] | 53 [53, 54] | disjoint |
| Every other get's max, µs | 314 [288, 391] | 316 [289, 362] | overlapping |
| Every get beside, p99 µs | 49 [48, 51] | 53 [53, 54] | disjoint |
| Every get beside, max µs | 350 [346, 391] | 316 [289, 362] | overlapping |
| Gets beside past 1 ms | 0 [0, 0] | 0 [0, 0] | overlapping |

Long merges held most by, run by run: timer alone: look 1302, look 1302, look 1301, look 1300; poll budget 40 µs: none, none, none, none

Long tasks held most by, run by run: timer alone: none, none, none, none; poll budget 40 µs: none, none, none, none