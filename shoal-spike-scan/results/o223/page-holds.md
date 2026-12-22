# O223 in process: page_holds before and after a client page's cut and its look took two polls

Written by `python3 -I shoal-spike-scan/results/o223/report.py ../shoal-benchmarks/shoal-spike-scan/results/o223/page-holds`
from eight runs (2026-12-22, europa, governor powersave, the shard on cpu 8, the harness on 9 to 14, storage on the
Optane, mimalloc at a purge delay of 100 ms, europa's tmdb node running on its own cpus), side A the build at
`e0ff7dec` (O224 applied) and side B at `accb3f7a` (O223), each its own release binary, both at the node's default
poll budget of 40 µs, in the order A B B A B A A B by run. Each cell is the median of a side's four runs with their
range.

Runs: r1-A.txt, r2-B.txt, r3-B.txt, r4-A.txt, r5-B.txt, r6-A.txt, r7-A.txt, r8-B.txt

## client

| Figure | before O223 (A) | O223 (B) | Ranges |
| --- | --- | --- | --- |
| Pages beside the gets | 752 [731, 774] | 752 [731, 774] | overlapping |
| A page's cost on its shard's cpu, µs | 10,486 [10,032, 10,778] | 10,501 [10,219, 10,786] | overlapping |
| Merge polls past 100 µs | 302 [211, 569] | 0 [0, 0] | disjoint |
| Task polls past 100 µs | 1 [1, 1] | 1.5 [1, 2] | overlapping |
| Longest merge poll, µs | 147 [139, 152] | 83 [82, 86] | disjoint |
| Longest task poll, µs | 116 [106, 139] | 130 [101, 155] | overlapping |
| Long merge polls recorded | 250 [182, 485] | 0 [0, 0] | disjoint |
| Long task polls recorded | 1 [1, 1] | 1.5 [1, 2] | overlapping |
| Long polls with a get across their end (scan-long-polls-with-a-get) | 223 [182, 485] | 1.5 [1, 2] | disjoint |
| A merge's waiting get had waited, median µs | 104 [104, 104] | - | - |
| A merge's waiting get had waited, p99 µs | 122 [121, 126] | - | - |
| A task's waiting get had waited, median µs | 116 [106, 139] | 130 [101, 155] | overlapping |
| Gets across a long poll's end | 223 [182, 485] | 1.5 [1, 2] | disjoint |
| Their p50, µs | 151 [149, 152] | 196 [164, 218] | disjoint |
| Their p99, µs | 192 [191, 194] | 196 [164, 218] | overlapping |
| Every other get beside | 285,038 [279,677, 286,473] | 285,206 [284,075, 286,392] | overlapping |
| Every other get's p50, µs | 25 [25, 26] | 25 [25, 25] | overlapping |
| Every other get's p99, µs | 78 [73, 79] | 94 [94, 98] | disjoint |
| Every other get's max, µs | 650 [601, 686] | 692 [621, 745] | overlapping |
| Every get beside, p99 µs | 88 [83, 93] | 94 [94, 98] | disjoint |
| Every get beside, max µs | 650 [601, 686] | 692 [621, 745] | overlapping |
| Gets beside past 1 ms | 0 [0, 0] | 0 [0, 0] | overlapping |

Long merges held most by, run by run: before O223 (A): fit 181, look 1, fit 477, look 8, fit 285, look 1, fit 212, look 1; O223 (B): none, none, none, none

Long tasks held most by, run by run: before O223 (A): chunk 1, chunk 1, chunk 1, chunk 1; O223 (B): chunk 2, chunk 1, chunk 2, chunk 1
