# O225: page_holds on titan at fc1fb7fc

`python3 -I shoal-spike-scan/results/o225/report.py ../shoal-benchmarks/shoal-spike-scan/results/o225/titan`

Runs: r1-1024,256-40,0.txt, r2-256,1024-0,40.txt, r3-1024,256-40,0.txt, r4-256,1024-0,40.txt

| Figure | 1024 KiB, poll budget 40 µs | 1024 KiB, timer alone | 256 KiB, poll budget 40 µs | 256 KiB, timer alone |
| --- | --- | --- | --- | --- |
| Shard's cpu | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] |
| Records in the partition | 85 [85, 85] | 85 [85, 85] | 337 [337, 337] | 337 [337, 337] |
| Pages beside the gets | 29 [17, 29] | 29 [17, 29] | 25 [25, 25] | 25 [25, 25] |
| A page's cost on its shard's cpu, µs | 239,787 [238,684, 403,881] | 239,197 [238,850, 403,858] | 281,320 [280,649, 283,063] | 279,985 [278,794, 280,539] |
| A page's cost a record, µs | 2,821 [2,808, 4,752] | 2,814 [2,810, 4,751] | 835 [833, 840] | 831 [827, 832] |
| Merge polls past 100 µs | 2,436 [1,428, 2,436] | 2,436 [1,428, 2,436] | 1.5 [0, 2] | 4,186 [4,176, 4,190] |
| Long merge polls held most by a look (look or validate) (walk-long-polls) | 2,436 [1,428, 2,436] | 2,436 [1,428, 2,436] | 1 [0, 1] | 4,184 [4,175, 4,186] |
| Longest merge poll, µs | 292 [287, 300] | 322 [290, 716] | 120 [98, 145] | 189 [161, 213] |
| Long merge polls' mean by the wall, µs | 221 [221, 224] | 222 [222, 224] | 123 [101, 124] | 114 [113, 115] |
| Their mean on the shard's cpu, µs | 220 [220, 223] | 222 [221, 223] | 121 [99, 123] | 113 [112, 114] |
| Their mean validate, µs | 201 [201, 204] | 202 [202, 203] | 49 [30, 87] | 103 [102, 104] |
| Their mean look apart from validate, µs | 19 [19, 20] | 20 [19, 20] | 13 [5, 20] | 11 [11, 11] |
| Validation's share of a look | 0.9 [0.9, 0.9] | 0.9 [0.9, 0.9] | 0.9 [0.6, 0.9] | 0.9 [0.9, 0.9] |
| Their faults, a run | 1 [1, 2] | 0 [0, 1] | 0 [0, 0] | 0 [0, 0] |
| Their involuntary switches, a run | 2 [2, 4] | 4.5 [3, 6] | 0 [0, 0] | 1.5 [0, 3] |
| Long merge polls with a get across their end | 2,352 [1,344, 2,352] | 2,352 [1,344, 2,352] | 1 [0, 2] | 4,019 [4,007, 4,022] |
| Every get beside, p99 µs | 488 [168, 493] | 488 [180, 491] | 174 [173, 174] | 282 [279, 283] |
| Every get beside, max µs | 3,835 [3,753, 3,876] | 3,881 [3,803, 3,961] | 3,814 [3,790, 3,842] | 3,940 [3,873, 3,989] |
| Gets alone, p99 µs | 126 [125, 134] | 125 [122, 127] | 126 [122, 133] | 130 [122, 133] |

- 1024 KiB, poll budget 40 µs, long merge polls held most by, run by run: validate 2436; validate 2436; validate 2436; validate 1428
- 1024 KiB, timer alone, long merge polls held most by, run by run: validate 1428; validate 2436; validate 2436; validate 2436
- 256 KiB, poll budget 40 µs, long merge polls held most by, run by run: heads 1, validate 1; heads 1, validate 1; validate 1; none
- 256 KiB, timer alone, long merge polls held most by, run by run: heads 1, validate 4175; heads 2, validate 4185; heads 2, validate 4183; heads 4, validate 4186