# O218's abfill: a merge's long polls and the host's memory, a side at a time

`FILL_BLOCKS=800 NAME=abfill sh shoal-spike-scan/results/o218/inproc.sh` at `b1227899`, untraced, each process begun on a host whose cache was filled to 800 free 2 MiB blocks, read by `python3 -I shoal-spike-scan/results/o218/report.py <inproc> abfill`. The data is `../shoal-benchmarks/shoal-spike-scan/results/o218/inproc/abfill/`.

12 processes, 36 runs, from `inproc/abfill/`.

## Every run

| Process | Side | Run | Merge polls past 1 ms | Past 10 ms | Longest, ms | Inserts a second | p99.9, ms | Max, ms | Compaction stalls | Fails | kcompactd wakes | THP faults | Fallbacks | Reclaim stalls | Swap out | Free 2 MiB blocks | Huge pages, MiB | defrag |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | --- |
| 1 | huge | 1 | 955 | 23 | 54.0 | 117,940 | 22.10 | 88.5 | 3698 | 3511 | 0 | 1778 | 515 | 1436 | 0 | 699, 26, 26 | 2126 | madvise |
| 1 | huge | 2 | 24 | 4 | 70.4 | 120,201 | 11.48 | 88.9 | 244 | 244 | 0 | 76 | 76 | 84 | 0 | 64, 27, 25 | 1168 | madvise |
| 1 | huge | 3 | 18 | 0 | 2.9 | 118,753 | 10.99 | 60.8 | 66 | 66 | 0 | 147 | 20 | 23 | 0 | 114, 31, 25 | 844 | madvise |
| 2 | small | 1 | 10 | 0 | 3.6 | 123,183 | 10.79 | 72.3 | 0 | 0 | 48 | 0 | 0 | 2 | 0 | 700, 702, 81 | 0 | madvise |
| 2 | small | 2 | 10 | 0 | 3.0 | 118,718 | 12.36 | 66.1 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 82, 86, 78 | 0 | madvise |
| 2 | small | 3 | 8 | 0 | 3.3 | 121,425 | 11.53 | 72.1 | 0 | 0 | 1 | 0 | 0 | 2 | 0 | 81, 81, 81 | 0 | madvise |
| 3 | defer | 1 | 16 | 0 | 1.5 | 119,575 | 10.80 | 65.5 | 0 | 0 | 38 | 1981 | 316 | 0 | 34 | 355, 25, 14 | 2454 | defer |
| 3 | defer | 2 | 13 | 0 | 1.6 | 122,670 | 11.43 | 49.0 | 0 | 0 | 0 | 240 | 0 | 0 | 0 | 86, 335, 229 | 1510 | defer |
| 3 | defer | 3 | 8 | 0 | 1.9 | 124,516 | 10.54 | 63.9 | 0 | 0 | 0 | 242 | 0 | 0 | 0 | 256, 220, 140 | 1070 | defer |
| 4 | defer | 1 | 10 | 0 | 3.1 | 118,173 | 11.49 | 61.1 | 0 | 0 | 61 | 1840 | 386 | 0 | 0 | 771, 89, 476 | 2334 | defer |
| 4 | defer | 2 | 7 | 0 | 1.5 | 98,838 | 12.88 | 47.1 | 0 | 0 | 0 | 1978 | 0 | 0 | 0 | 994, 2198, 407 | 2190 | defer |
| 4 | defer | 3 | 10 | 0 | 1.6 | 122,136 | 11.15 | 46.2 | 0 | 0 | 0 | 734 | 2 | 0 | 0 | 423, 394, 25 | 1758 | defer |
| 5 | small | 1 | 12 | 0 | 3.4 | 118,622 | 11.46 | 69.9 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 770, 772, 82 | 0 | madvise |
| 5 | small | 2 | 7 | 0 | 3.0 | 121,674 | 11.27 | 68.0 | 0 | 0 | 3 | 0 | 0 | 5 | 0 | 86, 86, 80 | 0 | madvise |
| 5 | small | 3 | 11 | 0 | 2.7 | 108,847 | 12.94 | 61.9 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 81, 81, 83 | 0 | madvise |
| 6 | huge | 1 | 571 | 91 | 57.8 | 117,010 | 28.88 | 141.0 | 5932 | 5487 | 0 | 459 | 1762 | 1843 | 0 | 789, 23, 23 | 1152 | madvise |
| 6 | huge | 2 | 744 | 8 | 41.2 | 119,858 | 12.36 | 96.7 | 2653 | 1562 | 0 | 2113 | 193 | 641 | 0 | 695, 210, 23 | 2534 | madvise |
| 6 | huge | 3 | 49 | 0 | 4.4 | 123,425 | 11.00 | 60.8 | 76 | 70 | 0 | 264 | 1 | 33 | 0 | 85, 64, 25 | 1484 | madvise |
| 7 | huge | 1 | 715 | 72 | 38.2 | 120,404 | 25.39 | 129.9 | 5702 | 5098 | 0 | 730 | 1560 | 1730 | 0 | 731, 26, 23 | 1474 | madvise |
| 7 | huge | 2 | 55 | 7 | 43.4 | 124,869 | 13.14 | 55.1 | 446 | 431 | 0 | 65 | 134 | 148 | 0 | 52, 24, 23 | 832 | madvise |
| 7 | huge | 3 | 33 | 1 | 32.3 | 116,189 | 12.15 | 58.9 | 191 | 191 | 0 | 89 | 55 | 68 | 0 | 83, 26, 23 | 536 | madvise |
| 8 | small | 1 | 11 | 0 | 3.4 | 121,412 | 10.64 | 63.0 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 781, 781, 289 | 0 | madvise |
| 8 | small | 2 | 14 | 0 | 3.4 | 115,034 | 11.25 | 43.6 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 275, 277, 179 | 0 | madvise |
| 8 | small | 3 | 11 | 0 | 2.9 | 121,298 | 10.82 | 55.8 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 183, 183, 81 | 0 | madvise |
| 9 | defer | 1 | 7 | 0 | 1.6 | 109,108 | 12.17 | 68.8 | 0 | 0 | 0 | 2096 | 14 | 0 | 280482 | 444, 644, 76 | 2406 | defer |
| 9 | defer | 2 | 10 | 0 | 2.1 | 110,845 | 12.62 | 65.7 | 0 | 0 | 0 | 210 | 0 | 0 | 61253 | 81, 102, 30 | 1214 | defer |
| 9 | defer | 3 | 7 | 0 | 2.2 | 120,502 | 12.15 | 55.4 | 0 | 0 | 5 | 282 | 40 | 0 | 21164 | 159, 79, 109 | 1142 | defer |
| 10 | defer | 1 | 13 | 0 | 1.8 | 123,376 | 11.59 | 64.3 | 0 | 0 | 53 | 1972 | 394 | 0 | 0 | 773, 75, 307 | 2368 | defer |
| 10 | defer | 2 | 13 | 0 | 2.3 | 110,944 | 11.65 | 60.1 | 0 | 0 | 0 | 154 | 0 | 0 | 0 | 292, 224, 221 | 1360 | defer |
| 10 | defer | 3 | 12 | 0 | 2.0 | 119,036 | 11.23 | 45.9 | 0 | 0 | 0 | 217 | 0 | 0 | 0 | 311, 261, 208 | 1022 | defer |
| 11 | small | 1 | 15 | 0 | 3.1 | 125,869 | 11.16 | 83.3 | 0 | 0 | 0 | 0 | 0 | 33 | 0 | 695, 696, 211 | 0 | madvise |
| 11 | small | 2 | 10 | 0 | 3.3 | 120,513 | 10.90 | 66.3 | 0 | 0 | 1 | 0 | 0 | 0 | 0 | 221, 222, 107 | 0 | madvise |
| 11 | small | 3 | 10 | 0 | 2.4 | 104,941 | 12.48 | 56.5 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 86, 88, 85 | 0 | madvise |
| 12 | huge | 1 | 560 | 28 | 73.0 | 100,169 | 35.15 | 116.6 | 4153 | 3617 | 0 | 902 | 1041 | 1258 | 0 | 501, 7, 18 | 1256 | madvise |
| 12 | huge | 2 | 127 | 20 | 42.1 | 116,656 | 17.12 | 115.7 | 1153 | 1104 | 0 | 112 | 355 | 371 | 0 | 38, 21, 18 | 754 | madvise |
| 12 | huge | 3 | 208 | 8 | 115.9 | 113,979 | 15.62 | 122.9 | 1372 | 1229 | 0 | 1873 | 292 | 456 | 0 | 737, 926, 18 | 2124 | madvise |

## Each process's first run, its heap cold

Medians and ranges over 4 huge, 4 small, 4 defer runs; each side against huge, and whether the ranges are apart.

| Figure | huge | small | defer | small / huge | defer / huge |
| --- | ---: | ---: | ---: | ---: | ---: |
| merge polls past 1 ms | 643 [560, 955] | 11.5 [10, 15] | 11.5 [7, 16] | 0.018, apart | 0.018, apart |
| merge polls past 10 ms | 50 [23, 91] | 0 [0, 0] | 0 [0, 0] | 0.000, apart | 0.000, apart |
| longest merge poll, ms | 55.94 [38.21, 73] | 3.379 [3.115, 3.572] | 1.692 [1.542, 3.087] | 0.060, apart | 0.030, apart |
| inserts a second | 117,475 [100,169, 120,404] | 122,298 [118,622, 125,869] | 118,874 [109,108, 123,376] | 1.041, no | 1.012, no |
| insert p99, ms | 8.428 [7.964, 9.754] | 7.068 [6.983, 7.554] | 7.44 [7.184, 7.953] | 0.839, apart | 0.883, apart |
| insert p99.9, ms | 27.13 [22.1, 35.15] | 10.98 [10.64, 11.46] | 11.54 [10.8, 12.17] | 0.405, apart | 0.425, apart |
| insert max, ms | 123.2 [88.53, 141] | 71.08 [63.01, 83.3] | 64.9 [61.1, 68.83] | 0.577, apart | 0.527, apart |
| cpu an insert, µs | 47.44 [46.38, 51.18] | 46.15 [45.24, 46.77] | 47.28 [45.67, 47.88] | 0.973, no | 0.997, no |
| huge pages at the end, MiB | 1,365 [1,152, 2,126] | 0 [0, 0] | 2,387 [2,334, 2,454] | 0.000, apart | 1.749, apart |
| resident at the end, MiB | 6,699 [5,919, 6,908] | 6,648 [6,552, 6,852] | 6,715 [6,311, 6,912] | 0.992, no | 1.002, no |
| free 2 MiB blocks at the window's start | 24.5 [7, 26] | 737 [696, 781] | 82 [25, 644] | 30.082, apart | 3.347, no |
| free 2 MiB blocks at its end | 23 [18, 26] | 146.5 [81, 289] | 191.5 [14, 476] | 6.370, apart | 8.326, no |
| window's compact_stall | 4,928 [3,698, 5,932] | 0 [0, 0] | 0 [0, 0] | 0.000, apart | 0.000, apart |
| window's compact_fail | 4,358 [3,511, 5,487] | 0 [0, 0] | 0 [0, 0] | 0.000, apart | 0.000, apart |
| window's compact_daemon_wake | 0 [0, 0] | 0.5 [0, 48] | 45.5 [0, 61] | -, no | -, no |
| window's thp_fault_alloc | 816 [459, 1,778] | 0 [0, 0] | 1,976 [1,840, 2,096] | 0.000, apart | 2.422, apart |
| window's thp_fault_fallback | 1,300 [515, 1,762] | 0 [0, 0] | 351 [14, 394] | 0.000, apart | 0.270, apart |
| window's pswpout | 0 [0, 0] | 0 [0, 0] | 17 [0, 280,482] | -, no | -, no |
| window's direct reclaim stalls | 1,583 [1,258, 1,843] | 1 [0, 33] | 0 [0, 0] | 0.001, apart | 0.000, apart |

## The runs after it

Medians and ranges over 8 huge, 8 small, 8 defer runs; each side against huge, and whether the ranges are apart.

| Figure | huge | small | defer | small / huge | defer / huge |
| --- | ---: | ---: | ---: | ---: | ---: |
| merge polls past 1 ms | 52 [18, 744] | 10 [7, 14] | 10 [7, 13] | 0.192, apart | 0.192, apart |
| merge polls past 10 ms | 5.5 [0, 20] | 0 [0, 0] | 0 [0, 0] | 0.000, no | 0.000, no |
| longest merge poll, ms | 41.68 [2.9, 115.9] | 2.99 [2.403, 3.425] | 1.929 [1.548, 2.318] | 0.072, no | 0.046, apart |
| inserts a second | 119,305 [113,979, 124,869] | 119,616 [104,941, 121,674] | 119,769 [98,838, 124,516] | 1.003, no | 1.004, no |
| insert p99, ms | 7.559 [7.218, 8.047] | 7.589 [7.205, 8.541] | 7.364 [6.852, 8.866] | 1.004, no | 0.974, no |
| insert p99.9, ms | 12.26 [10.99, 17.12] | 11.4 [10.82, 12.94] | 11.54 [10.54, 12.88] | 0.930, no | 0.942, no |
| insert max, ms | 74.81 [55.13, 122.9] | 63.99 [43.57, 72.1] | 52.21 [45.9, 65.66] | 0.855, no | 0.698, no |
| cpu an insert, µs | 47.06 [45.31, 48.68] | 47.03 [46.04, 50.91] | 46.66 [45.68, 52.97] | 0.999, no | 0.991, no |
| huge pages at the end, MiB | 1,006 [536, 2,534] | 0 [0, 0] | 1,287 [1,022, 2,190] | 0.000, apart | 1.279, no |
| resident at the end, MiB | 7,082 [6,598, 7,264] | 6,938 [6,801, 7,163] | 7,039 [6,094, 7,266] | 0.980, no | 0.994, no |
| free 2 MiB blocks at the window's start | 29 [21, 926] | 87 [81, 277] | 242.5 [79, 2,198] | 3.000, no | 8.362, no |
| free 2 MiB blocks at its end | 23 [18, 25] | 82 [78, 179] | 174 [25, 407] | 3.565, apart | 7.565, no |
| window's compact_stall | 345 [66, 2,653] | 0 [0, 0] | 0 [0, 0] | 0.000, apart | 0.000, apart |
| window's compact_fail | 337.5 [66, 1,562] | 0 [0, 0] | 0 [0, 0] | 0.000, apart | 0.000, apart |
| window's compact_daemon_wake | 0 [0, 0] | 1 [0, 3] | 0 [0, 5] | -, no | -, no |
| window's thp_fault_alloc | 129.5 [65, 2,113] | 0 [0, 0] | 241 [154, 1,978] | 0.000, apart | 1.861, no |
| window's thp_fault_fallback | 105 [1, 355] | 0 [0, 0] | 0 [0, 40] | 0.000, apart | 0.000, no |
| window's pswpout | 0 [0, 0] | 0 [0, 0] | 0 [0, 61,253] | -, no | -, no |
| window's direct reclaim stalls | 116 [23, 641] | 0 [0, 5] | 0 [0, 0] | 0.000, apart | 0.000, apart |

## The traced runs

| Process | Side | Run | Merge polls past 1 ms | Kept whole, a merge's | Joined | With stacks | Huge-page faults | Compactions | Reclaims | Collections |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |