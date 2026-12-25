# X43's leg 4: side A's Big rounds, judged as M23's exit judged them

<!-- written by m23-report.py over a directory linking side A's rounds (1, 6, 7, 12) of ../shoal-benchmarks/shoal-spike-scan/results/x43/whole/m23: mkdir l4/A; ln -s <whole>/m23/m23-r<N>-big.json <whole>/m23/m23-r<N>-load.json l4/A/; python3 -I shoal-spike-scan/results/m23-report.py l4/A -->

### Big alone

| Figure | Rounds |
| --- | --- |
| MiB a second | 158 [157, 160] (n 4) |
| Zen1 hosts' device KiB a read | 30.7 [30.7, 31.6] (n 4) |
| Zen1 hosts' device busy ms a second | 74.9 [66.4, 80.4] (n 4) |
| Zen1 hosts' node cpu a second | 0.564 [0.563, 0.57] (n 4) |
| Zen1 hosts' node cpu us a partition | 22.2 [21.8, 22.3] (n 4) |
| Zen1 hosts' partitions a device read | 28.4 [28.3, 29.3] (n 4) |
| Zen1 hosts' partitions a walk read | 29.2 [29.2, 30.2] (n 4) |
| Zen1 hosts' scan MiB a second | 30.2 [30, 30.4] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 2.49 [2.47, 2.51] (n 4) |
| Zen1 hosts' scans' busy ms a second | 75.2 [75.1, 75.2] (n 4) |
| europa's device KiB a read | 33.2 [31.9, 34.2] (n 4) |
| europa's device busy ms a second | 64.4 [63.8, 64.7] (n 4) |
| europa's node cpu a second | 0.388 [0.381, 0.39] (n 4) |
| europa's node cpu us a partition | 3.54 [3.53, 3.59] (n 4) |
| europa's partitions a device read | 30.6 [29.4, 31.3] (n 4) |
| europa's partitions a walk read | 32.4 [31, 33.4] (n 4) |
| europa's scan MiB a second | 128 [127, 129] (n 4) |
| europa's scans' busy ms a MiB | 0.585 [0.58, 0.591] (n 4) |
| europa's scans' busy ms a second | 74.8 [74.7, 75.6] (n 4) |
| pages shed a page | 0 [0, 0] (n 4) |
| partitions a second | 1.61e+05 [1.59e+05, 1.63e+05] (n 4) |

### Keyword alone

| Figure | Rounds |
| --- | --- |
| MiB a second | 20.7 [18.5, 23] (n 4) |
| Zen1 hosts' device KiB a read | 7.23 [4.49, 10.6] (n 4) |
| Zen1 hosts' device busy ms a second | 61.7 [58.4, 71] (n 4) |
| Zen1 hosts' node cpu a second | 0.559 [0.553, 0.568] (n 4) |
| Zen1 hosts' node cpu us a partition | 15.5 [11.5, 19.9] (n 4) |
| Zen1 hosts' partitions a device read | 36.4 [23.7, 54.2] (n 4) |
| Zen1 hosts' partitions a walk read | 2.3 [1.43, 3.33] (n 4) |
| Zen1 hosts' scan MiB a second | 10.8 [9.22, 12.5] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 6.84 [5.83, 8.02] (n 4) |
| Zen1 hosts' scans' busy ms a second | 73.4 [73, 73.9] (n 4) |
| europa's device KiB a read | 4.08 [3.9, 4.11] (n 4) |
| europa's device busy ms a second | 40.8 [39.1, 42.3] (n 4) |
| europa's node cpu a second | 0.35 [0.343, 0.354] (n 4) |
| europa's node cpu us a partition | 2.52 [2.44, 2.55] (n 4) |
| europa's partitions a device read | 23.9 [23.4, 25.3] (n 4) |
| europa's partitions a walk read | 1.49 [1.44, 1.5] (n 4) |
| europa's scan MiB a second | 42.5 [42.2, 43.2] (n 4) |
| europa's scans' busy ms a MiB | 1.7 [1.69, 1.71] (n 4) |
| europa's scans' busy ms a second | 72.2 [71.6, 73.3] (n 4) |
| pages shed a page | 0 [0, 0] (n 4) |
| partitions a second | 2.16e+05 [1.93e+05, 2.41e+05] (n 4) |

### cell

| Figure | Rounds |
| --- | --- |
| insert p99 ms, alone | 35.7 [35.3, 37.6] (n 4) |
| read p99 ms, alone | 4.79 [4.77, 4.94] (n 4) |
| reads a second, alone | 2.9e+03 [2.9e+03, 2.9e+03] (n 4) |

### cell beside Big

| Figure | Rounds |
| --- | --- |
| Resident evictions in the capture | 0 [0, 0] (n 4) |
| Zen1 hosts' partitions a walk read | 28.3 [25.9, 29.9] (n 4) |
| Zen1 hosts' scan MiB a second | 1.38 [1.24, 1.4] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 7.33 [7.25, 8.07] (n 4) |
| Zen1 hosts' scans' busy ms a second | 10.1 [9.95, 10.3] (n 4) |
| cell arms whose feed wrapped | 0 [0, 0] (n 4) |
| cell arms whose inserts fell | 0 [0, 0] (n 4) |
| cell insert pool, rows | 1e+06 [1e+06, 1e+06] (n 4) |
| cell inserts, its longest arm | 4.65e+05 [4.64e+05, 4.65e+05] (n 4) |
| europa's partitions a walk read | 32.3 [30.8, 33.4] (n 4) |
| europa's scan MiB a second | 19.2 [19.1, 19.4] (n 4) |
| europa's scans' busy ms a MiB | 0.61 [0.598, 0.617] (n 4) |
| europa's scans' busy ms a second | 11.7 [11.6, 11.8] (n 4) |
| event p99 ratio permille | 1.12e+03 [1.08e+03, 1.13e+03] (n 4) |
| insert p99 a second, before | 33.8 [33.4, 34.9] (n 4) |
| insert p99 a second, during before the wrap | 34.8 [34.1, 35.6] (n 4) |
| insert p99 a second, during before the wrap / before | 1.02 [1.01, 1.05] (n 4) |
| insert p99 during / before | 1.12 [1.08, 1.13] (n 4) |
| insert p99 during / mean of before and after | 1.07 [1.06, 1.11] (n 4) |
| insert p99 ms after | 36.7 [35, 37.5] (n 4) |
| insert p99 ms before | 34.1 [33.7, 36] (n 4) |
| insert p99 ms during | 38.5 [37.3, 38.9] (n 4) |
| inserts a second before | 2.91e+03 [2.91e+03, 2.91e+03] (n 4) |
| inserts a second during | 2.89e+03 [2.89e+03, 2.89e+03] (n 4) |
| members' peak resident over the node's memory | 0.541 [0.534, 0.552] (n 4) |
| page paced p99 ms | 0 [0, 0] (n 4) |
| read p99 a second, before | 3.4 [3.28, 3.83] (n 4) |
| read p99 a second, during before the wrap | 3.58 [3.43, 3.7] (n 4) |
| read p99 a second, during before the wrap / before | 1.03 [0.951, 1.12] (n 4) |
| read p99 during / before | 1.06 [1.02, 1.12] (n 4) |
| read p99 during / mean of before and after | 1.07 [1.04, 1.13] (n 4) |
| read p99 ms after | 3.46 [3.3, 3.73] (n 4) |
| read p99 ms before | 3.53 [3.31, 3.83] (n 4) |
| read p99 ms during | 3.76 [3.63, 3.95] (n 4) |
| reads a second before | 2.89e+03 [2.89e+03, 2.89e+03] (n 4) |
| reads a second during | 2.91e+03 [2.91e+03, 2.91e+03] (n 4) |
| scan captures past 100 us in the capture, by the wall | 46 [44, 53] (n 4) |
| scan captures past 100 us in the capture, on their own cpu | 36.5 [34, 46] (n 4) |
| scan encode steps past 100 us in the capture, by the wall | 27 [7, 30] (n 4) |
| scan encode steps past 100 us in the capture, on their own cpu | 23.5 [6, 28] (n 4) |
| scan index steps past 100 us in the capture, by the wall | 0 [0, 0] (n 4) |
| scan index steps past 100 us in the capture, on their own cpu | 0 [0, 0] (n 4) |
| scan longest step us in the capture | 354 [252, 1.01e+03] (n 4) |
| scan partitions a second | 1.11e+05 [1.11e+05, 1.11e+05] (n 4) |
| scan steps in the capture | 1.23e+05 [1.19e+05, 1.29e+05] (n 4) |
| scan steps past 100 us by the wall alone in the capture | 11.5 [7, 16] (n 4) |
| scan steps past 100 us in the capture | 73.5 [51, 82] (n 4) |
| scan steps past 100 us on their own cpu in the capture | 59.5 [44, 71] (n 4) |
| seconds of the scan before the wrap | 26.7 [26.4, 26.9] (n 4) |
| whole scan s | 26.7 [26.4, 26.9] (n 4) |

### Scan steps past 100 us, by arm and member

Each cell is a member's KiB a resident partition handed out, then its steps past 100 us of its steps.

| Round | Arm | europa | hyperion | titan |
| --- | --- | --- | --- | --- |
| 1 | big rw50/b1/scan | 1.7 KiB, 0 of 6341 | 2.0 KiB, 3 of 499 | 1.4 KiB, 1 of 649 |
| 1 | big scan/Big/none | 1.3 KiB, 0 of 39338 | 1.4 KiB, 18 of 9800 | 1.4 KiB, 17 of 9964 |
| 1 | big scan/Keyword/none | 52.0 KiB, 4 of 44281 | 26.8 KiB, 3 of 6025 | 2.0 KiB, 5 of 8513 |
| 6 | big rw50/b1/scan | 2.2 KiB, 0 of 6516 | 1.7 KiB, 2 of 567 | 1.6 KiB, 2 of 508 |
| 6 | big scan/Big/none | 1.3 KiB, 0 of 38749 | 1.4 KiB, 26 of 9889 | 1.4 KiB, 22 of 9712 |
| 6 | big scan/Keyword/none | 53.3 KiB, 3 of 42490 | 126.1 KiB, 15 of 6729 | 95.4 KiB, 12 of 5558 |
| 7 | big rw50/b1/scan | 1.7 KiB, 0 of 6596 | 2.7 KiB, 2 of 622 | 1.5 KiB, 3 of 610 |
| 7 | big scan/Big/none | 1.3 KiB, 0 of 39206 | 1.4 KiB, 14 of 9610 | 1.4 KiB, 20 of 9775 |
| 7 | big scan/Keyword/none | 61.6 KiB, 4 of 47083 | 61.2 KiB, 14 of 5158 | 19.6 KiB, 12 of 10068 |
| 12 | big rw50/b1/scan | 1.4 KiB, 0 of 6074 | 1.5 KiB, 1 of 475 | 1.4 KiB, 4 of 475 |
| 12 | big scan/Big/none | 1.3 KiB, 0 of 38318 | 1.4 KiB, 16 of 9583 | 1.4 KiB, 25 of 9595 |
| 12 | big scan/Keyword/none | 48.1 KiB, 4 of 39953 | 73.2 KiB, 10 of 8053 | 45.1 KiB, 18 of 6002 |

### Scan steps by kind, by arm and member

Past 100 us by the wall and on the step's own cpu; of those on their own cpu, the steps that took a page fault, and of those by the wall, the steps whose thread left its cpu inside them (item 353, `-` in a capture from before it); a mean step is its wall/own cpu, the keys it looked at, the rows and bytes it copied, for every step of the kind and for those past 100 us by the wall.

| Round | Arm | Member | Kind | Steps | Past 100 us, wall / own cpu | Faulted / switched | Mean step | Mean step past 100 us |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | big rw50/b1/scan | europa | captures | 6103 | 0 / 0 | 0 / 0 | 8/7 us, 8 keys, 4 rows, 3.7 KiB | - |
| 1 | big rw50/b1/scan | europa | encodes | 238 | 0 / 0 | 0 / 0 | 20/19 us, 1 keys, 217 rows, 33.5 KiB | - |
| 1 | big rw50/b1/scan | hyperion | captures | 442 | 2 / 0 | 0 / 2 | 31/28 us, 15 keys, 6 rows, 6.4 KiB | 129/39 us, 22 keys, 0 rows, 0.0 KiB |
| 1 | big rw50/b1/scan | hyperion | encodes | 57 | 1 / 1 | 1 / 0 | 35/33 us, 2 keys, 142 rows, 24.5 KiB | 103/102 us, 1 keys, 252 rows, 43.3 KiB |
| 1 | big rw50/b1/scan | titan | captures | 628 | 1 / 0 | 0 / 1 | 30/27 us, 14 keys, 6 rows, 6.2 KiB | 126/31 us, 6 keys, 0 rows, 0.0 KiB |
| 1 | big rw50/b1/scan | titan | encodes | 21 | 0 / 0 | 0 / 0 | 17/15 us, 7 keys, 26 rows, 9.7 KiB | - |
| 1 | big scan/Big/none | europa | captures | 39338 | 0 / 0 | 0 / 0 | 7/6 us, 9 keys, 4 rows, 3.8 KiB | - |
| 1 | big scan/Big/none | hyperion | captures | 9702 | 18 / 17 | 0 / 0 | 28/26 us, 19 keys, 8 rows, 8.3 KiB | 119/111 us, 17 keys, 3 rows, 3.3 KiB |
| 1 | big scan/Big/none | hyperion | encodes | 98 | 0 / 0 | 0 / 0 | 13/11 us, 6 keys, 6 rows, 6.4 KiB | - |
| 1 | big scan/Big/none | titan | captures | 9885 | 17 / 15 | 0 / 0 | 28/26 us, 19 keys, 8 rows, 8.5 KiB | 123/115 us, 18 keys, 4 rows, 3.8 KiB |
| 1 | big scan/Big/none | titan | encodes | 79 | 0 / 0 | 0 / 0 | 15/12 us, 8 keys, 8 rows, 7.7 KiB | - |
| 1 | big scan/Keyword/none | europa | captures | 21238 | 1 / 1 | 0 / 0 | 11/10 us, 2 keys, 3 rows, 0.5 KiB | 114/113 us, 1 keys, 0 rows, 0.0 KiB |
| 1 | big scan/Keyword/none | europa | encodes | 23043 | 3 / 2 | 1 / 0 | 21/20 us, 1 keys, 235 rows, 36.7 KiB | 115/115 us, 1 keys, 320 rows, 47.8 KiB |
| 1 | big scan/Keyword/none | hyperion | captures | 4699 | 0 / 0 | 0 / 0 | 33/31 us, 1 keys, 0 rows, 0.2 KiB | - |
| 1 | big scan/Keyword/none | hyperion | encodes | 1326 | 3 / 3 | 3 / 0 | 36/34 us, 1 keys, 155 rows, 25.1 KiB | 124/123 us, 1 keys, 233 rows, 45.4 KiB |
| 1 | big scan/Keyword/none | titan | captures | 8235 | 5 / 5 | 1 / 1 | 31/28 us, 0 keys, 0 rows, 0.1 KiB | 296/120 us, 0 keys, 0 rows, 0.0 KiB |
| 1 | big scan/Keyword/none | titan | encodes | 278 | 0 / 0 | 0 / 0 | 14/12 us, 1 keys, 30 rows, 4.8 KiB | - |
| 6 | big rw50/b1/scan | europa | captures | 6100 | 0 / 0 | 0 / 0 | 8/7 us, 8 keys, 4 rows, 3.6 KiB | - |
| 6 | big rw50/b1/scan | europa | encodes | 416 | 0 / 0 | 0 / 0 | 24/23 us, 1 keys, 250 rows, 38.2 KiB | - |
| 6 | big rw50/b1/scan | hyperion | captures | 524 | 2 / 2 | 0 / 0 | 30/28 us, 16 keys, 7 rows, 7.1 KiB | 122/120 us, 9 keys, 2 rows, 2.0 KiB |
| 6 | big rw50/b1/scan | hyperion | encodes | 43 | 0 / 0 | 0 / 0 | 34/31 us, 2 keys, 138 rows, 21.4 KiB | - |
| 6 | big rw50/b1/scan | titan | captures | 478 | 1 / 1 | 0 / 0 | 29/26 us, 16 keys, 7 rows, 7.2 KiB | 116/114 us, 39 keys, 12 rows, 12.2 KiB |
| 6 | big rw50/b1/scan | titan | encodes | 30 | 1 / 1 | 1 / 0 | 37/34 us, 3 keys, 136 rows, 24.4 KiB | 118/117 us, 1 keys, 253 rows, 41.2 KiB |
| 6 | big scan/Big/none | europa | captures | 38749 | 0 / 0 | 0 / 0 | 7/6 us, 9 keys, 4 rows, 3.8 KiB | - |
| 6 | big scan/Big/none | hyperion | captures | 9807 | 26 / 21 | 1 / 0 | 28/26 us, 19 keys, 8 rows, 8.2 KiB | 121/111 us, 10 keys, 2 rows, 1.9 KiB |
| 6 | big scan/Big/none | hyperion | encodes | 82 | 0 / 0 | 0 / 0 | 16/13 us, 6 keys, 6 rows, 6.2 KiB | - |
| 6 | big scan/Big/none | titan | captures | 9641 | 22 / 20 | 0 / 0 | 28/26 us, 19 keys, 8 rows, 8.5 KiB | 125/118 us, 26 keys, 6 rows, 6.6 KiB |
| 6 | big scan/Big/none | titan | encodes | 71 | 0 / 0 | 0 / 0 | 15/12 us, 7 keys, 7 rows, 7.5 KiB | - |
| 6 | big scan/Keyword/none | europa | captures | 20906 | 1 / 1 | 0 / 0 | 10/10 us, 2 keys, 3 rows, 0.5 KiB | 102/101 us, 2 keys, 0 rows, 0.0 KiB |
| 6 | big scan/Keyword/none | europa | encodes | 21584 | 2 / 1 | 0 / 0 | 21/20 us, 1 keys, 235 rows, 37.0 KiB | 112/111 us, 1 keys, 322 rows, 47.4 KiB |
| 6 | big scan/Keyword/none | hyperion | captures | 3645 | 0 / 0 | 0 / 0 | 33/31 us, 1 keys, 2 rows, 0.3 KiB | - |
| 6 | big scan/Keyword/none | hyperion | encodes | 3084 | 15 / 13 | 13 / 0 | 45/44 us, 1 keys, 241 rows, 36.3 KiB | 146/145 us, 1 keys, 272 rows, 42.4 KiB |
| 6 | big scan/Keyword/none | titan | captures | 4103 | 1 / 1 | 0 / 0 | 32/30 us, 0 keys, 0 rows, 0.1 KiB | 143/140 us, 0 keys, 0 rows, 0.0 KiB |
| 6 | big scan/Keyword/none | titan | encodes | 1455 | 11 / 10 | 10 / 0 | 44/43 us, 1 keys, 229 rows, 34.6 KiB | 132/130 us, 1 keys, 260 rows, 44.0 KiB |
| 7 | big rw50/b1/scan | europa | captures | 6096 | 0 / 0 | 0 / 0 | 10/9 us, 22 keys, 10 rows, 9.8 KiB | - |
| 7 | big rw50/b1/scan | europa | encodes | 500 | 0 / 0 | 0 / 0 | 21/20 us, 3 keys, 237 rows, 39.2 KiB | - |
| 7 | big rw50/b1/scan | hyperion | captures | 505 | 1 / 0 | 0 / 1 | 30/27 us, 16 keys, 7 rows, 7.1 KiB | 102/30 us, 9 keys, 0 rows, 0.0 KiB |
| 7 | big rw50/b1/scan | hyperion | encodes | 117 | 1 / 1 | 1 / 0 | 44/42 us, 1 keys, 208 rows, 31.7 KiB | 106/105 us, 1 keys, 257 rows, 39.6 KiB |
| 7 | big rw50/b1/scan | titan | captures | 578 | 3 / 0 | 0 / 2 | 31/28 us, 15 keys, 6 rows, 6.3 KiB | 245/53 us, 14 keys, 4 rows, 3.7 KiB |
| 7 | big rw50/b1/scan | titan | encodes | 32 | 0 / 0 | 0 / 0 | 23/21 us, 3 keys, 84 rows, 15.3 KiB | - |
| 7 | big scan/Big/none | europa | captures | 39049 | 0 / 0 | 0 / 0 | 9/8 us, 24 keys, 10 rows, 10.4 KiB | - |
| 7 | big scan/Big/none | europa | encodes | 157 | 0 / 0 | 0 / 0 | 16/16 us, 35 keys, 35 rows, 35.2 KiB | - |
| 7 | big scan/Big/none | hyperion | captures | 9536 | 14 / 13 | 0 / 0 | 28/26 us, 19 keys, 8 rows, 8.3 KiB | 127/124 us, 9 keys, 2 rows, 2.5 KiB |
| 7 | big scan/Big/none | hyperion | encodes | 74 | 0 / 0 | 0 / 0 | 15/12 us, 8 keys, 8 rows, 7.7 KiB | - |
| 7 | big scan/Big/none | titan | captures | 9691 | 20 / 17 | 0 / 2 | 28/26 us, 19 keys, 8 rows, 8.4 KiB | 123/109 us, 10 keys, 1 rows, 1.0 KiB |
| 7 | big scan/Big/none | titan | encodes | 84 | 0 / 0 | 0 / 0 | 14/11 us, 6 keys, 6 rows, 5.8 KiB | - |
| 7 | big scan/Keyword/none | europa | captures | 21305 | 0 / 0 | 0 / 0 | 10/9 us, 2 keys, 3 rows, 0.5 KiB | - |
| 7 | big scan/Keyword/none | europa | encodes | 25778 | 4 / 4 | 0 / 0 | 21/20 us, 1 keys, 247 rows, 38.7 KiB | 132/131 us, 1 keys, 314 rows, 48.1 KiB |
| 7 | big scan/Keyword/none | hyperion | captures | 3513 | 0 / 0 | 0 / 0 | 33/31 us, 1 keys, 1 rows, 0.3 KiB | - |
| 7 | big scan/Keyword/none | hyperion | encodes | 1645 | 14 / 13 | 12 / 0 | 45/44 us, 1 keys, 211 rows, 32.0 KiB | 149/148 us, 1 keys, 262 rows, 42.7 KiB |
| 7 | big scan/Keyword/none | titan | captures | 8538 | 6 / 5 | 0 / 0 | 33/31 us, 1 keys, 0 rows, 0.1 KiB | 121/117 us, 1 keys, 0 rows, 0.0 KiB |
| 7 | big scan/Keyword/none | titan | encodes | 1530 | 6 / 4 | 3 / 0 | 31/29 us, 1 keys, 138 rows, 22.4 KiB | 110/109 us, 1 keys, 220 rows, 37.7 KiB |
| 12 | big rw50/b1/scan | europa | captures | 5886 | 0 / 0 | 0 / 0 | 10/9 us, 23 keys, 10 rows, 10.0 KiB | - |
| 12 | big rw50/b1/scan | europa | encodes | 188 | 0 / 0 | 0 / 0 | 20/19 us, 6 keys, 212 rows, 37.4 KiB | - |
| 12 | big rw50/b1/scan | hyperion | captures | 456 | 1 / 0 | 0 / 1 | 29/26 us, 18 keys, 8 rows, 8.1 KiB | 111/37 us, 11 keys, 0 rows, 0.0 KiB |
| 12 | big rw50/b1/scan | hyperion | encodes | 19 | 0 / 0 | 0 / 0 | 31/29 us, 4 keys, 125 rows, 20.5 KiB | - |
| 12 | big rw50/b1/scan | titan | captures | 462 | 4 / 0 | 0 / 4 | 31/26 us, 18 keys, 8 rows, 7.9 KiB | 149/39 us, 12 keys, 1 rows, 1.0 KiB |
| 12 | big rw50/b1/scan | titan | encodes | 13 | 0 / 0 | 0 / 0 | 18/15 us, 7 keys, 27 rows, 9.7 KiB | - |
| 12 | big scan/Big/none | europa | captures | 38112 | 0 / 0 | 0 / 0 | 9/8 us, 23 keys, 10 rows, 10.2 KiB | - |
| 12 | big scan/Big/none | europa | encodes | 206 | 0 / 0 | 0 / 0 | 18/17 us, 36 keys, 36 rows, 36.4 KiB | - |
| 12 | big scan/Big/none | hyperion | captures | 9521 | 16 / 13 | 0 / 0 | 28/26 us, 19 keys, 8 rows, 8.3 KiB | 122/113 us, 10 keys, 2 rows, 2.3 KiB |
| 12 | big scan/Big/none | hyperion | encodes | 62 | 0 / 0 | 0 / 0 | 14/11 us, 5 keys, 5 rows, 5.2 KiB | - |
| 12 | big scan/Big/none | titan | captures | 9520 | 25 / 19 | 0 / 0 | 28/26 us, 19 keys, 8 rows, 8.2 KiB | 121/112 us, 21 keys, 3 rows, 3.5 KiB |
| 12 | big scan/Big/none | titan | encodes | 75 | 0 / 0 | 0 / 0 | 15/12 us, 7 keys, 7 rows, 7.3 KiB | - |
| 12 | big scan/Keyword/none | europa | captures | 21397 | 2 / 2 | 0 / 0 | 9/9 us, 2 keys, 2 rows, 0.6 KiB | 121/120 us, 2 keys, 15 rows, 2.9 KiB |
| 12 | big scan/Keyword/none | europa | encodes | 18556 | 2 / 2 | 1 / 0 | 21/21 us, 1 keys, 243 rows, 38.2 KiB | 113/112 us, 1 keys, 128 rows, 25.3 KiB |
| 12 | big scan/Keyword/none | hyperion | captures | 3848 | 0 / 0 | 0 / 0 | 35/33 us, 1 keys, 2 rows, 0.5 KiB | - |
| 12 | big scan/Keyword/none | hyperion | encodes | 4205 | 10 / 9 | 6 / 0 | 44/43 us, 1 keys, 232 rows, 35.4 KiB | 146/144 us, 1 keys, 276 rows, 43.3 KiB |
| 12 | big scan/Keyword/none | titan | captures | 3790 | 0 / 0 | 0 / 0 | 32/30 us, 1 keys, 1 rows, 0.6 KiB | - |
| 12 | big scan/Keyword/none | titan | encodes | 2212 | 18 / 17 | 17 / 0 | 47/45 us, 1 keys, 244 rows, 37.1 KiB | 126/125 us, 1 keys, 275 rows, 44.0 KiB |

### Scan captures by their parts, by arm and member

A capture's parts by the wall: its keys looked at, kept, selected and sorted; its plan of each key; its archive's view; and the rest of its step. *Long* is a capture past 100 us on its own cpu, and *held by* counts those by the part that took the most of each, those its view held by its view's delta, runs and rest; a mean is keys/plan/view/rest, then the keys it planned, the archive map's delta entries its view copied and the runs it took a cursor over, and where timed the view's delta/runs/rest.

| Round | Arm | Member | Captures | Long | Held by keys/plan/view/rest (view's delta/runs/rest) | Mean capture | Its plan and view | Mean long capture | Its plan and view |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | big rw50/b1/scan | europa | 8414 | 0 | 0/0/0/0 | 0.4/0.4/1.0/3.7 us | 2.7 planned, 3 delta, 1.7 runs, view 0.8/0.1/0.2 us | - | - |
| 1 | big rw50/b1/scan | hyperion | 1356 | 0 | 0/0/0/0 | 0.9/0.6/1.5/7.1 us | 2.2 planned, 1 delta, 1.5 runs, view 1.0/0.1/0.5 us | - | - |
| 1 | big rw50/b1/scan | titan | 2276 | 0 | 0/0/0/0 | 0.8/0.5/1.2/5.8 us | 1.8 planned, 1 delta, 1.0 runs, view 0.8/0.1/0.4 us | - | - |
| 1 | big scan/Big/none | europa | 39338 | 0 | 0/0/0/0 | 0.6/0.4/1.0/4.5 us | 3.8 planned, 4 delta, 2.0 runs, view 0.8/0.1/0.2 us | - | - |
| 1 | big scan/Big/none | hyperion | 9702 | 17 | 6/1/2/8 (1/0/1) | 3.2/2.0/4.1/18.6 us | 8.3 planned, 5 delta, 1.2 runs, view 3.0/0.2/1.0 us | 34.7/7.8/15.4/61.1 us | 10.4 planned, 2 delta, 1.4 runs, view 7.7/0.1/7.5 us |
| 1 | big scan/Big/none | titan | 9885 | 15 | 1/0/1/13 (1/0/0) | 3.2/2.0/4.1/18.7 us | 8.5 planned, 5 delta, 1.2 runs, view 3.1/0.2/0.8 us | 10.0/2.9/10.3/101.2 us | 13.8 planned, 4 delta, 1.4 runs, view 9.3/0.2/0.9 us |
| 1 | big scan/Keyword/none | europa | 175160 | 12 | 0/0/0/1 | 0.1/0.1/0.2/0.9 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | 0.1/0.2/0.2/9.1 us | 0.1 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us |
| 1 | big scan/Keyword/none | hyperion | 49184 | 0 | 0/0/0/0 | 0.2/0.1/0.5/2.3 us | 0.0 planned, 0 delta, 1.6 runs, view 0.2/0.0/0.2 us | - | - |
| 1 | big scan/Keyword/none | titan | 84354 | 28 | 2/1/1/1 (0/0/1) | 0.2/0.1/0.5/2.2 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 8.0/35.5/3.1/6.3 us | 0.1 planned, 0 delta, 1.0 runs, view 0.2/0.1/2.8 us |
| 6 | big rw50/b1/scan | europa | 8017 | 0 | 0/0/0/0 | 0.5/0.4/1.0/3.9 us | 2.8 planned, 3 delta, 1.7 runs, view 0.8/0.1/0.2 us | - | - |
| 6 | big rw50/b1/scan | hyperion | 1102 | 2 | 0/0/1/1 (1/0/0) | 1.5/0.9/2.3/9.7 us | 3.4 planned, 2 delta, 1.6 runs, view 1.7/0.1/0.5 us | 2.6/1.5/59.6/58.7 us | 6.0 planned, 6 delta, 1.0 runs, view 58.7/0.1/0.7 us |
| 6 | big rw50/b1/scan | titan | 1086 | 1 | 0/0/0/1 | 1.4/0.8/1.9/8.7 us | 3.2 planned, 2 delta, 1.4 runs, view 1.3/0.1/0.5 us | 3.3/2.9/2.8/107.4 us | 18.0 planned, 0 delta, 2.0 runs, view 1.4/0.2/1.2 us |
| 6 | big scan/Big/none | europa | 38749 | 0 | 0/0/0/0 | 0.6/0.5/1.0/4.6 us | 3.8 planned, 4 delta, 2.0 runs, view 0.8/0.0/0.2 us | - | - |
| 6 | big scan/Big/none | hyperion | 9807 | 21 | 2/2/2/15 (2/0/0) | 3.2/2.1/4.2/18.7 us | 8.2 planned, 5 delta, 1.2 runs, view 3.2/0.2/0.9 us | 13.4/9.3/15.1/84.2 us | 6.4 planned, 6 delta, 1.0 runs, view 14.1/0.1/0.8 us |
| 6 | big scan/Big/none | titan | 9641 | 20 | 2/1/3/14 (3/0/0) | 3.2/2.0/4.0/18.7 us | 8.5 planned, 5 delta, 1.2 runs, view 3.0/0.1/0.9 us | 13.8/8.6/19.0/85.1 us | 19.4 planned, 1 delta, 1.8 runs, view 18.0/0.2/0.8 us |
| 6 | big scan/Keyword/none | europa | 165602 | 10 | 0/0/0/1 | 0.1/0.1/0.2/0.9 us | 0.1 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | 0.1/0.2/0.2/9.8 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us |
| 6 | big scan/Keyword/none | hyperion | 37524 | 0 | 0/0/0/0 | 0.2/0.1/0.5/2.3 us | 0.0 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | - | - |
| 6 | big scan/Keyword/none | titan | 43244 | 5 | 0/0/1/0 (0/0/1) | 0.2/0.1/0.5/2.2 us | 0.0 planned, 0 delta, 1.6 runs, view 0.2/0.0/0.2 us | 0.3/0.1/25.5/2.7 us | 0.0 planned, 0 delta, 2.0 runs, view 0.4/0.1/25.0 us |
| 7 | big rw50/b1/scan | europa | 8702 | 0 | 0/0/0/0 | 0.7/0.7/0.9/4.9 us | 7.0 planned, 2 delta, 1.7 runs, view 0.6/0.1/0.2 us | - | - |
| 7 | big rw50/b1/scan | hyperion | 1226 | 0 | 0/0/0/0 | 1.3/0.8/1.9/8.5 us | 3.0 planned, 1 delta, 1.6 runs, view 1.3/0.1/0.5 us | - | - |
| 7 | big rw50/b1/scan | titan | 2050 | 0 | 0/0/0/0 | 0.9/0.5/1.3/6.2 us | 1.8 planned, 1 delta, 1.0 runs, view 0.8/0.1/0.4 us | - | - |
| 7 | big scan/Big/none | europa | 39049 | 0 | 0/0/0/0 | 0.8/0.9/0.9/6.4 us | 10.5 planned, 4 delta, 2.0 runs, view 0.7/0.0/0.2 us | - | - |
| 7 | big scan/Big/none | hyperion | 9536 | 13 | 1/1/2/9 (2/0/0) | 3.2/2.1/4.2/18.7 us | 8.4 planned, 4 delta, 1.2 runs, view 3.1/0.2/0.9 us | 10.0/12.2/23.7/83.0 us | 5.4 planned, 5 delta, 1.0 runs, view 22.6/0.1/1.0 us |
| 7 | big scan/Big/none | titan | 9691 | 17 | 3/0/4/10 (3/0/1) | 3.4/2.0/4.2/18.6 us | 8.3 planned, 4 delta, 1.2 runs, view 3.1/0.1/1.0 us | 19.6/1.5/28.6/74.7 us | 5.6 planned, 6 delta, 1.0 runs, view 21.6/0.1/6.9 us |
| 7 | big scan/Keyword/none | europa | 171974 | 0 | 0/0/0/0 | 0.1/0.1/0.2/0.9 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 7 | big scan/Keyword/none | hyperion | 37549 | 0 | 0/0/0/0 | 0.2/0.1/0.5/2.2 us | 0.0 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | - | - |
| 7 | big scan/Keyword/none | titan | 89928 | 43 | 0/0/0/5 | 0.2/0.1/0.5/2.3 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.3 us | 0.3/0.4/0.6/13.0 us | 0.1 planned, 0 delta, 1.0 runs, view 0.3/0.0/0.3 us |
| 12 | big rw50/b1/scan | europa | 7349 | 0 | 0/0/0/0 | 0.7/0.8/1.1/5.6 us | 8.1 planned, 3 delta, 1.8 runs, view 0.8/0.1/0.2 us | - | - |
| 12 | big rw50/b1/scan | hyperion | 503 | 0 | 0/0/0/0 | 2.8/1.7/3.8/17.9 us | 7.4 planned, 4 delta, 1.3 runs, view 2.9/0.1/0.8 us | - | - |
| 12 | big rw50/b1/scan | titan | 660 | 0 | 0/0/0/0 | 2.2/1.3/3.2/14.7 us | 5.7 planned, 3 delta, 1.4 runs, view 2.4/0.1/0.7 us | - | - |
| 12 | big scan/Big/none | europa | 38112 | 0 | 0/0/0/0 | 0.8/0.9/0.9/6.3 us | 10.3 planned, 3 delta, 2.0 runs, view 0.7/0.0/0.2 us | - | - |
| 12 | big scan/Big/none | hyperion | 9521 | 13 | 2/0/1/10 (1/0/0) | 3.2/2.0/4.1/18.6 us | 8.3 planned, 4 delta, 1.2 runs, view 3.1/0.2/0.9 us | 19.2/2.0/13.6/89.9 us | 6.7 planned, 7 delta, 1.0 runs, view 11.9/0.8/0.9 us |
| 12 | big scan/Big/none | titan | 9520 | 19 | 4/1/1/13 (1/0/0) | 3.3/2.0/4.1/18.6 us | 8.2 planned, 4 delta, 1.2 runs, view 3.1/0.1/0.9 us | 23.1/9.8/11.0/81.3 us | 16.6 planned, 2 delta, 1.7 runs, view 8.9/0.1/1.9 us |
| 12 | big scan/Keyword/none | europa | 165262 | 19 | 0/0/0/2 | 0.1/0.1/0.2/0.9 us | 0.1 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | 0.1/0.2/0.2/12.3 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us |
| 12 | big scan/Keyword/none | hyperion | 39038 | 0 | 0/0/0/0 | 0.2/0.2/0.5/2.5 us | 0.1 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | - | - |
| 12 | big scan/Keyword/none | titan | 37778 | 0 | 0/0/0/0 | 0.2/0.1/0.6/2.3 us | 0.1 planned, 0 delta, 1.8 runs, view 0.3/0.0/0.2 us | - | - |

### Long scan captures by the part that held them, every round

| Table scanned | Member | Captures | Long | Held by keys/plan/view/rest (view's delta/runs/rest) | Mean long capture | Its plan and view |
| --- | --- | --- | --- | --- | --- | --- |
| Big | europa | 187730 | 0 | 0/0/0/0 | - | - |
| Big | hyperion | 42753 | 66 | 11/4/8/43 (7/0/1) | 19.0/7.8/17.9/78.4 us | 7.3 planned, 5 delta, 1.1 runs, view 15.0/0.2/2.6 us |
| Big | titan | 44809 | 72 | 10/2/9/51 (8/0/1) | 16.7/6.0/17.1/85.3 us | 14.2 planned, 3 delta, 1.5 runs, view 14.4/0.1/2.6 us |
| Keyword | europa | 677998 | 41 | 0/0/0/4 | 0.1/0.2/0.2/10.7 us | 0.1 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us |
| Keyword | hyperion | 163295 | 0 | 0/0/0/0 | - | - |
| Keyword | titan | 255304 | 76 | 2/1/2/6 (0/0/2) | 3.1/13.3/3.2/9.8 us | 0.1 planned, 0 delta, 1.1 runs, view 0.3/0.1/2.8 us |

### The exit's clauses, on the medians

| Clause | Measured | Held |
| --- | --- | --- |
| the cell's read p99 beside a scan of Big | 3.53 -> 3.76 ms | yes |
| (beside its drift) the cell's read p99 beside a scan of Big, against before and after | 3.49 -> 3.76 ms | yes |
| (a second at a time) the cell's read p99 a second beside a scan of Big | 3.40 -> 3.58 ms | yes |
| the cell's insert p99 beside a scan of Big | 34.14 -> 38.49 ms | no |
| (beside its drift) the cell's insert p99 beside a scan of Big, against before and after | 35.43 -> 38.49 ms | yes |
| (a second at a time) the cell's insert p99 a second beside a scan of Big | 33.79 -> 34.79 ms | yes |
| the cell's feed never wrapped inside an arm, the Big captures | 0 of 4 rounds wrapped | yes |
| the cell's inserts held their rate inside an arm, the Big captures | 0 of 4 rounds fell | yes |
| no eviction pass by the process's memory, the Big captures | 0 at most | yes |
| no scan step over 100 us on its own cpu, the Big captures | 71 at most | no |
| (O147's, not judged) scan steps over 100 us by the wall alone, the Big captures | 16 at most | |
| at least ten partitions a device read, Zen1 hosts, the rounds' Big alone, the paced stream beside it | 28.4 | yes |
| at most 15 us of a Zen1 host's cpu a partition, the rounds' Big alone, the paced stream beside it | 22.2 | no |