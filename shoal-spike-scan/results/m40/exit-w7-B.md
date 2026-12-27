# M40's exit: side B's Big rounds, judged as M23's exit judged them

<!-- written by m23-report.py over a directory linking side B's rounds (3, 4, 9, 10) of ../shoal-benchmarks/shoal-spike-scan/results/m40-exit/m23: ln -s <m23>/m23-r<N>-* side-B/; python3 -I shoal-spike-scan/results/m23-report.py side-B -->

Side B is the exit's defaults, at `2384ebc4` (the product at `4a52dd19`), 2026-12-27.

### Big alone

| Figure | Rounds |
| --- | --- |
| MiB a second | 946 [944, 952] (n 4) |
| Zen1 hosts' device KiB a read | 31.9 [31.2, 32.5] (n 4) |
| Zen1 hosts' device busy ms a second | 81.1 [72.9, 92.7] (n 4) |
| Zen1 hosts' node cpu a second | 0.52 [0.511, 0.533] (n 4) |
| Zen1 hosts' node cpu us a partition | 17.1 [16.7, 17.3] (n 4) |
| Zen1 hosts' partitions a device read | 29.5 [28.8, 30.1] (n 4) |
| Zen1 hosts' partitions a walk read | 30.5 [29.6, 31] (n 4) |
| Zen1 hosts' scan MiB a second | 35.8 [35.1, 36.7] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 2.12 [2.11, 2.16] (n 4) |
| Zen1 hosts' scans' busy ms a second | 75.9 [74, 79.3] (n 4) |
| europa's device KiB a read | 32.8 [32.6, 33] (n 4) |
| europa's device busy ms a second | 503 [498, 504] (n 4) |
| europa's node cpu a second | 1.67 [1.66, 1.7] (n 4) |
| europa's node cpu us a partition | 1.86 [1.84, 1.9] (n 4) |
| europa's partitions a device read | 30.3 [30.2, 30.5] (n 4) |
| europa's partitions a walk read | 32.3 [32.2, 32.5] (n 4) |
| europa's scan MiB a second | 1.04e+03 [1.04e+03, 1.05e+03] (n 4) |
| europa's scans' busy ms a MiB | 0.55 [0.548, 0.552] (n 4) |
| europa's scans' busy ms a second | 574 [572, 576] (n 4) |
| pages shed a page | 0 [0, 0] (n 4) |
| partitions a second | 9.61e+05 [9.58e+05, 9.67e+05] (n 4) |

### Keyword alone

| Figure | Rounds |
| --- | --- |
| MiB a second | 177 [173, 178] (n 4) |
| Zen1 hosts' device KiB a read | 7.09 [4.61, 7.89] (n 4) |
| Zen1 hosts' device busy ms a second | 498 [461, 578] (n 4) |
| Zen1 hosts' node cpu a second | 1.51 [1.46, 1.71] (n 4) |
| Zen1 hosts' node cpu us a partition | 3.56 [3.34, 4.33] (n 4) |
| Zen1 hosts' partitions a device read | 35 [23.5, 40.1] (n 4) |
| Zen1 hosts' partitions a walk read | 2.19 [1.42, 2.44] (n 4) |
| Zen1 hosts' scan MiB a second | 125 [120, 133] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 4.51 [4.38, 4.95] (n 4) |
| Zen1 hosts' scans' busy ms a second | 565 [528, 659] (n 4) |
| europa's device KiB a read | 4.12 [3.98, 4.18] (n 4) |
| europa's device busy ms a second | 253 [247, 262] (n 4) |
| europa's node cpu a second | 1.2 [1.17, 1.22] (n 4) |
| europa's node cpu us a partition | 1.2 [1.19, 1.21] (n 4) |
| europa's partitions a device read | 24.3 [24, 24.6] (n 4) |
| europa's partitions a walk read | 1.5 [1.48, 1.5] (n 4) |
| europa's scan MiB a second | 304 [294, 315] (n 4) |
| europa's scans' busy ms a MiB | 1.36 [1.33, 1.38] (n 4) |
| europa's scans' busy ms a second | 414 [402, 420] (n 4) |
| pages shed a page | 0 [0, 0] (n 4) |
| partitions a second | 1.85e+06 [1.81e+06, 1.86e+06] (n 4) |

### cell

| Figure | Rounds |
| --- | --- |
| insert p99 ms, alone | 32.8 [32.5, 33.2] (n 4) |
| read p99 ms, alone | 3.83 [3.67, 3.89] (n 4) |
| reads a second, alone | 1.68e+03 [1.67e+03, 1.69e+03] (n 4) |

### cell beside Big

| Figure | Rounds |
| --- | --- |
| Resident evictions in the capture | 0 [0, 0] (n 4) |
| Zen1 hosts' partitions a walk read | 20.5 [12.4, 30.9] (n 4) |
| Zen1 hosts' scan MiB a second | 1.79 [1.73, 2.25] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 6.81 [6.26, 7.04] (n 4) |
| Zen1 hosts' scans' busy ms a second | 12.4 [11.8, 14.1] (n 4) |
| cell arms whose feed wrapped | 0 [0, 0] (n 4) |
| cell arms whose inserts fell | 0 [0, 0] (n 4) |
| cell insert pool, rows | 1e+06 [1e+06, 1e+06] (n 4) |
| cell inserts, its longest arm | 4e+05 [3.96e+05, 4.06e+05] (n 4) |
| europa's partitions a walk read | 32.3 [32.1, 32.5] (n 4) |
| europa's scan MiB a second | 18.3 [18.3, 18.5] (n 4) |
| europa's scans' busy ms a MiB | 0.605 [0.6, 0.61] (n 4) |
| europa's scans' busy ms a second | 11.1 [11, 11.2] (n 4) |
| event p99 ratio permille | 1.06e+03 [1.05e+03, 1.07e+03] (n 4) |
| insert p99 a second, before | 31.7 [31.6, 32.1] (n 4) |
| insert p99 a second, during before the wrap | 32.7 [32.6, 33.1] (n 4) |
| insert p99 a second, during before the wrap / before | 1.03 [1.03, 1.03] (n 4) |
| insert p99 during / before | 1.06 [1.05, 1.07] (n 4) |
| insert p99 during / mean of before and after | 1.05 [1.04, 1.06] (n 4) |
| insert p99 ms after | 32.3 [31.3, 33.3] (n 4) |
| insert p99 ms before | 31.9 [31.6, 32] (n 4) |
| insert p99 ms during | 33.6 [33.2, 34.3] (n 4) |
| inserts a second before | 1.74e+03 [1.72e+03, 1.75e+03] (n 4) |
| inserts a second during | 1.67e+03 [1.67e+03, 1.68e+03] (n 4) |
| members' peak resident over the node's memory | 0.531 [0.53, 0.534] (n 4) |
| page paced p99 ms | 0 [0, 0] (n 4) |
| read p99 a second, before | 2.99 [2.98, 3] (n 4) |
| read p99 a second, during before the wrap | 3.04 [2.91, 3.06] (n 4) |
| read p99 a second, during before the wrap / before | 1.02 [0.97, 1.03] (n 4) |
| read p99 during / before | 1.02 [1, 1.07] (n 4) |
| read p99 during / mean of before and after | 1.02 [0.99, 1.04] (n 4) |
| read p99 ms after | 3.07 [2.97, 3.17] (n 4) |
| read p99 ms before | 3 [2.98, 3.02] (n 4) |
| read p99 ms during | 3.07 [3.02, 3.19] (n 4) |
| reads a second before | 1.72e+03 [1.71e+03, 1.74e+03] (n 4) |
| reads a second during | 1.67e+03 [1.67e+03, 1.68e+03] (n 4) |
| scan captures past 100 us in the capture, by the wall | 254 [230, 259] (n 4) |
| scan captures past 100 us in the capture, on their own cpu | 208 [184, 213] (n 4) |
| scan encode steps past 100 us in the capture, by the wall | 186 [101, 255] (n 4) |
| scan encode steps past 100 us in the capture, on their own cpu | 172 [84, 234] (n 4) |
| scan index steps past 100 us in the capture, by the wall | 0 [0, 0] (n 4) |
| scan index steps past 100 us in the capture, on their own cpu | 0 [0, 0] (n 4) |
| scan longest step us in the capture | 354 [319, 998] (n 4) |
| scan partitions a second | 1.18e+05 [1.15e+05, 1.2e+05] (n 4) |
| scan steps in the capture | 8.18e+05 [8.08e+05, 8.26e+05] (n 4) |
| scan steps past 100 us by the wall alone in the capture | 63.5 [55, 66] (n 4) |
| scan steps past 100 us in the capture | 430 [359, 505] (n 4) |
| scan steps past 100 us on their own cpu in the capture | 370 [296, 439] (n 4) |
| seconds of the scan before the wrap | 25 [24.3, 25.3] (n 4) |
| whole scan s | 25 [24.3, 25.4] (n 4) |

### Scan steps past 100 us, by arm and member

Each cell is a member's KiB a resident partition handed out, then its steps past 100 us of its steps.

| Round | Arm | europa | hyperion | titan |
| --- | --- | --- | --- | --- |
| 3 | big rw50/b1/scan | 3.7 KiB, 0 of 10997 | 7.2 KiB, 0 of 1845 | 1.3 KiB, 6 of 1898 |
| 3 | big scan/Big/none | 1.3 KiB, 4 of 310555 | 1.4 KiB, 37 of 11186 | 1.4 KiB, 36 of 12131 |
| 3 | big scan/Keyword/none | 43.1 KiB, 0 of 311789 | 111.9 KiB, 177 of 84732 | 0.4 KiB, 99 of 63086 |
| 4 | big rw50/b1/scan | 3.1 KiB, 0 of 10247 | 10.7 KiB, 10 of 2355 | 1.4 KiB, 0 of 1655 |
| 4 | big scan/Big/none | 1.3 KiB, 0 of 312740 | 1.4 KiB, 26 of 11118 | 1.4 KiB, 28 of 11157 |
| 4 | big scan/Keyword/none | 39.1 KiB, 1 of 287265 | 99.5 KiB, 327 of 110775 | 3.2 KiB, 113 of 63076 |
| 9 | big rw50/b1/scan | 3.5 KiB, 0 of 10292 | 10.8 KiB, 5 of 2547 | 1.3 KiB, 3 of 1980 |
| 9 | big scan/Big/none | 1.3 KiB, 2 of 310107 | 1.4 KiB, 27 of 11115 | 1.4 KiB, 31 of 11194 |
| 9 | big scan/Keyword/none | 44.2 KiB, 3 of 327101 | 89.6 KiB, 204 of 90594 | 2.2 KiB, 107 of 59902 |
| 10 | big rw50/b1/scan | 2.8 KiB, 0 of 9315 | 7.9 KiB, 6 of 2168 | 8.0 KiB, 6 of 2098 |
| 10 | big scan/Big/none | 1.3 KiB, 4 of 310059 | 1.4 KiB, 32 of 11812 | 1.4 KiB, 23 of 11372 |
| 10 | big scan/Keyword/none | 48.9 KiB, 2 of 295042 | 73.3 KiB, 230 of 98322 | 109.0 KiB, 175 of 86179 |

### Scan steps by kind, by arm and member

Past 100 us by the wall and on the step's own cpu; of those on their own cpu, the steps that took a page fault, and of those by the wall, the steps whose thread left its cpu inside them (item 353, `-` in a capture from before it); a mean step is its wall/own cpu, the keys it looked at, the rows and bytes it copied, for every step of the kind and for those past 100 us by the wall.

| Round | Arm | Member | Kind | Steps | Past 100 us, wall / own cpu | Faulted / switched | Mean step | Mean step past 100 us |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | big rw50/b1/scan | europa | captures | 7989 | 0 / 0 | 0 / 0 | 10/9 us, 16 keys, 8 rows, 7.1 KiB | - |
| 3 | big rw50/b1/scan | europa | encodes | 3008 | 0 / 0 | 0 / 0 | 21/20 us, 1 keys, 238 rows, 37.5 KiB | - |
| 3 | big rw50/b1/scan | hyperion | captures | 1319 | 0 / 0 | 0 / 0 | 30/28 us, 8 keys, 4 rows, 3.3 KiB | - |
| 3 | big rw50/b1/scan | hyperion | encodes | 526 | 0 / 0 | 0 / 0 | 43/41 us, 1 keys, 228 rows, 36.1 KiB | - |
| 3 | big rw50/b1/scan | titan | captures | 1867 | 6 / 3 | 0 / 3 | 30/27 us, 5 keys, 2 rows, 2.3 KiB | 145/79 us, 12 keys, 3 rows, 3.4 KiB |
| 3 | big rw50/b1/scan | titan | encodes | 31 | 0 / 0 | 0 / 0 | 9/7 us, 4 keys, 3 rows, 3.4 KiB | - |
| 3 | big scan/Big/none | europa | captures | 309280 | 4 / 3 | 0 / 0 | 9/8 us, 23 keys, 10 rows, 10.0 KiB | 116/90 us, 61 keys, 22 rows, 22.9 KiB |
| 3 | big scan/Big/none | europa | encodes | 1275 | 0 / 0 | 0 / 0 | 14/13 us, 37 keys, 37 rows, 37.5 KiB | - |
| 3 | big scan/Big/none | hyperion | captures | 11087 | 36 / 30 | 0 / 0 | 28/25 us, 18 keys, 8 rows, 8.0 KiB | 142/128 us, 10 keys, 2 rows, 2.4 KiB |
| 3 | big scan/Big/none | hyperion | encodes | 99 | 1 / 1 | 0 / 0 | 15/12 us, 5 keys, 5 rows, 5.4 KiB | 113/112 us, 4 keys, 4 rows, 4.1 KiB |
| 3 | big scan/Big/none | titan | captures | 11990 | 34 / 28 | 0 / 0 | 28/25 us, 18 keys, 8 rows, 8.0 KiB | 122/116 us, 17 keys, 4 rows, 4.3 KiB |
| 3 | big scan/Big/none | titan | encodes | 141 | 2 / 0 | 0 / 0 | 16/13 us, 7 keys, 7 rows, 7.5 KiB | 121/30 us, 2 keys, 2 rows, 2.5 KiB |
| 3 | big scan/Keyword/none | europa | captures | 146969 | 0 / 0 | 0 / 0 | 11/10 us, 2 keys, 3 rows, 0.7 KiB | - |
| 3 | big scan/Keyword/none | europa | encodes | 164820 | 0 / 0 | 0 / 0 | 20/20 us, 1 keys, 236 rows, 37.0 KiB | - |
| 3 | big scan/Keyword/none | hyperion | captures | 50340 | 79 / 65 | 0 / 0 | 32/30 us, 1 keys, 2 rows, 0.3 KiB | 128/118 us, 1 keys, 2 rows, 0.3 KiB |
| 3 | big scan/Keyword/none | hyperion | encodes | 34392 | 98 / 83 | 6 / 0 | 44/42 us, 1 keys, 233 rows, 36.6 KiB | 132/128 us, 1 keys, 163 rows, 30.9 KiB |
| 3 | big scan/Keyword/none | titan | captures | 62211 | 99 / 83 | 0 / 0 | 30/28 us, 0 keys, 0 rows, 0.0 KiB | 125/114 us, 1 keys, 0 rows, 0.0 KiB |
| 3 | big scan/Keyword/none | titan | encodes | 875 | 0 / 0 | 0 / 0 | 8/6 us, 1 keys, 0 rows, 0.0 KiB | - |
| 4 | big rw50/b1/scan | europa | captures | 7987 | 0 / 0 | 0 / 0 | 10/9 us, 16 keys, 8 rows, 7.0 KiB | - |
| 4 | big rw50/b1/scan | europa | encodes | 2260 | 0 / 0 | 0 / 0 | 21/20 us, 1 keys, 232 rows, 36.3 KiB | - |
| 4 | big rw50/b1/scan | hyperion | captures | 1381 | 3 / 0 | 0 / 2 | 31/29 us, 8 keys, 4 rows, 3.4 KiB | 155/34 us, 12 keys, 0 rows, 0.0 KiB |
| 4 | big rw50/b1/scan | hyperion | encodes | 974 | 7 / 6 | 0 / 0 | 42/41 us, 1 keys, 223 rows, 35.1 KiB | 125/124 us, 1 keys, 177 rows, 29.2 KiB |
| 4 | big rw50/b1/scan | titan | captures | 1639 | 0 / 0 | 0 / 0 | 28/26 us, 6 keys, 3 rows, 2.5 KiB | - |
| 4 | big rw50/b1/scan | titan | encodes | 16 | 0 / 0 | 0 / 0 | 16/15 us, 3 keys, 35 rows, 7.1 KiB | - |
| 4 | big scan/Big/none | europa | captures | 311592 | 0 / 0 | 0 / 0 | 9/8 us, 22 keys, 10 rows, 9.9 KiB | - |
| 4 | big scan/Big/none | europa | encodes | 1148 | 0 / 0 | 0 / 0 | 15/14 us, 37 keys, 37 rows, 37.6 KiB | - |
| 4 | big scan/Big/none | hyperion | captures | 11048 | 26 / 22 | 0 / 0 | 27/25 us, 18 keys, 8 rows, 8.1 KiB | 126/118 us, 17 keys, 5 rows, 5.2 KiB |
| 4 | big scan/Big/none | hyperion | encodes | 70 | 0 / 0 | 0 / 0 | 13/10 us, 6 keys, 6 rows, 5.9 KiB | - |
| 4 | big scan/Big/none | titan | captures | 11080 | 28 / 16 | 0 / 0 | 27/25 us, 18 keys, 8 rows, 8.2 KiB | 122/91 us, 7 keys, 2 rows, 1.6 KiB |
| 4 | big scan/Big/none | titan | encodes | 77 | 0 / 0 | 0 / 0 | 13/11 us, 4 keys, 4 rows, 4.5 KiB | - |
| 4 | big scan/Keyword/none | europa | captures | 150804 | 0 / 0 | 0 / 0 | 11/10 us, 2 keys, 4 rows, 0.8 KiB | - |
| 4 | big scan/Keyword/none | europa | encodes | 136461 | 1 / 1 | 1 / 0 | 21/20 us, 1 keys, 238 rows, 37.0 KiB | 112/111 us, 1 keys, 307 rows, 48.6 KiB |
| 4 | big scan/Keyword/none | hyperion | captures | 50715 | 80 / 67 | 0 / 2 | 34/32 us, 1 keys, 2 rows, 0.4 KiB | 120/115 us, 1 keys, 1 rows, 0.2 KiB |
| 4 | big scan/Keyword/none | hyperion | encodes | 60060 | 247 / 227 | 24 / 2 | 43/41 us, 1 keys, 223 rows, 35.1 KiB | 133/128 us, 1 keys, 227 rows, 36.3 KiB |
| 4 | big scan/Keyword/none | titan | captures | 62307 | 113 / 100 | 0 / 1 | 29/27 us, 0 keys, 0 rows, 0.0 KiB | 126/118 us, 0 keys, 0 rows, 0.1 KiB |
| 4 | big scan/Keyword/none | titan | encodes | 769 | 0 / 0 | 0 / 0 | 20/18 us, 1 keys, 53 rows, 7.5 KiB | - |
| 9 | big rw50/b1/scan | europa | captures | 7630 | 0 / 0 | 0 / 0 | 10/9 us, 17 keys, 8 rows, 7.3 KiB | - |
| 9 | big rw50/b1/scan | europa | encodes | 2662 | 0 / 0 | 0 / 0 | 21/20 us, 1 keys, 243 rows, 37.9 KiB | - |
| 9 | big rw50/b1/scan | hyperion | captures | 1648 | 2 / 1 | 0 / 1 | 31/29 us, 6 keys, 5 rows, 2.9 KiB | 138/83 us, 6 keys, 2 rows, 1.5 KiB |
| 9 | big rw50/b1/scan | hyperion | encodes | 899 | 3 / 3 | 0 / 0 | 41/40 us, 1 keys, 221 rows, 35.3 KiB | 131/128 us, 1 keys, 169 rows, 25.1 KiB |
| 9 | big rw50/b1/scan | titan | captures | 1963 | 3 / 1 | 0 / 0 | 28/26 us, 5 keys, 2 rows, 2.3 KiB | 110/76 us, 13 keys, 2 rows, 2.0 KiB |
| 9 | big rw50/b1/scan | titan | encodes | 17 | 0 / 0 | 0 / 0 | 14/11 us, 8 keys, 7 rows, 7.6 KiB | - |
| 9 | big scan/Big/none | europa | captures | 308959 | 2 / 2 | 0 / 0 | 9/8 us, 22 keys, 10 rows, 9.7 KiB | 124/123 us, 59 keys, 24 rows, 24.4 KiB |
| 9 | big scan/Big/none | europa | encodes | 1148 | 0 / 0 | 0 / 0 | 15/15 us, 34 keys, 34 rows, 34.5 KiB | - |
| 9 | big scan/Big/none | hyperion | captures | 11030 | 27 / 19 | 0 / 0 | 28/25 us, 18 keys, 8 rows, 7.9 KiB | 122/103 us, 9 keys, 1 rows, 1.1 KiB |
| 9 | big scan/Big/none | hyperion | encodes | 85 | 0 / 0 | 0 / 0 | 12/10 us, 5 keys, 5 rows, 5.4 KiB | - |
| 9 | big scan/Big/none | titan | captures | 11137 | 31 / 28 | 0 / 0 | 27/25 us, 17 keys, 8 rows, 7.7 KiB | 127/116 us, 18 keys, 4 rows, 3.6 KiB |
| 9 | big scan/Big/none | titan | encodes | 57 | 0 / 0 | 0 / 0 | 14/12 us, 9 keys, 9 rows, 9.5 KiB | - |
| 9 | big scan/Keyword/none | europa | captures | 151461 | 2 / 2 | 0 / 0 | 11/10 us, 2 keys, 4 rows, 0.9 KiB | 223/222 us, 2 keys, 0 rows, 0.0 KiB |
| 9 | big scan/Keyword/none | europa | encodes | 175640 | 1 / 1 | 0 / 0 | 21/20 us, 1 keys, 244 rows, 37.8 KiB | 263/262 us, 1 keys, 319 rows, 45.7 KiB |
| 9 | big scan/Keyword/none | hyperion | captures | 51919 | 85 / 69 | 0 / 1 | 33/31 us, 1 keys, 3 rows, 0.4 KiB | 122/113 us, 1 keys, 3 rows, 0.5 KiB |
| 9 | big scan/Keyword/none | hyperion | encodes | 38675 | 119 / 110 | 20 / 1 | 42/41 us, 1 keys, 218 rows, 34.7 KiB | 136/125 us, 1 keys, 204 rows, 32.6 KiB |
| 9 | big scan/Keyword/none | titan | captures | 59685 | 107 / 91 | 0 / 0 | 29/27 us, 0 keys, 0 rows, 0.0 KiB | 126/118 us, 0 keys, 0 rows, 0.0 KiB |
| 9 | big scan/Keyword/none | titan | encodes | 217 | 0 / 0 | 0 / 0 | 20/18 us, 1 keys, 58 rows, 8.2 KiB | - |
| 10 | big rw50/b1/scan | europa | captures | 7478 | 0 / 0 | 0 / 0 | 10/9 us, 17 keys, 8 rows, 7.4 KiB | - |
| 10 | big rw50/b1/scan | europa | encodes | 1837 | 0 / 0 | 0 / 0 | 21/20 us, 1 keys, 237 rows, 37.4 KiB | - |
| 10 | big rw50/b1/scan | hyperion | captures | 1420 | 3 / 1 | 0 / 1 | 32/29 us, 7 keys, 5 rows, 3.1 KiB | 115/54 us, 7 keys, 0 rows, 0.0 KiB |
| 10 | big rw50/b1/scan | hyperion | encodes | 748 | 3 / 3 | 0 / 0 | 40/38 us, 1 keys, 200 rows, 29.8 KiB | 143/139 us, 1 keys, 268 rows, 39.4 KiB |
| 10 | big rw50/b1/scan | titan | captures | 1449 | 4 / 1 | 0 / 3 | 30/27 us, 7 keys, 4 rows, 3.2 KiB | 122/47 us, 12 keys, 3 rows, 3.3 KiB |
| 10 | big rw50/b1/scan | titan | encodes | 649 | 2 / 1 | 0 / 0 | 43/42 us, 1 keys, 231 rows, 36.4 KiB | 115/97 us, 1 keys, 168 rows, 38.4 KiB |
| 10 | big scan/Big/none | europa | captures | 308895 | 4 / 2 | 0 / 1 | 9/8 us, 22 keys, 10 rows, 9.8 KiB | 134/61 us, 20 keys, 5 rows, 5.3 KiB |
| 10 | big scan/Big/none | europa | encodes | 1164 | 0 / 0 | 0 / 0 | 17/16 us, 36 keys, 36 rows, 36.8 KiB | - |
| 10 | big scan/Big/none | hyperion | captures | 11652 | 31 / 25 | 0 / 0 | 28/26 us, 18 keys, 8 rows, 7.9 KiB | 123/117 us, 8 keys, 1 rows, 1.2 KiB |
| 10 | big scan/Big/none | hyperion | encodes | 160 | 1 / 1 | 0 / 0 | 15/13 us, 7 keys, 7 rows, 7.0 KiB | 133/131 us, 4 keys, 4 rows, 4.1 KiB |
| 10 | big scan/Big/none | titan | captures | 11280 | 23 / 22 | 0 / 0 | 27/25 us, 18 keys, 8 rows, 8.0 KiB | 132/125 us, 17 keys, 4 rows, 3.9 KiB |
| 10 | big scan/Big/none | titan | encodes | 92 | 0 / 0 | 0 / 0 | 14/12 us, 7 keys, 7 rows, 7.0 KiB | - |
| 10 | big scan/Keyword/none | europa | captures | 153969 | 0 / 0 | 0 / 0 | 10/9 us, 2 keys, 3 rows, 0.7 KiB | - |
| 10 | big scan/Keyword/none | europa | encodes | 141073 | 2 / 2 | 2 / 0 | 21/21 us, 1 keys, 247 rows, 38.6 KiB | 121/121 us, 1 keys, 312 rows, 48.2 KiB |
| 10 | big scan/Keyword/none | hyperion | captures | 52870 | 93 / 79 | 0 / 1 | 33/31 us, 1 keys, 3 rows, 0.5 KiB | 129/121 us, 1 keys, 2 rows, 0.4 KiB |
| 10 | big scan/Keyword/none | hyperion | encodes | 45452 | 137 / 126 | 5 / 0 | 41/39 us, 1 keys, 213 rows, 32.0 KiB | 133/129 us, 1 keys, 199 rows, 29.9 KiB |
| 10 | big scan/Keyword/none | titan | captures | 51288 | 72 / 54 | 0 / 0 | 31/29 us, 1 keys, 1 rows, 0.2 KiB | 122/110 us, 1 keys, 0 rows, 0.3 KiB |
| 10 | big scan/Keyword/none | titan | encodes | 34891 | 103 / 97 | 13 / 0 | 43/42 us, 1 keys, 237 rows, 36.8 KiB | 135/132 us, 1 keys, 205 rows, 37.5 KiB |

### Scan captures by their parts, by arm and member

A capture's parts by the wall: its keys looked at, kept, selected and sorted; its plan of each key; its archive's view; and the rest of its step. *Long* is a capture past 100 us on its own cpu, and *held by* counts those by the part that took the most of each, those its view held by its view's delta, runs and rest; a mean is keys/plan/view/rest, then the keys it planned, the archive map's delta entries its view copied and the runs it took a cursor over, and where timed the view's delta/runs/rest.

| Round | Arm | Member | Captures | Long | Held by keys/plan/view/rest (view's delta/runs/rest) | Mean capture | Its plan and view | Mean long capture | Its plan and view |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | big rw50/b1/scan | europa | 26381 | 0 | 0/0/0/0 | 0.3/0.3/0.4/2.1 us | 2.3 planned, 1 delta, 1.2 runs, view 0.3/0.0/0.1 us | - | - |
| 3 | big rw50/b1/scan | hyperion | 9011 | 0 | 0/0/0/0 | 0.3/0.3/0.7/3.2 us | 0.5 planned, 0 delta, 1.6 runs, view 0.4/0.1/0.3 us | - | - |
| 3 | big rw50/b1/scan | titan | 14862 | 21 | 0/1/0/2 | 0.3/0.2/0.6/2.7 us | 0.3 planned, 0 delta, 1.0 runs, view 0.3/0.0/0.2 us | 0.3/4.4/1.3/11.7 us | 1.0 planned, 0 delta, 1.0 runs, view 0.5/0.1/0.7 us |
| 3 | big scan/Big/none | europa | 309280 | 3 | 1/0/0/2 | 0.9/0.9/0.8/6.2 us | 10.1 planned, 3 delta, 2.0 runs, view 0.6/0.0/0.2 us | 37.8/3.4/0.4/74.7 us | 37.3 planned, 0 delta, 2.0 runs, view 0.3/0.0/0.1 us |
| 3 | big scan/Big/none | hyperion | 11087 | 30 | 4/0/3/23 (3/0/0) | 3.0/2.2/3.7/18.8 us | 8.0 planned, 4 delta, 1.2 runs, view 2.8/0.1/0.8 us | 16.8/12.2/15.0/99.2 us | 6.7 planned, 7 delta, 1.0 runs, view 14.1/0.1/0.8 us |
| 3 | big scan/Big/none | titan | 11990 | 28 | 1/0/4/23 (2/0/2) | 3.0/2.1/3.7/19.0 us | 8.1 planned, 4 delta, 1.2 runs, view 2.8/0.1/0.8 us | 7.3/2.5/17.8/96.9 us | 11.5 planned, 4 delta, 1.4 runs, view 9.7/0.1/7.9 us |
| 3 | big scan/Keyword/none | europa | 1215972 | 0 | 0/0/0/0 | 0.1/0.1/0.2/0.9 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 3 | big scan/Keyword/none | hyperion | 525618 | 512 | 2/5/14/44 (6/2/6) | 0.2/0.2/0.5/2.2 us | 0.0 planned, 0 delta, 1.6 runs, view 0.2/0.0/0.2 us | 0.7/1.1/3.3/11.6 us | 0.1 planned, 0 delta, 1.9 runs, view 1.5/0.4/1.4 us |
| 3 | big scan/Keyword/none | titan | 653448 | 556 | 5/1/9/68 (1/1/7) | 0.2/0.1/0.5/2.1 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 1.1/0.4/2.5/15.1 us | 0.1 planned, 0 delta, 1.0 runs, view 0.5/0.3/1.7 us |
| 4 | big rw50/b1/scan | europa | 27048 | 0 | 0/0/0/0 | 0.2/0.3/0.4/2.1 us | 2.1 planned, 1 delta, 1.2 runs, view 0.2/0.0/0.1 us | - | - |
| 4 | big rw50/b1/scan | hyperion | 8474 | 0 | 0/0/0/0 | 0.4/0.3/0.7/3.7 us | 0.6 planned, 0 delta, 1.6 runs, view 0.4/0.1/0.3 us | - | - |
| 4 | big rw50/b1/scan | titan | 12239 | 0 | 0/0/0/0 | 0.3/0.2/0.6/2.7 us | 0.3 planned, 0 delta, 1.0 runs, view 0.3/0.0/0.2 us | - | - |
| 4 | big scan/Big/none | europa | 311592 | 0 | 0/0/0/0 | 0.9/0.9/0.8/6.3 us | 10.0 planned, 3 delta, 2.0 runs, view 0.6/0.0/0.2 us | - | - |
| 4 | big scan/Big/none | hyperion | 11048 | 22 | 4/1/1/16 (1/0/0) | 3.0/2.2/3.7/18.5 us | 8.1 planned, 4 delta, 1.2 runs, view 2.8/0.1/0.8 us | 21.2/6.7/8.8/93.5 us | 11.3 planned, 4 delta, 1.3 runs, view 7.4/0.1/1.3 us |
| 4 | big scan/Big/none | titan | 11080 | 16 | 0/1/3/12 (2/0/1) | 3.0/2.1/3.7/18.5 us | 8.2 planned, 4 delta, 1.2 runs, view 2.8/0.1/0.7 us | 4.4/8.7/27.7/88.5 us | 4.8 planned, 5 delta, 1.0 runs, view 15.1/0.1/12.5 us |
| 4 | big scan/Keyword/none | europa | 1256364 | 0 | 0/0/0/0 | 0.1/0.1/0.2/0.9 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 4 | big scan/Keyword/none | hyperion | 514727 | 460 | 7/2/12/46 (6/2/4) | 0.2/0.2/0.5/2.5 us | 0.1 planned, 0 delta, 1.6 runs, view 0.2/0.0/0.2 us | 1.7/0.8/3.2/12.2 us | 0.1 planned, 0 delta, 1.2 runs, view 1.5/0.5/1.2 us |
| 4 | big scan/Keyword/none | titan | 645833 | 743 | 6/5/23/66 (7/3/13) | 0.2/0.1/0.5/2.1 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 1.1/0.7/3.5/11.8 us | 0.0 planned, 0 delta, 1.0 runs, view 1.1/0.5/2.0 us |
| 9 | big rw50/b1/scan | europa | 23166 | 0 | 0/0/0/0 | 0.3/0.3/0.4/2.3 us | 2.5 planned, 1 delta, 1.2 runs, view 0.3/0.0/0.1 us | - | - |
| 9 | big rw50/b1/scan | hyperion | 12061 | 11 | 0/0/0/1 | 0.3/0.2/0.6/3.0 us | 0.4 planned, 0 delta, 1.8 runs, view 0.3/0.1/0.3 us | 0.3/0.7/0.9/9.3 us | 0.1 planned, 0 delta, 2.0 runs, view 0.2/0.0/0.6 us |
| 9 | big rw50/b1/scan | titan | 15024 | 7 | 0/0/0/1 | 0.3/0.2/0.6/2.7 us | 0.3 planned, 0 delta, 1.3 runs, view 0.3/0.1/0.2 us | 0.2/0.1/0.5/15.3 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us |
| 9 | big scan/Big/none | europa | 308959 | 2 | 0/0/0/2 | 0.9/0.9/0.8/6.1 us | 9.8 planned, 3 delta, 2.0 runs, view 0.6/0.0/0.2 us | 1.6/2.5/0.6/119.1 us | 31.0 planned, 1 delta, 2.0 runs, view 0.5/0.0/0.2 us |
| 9 | big scan/Big/none | hyperion | 11030 | 19 | 3/4/5/7 (5/0/0) | 3.2/2.2/3.8/18.5 us | 7.9 planned, 4 delta, 1.2 runs, view 2.8/0.2/0.8 us | 19.7/24.0/30.1/50.7 us | 8.7 planned, 9 delta, 1.0 runs, view 29.2/0.1/0.8 us |
| 9 | big scan/Big/none | titan | 11137 | 28 | 5/3/5/15 (5/0/0) | 3.0/2.1/3.6/18.3 us | 7.7 planned, 4 delta, 1.2 runs, view 2.8/0.1/0.7 us | 21.2/15.1/20.5/71.1 us | 14.9 planned, 2 delta, 1.6 runs, view 19.6/0.2/0.7 us |
| 9 | big scan/Keyword/none | europa | 1240380 | 17 | 0/0/0/2 | 0.1/0.1/0.2/0.9 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | 0.1/0.1/0.2/25.8 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us |
| 9 | big scan/Keyword/none | hyperion | 533280 | 525 | 4/6/5/54 (4/0/1) | 0.2/0.2/0.5/2.4 us | 0.1 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | 1.1/1.2/1.6/12.3 us | 0.1 planned, 0 delta, 1.8 runs, view 1.0/0.0/0.5 us |
| 9 | big scan/Keyword/none | titan | 627194 | 577 | 7/1/12/71 (8/1/3) | 0.2/0.1/0.5/2.1 us | 0.0 planned, 0 delta, 1.4 runs, view 0.2/0.0/0.2 us | 1.5/0.5/2.8/15.5 us | 0.0 planned, 0 delta, 1.0 runs, view 1.7/0.2/0.9 us |
| 10 | big rw50/b1/scan | europa | 22236 | 0 | 0/0/0/0 | 0.3/0.3/0.4/2.3 us | 2.6 planned, 1 delta, 1.2 runs, view 0.3/0.0/0.1 us | - | - |
| 10 | big rw50/b1/scan | hyperion | 9509 | 4 | 0/0/0/1 | 0.4/0.3/0.7/3.4 us | 0.5 planned, 0 delta, 1.8 runs, view 0.4/0.1/0.3 us | 0.3/0.2/0.9/26.5 us | 0.0 planned, 0 delta, 2.0 runs, view 0.4/0.1/0.4 us |
| 10 | big rw50/b1/scan | titan | 9447 | 1 | 0/0/0/1 | 0.4/0.3/0.7/3.3 us | 0.5 planned, 0 delta, 1.8 runs, view 0.4/0.0/0.3 us | 2.2/1.8/4.1/96.5 us | 8.0 planned, 8 delta, 1.0 runs, view 3.3/0.1/0.7 us |
| 10 | big scan/Big/none | europa | 308895 | 2 | 0/0/0/2 | 0.9/0.9/0.8/6.2 us | 9.8 planned, 3 delta, 2.0 runs, view 0.6/0.0/0.2 us | 1.5/2.5/0.6/108.5 us | 24.5 planned, 2 delta, 2.0 runs, view 0.3/0.0/0.3 us |
| 10 | big scan/Big/none | hyperion | 11652 | 25 | 3/3/5/14 (1/1/3) | 3.1/2.2/3.8/19.1 us | 8.0 planned, 4 delta, 1.2 runs, view 2.9/0.2/0.8 us | 16.8/16.7/24.6/68.8 us | 6.1 planned, 6 delta, 1.0 runs, view 9.7/4.0/10.9 us |
| 10 | big scan/Big/none | titan | 11280 | 22 | 3/2/1/16 (0/1/0) | 3.0/2.2/3.7/18.4 us | 8.0 planned, 4 delta, 1.2 runs, view 2.8/0.1/0.8 us | 17.3/13.8/9.7/91.1 us | 11.3 planned, 3 delta, 1.5 runs, view 3.1/5.9/0.7 us |
| 10 | big scan/Keyword/none | europa | 1262810 | 0 | 0/0/0/0 | 0.1/0.1/0.2/0.9 us | 0.1 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 10 | big scan/Keyword/none | hyperion | 539233 | 660 | 5/6/7/61 (5/0/2) | 0.2/0.2/0.5/2.4 us | 0.1 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | 1.0/1.2/1.8/11.6 us | 0.1 planned, 0 delta, 2.0 runs, view 1.1/0.1/0.7 us |
| 10 | big scan/Keyword/none | titan | 526027 | 332 | 1/2/6/45 (3/0/3) | 0.2/0.2/0.5/2.2 us | 0.0 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | 0.6/0.8/2.7/16.4 us | 0.1 planned, 0 delta, 1.9 runs, view 1.3/0.1/1.3 us |

### Long scan captures by the part that held them, every round

| Table scanned | Member | Captures | Long | Held by keys/plan/view/rest (view's delta/runs/rest) | Mean long capture | Its plan and view |
| --- | --- | --- | --- | --- | --- | --- |
| Big | europa | 1337557 | 7 | 1/0/0/6 | 17.1/2.9/0.5/97.1 us | 31.9 planned, 1 delta, 2.0 runs, view 0.3/0.0/0.2 us |
| Big | hyperion | 83872 | 111 | 14/8/14/62 (10/1/3) | 15.9/12.6/16.6/71.4 us | 6.9 planned, 5 delta, 1.2 runs, view 12.5/1.0/3.2 us |
| Big | titan | 97059 | 123 | 9/7/13/70 (9/1/3) | 10.2/8.3/14.3/69.7 us | 8.9 planned, 3 delta, 1.3 runs, view 9.3/1.1/3.9 us |
| Keyword | europa | 4975526 | 17 | 0/0/0/2 | 0.1/0.1/0.2/25.8 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us |
| Keyword | hyperion | 2112858 | 2157 | 18/19/38/205 (21/4/13) | 1.1/1.1/2.4/11.9 us | 0.1 planned, 0 delta, 1.7 runs, view 1.3/0.2/0.9 us |
| Keyword | titan | 2452502 | 2208 | 19/9/50/250 (19/5/26) | 1.1/0.6/2.9/14.3 us | 0.0 planned, 0 delta, 1.1 runs, view 1.1/0.3/1.5 us |

### The exit's clauses, on the medians

| Clause | Measured | Held |
| --- | --- | --- |
| the cell's read p99 beside a scan of Big | 3.00 -> 3.07 ms | yes |
| (beside its drift) the cell's read p99 beside a scan of Big, against before and after | 3.04 -> 3.07 ms | yes |
| (a second at a time) the cell's read p99 a second beside a scan of Big | 2.99 -> 3.04 ms | yes |
| the cell's insert p99 beside a scan of Big | 31.85 -> 33.58 ms | yes |
| (beside its drift) the cell's insert p99 beside a scan of Big, against before and after | 32.10 -> 33.58 ms | yes |
| (a second at a time) the cell's insert p99 a second beside a scan of Big | 31.69 -> 32.73 ms | yes |
| the cell's feed never wrapped inside an arm, the Big captures | 0 of 4 rounds wrapped | yes |
| the cell's inserts held their rate inside an arm, the Big captures | 0 of 4 rounds fell | yes |
| no eviction pass by the process's memory, the Big captures | 0 at most | yes |
| no scan step over 100 us on its own cpu, the Big captures | 439 at most | no |
| (O147's, not judged) scan steps over 100 us by the wall alone, the Big captures | 66 at most | |
| at least ten partitions a device read, Zen1 hosts, the rounds' Big alone, the paced stream beside it | 29.5 | yes |
| at most 15 us of a Zen1 host's cpu a partition, the rounds' Big alone, the paced stream beside it | 17.1 | no |