# X43's leg 4: side B's Big rounds, judged as M23's exit judged them

<!-- written by m23-report.py over a directory linking side B's rounds (3, 4, 9, 10) of ../shoal-benchmarks/shoal-spike-scan/results/x43/whole/m23: mkdir l4/B; ln -s <whole>/m23/m23-r<N>-big.json <whole>/m23/m23-r<N>-load.json l4/B/; python3 -I shoal-spike-scan/results/m23-report.py l4/B -->

### Big alone

| Figure | Rounds |
| --- | --- |
| MiB a second | 939 [925, 946] (n 4) |
| Zen1 hosts' device KiB a read | 31.9 [31, 32.2] (n 4) |
| Zen1 hosts' device busy ms a second | 74.4 [72.3, 79.1] (n 4) |
| Zen1 hosts' node cpu a second | 0.522 [0.517, 0.528] (n 4) |
| Zen1 hosts' node cpu us a partition | 17 [16.8, 17.6] (n 4) |
| Zen1 hosts' partitions a device read | 29.5 [28.7, 29.8] (n 4) |
| Zen1 hosts' partitions a walk read | 30.5 [29.5, 30.8] (n 4) |
| Zen1 hosts' scan MiB a second | 35.9 [35.3, 36.3] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 2.12 [2.12, 2.15] (n 4) |
| Zen1 hosts' scans' busy ms a second | 76.1 [75.5, 77.2] (n 4) |
| europa's device KiB a read | 33 [32.9, 33.1] (n 4) |
| europa's device busy ms a second | 498 [495, 502] (n 4) |
| europa's node cpu a second | 1.67 [1.66, 1.69] (n 4) |
| europa's node cpu us a partition | 1.89 [1.87, 1.91] (n 4) |
| europa's partitions a device read | 30.2 [30.1, 30.5] (n 4) |
| europa's partitions a walk read | 32.4 [32.2, 32.5] (n 4) |
| europa's scan MiB a second | 1.04e+03 [1.03e+03, 1.04e+03] (n 4) |
| europa's scans' busy ms a MiB | 0.552 [0.551, 0.556] (n 4) |
| europa's scans' busy ms a second | 574 [571, 575] (n 4) |
| pages shed a page | 0 [0, 0] (n 4) |
| partitions a second | 9.53e+05 [9.39e+05, 9.6e+05] (n 4) |

### Keyword alone

| Figure | Rounds |
| --- | --- |
| MiB a second | 176 [169, 182] (n 4) |
| Zen1 hosts' device KiB a read | 10.3 [4.53, 12.5] (n 4) |
| Zen1 hosts' device busy ms a second | 425 [393, 571] (n 4) |
| Zen1 hosts' node cpu a second | 1.37 [1.29, 1.71] (n 4) |
| Zen1 hosts' node cpu us a partition | 3.06 [2.93, 4.36] (n 4) |
| Zen1 hosts' partitions a device read | 52.6 [23.1, 62.2] (n 4) |
| Zen1 hosts' partitions a walk read | 3.28 [1.41, 3.93] (n 4) |
| Zen1 hosts' scan MiB a second | 115 [109, 133] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 4.32 [4.16, 4.95] (n 4) |
| Zen1 hosts' scans' busy ms a second | 494 [455, 656] (n 4) |
| europa's device KiB a read | 4.15 [3.95, 4.24] (n 4) |
| europa's device busy ms a second | 248 [237, 249] (n 4) |
| europa's node cpu a second | 1.17 [1.13, 1.18] (n 4) |
| europa's node cpu us a partition | 1.21 [1.19, 1.23] (n 4) |
| europa's partitions a device read | 24.4 [23.8, 24.8] (n 4) |
| europa's partitions a walk read | 1.49 [1.48, 1.5] (n 4) |
| europa's scan MiB a second | 296 [284, 301] (n 4) |
| europa's scans' busy ms a MiB | 1.37 [1.35, 1.39] (n 4) |
| europa's scans' busy ms a second | 406 [391, 408] (n 4) |
| pages shed a page | 0 [0, 0] (n 4) |
| partitions a second | 1.84e+06 [1.76e+06, 1.9e+06] (n 4) |

### cell

| Figure | Rounds |
| --- | --- |
| insert p99 ms, alone | 36.5 [35.9, 36.9] (n 4) |
| read p99 ms, alone | 4.79 [4.72, 4.87] (n 4) |
| reads a second, alone | 2.9e+03 [2.9e+03, 2.9e+03] (n 4) |

### cell beside Big

| Figure | Rounds |
| --- | --- |
| Resident evictions in the capture | 0 [0, 0] (n 4) |
| Zen1 hosts' partitions a walk read | 27.6 [16.9, 29.3] (n 4) |
| Zen1 hosts' scan MiB a second | 1.41 [1.38, 1.65] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 7.19 [6.78, 7.39] (n 4) |
| Zen1 hosts' scans' busy ms a second | 10.2 [10.1, 11.2] (n 4) |
| cell arms whose feed wrapped | 0 [0, 0] (n 4) |
| cell arms whose inserts fell | 0 [0, 0] (n 4) |
| cell insert pool, rows | 1e+06 [1e+06, 1e+06] (n 4) |
| cell inserts, its longest arm | 4.64e+05 [4.64e+05, 4.65e+05] (n 4) |
| europa's partitions a walk read | 32.3 [32.1, 32.6] (n 4) |
| europa's scan MiB a second | 19.1 [18.9, 19.2] (n 4) |
| europa's scans' busy ms a MiB | 0.611 [0.611, 0.616] (n 4) |
| europa's scans' busy ms a second | 11.7 [11.5, 11.8] (n 4) |
| event p99 ratio permille | 1.07e+03 [993, 1.14e+03] (n 4) |
| insert p99 a second, before | 34.4 [33.9, 34.7] (n 4) |
| insert p99 a second, during before the wrap | 34.7 [34.3, 34.8] (n 4) |
| insert p99 a second, during before the wrap / before | 1.01 [1, 1.01] (n 4) |
| insert p99 during / before | 1.04 [0.99, 1.13] (n 4) |
| insert p99 during / mean of before and after | 1.04 [1.01, 1.1] (n 4) |
| insert p99 ms after | 35.6 [35, 36.5] (n 4) |
| insert p99 ms before | 35.4 [34.4, 37] (n 4) |
| insert p99 ms during | 36.9 [36.6, 39] (n 4) |
| inserts a second before | 2.91e+03 [2.91e+03, 2.91e+03] (n 4) |
| inserts a second during | 2.89e+03 [2.89e+03, 2.89e+03] (n 4) |
| members' peak resident over the node's memory | 0.54 [0.531, 0.551] (n 4) |
| page paced p99 ms | 0 [0, 0] (n 4) |
| read p99 a second, before | 3.43 [3.34, 3.46] (n 4) |
| read p99 a second, during before the wrap | 3.53 [3.39, 3.63] (n 4) |
| read p99 a second, during before the wrap / before | 1.03 [1, 1.06] (n 4) |
| read p99 during / before | 1.07 [0.993, 1.12] (n 4) |
| read p99 during / mean of before and after | 1.07 [1.03, 1.12] (n 4) |
| read p99 ms after | 3.37 [3.35, 3.49] (n 4) |
| read p99 ms before | 3.46 [3.38, 3.59] (n 4) |
| read p99 ms during | 3.7 [3.56, 3.77] (n 4) |
| reads a second before | 2.89e+03 [2.89e+03, 2.89e+03] (n 4) |
| reads a second during | 2.91e+03 [2.91e+03, 2.91e+03] (n 4) |
| scan captures past 100 us in the capture, by the wall | 270 [220, 278] (n 4) |
| scan captures past 100 us in the capture, on their own cpu | 226 [189, 234] (n 4) |
| scan encode steps past 100 us in the capture, by the wall | 88.5 [60, 290] (n 4) |
| scan encode steps past 100 us in the capture, on their own cpu | 82 [52, 268] (n 4) |
| scan index steps past 100 us in the capture, by the wall | 0 [0, 0] (n 4) |
| scan index steps past 100 us in the capture, on their own cpu | 0 [0, 0] (n 4) |
| scan longest step us in the capture | 262 [204, 1.39e+04] (n 4) |
| scan partitions a second | 1.09e+05 [1.07e+05, 1.11e+05] (n 4) |
| scan steps in the capture | 7.91e+05 [7.51e+05, 8.13e+05] (n 4) |
| scan steps past 100 us by the wall alone in the capture | 53 [45, 54] (n 4) |
| scan steps past 100 us in the capture | 362 [330, 510] (n 4) |
| scan steps past 100 us on their own cpu in the capture | 314 [276, 457] (n 4) |
| seconds of the scan before the wrap | 26.7 [26.4, 27.4] (n 4) |
| whole scan s | 26.7 [26.4, 27.4] (n 4) |

### Scan steps past 100 us, by arm and member

Each cell is a member's KiB a resident partition handed out, then its steps past 100 us of its steps.

| Round | Arm | europa | hyperion | titan |
| --- | --- | --- | --- | --- |
| 3 | big rw50/b1/scan | 5.2 KiB, 0 of 9895 | 5.4 KiB, 4 of 2255 | 2.7 KiB, 5 of 1941 |
| 3 | big scan/Big/none | 1.3 KiB, 0 of 304743 | 1.4 KiB, 25 of 11277 | 1.4 KiB, 31 of 11381 |
| 3 | big scan/Keyword/none | 55.9 KiB, 1 of 257124 | 38.2 KiB, 197 of 78574 | 14.0 KiB, 121 of 74042 |
| 4 | big rw50/b1/scan | 6.7 KiB, 0 of 10947 | 1.9 KiB, 4 of 1369 | 1.5 KiB, 4 of 1826 |
| 4 | big scan/Big/none | 1.3 KiB, 1 of 300947 | 1.4 KiB, 29 of 11216 | 1.4 KiB, 27 of 11213 |
| 4 | big scan/Keyword/none | 48.7 KiB, 0 of 330249 | 46.9 KiB, 176 of 71071 | 9.4 KiB, 100 of 63316 |
| 9 | big rw50/b1/scan | 3.3 KiB, 0 of 10446 | 12.9 KiB, 5 of 2216 | 6.8 KiB, 7 of 1987 |
| 9 | big scan/Big/none | 1.3 KiB, 3 of 310041 | 1.4 KiB, 28 of 11153 | 1.4 KiB, 36 of 12041 |
| 9 | big scan/Keyword/none | 43.8 KiB, 1 of 291302 | 102.0 KiB, 291 of 98323 | 144.9 KiB, 139 of 75383 |
| 10 | big rw50/b1/scan | 6.0 KiB, 0 of 10649 | 3.8 KiB, 4 of 2063 | 1.4 KiB, 3 of 1698 |
| 10 | big scan/Big/none | 1.3 KiB, 3 of 305890 | 1.4 KiB, 41 of 11153 | 1.4 KiB, 34 of 11714 |
| 10 | big scan/Keyword/none | 48.7 KiB, 0 of 301279 | 25.2 KiB, 163 of 77936 | 1.4 KiB, 82 of 57315 |

### Scan steps by kind, by arm and member

Past 100 us by the wall and on the step's own cpu; of those on their own cpu, the steps that took a page fault, and of those by the wall, the steps whose thread left its cpu inside them (item 353, `-` in a capture from before it); a mean step is its wall/own cpu, the keys it looked at, the rows and bytes it copied, for every step of the kind and for those past 100 us by the wall.

| Round | Arm | Member | Kind | Steps | Past 100 us, wall / own cpu | Faulted / switched | Mean step | Mean step past 100 us |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | big rw50/b1/scan | europa | captures | 8004 | 0 / 0 | 0 / 0 | 9/8 us, 7 keys, 3 rows, 3.0 KiB | - |
| 3 | big rw50/b1/scan | europa | encodes | 1891 | 0 / 0 | 0 / 0 | 22/21 us, 1 keys, 251 rows, 39.2 KiB | - |
| 3 | big rw50/b1/scan | hyperion | captures | 1723 | 2 / 2 | 0 / 0 | 32/30 us, 6 keys, 3 rows, 2.3 KiB | 127/125 us, 1 keys, 28 rows, 4.8 KiB |
| 3 | big rw50/b1/scan | hyperion | encodes | 532 | 2 / 2 | 0 / 0 | 35/34 us, 1 keys, 157 rows, 25.1 KiB | 133/130 us, 1 keys, 224 rows, 33.1 KiB |
| 3 | big rw50/b1/scan | titan | captures | 1658 | 4 / 3 | 0 / 1 | 32/29 us, 6 keys, 3 rows, 2.6 KiB | 120/100 us, 6 keys, 0 rows, 0.0 KiB |
| 3 | big rw50/b1/scan | titan | encodes | 283 | 1 / 0 | 0 / 0 | 27/26 us, 1 keys, 111 rows, 17.4 KiB | 107/94 us, 1 keys, 4 rows, 0.8 KiB |
| 3 | big scan/Big/none | europa | captures | 304738 | 0 / 0 | 0 / 0 | 7/6 us, 9 keys, 4 rows, 4.0 KiB | - |
| 3 | big scan/Big/none | europa | encodes | 5 | 0 / 0 | 0 / 0 | 4/3 us, 4 keys, 4 rows, 3.9 KiB | - |
| 3 | big scan/Big/none | hyperion | captures | 11156 | 25 / 20 | 0 / 0 | 29/26 us, 19 keys, 8 rows, 8.5 KiB | 127/120 us, 9 keys, 1 rows, 1.4 KiB |
| 3 | big scan/Big/none | hyperion | encodes | 121 | 0 / 0 | 0 / 0 | 14/12 us, 5 keys, 5 rows, 5.5 KiB | - |
| 3 | big scan/Big/none | titan | captures | 11318 | 31 / 28 | 0 / 0 | 28/26 us, 19 keys, 8 rows, 8.6 KiB | 123/110 us, 12 keys, 3 rows, 3.5 KiB |
| 3 | big scan/Big/none | titan | encodes | 63 | 0 / 0 | 0 / 0 | 12/9 us, 5 keys, 5 rows, 4.7 KiB | - |
| 3 | big scan/Keyword/none | europa | captures | 143421 | 0 / 0 | 0 / 0 | 10/9 us, 1 keys, 2 rows, 0.5 KiB | - |
| 3 | big scan/Keyword/none | europa | encodes | 113703 | 1 / 1 | 1 / 0 | 22/21 us, 1 keys, 247 rows, 39.0 KiB | 120/119 us, 1 keys, 314 rows, 48.2 KiB |
| 3 | big scan/Keyword/none | hyperion | captures | 54568 | 108 / 94 | 0 / 1 | 33/31 us, 1 keys, 1 rows, 0.2 KiB | 122/116 us, 1 keys, 2 rows, 0.3 KiB |
| 3 | big scan/Keyword/none | hyperion | encodes | 24006 | 89 / 81 | 1 / 0 | 37/35 us, 1 keys, 173 rows, 27.5 KiB | 132/126 us, 1 keys, 167 rows, 26.7 KiB |
| 3 | big scan/Keyword/none | titan | captures | 60682 | 108 / 87 | 0 / 0 | 33/30 us, 1 keys, 1 rows, 0.1 KiB | 123/111 us, 1 keys, 1 rows, 0.2 KiB |
| 3 | big scan/Keyword/none | titan | encodes | 13360 | 13 / 13 | 0 / 1 | 28/27 us, 1 keys, 126 rows, 20.4 KiB | 146/142 us, 1 keys, 144 rows, 26.2 KiB |
| 4 | big rw50/b1/scan | europa | captures | 7941 | 0 / 0 | 0 / 0 | 9/8 us, 7 keys, 4 rows, 3.2 KiB | - |
| 4 | big rw50/b1/scan | europa | encodes | 3006 | 0 / 0 | 0 / 0 | 21/20 us, 1 keys, 243 rows, 37.5 KiB | - |
| 4 | big rw50/b1/scan | hyperion | captures | 1266 | 3 / 2 | 0 / 1 | 31/29 us, 7 keys, 3 rows, 2.8 KiB | 131/97 us, 5 keys, 0 rows, 0.0 KiB |
| 4 | big rw50/b1/scan | hyperion | encodes | 103 | 1 / 1 | 0 / 0 | 30/28 us, 2 keys, 112 rows, 18.5 KiB | 122/121 us, 1 keys, 236 rows, 48.1 KiB |
| 4 | big rw50/b1/scan | titan | captures | 1749 | 4 / 3 | 0 / 1 | 30/28 us, 6 keys, 2 rows, 2.4 KiB | 136/95 us, 1 keys, 0 rows, 0.0 KiB |
| 4 | big rw50/b1/scan | titan | encodes | 77 | 0 / 0 | 0 / 0 | 21/19 us, 2 keys, 58 rows, 9.5 KiB | - |
| 4 | big scan/Big/none | europa | captures | 300941 | 1 / 1 | 0 / 0 | 7/6 us, 9 keys, 4 rows, 4.2 KiB | 118/117 us, 17 keys, 4 rows, 4.1 KiB |
| 4 | big scan/Big/none | europa | encodes | 6 | 0 / 0 | 0 / 0 | 4/3 us, 4 keys, 4 rows, 4.2 KiB | - |
| 4 | big scan/Big/none | hyperion | captures | 11119 | 29 / 21 | 0 / 0 | 29/26 us, 20 keys, 9 rows, 8.7 KiB | 121/112 us, 12 keys, 2 rows, 1.8 KiB |
| 4 | big scan/Big/none | hyperion | encodes | 97 | 0 / 0 | 0 / 0 | 15/13 us, 6 keys, 6 rows, 6.2 KiB | - |
| 4 | big scan/Big/none | titan | captures | 11130 | 26 / 23 | 0 / 0 | 29/26 us, 20 keys, 9 rows, 8.9 KiB | 130/123 us, 9 keys, 1 rows, 1.3 KiB |
| 4 | big scan/Big/none | titan | encodes | 83 | 1 / 1 | 0 / 0 | 15/12 us, 6 keys, 6 rows, 5.7 KiB | 116/108 us, 4 keys, 4 rows, 4.1 KiB |
| 4 | big scan/Keyword/none | europa | captures | 148445 | 0 / 0 | 0 / 0 | 11/10 us, 2 keys, 4 rows, 0.8 KiB | - |
| 4 | big scan/Keyword/none | europa | encodes | 181804 | 0 / 0 | 0 / 0 | 20/20 us, 1 keys, 236 rows, 36.6 KiB | - |
| 4 | big scan/Keyword/none | hyperion | captures | 59697 | 108 / 98 | 0 / 0 | 31/29 us, 0 keys, 0 rows, 0.1 KiB | 127/119 us, 0 keys, 0 rows, 0.0 KiB |
| 4 | big scan/Keyword/none | hyperion | encodes | 11374 | 68 / 64 | 8 / 0 | 42/40 us, 1 keys, 215 rows, 32.1 KiB | 129/124 us, 1 keys, 212 rows, 30.6 KiB |
| 4 | big scan/Keyword/none | titan | captures | 59511 | 99 / 81 | 0 / 0 | 31/28 us, 0 keys, 0 rows, 0.1 KiB | 124/113 us, 0 keys, 0 rows, 0.0 KiB |
| 4 | big scan/Keyword/none | titan | encodes | 3805 | 1 / 1 | 0 / 0 | 25/24 us, 1 keys, 97 rows, 15.1 KiB | 110/109 us, 1 keys, 176 rows, 25.7 KiB |
| 9 | big rw50/b1/scan | europa | captures | 8011 | 0 / 0 | 0 / 0 | 10/10 us, 17 keys, 8 rows, 7.3 KiB | - |
| 9 | big rw50/b1/scan | europa | encodes | 2435 | 0 / 0 | 0 / 0 | 22/21 us, 1 keys, 242 rows, 38.3 KiB | - |
| 9 | big rw50/b1/scan | hyperion | captures | 1303 | 1 / 0 | 0 / 1 | 31/28 us, 6 keys, 4 rows, 2.9 KiB | 132/25 us, 4 keys, 0 rows, 0.0 KiB |
| 9 | big rw50/b1/scan | hyperion | encodes | 913 | 4 / 3 | 0 / 0 | 43/42 us, 1 keys, 235 rows, 35.7 KiB | 116/93 us, 1 keys, 100 rows, 14.9 KiB |
| 9 | big rw50/b1/scan | titan | captures | 1580 | 5 / 2 | 0 / 2 | 30/27 us, 5 keys, 3 rows, 2.3 KiB | 154/96 us, 4 keys, 0 rows, 0.0 KiB |
| 9 | big rw50/b1/scan | titan | encodes | 407 | 2 / 2 | 1 / 0 | 44/42 us, 1 keys, 247 rows, 38.0 KiB | 209/208 us, 1 keys, 301 rows, 46.6 KiB |
| 9 | big scan/Big/none | europa | captures | 308791 | 3 / 2 | 0 / 0 | 9/8 us, 22 keys, 10 rows, 10.0 KiB | 110/109 us, 51 keys, 17 rows, 17.6 KiB |
| 9 | big scan/Big/none | europa | encodes | 1250 | 0 / 0 | 0 / 0 | 15/14 us, 37 keys, 37 rows, 37.5 KiB | - |
| 9 | big scan/Big/none | hyperion | captures | 11070 | 28 / 25 | 0 / 1 | 28/26 us, 18 keys, 8 rows, 8.1 KiB | 125/114 us, 19 keys, 4 rows, 4.4 KiB |
| 9 | big scan/Big/none | hyperion | encodes | 83 | 0 / 0 | 0 / 0 | 13/11 us, 7 keys, 7 rows, 6.6 KiB | - |
| 9 | big scan/Big/none | titan | captures | 11893 | 36 / 31 | 0 / 0 | 28/26 us, 18 keys, 8 rows, 8.0 KiB | 125/111 us, 9 keys, 2 rows, 2.0 KiB |
| 9 | big scan/Big/none | titan | encodes | 148 | 0 / 0 | 0 / 0 | 15/13 us, 7 keys, 7 rows, 6.8 KiB | - |
| 9 | big scan/Keyword/none | europa | captures | 147776 | 1 / 0 | 0 / 1 | 11/10 us, 2 keys, 3 rows, 0.8 KiB | 276/47 us, 2 keys, 0 rows, 0.0 KiB |
| 9 | big scan/Keyword/none | europa | encodes | 143526 | 0 / 0 | 0 / 0 | 21/21 us, 1 keys, 241 rows, 37.8 KiB | - |
| 9 | big scan/Keyword/none | hyperion | captures | 51965 | 100 / 93 | 0 / 1 | 32/30 us, 1 keys, 3 rows, 0.4 KiB | 124/120 us, 1 keys, 1 rows, 0.2 KiB |
| 9 | big scan/Keyword/none | hyperion | encodes | 46358 | 191 / 177 | 10 / 0 | 42/41 us, 1 keys, 230 rows, 35.4 KiB | 133/128 us, 1 keys, 215 rows, 33.6 KiB |
| 9 | big scan/Keyword/none | titan | captures | 51396 | 46 / 36 | 1 / 1 | 30/28 us, 0 keys, 0 rows, 0.1 KiB | 424/109 us, 0 keys, 0 rows, 0.0 KiB |
| 9 | big scan/Keyword/none | titan | encodes | 23987 | 93 / 86 | 8 / 0 | 45/44 us, 1 keys, 255 rows, 38.3 KiB | 134/132 us, 1 keys, 232 rows, 35.6 KiB |
| 10 | big rw50/b1/scan | europa | captures | 8016 | 0 / 0 | 0 / 0 | 9/8 us, 7 keys, 4 rows, 3.2 KiB | - |
| 10 | big rw50/b1/scan | europa | encodes | 2633 | 0 / 0 | 0 / 0 | 21/20 us, 1 keys, 241 rows, 37.5 KiB | - |
| 10 | big rw50/b1/scan | hyperion | captures | 1673 | 4 / 1 | 0 / 2 | 33/30 us, 6 keys, 2 rows, 2.3 KiB | 128/67 us, 4 keys, 0 rows, 0.0 KiB |
| 10 | big rw50/b1/scan | hyperion | encodes | 390 | 0 / 0 | 0 / 0 | 31/30 us, 1 keys, 138 rows, 22.1 KiB | - |
| 10 | big rw50/b1/scan | titan | captures | 1690 | 3 / 3 | 0 / 0 | 28/26 us, 5 keys, 2 rows, 2.2 KiB | 120/118 us, 3 keys, 0 rows, 0.0 KiB |
| 10 | big rw50/b1/scan | titan | encodes | 8 | 0 / 0 | 0 / 0 | 14/12 us, 8 keys, 8 rows, 8.3 KiB | - |
| 10 | big scan/Big/none | europa | captures | 305885 | 3 / 2 | 0 / 0 | 7/6 us, 10 keys, 4 rows, 4.2 KiB | 109/73 us, 8 keys, 3 rows, 2.7 KiB |
| 10 | big scan/Big/none | europa | encodes | 5 | 0 / 0 | 0 / 0 | 5/4 us, 8 keys, 8 rows, 7.7 KiB | - |
| 10 | big scan/Big/none | hyperion | captures | 11058 | 41 / 37 | 0 / 0 | 29/27 us, 20 keys, 9 rows, 8.8 KiB | 128/122 us, 12 keys, 2 rows, 1.9 KiB |
| 10 | big scan/Big/none | hyperion | encodes | 95 | 0 / 0 | 0 / 0 | 14/11 us, 6 keys, 6 rows, 6.0 KiB | - |
| 10 | big scan/Big/none | titan | captures | 11621 | 34 / 27 | 0 / 0 | 29/26 us, 20 keys, 9 rows, 8.9 KiB | 126/106 us, 10 keys, 2 rows, 2.2 KiB |
| 10 | big scan/Big/none | titan | encodes | 93 | 0 / 0 | 0 / 0 | 14/12 us, 6 keys, 6 rows, 5.8 KiB | - |
| 10 | big scan/Keyword/none | europa | captures | 142747 | 0 / 0 | 0 / 0 | 11/10 us, 2 keys, 4 rows, 0.8 KiB | - |
| 10 | big scan/Keyword/none | europa | encodes | 158532 | 0 / 0 | 0 / 0 | 21/20 us, 1 keys, 237 rows, 37.0 KiB | - |
| 10 | big scan/Keyword/none | hyperion | captures | 57829 | 103 / 88 | 0 / 0 | 34/32 us, 1 keys, 0 rows, 0.1 KiB | 122/112 us, 1 keys, 0 rows, 0.1 KiB |
| 10 | big scan/Keyword/none | hyperion | encodes | 20107 | 60 / 52 | 4 / 0 | 33/32 us, 1 keys, 147 rows, 23.5 KiB | 134/126 us, 1 keys, 168 rows, 26.6 KiB |
| 10 | big scan/Keyword/none | titan | captures | 57311 | 82 / 66 | 0 / 0 | 28/26 us, 0 keys, 0 rows, 0.0 KiB | 123/110 us, 0 keys, 0 rows, 0.0 KiB |
| 10 | big scan/Keyword/none | titan | encodes | 4 | 0 / 0 | 0 / 0 | 12/10 us, 6 keys, 6 rows, 6.1 KiB | - |

### Scan captures by their parts, by arm and member

A capture's parts by the wall: its keys looked at, kept, selected and sorted; its plan of each key; its archive's view; and the rest of its step. *Long* is a capture past 100 us on its own cpu, and *held by* counts those by the part that took the most of each, those its view held by its view's delta, runs and rest; a mean is keys/plan/view/rest, then the keys it planned, the archive map's delta entries its view copied and the runs it took a cursor over, and where timed the view's delta/runs/rest.

| Round | Arm | Member | Captures | Long | Held by keys/plan/view/rest (view's delta/runs/rest) | Mean capture | Its plan and view | Mean long capture | Its plan and view |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 3 | big rw50/b1/scan | europa | 25713 | 0 | 0/0/0/0 | 0.2/0.2/0.5/1.8 us | 1.0 planned, 1 delta, 1.2 runs, view 0.3/0.0/0.1 us | - | - |
| 3 | big rw50/b1/scan | hyperion | 13841 | 13 | 0/0/0/2 | 0.3/0.2/0.6/2.8 us | 0.3 planned, 0 delta, 1.5 runs, view 0.3/0.1/0.3 us | 0.2/0.2/0.5/18.5 us | 0.1 planned, 0 delta, 2.0 runs, view 0.2/0.1/0.3 us |
| 3 | big rw50/b1/scan | titan | 12601 | 26 | 1/0/2/0 (1/0/1) | 0.3/0.3/0.6/2.9 us | 0.4 planned, 0 delta, 1.0 runs, view 0.3/0.1/0.3 us | 3.3/0.3/8.0/3.0 us | 0.0 planned, 0 delta, 1.0 runs, view 4.1/0.2/3.6 us |
| 3 | big scan/Big/none | europa | 304738 | 0 | 0/0/0/0 | 0.7/0.5/0.9/4.6 us | 4.0 planned, 4 delta, 2.0 runs, view 0.7/0.0/0.2 us | - | - |
| 3 | big scan/Big/none | hyperion | 11156 | 20 | 2/0/3/15 (3/0/0) | 3.1/2.4/4.2/19.1 us | 8.6 planned, 5 delta, 1.2 runs, view 3.1/0.2/0.9 us | 14.3/2.2/23.2/92.1 us | 7.2 planned, 7 delta, 1.0 runs, view 22.0/0.4/0.9 us |
| 3 | big scan/Big/none | titan | 11318 | 28 | 5/2/2/19 (2/0/0) | 3.1/2.2/3.9/18.9 us | 8.6 planned, 5 delta, 1.2 runs, view 2.9/0.2/0.8 us | 20.0/8.7/13.8/79.9 us | 7.0 planned, 7 delta, 1.0 runs, view 12.6/0.1/1.1 us |
| 3 | big scan/Keyword/none | europa | 1195328 | 0 | 0/0/0/0 | 0.1/0.1/0.2/0.9 us | 0.1 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 3 | big scan/Keyword/none | hyperion | 558349 | 628 | 8/8/10/68 (4/0/6) | 0.2/0.2/0.5/2.3 us | 0.1 planned, 0 delta, 1.6 runs, view 0.2/0.0/0.2 us | 1.6/1.6/2.2/13.1 us | 0.1 planned, 0 delta, 1.9 runs, view 1.0/0.1/1.2 us |
| 3 | big scan/Keyword/none | titan | 624918 | 658 | 6/5/16/60 (7/0/9) | 0.2/0.2/0.5/2.3 us | 0.1 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 1.2/1.0/2.9/11.3 us | 0.1 planned, 0 delta, 1.0 runs, view 1.2/0.1/1.6 us |
| 4 | big rw50/b1/scan | europa | 24175 | 0 | 0/0/0/0 | 0.2/0.2/0.5/1.9 us | 1.1 planned, 1 delta, 1.2 runs, view 0.3/0.0/0.1 us | - | - |
| 4 | big rw50/b1/scan | hyperion | 9294 | 2 | 0/0/1/1 (0/1/0) | 0.3/0.2/0.7/3.0 us | 0.4 planned, 0 delta, 1.0 runs, view 0.3/0.1/0.3 us | 8.7/1.6/62.7/50.2 us | 4.0 planned, 4 delta, 1.0 runs, view 12.2/49.4/1.2 us |
| 4 | big rw50/b1/scan | titan | 14016 | 24 | 0/0/0/3 | 0.3/0.2/0.6/2.7 us | 0.3 planned, 0 delta, 1.0 runs, view 0.3/0.0/0.3 us | 0.2/0.1/0.9/13.0 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.3/0.4 us |
| 4 | big scan/Big/none | europa | 300941 | 1 | 0/0/0/1 | 0.7/0.5/0.9/4.6 us | 4.2 planned, 4 delta, 2.0 runs, view 0.7/0.0/0.2 us | 0.8/0.8/1.1/115.5 us | 4.0 planned, 4 delta, 2.0 runs, view 0.8/0.0/0.2 us |
| 4 | big scan/Big/none | hyperion | 11119 | 21 | 0/3/7/11 (7/0/0) | 3.0/2.4/4.0/19.1 us | 8.8 planned, 5 delta, 1.2 runs, view 3.0/0.2/0.9 us | 5.1/20.0/36.2/65.6 us | 9.7 planned, 10 delta, 1.0 runs, view 34.5/0.4/1.3 us |
| 4 | big scan/Big/none | titan | 11130 | 23 | 5/3/3/12 (2/0/1) | 3.1/2.4/4.0/19.1 us | 8.9 planned, 5 delta, 1.2 runs, view 2.9/0.2/0.9 us | 21.1/15.4/19.4/77.2 us | 6.3 planned, 6 delta, 1.0 runs, view 13.1/0.1/6.2 us |
| 4 | big scan/Keyword/none | europa | 1227183 | 0 | 0/0/0/0 | 0.1/0.1/0.2/0.9 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 4 | big scan/Keyword/none | hyperion | 620209 | 702 | 4/4/24/66 (10/2/12) | 0.2/0.1/0.5/2.2 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.1/0.2 us | 0.8/0.7/4.0/12.2 us | 0.0 planned, 0 delta, 1.0 runs, view 1.7/0.4/2.0 us |
| 4 | big scan/Keyword/none | titan | 627430 | 584 | 6/2/11/62 (5/1/5) | 0.2/0.1/0.5/2.1 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 1.3/0.6/2.5/13.1 us | 0.0 planned, 0 delta, 1.0 runs, view 1.2/0.2/1.1 us |
| 9 | big rw50/b1/scan | europa | 24736 | 0 | 0/0/0/0 | 0.3/0.3/0.4/2.3 us | 2.4 planned, 1 delta, 1.2 runs, view 0.3/0.0/0.1 us | - | - |
| 9 | big rw50/b1/scan | hyperion | 9309 | 0 | 0/0/0/0 | 0.3/0.3/0.6/3.1 us | 0.4 planned, 0 delta, 1.8 runs, view 0.3/0.1/0.3 us | - | - |
| 9 | big rw50/b1/scan | titan | 12113 | 13 | 0/0/0/2 | 0.3/0.2/0.6/2.8 us | 0.3 planned, 0 delta, 1.8 runs, view 0.3/0.1/0.3 us | 0.2/0.1/1.5/20.8 us | 0.0 planned, 0 delta, 2.0 runs, view 1.1/0.0/0.3 us |
| 9 | big scan/Big/none | europa | 308791 | 2 | 1/0/0/1 | 1.0/1.0/0.9/6.2 us | 10.0 planned, 3 delta, 2.0 runs, view 0.6/0.0/0.2 us | 57.1/2.8/0.6/53.6 us | 28.0 planned, 1 delta, 2.0 runs, view 0.4/0.0/0.2 us |
| 9 | big scan/Big/none | hyperion | 11070 | 25 | 3/4/2/16 (2/0/0) | 3.2/2.1/3.9/18.7 us | 8.1 planned, 4 delta, 1.2 runs, view 2.9/0.2/0.8 us | 16.2/18.9/12.0/76.8 us | 15.1 planned, 3 delta, 1.5 runs, view 11.1/0.1/0.7 us |
| 9 | big scan/Big/none | titan | 11893 | 31 | 0/3/5/23 (2/0/3) | 3.0/2.3/4.1/18.7 us | 8.1 planned, 4 delta, 1.2 runs, view 3.0/0.2/0.9 us | 4.5/13.0/21.1/87.4 us | 6.4 planned, 6 delta, 1.0 runs, view 10.1/0.1/10.9 us |
| 9 | big scan/Keyword/none | europa | 1213179 | 0 | 0/0/0/0 | 0.1/0.1/0.2/0.9 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 9 | big scan/Keyword/none | hyperion | 531397 | 699 | 6/9/11/67 (3/2/6) | 0.2/0.2/0.5/2.3 us | 0.1 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | 1.1/1.5/2.1/11.9 us | 0.1 planned, 0 delta, 1.7 runs, view 0.7/0.3/1.1 us |
| 9 | big scan/Keyword/none | titan | 532785 | 234 | 2/1/7/26 (1/1/5) | 0.2/0.2/0.5/2.1 us | 0.0 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | 1.1/59.5/3.7/13.4 us | 0.1 planned, 0 delta, 1.9 runs, view 0.8/0.5/2.5 us |
| 10 | big rw50/b1/scan | europa | 25065 | 0 | 0/0/0/0 | 0.2/0.2/0.5/1.9 us | 1.1 planned, 1 delta, 1.2 runs, view 0.3/0.0/0.1 us | - | - |
| 10 | big rw50/b1/scan | hyperion | 13489 | 11 | 1/0/0/0 | 0.3/0.3/0.6/2.9 us | 0.3 planned, 0 delta, 1.0 runs, view 0.3/0.1/0.3 us | 10.3/0.4/0.5/2.5 us | 0.2 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.3 us |
| 10 | big rw50/b1/scan | titan | 13471 | 12 | 0/0/0/3 | 0.3/0.2/0.6/2.5 us | 0.3 planned, 0 delta, 1.0 runs, view 0.3/0.1/0.3 us | 0.4/0.3/1.0/28.3 us | 0.8 planned, 1 delta, 1.0 runs, view 0.6/0.1/0.4 us |
| 10 | big scan/Big/none | europa | 305885 | 2 | 0/0/1/1 (1/0/0) | 0.7/0.6/1.0/4.8 us | 4.2 planned, 4 delta, 2.0 runs, view 0.7/0.0/0.2 us | 0.8/0.8/53.6/51.8 us | 7.0 planned, 7 delta, 2.0 runs, view 53.3/0.0/0.3 us |
| 10 | big scan/Big/none | hyperion | 11058 | 37 | 4/2/7/24 (5/1/1) | 3.2/2.4/4.1/19.4 us | 8.8 planned, 5 delta, 1.2 runs, view 3.0/0.2/0.9 us | 15.2/7.3/23.7/84.4 us | 8.5 planned, 6 delta, 1.1 runs, view 17.2/3.0/3.4 us |
| 10 | big scan/Big/none | titan | 11621 | 27 | 3/1/4/19 (4/0/0) | 3.1/2.3/4.1/19.2 us | 8.9 planned, 5 delta, 1.2 runs, view 3.1/0.1/0.8 us | 14.5/6.1/18.6/87.6 us | 7.7 planned, 8 delta, 1.0 runs, view 17.7/0.1/0.8 us |
| 10 | big scan/Keyword/none | europa | 1186979 | 0 | 0/0/0/0 | 0.1/0.1/0.2/0.9 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 10 | big scan/Keyword/none | hyperion | 603679 | 560 | 1/4/18/65 (10/2/6) | 0.2/0.2/0.5/2.3 us | 0.1 planned, 0 delta, 1.0 runs, view 0.2/0.1/0.2 us | 0.6/0.8/3.9/14.1 us | 0.1 planned, 0 delta, 1.0 runs, view 1.9/0.4/1.6 us |
| 10 | big scan/Keyword/none | titan | 590844 | 438 | 5/1/10/50 (2/1/7) | 0.2/0.1/0.5/2.0 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 1.4/0.4/2.8/14.0 us | 0.0 planned, 0 delta, 1.0 runs, view 0.8/0.3/1.7 us |

### Long scan captures by the part that held them, every round

| Table scanned | Member | Captures | Long | Held by keys/plan/view/rest (view's delta/runs/rest) | Mean long capture | Its plan and view |
| --- | --- | --- | --- | --- | --- | --- |
| Big | europa | 1320044 | 5 | 1/0/1/3 (1/0/0) | 23.3/1.6/21.9/65.2 us | 14.8 planned, 4 delta, 2.0 runs, view 21.7/0.0/0.2 us |
| Big | hyperion | 90336 | 129 | 10/9/20/69 (17/2/1) | 11.6/9.4/19.7/66.9 us | 8.2 planned, 5 delta, 1.2 runs, view 16.3/1.8/1.6 us |
| Big | titan | 98163 | 184 | 14/9/16/81 (11/0/5) | 9.1/6.4/12.2/54.8 us | 4.1 planned, 4 delta, 1.1 runs, view 8.6/0.1/3.5 us |
| Keyword | europa | 4822669 | 0 | 0/0/0/0 | - | - |
| Keyword | hyperion | 2313634 | 2589 | 19/25/63/266 (27/6/30) | 1.1/1.2/3.0/12.8 us | 0.1 planned, 0 delta, 1.4 runs, view 1.3/0.3/1.5 us |
| Keyword | titan | 2375977 | 1914 | 19/9/44/198 (15/3/26) | 1.3/7.9/2.9/12.8 us | 0.1 planned, 0 delta, 1.1 runs, view 1.1/0.2/1.6 us |

### The exit's clauses, on the medians

| Clause | Measured | Held |
| --- | --- | --- |
| the cell's read p99 beside a scan of Big | 3.46 -> 3.70 ms | yes |
| (beside its drift) the cell's read p99 beside a scan of Big, against before and after | 3.41 -> 3.70 ms | yes |
| (a second at a time) the cell's read p99 a second beside a scan of Big | 3.43 -> 3.53 ms | yes |
| the cell's insert p99 beside a scan of Big | 35.39 -> 36.93 ms | yes |
| (beside its drift) the cell's insert p99 beside a scan of Big, against before and after | 35.50 -> 36.93 ms | yes |
| (a second at a time) the cell's insert p99 a second beside a scan of Big | 34.38 -> 34.72 ms | yes |
| the cell's feed never wrapped inside an arm, the Big captures | 0 of 4 rounds wrapped | yes |
| the cell's inserts held their rate inside an arm, the Big captures | 0 of 4 rounds fell | yes |
| no eviction pass by the process's memory, the Big captures | 0 at most | yes |
| no scan step over 100 us on its own cpu, the Big captures | 457 at most | no |
| (O147's, not judged) scan steps over 100 us by the wall alone, the Big captures | 54 at most | |
| at least ten partitions a device read, Zen1 hosts, the rounds' Big alone, the paced stream beside it | 29.5 | yes |
| at most 15 us of a Zen1 host's cpu a partition, the rounds' Big alone, the paced stream beside it | 17 | no |