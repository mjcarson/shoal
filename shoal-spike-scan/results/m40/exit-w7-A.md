# M40's exit: side A's Big rounds, judged as M23's exit judged them

<!-- written by m23-report.py over a directory linking side A's rounds (1, 6, 7, 12) of ../shoal-benchmarks/shoal-spike-scan/results/m40-exit/m23: ln -s <m23>/m23-r<N>-* side-A/; python3 -I shoal-spike-scan/results/m23-report.py side-A -->

Side A is every Bulk limit lifted (`device_time: 1s`, `link_share: null`, a disk's ceiling and trickle 64 GiB), at `2384ebc4` (the product at `4a52dd19`), 2026-12-27.

### Big alone

| Figure | Rounds |
| --- | --- |
| MiB a second | 1.14e+03 [1.14e+03, 1.15e+03] (n 4) |
| Zen1 hosts' device KiB a read | 30.8 [30.6, 32] (n 4) |
| Zen1 hosts' device busy ms a second | 255 [252, 270] (n 4) |
| Zen1 hosts' node cpu a second | 1.12 [1.11, 1.14] (n 4) |
| Zen1 hosts' node cpu us a partition | 10 [9.98, 10.2] (n 4) |
| Zen1 hosts' partitions a device read | 28.5 [28.2, 29.6] (n 4) |
| Zen1 hosts' partitions a walk read | 29.4 [29.2, 30.7] (n 4) |
| Zen1 hosts' scan MiB a second | 131 [130, 133] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 2.27 [2.24, 2.28] (n 4) |
| Zen1 hosts' scans' busy ms a second | 298 [292, 302] (n 4) |
| europa's device KiB a read | 32.5 [32.2, 32.7] (n 4) |
| europa's device busy ms a second | 522 [518, 546] (n 4) |
| europa's node cpu a second | 1.72 [1.71, 1.73] (n 4) |
| europa's node cpu us a partition | 1.84 [1.83, 1.85] (n 4) |
| europa's partitions a device read | 30 [29.7, 30.2] (n 4) |
| europa's partitions a walk read | 31.9 [31.5, 32.1] (n 4) |
| europa's scan MiB a second | 1.09e+03 [1.09e+03, 1.1e+03] (n 4) |
| europa's scans' busy ms a MiB | 0.55 [0.549, 0.552] (n 4) |
| europa's scans' busy ms a second | 601 [599, 606] (n 4) |
| pages shed a page | 0 [0, 0] (n 4) |
| partitions a second | 1.16e+06 [1.16e+06, 1.16e+06] (n 4) |

### Keyword alone

| Figure | Rounds |
| --- | --- |
| MiB a second | 186 [185, 189] (n 4) |
| Zen1 hosts' device KiB a read | 4.81 [4.65, 6.14] (n 4) |
| Zen1 hosts' device busy ms a second | 653 [572, 657] (n 4) |
| Zen1 hosts' node cpu a second | 1.97 [1.74, 1.98] (n 4) |
| Zen1 hosts' node cpu us a partition | 4.23 [3.53, 4.28] (n 4) |
| Zen1 hosts' partitions a device read | 23.2 [23, 30.5] (n 4) |
| Zen1 hosts' partitions a walk read | 1.43 [1.4, 1.95] (n 4) |
| Zen1 hosts' scan MiB a second | 161 [151, 163] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 4.56 [4.3, 4.63] (n 4) |
| Zen1 hosts' scans' busy ms a second | 739 [650, 747] (n 4) |
| europa's device KiB a read | 4.03 [3.95, 4.14] (n 4) |
| europa's device busy ms a second | 256 [247, 261] (n 4) |
| europa's node cpu a second | 1.19 [1.15, 1.21] (n 4) |
| europa's node cpu us a partition | 1.19 [1.18, 1.23] (n 4) |
| europa's partitions a device read | 24.3 [23.5, 24.9] (n 4) |
| europa's partitions a walk read | 1.47 [1.47, 1.48] (n 4) |
| europa's scan MiB a second | 302 [293, 311] (n 4) |
| europa's scans' busy ms a MiB | 1.37 [1.36, 1.37] (n 4) |
| europa's scans' busy ms a second | 413 [402, 422] (n 4) |
| pages shed a page | 0 [0, 0] (n 4) |
| partitions a second | 1.94e+06 [1.93e+06, 1.97e+06] (n 4) |

### cell

| Figure | Rounds |
| --- | --- |
| insert p99 ms, alone | 32.9 [32.5, 33.5] (n 4) |
| read p99 ms, alone | 3.81 [3.61, 4] (n 4) |
| reads a second, alone | 1.68e+03 [1.66e+03, 1.69e+03] (n 4) |

### cell beside Big

| Figure | Rounds |
| --- | --- |
| Resident evictions in the capture | 0 [0, 0] (n 4) |
| Zen1 hosts' partitions a walk read | 16.3 [12.7, 28.6] (n 4) |
| Zen1 hosts' scan MiB a second | 2.68 [2.36, 3.03] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 5.09 [5, 5.73] (n 4) |
| Zen1 hosts' scans' busy ms a second | 13.8 [13.3, 15.1] (n 4) |
| cell arms whose feed wrapped | 0 [0, 0] (n 4) |
| cell arms whose inserts fell | 0 [0, 0] (n 4) |
| cell insert pool, rows | 1e+06 [1e+06, 1e+06] (n 4) |
| cell inserts, its longest arm | 4.02e+05 [4.01e+05, 4.05e+05] (n 4) |
| europa's partitions a walk read | 31.8 [31.6, 32] (n 4) |
| europa's scan MiB a second | 17.2 [17, 17.2] (n 4) |
| europa's scans' busy ms a MiB | 0.575 [0.573, 0.577] (n 4) |
| europa's scans' busy ms a second | 9.87 [9.76, 9.93] (n 4) |
| event p99 ratio permille | 1.37e+03 [1.34e+03, 1.46e+03] (n 4) |
| insert p99 during / before | 1.25 [1.15, 1.36] (n 4) |
| insert p99 during / mean of before and after | 1.23 [1.15, 1.34] (n 4) |
| insert p99 ms after | 32.6 [32.2, 32.7] (n 4) |
| insert p99 ms before | 31.5 [31.3, 32.4] (n 4) |
| insert p99 ms during | 39.4 [37.5, 42.8] (n 4) |
| inserts a second before | 1.74e+03 [1.69e+03, 1.76e+03] (n 4) |
| inserts a second during | 1.46e+03 [1.42e+03, 1.49e+03] (n 4) |
| members' peak resident over the node's memory | 0.532 [0.527, 0.535] (n 4) |
| page paced p99 ms | 0 [0, 0] (n 4) |
| read p99 during / before | 1.37 [1.34, 1.46] (n 4) |
| read p99 during / mean of before and after | 1.35 [1.32, 1.44] (n 4) |
| read p99 ms after | 3.03 [2.97, 3.1] (n 4) |
| read p99 ms before | 2.94 [2.91, 3.02] (n 4) |
| read p99 ms during | 4.04 [3.98, 4.29] (n 4) |
| reads a second before | 1.72e+03 [1.67e+03, 1.75e+03] (n 4) |
| reads a second during | 1.43e+03 [1.4e+03, 1.45e+03] (n 4) |
| scan captures past 100 us in the capture, by the wall | 1.9e+03 [1.83e+03, 1.97e+03] (n 4) |
| scan captures past 100 us in the capture, on their own cpu | 1.67e+03 [1.6e+03, 1.73e+03] (n 4) |
| scan encode steps past 100 us in the capture, by the wall | 266 [231, 397] (n 4) |
| scan encode steps past 100 us in the capture, on their own cpu | 227 [183, 340] (n 4) |
| scan index steps past 100 us in the capture, by the wall | 0 [0, 0] (n 4) |
| scan index steps past 100 us in the capture, on their own cpu | 0 [0, 0] (n 4) |
| scan longest step us in the capture | 328 [270, 1.41e+04] (n 4) |
| scan partitions a second | 7.5e+05 [7.5e+05, 7.5e+05] (n 4) |
| scan steps in the capture | 9.22e+05 [9.21e+05, 9.23e+05] (n 4) |
| scan steps past 100 us by the wall alone in the capture | 277 [265, 302] (n 4) |
| scan steps past 100 us in the capture | 2.15e+03 [2.09e+03, 2.37e+03] (n 4) |
| scan steps past 100 us on their own cpu in the capture | 1.88e+03 [1.82e+03, 2.07e+03] (n 4) |
| seconds of the scan before the wrap | 3.01 [3.01, 3.26] (n 4) |
| whole scan s | 3.01 [3.01, 3.26] (n 4) |

### Scan steps past 100 us, by arm and member

Each cell is a member's KiB a resident partition handed out, then its steps past 100 us of its steps.

| Round | Arm | europa | hyperion | titan |
| --- | --- | --- | --- | --- |
| 1 | big rw50/b1/scan | 3.7 KiB, 0 of 10523 | 8.4 KiB, 31 of 2649 | 4.0 KiB, 26 of 2026 |
| 1 | big scan/Big/none | 1.3 KiB, 1 of 324943 | 1.4 KiB, 861 of 43272 | 1.4 KiB, 843 of 42832 |
| 1 | big scan/Keyword/none | 44.2 KiB, 0 of 307051 | 76.1 KiB, 393 of 108568 | 61.7 KiB, 214 of 81211 |
| 6 | big rw50/b1/scan | 3.4 KiB, 0 of 9780 | 5.4 KiB, 18 of 2187 | 5.6 KiB, 17 of 2390 |
| 6 | big scan/Big/none | 1.3 KiB, 0 of 325753 | 1.4 KiB, 767 of 42653 | 1.4 KiB, 721 of 42357 |
| 6 | big scan/Keyword/none | 42.3 KiB, 0 of 317534 | 65.3 KiB, 292 of 93428 | 72.4 KiB, 279 of 84815 |
| 7 | big rw50/b1/scan | 3.6 KiB, 0 of 9974 | 8.6 KiB, 16 of 2925 | 1.4 KiB, 23 of 1887 |
| 7 | big scan/Big/none | 1.3 KiB, 3 of 325570 | 1.4 KiB, 764 of 42497 | 1.4 KiB, 810 of 42750 |
| 7 | big scan/Keyword/none | 41.4 KiB, 1 of 321184 | 83.8 KiB, 352 of 112939 | 1.4 KiB, 148 of 61019 |
| 12 | big rw50/b1/scan | 3.4 KiB, 0 of 9669 | 9.9 KiB, 21 of 3190 | 2.0 KiB, 16 of 2330 |
| 12 | big scan/Big/none | 1.3 KiB, 1 of 327801 | 1.4 KiB, 744 of 42672 | 1.4 KiB, 831 of 43254 |
| 12 | big scan/Keyword/none | 48.9 KiB, 1 of 298182 | 61.5 KiB, 321 of 109604 | 71.0 KiB, 250 of 86591 |

### Scan steps by kind, by arm and member

Past 100 us by the wall and on the step's own cpu; of those on their own cpu, the steps that took a page fault, and of those by the wall, the steps whose thread left its cpu inside them (item 353, `-` in a capture from before it); a mean step is its wall/own cpu, the keys it looked at, the rows and bytes it copied, for every step of the kind and for those past 100 us by the wall.

| Round | Arm | Member | Kind | Steps | Past 100 us, wall / own cpu | Faulted / switched | Mean step | Mean step past 100 us |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | big rw50/b1/scan | europa | captures | 7877 | 0 / 0 | 0 / 0 | 10/9 us, 14 keys, 7 rows, 6.3 KiB | - |
| 1 | big rw50/b1/scan | europa | encodes | 2646 | 0 / 0 | 0 / 0 | 21/20 us, 1 keys, 243 rows, 38.1 KiB | - |
| 1 | big rw50/b1/scan | hyperion | captures | 1744 | 22 / 18 | 0 / 5 | 33/30 us, 8 keys, 4 rows, 3.3 KiB | 166/136 us, 9 keys, 2 rows, 2.2 KiB |
| 1 | big rw50/b1/scan | hyperion | encodes | 905 | 9 / 7 | 3 / 1 | 43/41 us, 1 keys, 228 rows, 36.3 KiB | 196/173 us, 2 keys, 161 rows, 27.1 KiB |
| 1 | big rw50/b1/scan | titan | captures | 1641 | 25 / 18 | 0 / 4 | 33/30 us, 9 keys, 4 rows, 3.7 KiB | 159/123 us, 9 keys, 1 rows, 0.9 KiB |
| 1 | big rw50/b1/scan | titan | encodes | 385 | 1 / 1 | 0 / 0 | 42/40 us, 1 keys, 208 rows, 32.3 KiB | 157/156 us, 1 keys, 131 rows, 20.7 KiB |
| 1 | big scan/Big/none | europa | captures | 323868 | 1 / 1 | 0 / 0 | 9/8 us, 21 keys, 9 rows, 9.5 KiB | 115/114 us, 92 keys, 40 rows, 40.6 KiB |
| 1 | big scan/Big/none | europa | encodes | 1075 | 0 / 0 | 0 / 0 | 13/13 us, 33 keys, 33 rows, 33.0 KiB | - |
| 1 | big scan/Big/none | hyperion | captures | 41381 | 783 / 684 | 0 / 4 | 34/31 us, 18 keys, 8 rows, 7.7 KiB | 136/123 us, 10 keys, 2 rows, 1.8 KiB |
| 1 | big scan/Big/none | hyperion | encodes | 1891 | 78 / 53 | 0 / 0 | 28/23 us, 5 keys, 5 rows, 5.2 KiB | 124/101 us, 4 keys, 4 rows, 3.9 KiB |
| 1 | big scan/Big/none | titan | captures | 41357 | 786 / 702 | 1 / 7 | 33/30 us, 18 keys, 8 rows, 7.7 KiB | 133/120 us, 9 keys, 2 rows, 1.7 KiB |
| 1 | big scan/Big/none | titan | encodes | 1475 | 57 / 52 | 0 / 0 | 25/22 us, 5 keys, 5 rows, 5.4 KiB | 123/115 us, 5 keys, 5 rows, 5.1 KiB |
| 1 | big scan/Keyword/none | europa | captures | 152991 | 0 / 0 | 0 / 0 | 11/10 us, 2 keys, 4 rows, 0.8 KiB | - |
| 1 | big scan/Keyword/none | europa | encodes | 154060 | 0 / 0 | 0 / 0 | 22/21 us, 1 keys, 249 rows, 38.8 KiB | - |
| 1 | big scan/Keyword/none | hyperion | captures | 63254 | 171 / 149 | 0 / 0 | 32/30 us, 1 keys, 2 rows, 0.4 KiB | 131/122 us, 1 keys, 0 rows, 0.2 KiB |
| 1 | big scan/Keyword/none | hyperion | encodes | 45314 | 222 / 205 | 65 / 1 | 42/41 us, 1 keys, 220 rows, 34.2 KiB | 177/172 us, 1 keys, 176 rows, 28.0 KiB |
| 1 | big scan/Keyword/none | titan | captures | 62196 | 184 / 155 | 0 / 3 | 30/28 us, 1 keys, 1 rows, 0.2 KiB | 278/116 us, 1 keys, 1 rows, 0.3 KiB |
| 1 | big scan/Keyword/none | titan | encodes | 19015 | 30 / 22 | 1 / 0 | 42/41 us, 1 keys, 231 rows, 36.2 KiB | 129/117 us, 1 keys, 121 rows, 18.9 KiB |
| 6 | big rw50/b1/scan | europa | captures | 7336 | 0 / 0 | 0 / 0 | 10/9 us, 16 keys, 8 rows, 7.1 KiB | - |
| 6 | big rw50/b1/scan | europa | encodes | 2444 | 0 / 0 | 0 / 0 | 20/20 us, 1 keys, 229 rows, 36.4 KiB | - |
| 6 | big rw50/b1/scan | hyperion | captures | 1656 | 17 / 14 | 0 / 5 | 32/30 us, 8 keys, 4 rows, 3.4 KiB | 147/129 us, 4 keys, 0 rows, 0.2 KiB |
| 6 | big rw50/b1/scan | hyperion | encodes | 531 | 1 / 0 | 0 / 0 | 42/40 us, 1 keys, 213 rows, 33.3 KiB | 174/37 us, 4 keys, 4 rows, 4.1 KiB |
| 6 | big rw50/b1/scan | titan | captures | 1824 | 15 / 12 | 0 / 2 | 31/28 us, 7 keys, 4 rows, 3.2 KiB | 145/107 us, 4 keys, 0 rows, 0.3 KiB |
| 6 | big rw50/b1/scan | titan | encodes | 566 | 2 / 1 | 0 / 0 | 44/42 us, 1 keys, 233 rows, 34.4 KiB | 112/103 us, 2 keys, 70 rows, 11.1 KiB |
| 6 | big scan/Big/none | europa | captures | 324538 | 0 / 0 | 0 / 0 | 9/8 us, 22 keys, 10 rows, 9.7 KiB | - |
| 6 | big scan/Big/none | europa | encodes | 1215 | 0 / 0 | 0 / 0 | 14/14 us, 37 keys, 37 rows, 37.7 KiB | - |
| 6 | big scan/Big/none | hyperion | captures | 41457 | 737 / 648 | 0 / 3 | 33/30 us, 17 keys, 7 rows, 7.5 KiB | 134/122 us, 7 keys, 1 rows, 1.3 KiB |
| 6 | big scan/Big/none | hyperion | encodes | 1196 | 30 / 23 | 0 / 0 | 24/20 us, 5 keys, 5 rows, 5.4 KiB | 128/105 us, 4 keys, 4 rows, 3.7 KiB |
| 6 | big scan/Big/none | titan | captures | 41218 | 679 / 607 | 0 / 2 | 33/30 us, 18 keys, 8 rows, 7.7 KiB | 132/121 us, 7 keys, 1 rows, 1.4 KiB |
| 6 | big scan/Big/none | titan | encodes | 1139 | 42 / 35 | 0 / 0 | 24/20 us, 5 keys, 5 rows, 5.2 KiB | 124/117 us, 4 keys, 4 rows, 4.2 KiB |
| 6 | big scan/Keyword/none | europa | captures | 149325 | 0 / 0 | 0 / 0 | 11/10 us, 2 keys, 4 rows, 0.9 KiB | - |
| 6 | big scan/Keyword/none | europa | encodes | 168209 | 0 / 0 | 0 / 0 | 21/20 us, 1 keys, 237 rows, 37.3 KiB | - |
| 6 | big scan/Keyword/none | hyperion | captures | 62543 | 200 / 168 | 0 / 1 | 32/30 us, 1 keys, 1 rows, 0.3 KiB | 127/116 us, 1 keys, 0 rows, 0.2 KiB |
| 6 | big scan/Keyword/none | hyperion | encodes | 30885 | 92 / 79 | 3 / 1 | 42/40 us, 1 keys, 212 rows, 33.1 KiB | 136/130 us, 1 keys, 122 rows, 19.2 KiB |
| 6 | big scan/Keyword/none | titan | captures | 62467 | 178 / 148 | 0 / 1 | 30/28 us, 0 keys, 1 rows, 0.2 KiB | 126/117 us, 1 keys, 1 rows, 0.2 KiB |
| 6 | big scan/Keyword/none | titan | encodes | 22348 | 101 / 90 | 0 / 0 | 44/42 us, 1 keys, 238 rows, 35.4 KiB | 128/122 us, 1 keys, 136 rows, 19.4 KiB |
| 7 | big rw50/b1/scan | europa | captures | 7367 | 0 / 0 | 0 / 0 | 10/9 us, 16 keys, 8 rows, 6.9 KiB | - |
| 7 | big rw50/b1/scan | europa | encodes | 2607 | 0 / 0 | 0 / 0 | 20/20 us, 1 keys, 234 rows, 37.2 KiB | - |
| 7 | big rw50/b1/scan | hyperion | captures | 1869 | 14 / 9 | 0 / 3 | 32/30 us, 8 keys, 4 rows, 3.5 KiB | 138/110 us, 4 keys, 0 rows, 0.4 KiB |
| 7 | big rw50/b1/scan | hyperion | encodes | 1056 | 2 / 2 | 0 / 0 | 42/40 us, 1 keys, 229 rows, 34.9 KiB | 138/135 us, 2 keys, 146 rows, 22.6 KiB |
| 7 | big rw50/b1/scan | titan | captures | 1852 | 22 / 19 | 0 / 2 | 30/28 us, 7 keys, 3 rows, 3.2 KiB | 153/137 us, 8 keys, 1 rows, 1.5 KiB |
| 7 | big rw50/b1/scan | titan | encodes | 35 | 1 / 1 | 0 / 0 | 25/21 us, 7 keys, 7 rows, 6.9 KiB | 134/132 us, 2 keys, 2 rows, 2.0 KiB |
| 7 | big scan/Big/none | europa | captures | 324339 | 3 / 3 | 0 / 0 | 9/8 us, 22 keys, 10 rows, 9.7 KiB | 106/105 us, 53 keys, 17 rows, 17.6 KiB |
| 7 | big scan/Big/none | europa | encodes | 1231 | 0 / 0 | 0 / 0 | 15/14 us, 36 keys, 36 rows, 36.2 KiB | - |
| 7 | big scan/Big/none | hyperion | captures | 41212 | 722 / 633 | 0 / 1 | 33/31 us, 18 keys, 8 rows, 7.8 KiB | 130/119 us, 7 keys, 1 rows, 1.4 KiB |
| 7 | big scan/Big/none | hyperion | encodes | 1285 | 42 / 20 | 0 / 0 | 25/20 us, 5 keys, 5 rows, 5.0 KiB | 119/89 us, 3 keys, 3 rows, 3.3 KiB |
| 7 | big scan/Big/none | titan | captures | 41277 | 765 / 682 | 0 / 7 | 32/30 us, 18 keys, 8 rows, 7.7 KiB | 131/119 us, 9 keys, 2 rows, 1.7 KiB |
| 7 | big scan/Big/none | titan | encodes | 1473 | 45 / 35 | 0 / 0 | 24/20 us, 6 keys, 6 rows, 6.4 KiB | 128/111 us, 4 keys, 4 rows, 4.0 KiB |
| 7 | big scan/Keyword/none | europa | captures | 153308 | 0 / 0 | 0 / 0 | 11/10 us, 2 keys, 4 rows, 0.9 KiB | - |
| 7 | big scan/Keyword/none | europa | encodes | 167876 | 1 / 1 | 1 / 0 | 20/20 us, 1 keys, 235 rows, 37.3 KiB | 110/110 us, 1 keys, 294 rows, 49.4 KiB |
| 7 | big scan/Keyword/none | hyperion | captures | 61957 | 215 / 188 | 0 / 0 | 32/30 us, 1 keys, 2 rows, 0.4 KiB | 135/123 us, 1 keys, 0 rows, 0.2 KiB |
| 7 | big scan/Keyword/none | hyperion | encodes | 50982 | 137 / 121 | 1 / 1 | 43/41 us, 1 keys, 235 rows, 35.3 KiB | 135/127 us, 1 keys, 123 rows, 18.3 KiB |
| 7 | big scan/Keyword/none | titan | captures | 60982 | 145 / 115 | 0 / 1 | 28/26 us, 0 keys, 0 rows, 0.1 KiB | 125/112 us, 1 keys, 0 rows, 0.3 KiB |
| 7 | big scan/Keyword/none | titan | encodes | 37 | 3 / 3 | 0 / 0 | 28/26 us, 7 keys, 7 rows, 6.7 KiB | 117/115 us, 4 keys, 4 rows, 4.1 KiB |
| 12 | big rw50/b1/scan | europa | captures | 7394 | 0 / 0 | 0 / 0 | 10/9 us, 16 keys, 8 rows, 7.0 KiB | - |
| 12 | big rw50/b1/scan | europa | encodes | 2275 | 0 / 0 | 0 / 0 | 21/21 us, 1 keys, 242 rows, 38.1 KiB | - |
| 12 | big rw50/b1/scan | hyperion | captures | 1945 | 15 / 12 | 0 / 2 | 32/30 us, 7 keys, 4 rows, 3.2 KiB | 136/120 us, 10 keys, 1 rows, 1.1 KiB |
| 12 | big rw50/b1/scan | hyperion | encodes | 1245 | 6 / 6 | 0 / 0 | 41/40 us, 1 keys, 221 rows, 33.8 KiB | 129/126 us, 2 keys, 72 rows, 11.9 KiB |
| 12 | big rw50/b1/scan | titan | captures | 2192 | 14 / 6 | 0 / 6 | 30/27 us, 6 keys, 3 rows, 2.7 KiB | 149/80 us, 7 keys, 1 rows, 0.8 KiB |
| 12 | big rw50/b1/scan | titan | encodes | 138 | 2 / 2 | 0 / 0 | 37/35 us, 2 keys, 133 rows, 23.6 KiB | 133/131 us, 4 keys, 4 rows, 3.6 KiB |
| 12 | big scan/Big/none | europa | captures | 326563 | 1 / 1 | 0 / 0 | 9/8 us, 22 keys, 10 rows, 9.7 KiB | 119/119 us, 106 keys, 52 rows, 52.8 KiB |
| 12 | big scan/Big/none | europa | encodes | 1238 | 0 / 0 | 0 / 0 | 16/15 us, 36 keys, 36 rows, 37.0 KiB | - |
| 12 | big scan/Big/none | hyperion | captures | 41234 | 699 / 622 | 0 / 2 | 33/30 us, 18 keys, 8 rows, 7.8 KiB | 132/121 us, 9 keys, 2 rows, 1.6 KiB |
| 12 | big scan/Big/none | hyperion | encodes | 1438 | 45 / 35 | 0 / 0 | 26/21 us, 6 keys, 6 rows, 5.6 KiB | 121/108 us, 4 keys, 4 rows, 4.5 KiB |
| 12 | big scan/Big/none | titan | captures | 41763 | 785 / 702 | 0 / 7 | 33/30 us, 18 keys, 8 rows, 7.8 KiB | 132/121 us, 9 keys, 2 rows, 1.6 KiB |
| 12 | big scan/Big/none | titan | encodes | 1491 | 46 / 37 | 0 / 0 | 24/21 us, 5 keys, 5 rows, 5.3 KiB | 122/106 us, 4 keys, 4 rows, 4.1 KiB |
| 12 | big scan/Keyword/none | europa | captures | 143045 | 1 / 0 | 0 / 1 | 11/10 us, 2 keys, 4 rows, 0.9 KiB | 220/11 us, 0 keys, 0 rows, 0.0 KiB |
| 12 | big scan/Keyword/none | europa | encodes | 155137 | 0 / 0 | 0 / 0 | 21/21 us, 1 keys, 249 rows, 39.0 KiB | - |
| 12 | big scan/Keyword/none | hyperion | captures | 60986 | 163 / 140 | 0 / 0 | 33/30 us, 1 keys, 2 rows, 0.5 KiB | 131/118 us, 2 keys, 0 rows, 0.3 KiB |
| 12 | big scan/Keyword/none | hyperion | encodes | 48618 | 158 / 140 | 2 / 1 | 41/39 us, 1 keys, 217 rows, 32.9 KiB | 134/124 us, 1 keys, 124 rows, 18.6 KiB |
| 12 | big scan/Keyword/none | titan | captures | 73138 | 243 / 211 | 0 / 0 | 29/27 us, 0 keys, 0 rows, 0.1 KiB | 123/113 us, 0 keys, 0 rows, 0.0 KiB |
| 12 | big scan/Keyword/none | titan | encodes | 13453 | 7 / 6 | 0 / 0 | 44/43 us, 1 keys, 244 rows, 38.5 KiB | 124/122 us, 1 keys, 84 rows, 12.6 KiB |

### Scan captures by their parts, by arm and member

A capture's parts by the wall: its keys looked at, kept, selected and sorted; its plan of each key; its archive's view; and the rest of its step. *Long* is a capture past 100 us on its own cpu, and *held by* counts those by the part that took the most of each, those its view held by its view's delta, runs and rest; a mean is keys/plan/view/rest, then the keys it planned, the archive map's delta entries its view copied and the runs it took a cursor over, and where timed the view's delta/runs/rest.

| Round | Arm | Member | Captures | Long | Held by keys/plan/view/rest (view's delta/runs/rest) | Mean capture | Its plan and view | Mean long capture | Its plan and view |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | big rw50/b1/scan | europa | 28487 | 0 | 0/0/0/0 | 0.2/0.3/0.3/1.9 us | 1.8 planned, 1 delta, 1.2 runs, view 0.2/0.0/0.1 us | - | - |
| 1 | big rw50/b1/scan | hyperion | 10568 | 33 | 1/1/2/14 (0/0/2) | 0.5/0.3/0.8/3.8 us | 0.6 planned, 0 delta, 1.8 runs, view 0.4/0.1/0.3 us | 6.7/5.0/12.7/65.8 us | 3.3 planned, 3 delta, 1.5 runs, view 4.5/0.1/8.1 us |
| 1 | big rw50/b1/scan | titan | 10333 | 35 | 3/2/2/11 (0/0/2) | 0.4/0.3/0.8/3.7 us | 0.6 planned, 0 delta, 1.8 runs, view 0.4/0.1/0.3 us | 12.8/8.9/10.5/46.0 us | 3.2 planned, 3 delta, 1.5 runs, view 2.4/0.1/8.1 us |
| 1 | big scan/Big/none | europa | 323868 | 1 | 0/0/0/1 | 0.9/0.9/0.8/6.1 us | 9.5 planned, 3 delta, 2.0 runs, view 0.6/0.0/0.2 us | 2.8/3.9/0.3/107.9 us | 52.0 planned, 0 delta, 2.0 runs, view 0.2/0.0/0.1 us |
| 1 | big scan/Big/none | hyperion | 41381 | 684 | 94/55/107/428 (84/3/20) | 4.2/2.5/4.7/22.3 us | 7.9 planned, 4 delta, 1.2 runs, view 3.5/0.2/1.0 us | 19.3/10.7/22.9/84.6 us | 7.0 planned, 7 delta, 1.0 runs, view 17.7/0.7/4.5 us |
| 1 | big scan/Big/none | titan | 41357 | 702 | 92/70/127/413 (95/8/24) | 4.1/2.6/4.6/22.0 us | 7.9 planned, 4 delta, 1.2 runs, view 3.5/0.2/0.9 us | 18.4/12.9/23.7/78.2 us | 6.6 planned, 7 delta, 1.0 runs, view 18.1/1.2/4.3 us |
| 1 | big scan/Keyword/none | europa | 1273235 | 0 | 0/0/0/0 | 0.1/0.1/0.2/0.9 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 1 | big scan/Keyword/none | hyperion | 631074 | 818 | 11/9/10/119 (8/1/1) | 0.2/0.2/0.5/2.3 us | 0.1 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | 1.8/1.4/2.5/18.4 us | 0.2 planned, 0 delta, 2.0 runs, view 1.7/0.2/0.7 us |
| 1 | big scan/Keyword/none | titan | 638232 | 793 | 10/10/32/103 (17/3/12) | 0.2/0.2/0.5/2.1 us | 0.0 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | 2.0/19.1/4.7/17.1 us | 0.2 planned, 0 delta, 2.0 runs, view 2.5/0.4/1.8 us |
| 6 | big rw50/b1/scan | europa | 23650 | 0 | 0/0/0/0 | 0.2/0.3/0.3/2.1 us | 2.3 planned, 1 delta, 1.2 runs, view 0.2/0.0/0.1 us | - | - |
| 6 | big rw50/b1/scan | hyperion | 10144 | 36 | 2/2/2/8 (2/0/0) | 0.4/0.3/0.8/3.7 us | 0.6 planned, 0 delta, 1.8 runs, view 0.5/0.1/0.3 us | 6.0/6.6/10.0/37.0 us | 1.3 planned, 1 delta, 1.7 runs, view 9.5/0.1/0.4 us |
| 6 | big rw50/b1/scan | titan | 11672 | 36 | 0/2/1/9 (0/0/1) | 0.4/0.3/0.7/3.4 us | 0.5 planned, 0 delta, 1.8 runs, view 0.4/0.1/0.3 us | 1.6/6.3/4.6/32.2 us | 0.9 planned, 1 delta, 1.8 runs, view 1.1/0.1/3.4 us |
| 6 | big scan/Big/none | europa | 324538 | 0 | 0/0/0/0 | 0.9/0.9/0.8/6.2 us | 9.8 planned, 3 delta, 2.0 runs, view 0.6/0.0/0.2 us | - | - |
| 6 | big scan/Big/none | hyperion | 41457 | 648 | 94/39/120/395 (95/3/22) | 4.1/2.4/4.7/21.8 us | 7.7 planned, 4 delta, 1.2 runs, view 3.6/0.2/1.0 us | 19.6/8.9/24.5/82.7 us | 5.0 planned, 5 delta, 1.0 runs, view 19.7/0.5/4.3 us |
| 6 | big scan/Big/none | titan | 41218 | 607 | 76/35/98/398 (71/3/24) | 4.1/2.4/4.3/21.7 us | 7.8 planned, 4 delta, 1.2 runs, view 3.3/0.1/0.9 us | 17.6/8.1/21.6/85.5 us | 5.0 planned, 5 delta, 1.0 runs, view 15.7/0.6/5.3 us |
| 6 | big scan/Keyword/none | europa | 1245139 | 0 | 0/0/0/0 | 0.1/0.1/0.2/0.9 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 6 | big scan/Keyword/none | hyperion | 638254 | 810 | 14/3/26/125 (10/1/15) | 0.2/0.1/0.5/2.3 us | 0.0 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | 2.3/0.7/4.6/19.2 us | 0.2 planned, 0 delta, 2.0 runs, view 1.9/0.3/2.5 us |
| 6 | big scan/Keyword/none | titan | 632550 | 905 | 9/10/24/105 (14/1/9) | 0.2/0.1/0.5/2.2 us | 0.0 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | 1.3/1.2/3.6/15.0 us | 0.1 planned, 0 delta, 2.0 runs, view 2.0/0.2/1.4 us |
| 7 | big rw50/b1/scan | europa | 24516 | 0 | 0/0/0/0 | 0.2/0.3/0.3/2.1 us | 2.1 planned, 1 delta, 1.2 runs, view 0.2/0.0/0.1 us | - | - |
| 7 | big rw50/b1/scan | hyperion | 11871 | 20 | 0/1/3/5 (2/0/1) | 0.4/0.3/0.8/3.6 us | 0.6 planned, 0 delta, 1.7 runs, view 0.5/0.1/0.3 us | 1.2/5.7/21.8/33.4 us | 1.1 planned, 1 delta, 1.7 runs, view 17.4/0.1/4.3 us |
| 7 | big rw50/b1/scan | titan | 12045 | 28 | 4/5/2/8 (2/0/0) | 0.4/0.3/0.7/3.2 us | 0.5 planned, 0 delta, 1.7 runs, view 0.4/0.1/0.3 us | 20.7/25.5/14.6/45.1 us | 4.0 planned, 4 delta, 1.4 runs, view 12.8/0.3/1.6 us |
| 7 | big scan/Big/none | europa | 324339 | 3 | 1/1/0/1 | 0.9/0.9/0.8/6.2 us | 9.7 planned, 3 delta, 2.0 runs, view 0.6/0.0/0.2 us | 33.9/33.3/0.5/38.2 us | 35.3 planned, 0 delta, 2.0 runs, view 0.3/0.0/0.1 us |
| 7 | big scan/Big/none | hyperion | 41212 | 633 | 83/46/102/402 (79/3/20) | 4.2/2.5/4.6/22.1 us | 7.9 planned, 4 delta, 1.2 runs, view 3.4/0.2/1.0 us | 17.7/9.8/22.3/81.5 us | 5.1 planned, 5 delta, 1.0 runs, view 17.1/0.7/4.5 us |
| 7 | big scan/Big/none | titan | 41277 | 682 | 91/59/113/419 (92/5/16) | 3.9/2.5/4.4/21.6 us | 7.8 planned, 4 delta, 1.2 runs, view 3.4/0.2/0.9 us | 18.4/11.0/22.3/79.9 us | 6.3 planned, 6 delta, 1.0 runs, view 18.1/0.8/3.4 us |
| 7 | big scan/Keyword/none | europa | 1270893 | 0 | 0/0/0/0 | 0.1/0.1/0.2/0.9 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 7 | big scan/Keyword/none | hyperion | 622805 | 1138 | 8/11/30/139 (13/1/16) | 0.2/0.2/0.5/2.4 us | 0.1 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | 1.3/1.4/3.7/16.2 us | 0.1 planned, 0 delta, 2.0 runs, view 1.7/0.2/1.8 us |
| 7 | big scan/Keyword/none | titan | 625118 | 616 | 9/2/18/86 (10/2/6) | 0.2/0.1/0.5/2.1 us | 0.0 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | 1.9/0.6/3.7/17.7 us | 0.2 planned, 0 delta, 2.0 runs, view 1.8/0.4/1.5 us |
| 12 | big rw50/b1/scan | europa | 24992 | 0 | 0/0/0/0 | 0.2/0.3/0.3/2.1 us | 2.1 planned, 1 delta, 1.2 runs, view 0.2/0.0/0.1 us | - | - |
| 12 | big rw50/b1/scan | hyperion | 13035 | 19 | 2/0/4/6 (4/0/0) | 0.4/0.3/0.7/3.4 us | 0.5 planned, 0 delta, 1.6 runs, view 0.4/0.1/0.3 us | 13.1/1.6/25.6/48.6 us | 3.7 planned, 4 delta, 1.4 runs, view 25.0/0.1/0.5 us |
| 12 | big rw50/b1/scan | titan | 15474 | 13 | 0/0/1/5 (1/0/0) | 0.3/0.2/0.7/3.0 us | 0.4 planned, 0 delta, 1.0 runs, view 0.4/0.1/0.3 us | 2.1/1.4/11.4/54.2 us | 2.4 planned, 2 delta, 1.0 runs, view 9.5/0.0/1.8 us |
| 12 | big scan/Big/none | europa | 326563 | 1 | 0/0/0/1 | 0.9/0.9/0.8/6.3 us | 9.7 planned, 3 delta, 2.0 runs, view 0.6/0.0/0.2 us | 1.8/4.9/0.3/112.4 us | 54.0 planned, 0 delta, 2.0 runs, view 0.2/0.0/0.1 us |
| 12 | big scan/Big/none | hyperion | 41234 | 622 | 92/42/127/361 (101/0/26) | 4.1/2.5/4.5/21.5 us | 8.0 planned, 4 delta, 1.2 runs, view 3.3/0.2/1.0 us | 20.2/9.7/25.9/77.4 us | 6.0 planned, 6 delta, 1.0 runs, view 20.3/0.1/5.5 us |
| 12 | big scan/Big/none | titan | 41763 | 702 | 97/50/103/452 (78/2/23) | 4.1/2.5/4.5/22.0 us | 7.9 planned, 4 delta, 1.2 runs, view 3.4/0.2/0.9 us | 19.3/9.9/20.3/83.2 us | 6.4 planned, 6 delta, 1.0 runs, view 15.4/0.4/4.5 us |
| 12 | big scan/Keyword/none | europa | 1207153 | 0 | 0/0/0/0 | 0.1/0.1/0.2/0.9 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 12 | big scan/Keyword/none | hyperion | 618814 | 708 | 9/11/29/91 (17/2/10) | 0.2/0.2/0.5/2.3 us | 0.1 planned, 0 delta, 1.6 runs, view 0.2/0.0/0.3 us | 2.1/2.0/5.4/16.8 us | 0.3 planned, 0 delta, 2.0 runs, view 3.0/0.4/2.0 us |
| 12 | big scan/Keyword/none | titan | 752021 | 1312 | 7/2/41/161 (14/2/25) | 0.2/0.1/0.5/2.1 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 0.9/0.3/3.8/15.0 us | 0.0 planned, 0 delta, 1.0 runs, view 1.5/0.2/2.1 us |

### Long scan captures by the part that held them, every round

| Table scanned | Member | Captures | Long | Held by keys/plan/view/rest (view's delta/runs/rest) | Mean long capture | Its plan and view |
| --- | --- | --- | --- | --- | --- | --- |
| Big | europa | 1400953 | 5 | 1/1/0/3 | 21.3/21.7/0.4/67.0 us | 42.4 planned, 0 delta, 2.0 runs, view 0.3/0.0/0.1 us |
| Big | hyperion | 210902 | 2695 | 368/186/467/1619 (367/9/91) | 18.7/9.6/23.5/80.3 us | 5.7 planned, 6 delta, 1.0 runs, view 18.4/0.5/4.6 us |
| Big | titan | 215139 | 2805 | 363/223/447/1715 (339/18/90) | 18.1/10.6/21.5/80.0 us | 6.0 planned, 6 delta, 1.0 runs, view 16.4/0.8/4.3 us |
| Keyword | europa | 4996420 | 0 | 0/0/0/0 | - | - |
| Keyword | hyperion | 2510947 | 3474 | 42/34/95/474 (48/5/42) | 1.8/1.4/4.0/17.6 us | 0.2 planned, 0 delta, 2.0 runs, view 2.0/0.3/1.7 us |
| Keyword | titan | 2647921 | 3626 | 35/24/115/455 (55/8/52) | 1.4/4.7/3.9/15.9 us | 0.1 planned, 0 delta, 1.6 runs, view 1.9/0.3/1.8 us |

### The exit's clauses, on the medians

| Clause | Measured | Held |
| --- | --- | --- |
| the cell's read p99 beside a scan of Big | 2.94 -> 4.04 ms | no |
| (beside its drift) the cell's read p99 beside a scan of Big, against before and after | 2.98 -> 4.04 ms | no |
| the cell's insert p99 beside a scan of Big | 31.52 -> 39.44 ms | no |
| (beside its drift) the cell's insert p99 beside a scan of Big, against before and after | 32.05 -> 39.44 ms | no |
| the cell's feed never wrapped inside an arm, the Big captures | 0 of 4 rounds wrapped | yes |
| the cell's inserts held their rate inside an arm, the Big captures | 0 of 4 rounds fell | yes |
| no eviction pass by the process's memory, the Big captures | 0 at most | yes |
| no scan step over 100 us on its own cpu, the Big captures | 2067 at most | no |
| (O147's, not judged) scan steps over 100 us by the wall alone, the Big captures | 302 at most | |
| at least ten partitions a device read, Zen1 hosts, the rounds' Big alone, the paced stream beside it | 28.5 | yes |
| at most 15 us of a Zen1 host's cpu a partition, the rounds' Big alone, the paced stream beside it | 10 | yes |