# M40's exit: side C's Big rounds, judged as M23's exit judged them

<!-- written by m23-report.py over a directory linking side C's rounds (2, 5, 8, 11) of ../shoal-benchmarks/shoal-spike-scan/results/m40-exit/m23: ln -s <m23>/m23-r<N>-* side-C/; python3 -I shoal-spike-scan/results/m23-report.py side-C -->

Side C is the device's pace lifted, the link's quarter kept (`device_time: 1s`, a disk's ceiling and trickle 64 GiB), at `2384ebc4` (the product at `4a52dd19`), 2026-12-27.

### Big alone

| Figure | Rounds |
| --- | --- |
| MiB a second | 949 [940, 956] (n 4) |
| Zen1 hosts' device KiB a read | 30.6 [30.3, 32.2] (n 4) |
| Zen1 hosts' device busy ms a second | 82.1 [75.4, 96.4] (n 4) |
| Zen1 hosts' node cpu a second | 0.526 [0.517, 0.535] (n 4) |
| Zen1 hosts' node cpu us a partition | 17.4 [16.7, 17.6] (n 4) |
| Zen1 hosts' partitions a device read | 28.2 [28, 29.8] (n 4) |
| Zen1 hosts' partitions a walk read | 29.1 [28.8, 30.7] (n 4) |
| Zen1 hosts' scan MiB a second | 35.7 [35.4, 36.5] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 2.16 [2.14, 2.18] (n 4) |
| Zen1 hosts' scans' busy ms a second | 77.5 [75.7, 78.8] (n 4) |
| europa's device KiB a read | 32.9 [32.6, 33] (n 4) |
| europa's device busy ms a second | 503 [499, 508] (n 4) |
| europa's node cpu a second | 1.67 [1.65, 1.68] (n 4) |
| europa's node cpu us a partition | 1.85 [1.84, 1.87] (n 4) |
| europa's partitions a device read | 30.4 [30.1, 30.5] (n 4) |
| europa's partitions a walk read | 32.3 [32, 32.6] (n 4) |
| europa's scan MiB a second | 1.05e+03 [1.04e+03, 1.05e+03] (n 4) |
| europa's scans' busy ms a MiB | 0.55 [0.548, 0.55] (n 4) |
| europa's scans' busy ms a second | 575 [572, 578] (n 4) |
| pages shed a page | 0 [0, 0] (n 4) |
| partitions a second | 9.63e+05 [9.54e+05, 9.7e+05] (n 4) |

### Keyword alone

| Figure | Rounds |
| --- | --- |
| MiB a second | 181 [176, 184] (n 4) |
| Zen1 hosts' device KiB a read | 7.61 [6.92, 17.1] (n 4) |
| Zen1 hosts' device busy ms a second | 466 [359, 508] (n 4) |
| Zen1 hosts' node cpu a second | 1.47 [1.21, 1.52] (n 4) |
| Zen1 hosts' node cpu us a partition | 3.43 [2.62, 3.59] (n 4) |
| Zen1 hosts' partitions a device read | 38.8 [32.4, 85.1] (n 4) |
| Zen1 hosts' partitions a walk read | 2.45 [2.07, 5.61] (n 4) |
| Zen1 hosts' scan MiB a second | 119 [108, 132] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 4.37 [3.84, 4.56] (n 4) |
| Zen1 hosts' scans' busy ms a second | 531 [414, 578] (n 4) |
| europa's device KiB a read | 4.11 [3.99, 4.36] (n 4) |
| europa's device busy ms a second | 252 [247, 252] (n 4) |
| europa's node cpu a second | 1.19 [1.16, 1.22] (n 4) |
| europa's node cpu us a partition | 1.18 [1.16, 1.2] (n 4) |
| europa's partitions a device read | 24.9 [24.5, 25.2] (n 4) |
| europa's partitions a walk read | 1.49 [1.48, 1.51] (n 4) |
| europa's scan MiB a second | 300 [296, 309] (n 4) |
| europa's scans' busy ms a MiB | 1.37 [1.32, 1.38] (n 4) |
| europa's scans' busy ms a second | 411 [401, 415] (n 4) |
| pages shed a page | 0 [0, 0] (n 4) |
| partitions a second | 1.9e+06 [1.84e+06, 1.92e+06] (n 4) |

### cell

| Figure | Rounds |
| --- | --- |
| insert p99 ms, alone | 33.5 [32.7, 34.1] (n 4) |
| read p99 ms, alone | 3.75 [3.67, 4.4] (n 4) |
| reads a second, alone | 1.68e+03 [1.65e+03, 1.69e+03] (n 4) |

### cell beside Big

| Figure | Rounds |
| --- | --- |
| Resident evictions in the capture | 0 [0, 0] (n 4) |
| Zen1 hosts' partitions a walk read | 20.3 [17.1, 29.4] (n 4) |
| Zen1 hosts' scan MiB a second | 0.904 [0.753, 1.2] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 5.57 [4.88, 5.94] (n 4) |
| Zen1 hosts' scans' busy ms a second | 4.81 [4.42, 6.33] (n 4) |
| cell arms whose feed wrapped | 0 [0, 0] (n 4) |
| cell arms whose inserts fell | 0 [0, 0] (n 4) |
| cell insert pool, rows | 1e+06 [1e+06, 1e+06] (n 4) |
| cell inserts, its longest arm | 4.02e+05 [4e+05, 4.03e+05] (n 4) |
| europa's partitions a walk read | 32.2 [32, 32.4] (n 4) |
| europa's scan MiB a second | 20.2 [20.2, 20.3] (n 4) |
| europa's scans' busy ms a MiB | 0.58 [0.577, 0.582] (n 4) |
| europa's scans' busy ms a second | 11.7 [11.7, 11.8] (n 4) |
| event p99 ratio permille | 1.04e+03 [1.04e+03, 1.05e+03] (n 4) |
| insert p99 during / before | 1.04 [1.04, 1.05] (n 4) |
| insert p99 during / mean of before and after | 1.03 [1.03, 1.04] (n 4) |
| insert p99 ms after | 32.6 [32.4, 33.3] (n 4) |
| insert p99 ms before | 31.9 [31.7, 32.5] (n 4) |
| insert p99 ms during | 33.2 [33, 34.2] (n 4) |
| inserts a second before | 1.73e+03 [1.7e+03, 1.74e+03] (n 4) |
| inserts a second during | 1.66e+03 [1.62e+03, 1.67e+03] (n 4) |
| members' peak resident over the node's memory | 0.53 [0.529, 0.532] (n 4) |
| page paced p99 ms | 0 [0, 0] (n 4) |
| read p99 during / before | 1.02 [0.987, 1.05] (n 4) |
| read p99 during / mean of before and after | 1.02 [0.997, 1.06] (n 4) |
| read p99 ms after | 3.02 [2.95, 3.06] (n 4) |
| read p99 ms before | 3.02 [2.92, 3.13] (n 4) |
| read p99 ms during | 3.08 [3.05, 3.15] (n 4) |
| reads a second before | 1.71e+03 [1.68e+03, 1.73e+03] (n 4) |
| reads a second during | 1.62e+03 [1.6e+03, 1.65e+03] (n 4) |
| scan captures past 100 us in the capture, by the wall | 276 [231, 307] (n 4) |
| scan captures past 100 us in the capture, on their own cpu | 240 [186, 266] (n 4) |
| scan encode steps past 100 us in the capture, by the wall | 82 [33, 187] (n 4) |
| scan encode steps past 100 us in the capture, on their own cpu | 75 [29, 161] (n 4) |
| scan index steps past 100 us in the capture, by the wall | 0 [0, 0] (n 4) |
| scan index steps past 100 us in the capture, on their own cpu | 0 [0, 0] (n 4) |
| scan longest step us in the capture | 264 [206, 332] (n 4) |
| scan partitions a second | 7.5e+05 [7.5e+05, 7.5e+05] (n 4) |
| scan steps in the capture | 8.15e+05 [7.86e+05, 8.32e+05] (n 4) |
| scan steps past 100 us by the wall alone in the capture | 49 [40, 66] (n 4) |
| scan steps past 100 us in the capture | 341 [330, 463] (n 4) |
| scan steps past 100 us on their own cpu in the capture | 298 [277, 397] (n 4) |
| seconds of the scan before the wrap | 3.64 [3.51, 3.77] (n 4) |
| whole scan s | 3.64 [3.51, 3.77] (n 4) |

### Scan steps past 100 us, by arm and member

Each cell is a member's KiB a resident partition handed out, then its steps past 100 us of its steps.

| Round | Arm | europa | hyperion | titan |
| --- | --- | --- | --- | --- |
| 2 | big rw50/b1/scan | 3.6 KiB, 0 of 11895 | 15.1 KiB, 10 of 2348 | 1.4 KiB, 8 of 1576 |
| 2 | big scan/Big/none | 1.3 KiB, 0 of 312110 | 1.4 KiB, 27 of 11268 | 1.4 KiB, 29 of 11113 |
| 2 | big scan/Keyword/none | 44.0 KiB, 3 of 333720 | 85.3 KiB, 159 of 84863 | 1.3 KiB, 106 of 62438 |
| 5 | big rw50/b1/scan | 3.7 KiB, 0 of 12108 | 13.8 KiB, 7 of 2088 | 1.4 KiB, 2 of 1393 |
| 5 | big scan/Big/none | 1.3 KiB, 1 of 313373 | 1.4 KiB, 32 of 11420 | 1.4 KiB, 24 of 11139 |
| 5 | big scan/Keyword/none | 43.7 KiB, 0 of 345248 | 87.1 KiB, 167 of 73556 | 1.4 KiB, 97 of 61322 |
| 8 | big rw50/b1/scan | 2.6 KiB, 0 of 10073 | 22.9 KiB, 4 of 2511 | 3.9 KiB, 5 of 2036 |
| 8 | big scan/Big/none | 1.3 KiB, 1 of 308777 | 1.4 KiB, 39 of 11422 | 1.4 KiB, 31 of 11235 |
| 8 | big scan/Keyword/none | 43.3 KiB, 3 of 263204 | 81.5 KiB, 200 of 104289 | 13.2 KiB, 180 of 72664 |
| 11 | big rw50/b1/scan | 3.3 KiB, 0 of 11210 | 5.6 KiB, 6 of 1601 | 1.4 KiB, 3 of 1329 |
| 11 | big scan/Big/none | 1.3 KiB, 4 of 311440 | 1.4 KiB, 31 of 11180 | 1.4 KiB, 36 of 11859 |
| 11 | big scan/Keyword/none | 44.6 KiB, 1 of 312144 | 16.0 KiB, 159 of 76789 | 1.4 KiB, 100 of 61070 |

### Scan steps by kind, by arm and member

Past 100 us by the wall and on the step's own cpu; of those on their own cpu, the steps that took a page fault, and of those by the wall, the steps whose thread left its cpu inside them (item 353, `-` in a capture from before it); a mean step is its wall/own cpu, the keys it looked at, the rows and bytes it copied, for every step of the kind and for those past 100 us by the wall.

| Round | Arm | Member | Kind | Steps | Past 100 us, wall / own cpu | Faulted / switched | Mean step | Mean step past 100 us |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2 | big rw50/b1/scan | europa | captures | 8723 | 0 / 0 | 0 / 0 | 10/9 us, 16 keys, 8 rows, 7.2 KiB | - |
| 2 | big rw50/b1/scan | europa | encodes | 3172 | 0 / 0 | 0 / 0 | 20/20 us, 1 keys, 236 rows, 37.1 KiB | - |
| 2 | big rw50/b1/scan | hyperion | captures | 1601 | 8 / 8 | 0 / 0 | 32/29 us, 3 keys, 2 rows, 1.4 KiB | 143/141 us, 6 keys, 2 rows, 2.3 KiB |
| 2 | big rw50/b1/scan | hyperion | encodes | 747 | 2 / 2 | 0 / 0 | 42/40 us, 1 keys, 211 rows, 32.8 KiB | 121/120 us, 1 keys, 178 rows, 34.7 KiB |
| 2 | big rw50/b1/scan | titan | captures | 1570 | 8 / 8 | 0 / 0 | 29/27 us, 3 keys, 1 rows, 1.2 KiB | 120/116 us, 4 keys, 2 rows, 1.7 KiB |
| 2 | big rw50/b1/scan | titan | encodes | 6 | 0 / 0 | 0 / 0 | 18/16 us, 9 keys, 9 rows, 9.3 KiB | - |
| 2 | big scan/Big/none | europa | captures | 310896 | 0 / 0 | 0 / 0 | 9/8 us, 23 keys, 10 rows, 10.1 KiB | - |
| 2 | big scan/Big/none | europa | encodes | 1214 | 0 / 0 | 0 / 0 | 14/14 us, 38 keys, 38 rows, 38.3 KiB | - |
| 2 | big scan/Big/none | hyperion | captures | 11191 | 27 / 23 | 0 / 0 | 28/26 us, 18 keys, 8 rows, 8.1 KiB | 119/108 us, 10 keys, 2 rows, 2.1 KiB |
| 2 | big scan/Big/none | hyperion | encodes | 77 | 0 / 0 | 0 / 0 | 14/11 us, 6 keys, 5 rows, 5.6 KiB | - |
| 2 | big scan/Big/none | titan | captures | 11039 | 29 / 25 | 0 / 0 | 28/25 us, 18 keys, 8 rows, 8.1 KiB | 132/118 us, 12 keys, 3 rows, 2.9 KiB |
| 2 | big scan/Big/none | titan | encodes | 74 | 0 / 0 | 0 / 0 | 14/12 us, 7 keys, 6 rows, 6.6 KiB | - |
| 2 | big scan/Keyword/none | europa | captures | 152951 | 0 / 0 | 0 / 0 | 11/10 us, 2 keys, 4 rows, 0.9 KiB | - |
| 2 | big scan/Keyword/none | europa | encodes | 180769 | 3 / 2 | 2 / 0 | 20/20 us, 1 keys, 240 rows, 37.4 KiB | 107/106 us, 1 keys, 311 rows, 47.0 KiB |
| 2 | big scan/Keyword/none | hyperion | captures | 52044 | 99 / 89 | 0 / 0 | 32/30 us, 1 keys, 1 rows, 0.3 KiB | 123/119 us, 0 keys, 0 rows, 0.0 KiB |
| 2 | big scan/Keyword/none | hyperion | encodes | 32819 | 60 / 55 | 2 / 1 | 42/41 us, 1 keys, 220 rows, 34.0 KiB | 132/127 us, 1 keys, 166 rows, 26.4 KiB |
| 2 | big scan/Keyword/none | titan | captures | 62436 | 106 / 90 | 0 / 0 | 30/27 us, 0 keys, 0 rows, 0.0 KiB | 118/111 us, 0 keys, 0 rows, 0.0 KiB |
| 2 | big scan/Keyword/none | titan | encodes | 2 | 0 / 0 | 0 / 0 | 15/13 us, 4 keys, 4 rows, 4.6 KiB | - |
| 5 | big rw50/b1/scan | europa | captures | 8740 | 0 / 0 | 0 / 0 | 10/9 us, 16 keys, 8 rows, 7.0 KiB | - |
| 5 | big rw50/b1/scan | europa | encodes | 3368 | 0 / 0 | 0 / 0 | 21/20 us, 1 keys, 240 rows, 37.2 KiB | - |
| 5 | big rw50/b1/scan | hyperion | captures | 1495 | 4 / 3 | 0 / 1 | 31/28 us, 3 keys, 2 rows, 1.4 KiB | 134/120 us, 9 keys, 0 rows, 0.0 KiB |
| 5 | big rw50/b1/scan | hyperion | encodes | 593 | 3 / 3 | 0 / 0 | 43/42 us, 1 keys, 210 rows, 34.4 KiB | 136/135 us, 1 keys, 103 rows, 18.8 KiB |
| 5 | big rw50/b1/scan | titan | captures | 1388 | 2 / 0 | 0 / 1 | 28/26 us, 3 keys, 1 rows, 1.4 KiB | 117/66 us, 10 keys, 0 rows, 0.0 KiB |
| 5 | big rw50/b1/scan | titan | encodes | 5 | 0 / 0 | 0 / 0 | 16/14 us, 17 keys, 17 rows, 16.9 KiB | - |
| 5 | big scan/Big/none | europa | captures | 312311 | 1 / 1 | 0 / 0 | 9/8 us, 22 keys, 10 rows, 9.8 KiB | 105/104 us, 57 keys, 0 rows, 0.0 KiB |
| 5 | big scan/Big/none | europa | encodes | 1062 | 0 / 0 | 0 / 0 | 15/14 us, 37 keys, 37 rows, 37.6 KiB | - |
| 5 | big scan/Big/none | hyperion | captures | 11280 | 32 / 25 | 0 / 0 | 28/26 us, 18 keys, 8 rows, 7.9 KiB | 124/112 us, 23 keys, 6 rows, 6.6 KiB |
| 5 | big scan/Big/none | hyperion | encodes | 140 | 0 / 0 | 0 / 0 | 16/13 us, 8 keys, 8 rows, 8.4 KiB | - |
| 5 | big scan/Big/none | titan | captures | 11070 | 24 / 19 | 0 / 0 | 27/25 us, 18 keys, 8 rows, 8.1 KiB | 126/111 us, 8 keys, 1 rows, 0.7 KiB |
| 5 | big scan/Big/none | titan | encodes | 69 | 0 / 0 | 0 / 0 | 15/13 us, 6 keys, 6 rows, 5.8 KiB | - |
| 5 | big scan/Keyword/none | europa | captures | 154326 | 0 / 0 | 0 / 0 | 11/10 us, 3 keys, 4 rows, 0.9 KiB | - |
| 5 | big scan/Keyword/none | europa | encodes | 190922 | 0 / 0 | 0 / 0 | 21/20 us, 1 keys, 242 rows, 37.3 KiB | - |
| 5 | big scan/Keyword/none | hyperion | captures | 52108 | 71 / 61 | 0 / 1 | 31/29 us, 0 keys, 1 rows, 0.1 KiB | 126/119 us, 0 keys, 0 rows, 0.0 KiB |
| 5 | big scan/Keyword/none | hyperion | encodes | 21448 | 96 / 88 | 3 / 0 | 42/41 us, 1 keys, 213 rows, 35.1 KiB | 130/128 us, 1 keys, 194 rows, 33.5 KiB |
| 5 | big scan/Keyword/none | titan | captures | 61317 | 97 / 77 | 0 / 0 | 29/27 us, 0 keys, 0 rows, 0.0 KiB | 121/109 us, 0 keys, 0 rows, 0.0 KiB |
| 5 | big scan/Keyword/none | titan | encodes | 5 | 0 / 0 | 0 / 0 | 11/9 us, 4 keys, 4 rows, 3.9 KiB | - |
| 8 | big rw50/b1/scan | europa | captures | 8323 | 0 / 0 | 0 / 0 | 9/9 us, 17 keys, 8 rows, 7.3 KiB | - |
| 8 | big rw50/b1/scan | europa | encodes | 1750 | 0 / 0 | 0 / 0 | 21/21 us, 1 keys, 239 rows, 38.2 KiB | - |
| 8 | big rw50/b1/scan | hyperion | captures | 1288 | 2 / 1 | 0 / 0 | 32/30 us, 4 keys, 3 rows, 1.8 KiB | 105/104 us, 0 keys, 0 rows, 0.0 KiB |
| 8 | big rw50/b1/scan | hyperion | encodes | 1223 | 2 / 1 | 0 / 0 | 42/41 us, 1 keys, 217 rows, 33.5 KiB | 110/108 us, 1 keys, 180 rows, 26.5 KiB |
| 8 | big rw50/b1/scan | titan | captures | 1748 | 4 / 4 | 0 / 0 | 32/30 us, 3 keys, 1 rows, 1.1 KiB | 128/126 us, 1 keys, 0 rows, 0.0 KiB |
| 8 | big rw50/b1/scan | titan | encodes | 288 | 1 / 1 | 0 / 0 | 25/24 us, 1 keys, 99 rows, 17.5 KiB | 105/104 us, 1 keys, 140 rows, 23.9 KiB |
| 8 | big scan/Big/none | europa | captures | 307631 | 1 / 1 | 0 / 0 | 9/8 us, 22 keys, 10 rows, 10.0 KiB | 109/108 us, 77 keys, 28 rows, 28.4 KiB |
| 8 | big scan/Big/none | europa | encodes | 1146 | 0 / 0 | 0 / 0 | 14/13 us, 37 keys, 37 rows, 37.3 KiB | - |
| 8 | big scan/Big/none | hyperion | captures | 11289 | 38 / 31 | 0 / 0 | 28/25 us, 18 keys, 8 rows, 7.9 KiB | 127/118 us, 9 keys, 1 rows, 0.9 KiB |
| 8 | big scan/Big/none | hyperion | encodes | 133 | 1 / 1 | 0 / 0 | 14/12 us, 5 keys, 5 rows, 5.4 KiB | 110/108 us, 4 keys, 4 rows, 4.1 KiB |
| 8 | big scan/Big/none | titan | captures | 11150 | 31 / 28 | 0 / 0 | 27/25 us, 18 keys, 8 rows, 8.0 KiB | 126/114 us, 16 keys, 4 rows, 4.4 KiB |
| 8 | big scan/Big/none | titan | encodes | 85 | 0 / 0 | 0 / 0 | 16/13 us, 7 keys, 7 rows, 6.6 KiB | - |
| 8 | big scan/Keyword/none | europa | captures | 148269 | 0 / 0 | 0 / 0 | 10/9 us, 2 keys, 3 rows, 0.7 KiB | - |
| 8 | big scan/Keyword/none | europa | encodes | 114935 | 3 / 3 | 3 / 0 | 22/21 us, 1 keys, 246 rows, 38.9 KiB | 109/108 us, 1 keys, 320 rows, 46.1 KiB |
| 8 | big scan/Keyword/none | hyperion | captures | 50157 | 55 / 47 | 0 / 0 | 34/32 us, 1 keys, 3 rows, 0.4 KiB | 125/119 us, 1 keys, 1 rows, 0.1 KiB |
| 8 | big scan/Keyword/none | hyperion | encodes | 54132 | 145 / 124 | 15 / 1 | 41/40 us, 1 keys, 215 rows, 33.2 KiB | 135/127 us, 1 keys, 176 rows, 29.2 KiB |
| 8 | big scan/Keyword/none | titan | captures | 61285 | 145 / 124 | 0 / 0 | 32/30 us, 1 keys, 0 rows, 0.1 KiB | 123/114 us, 0 keys, 0 rows, 0.0 KiB |
| 8 | big scan/Keyword/none | titan | encodes | 11379 | 35 / 31 | 8 / 0 | 25/24 us, 1 keys, 99 rows, 17.3 KiB | 154/149 us, 1 keys, 153 rows, 27.6 KiB |
| 11 | big rw50/b1/scan | europa | captures | 8427 | 0 / 0 | 0 / 0 | 10/9 us, 17 keys, 8 rows, 7.4 KiB | - |
| 11 | big rw50/b1/scan | europa | encodes | 2783 | 0 / 0 | 0 / 0 | 20/20 us, 1 keys, 239 rows, 38.0 KiB | - |
| 11 | big rw50/b1/scan | hyperion | captures | 1270 | 6 / 4 | 0 / 0 | 33/31 us, 4 keys, 2 rows, 1.6 KiB | 141/117 us, 5 keys, 0 rows, 0.0 KiB |
| 11 | big rw50/b1/scan | hyperion | encodes | 331 | 0 / 0 | 0 / 0 | 32/30 us, 1 keys, 140 rows, 24.2 KiB | - |
| 11 | big rw50/b1/scan | titan | captures | 1327 | 3 / 1 | 0 / 0 | 29/27 us, 4 keys, 2 rows, 1.6 KiB | 108/86 us, 4 keys, 1 rows, 1.4 KiB |
| 11 | big rw50/b1/scan | titan | encodes | 2 | 0 / 0 | 0 / 0 | 10/9 us, 5 keys, 5 rows, 5.1 KiB | - |
| 11 | big scan/Big/none | europa | captures | 309990 | 4 / 3 | 0 / 0 | 9/8 us, 22 keys, 10 rows, 9.9 KiB | 113/87 us, 42 keys, 14 rows, 14.0 KiB |
| 11 | big scan/Big/none | europa | encodes | 1450 | 0 / 0 | 0 / 0 | 17/16 us, 35 keys, 35 rows, 35.2 KiB | - |
| 11 | big scan/Big/none | hyperion | captures | 11041 | 31 / 26 | 0 / 0 | 28/26 us, 19 keys, 8 rows, 8.2 KiB | 133/119 us, 13 keys, 4 rows, 3.8 KiB |
| 11 | big scan/Big/none | hyperion | encodes | 139 | 0 / 0 | 0 / 0 | 14/12 us, 7 keys, 7 rows, 6.8 KiB | - |
| 11 | big scan/Big/none | titan | captures | 11746 | 36 / 34 | 0 / 0 | 28/25 us, 19 keys, 8 rows, 8.2 KiB | 119/111 us, 19 keys, 4 rows, 3.9 KiB |
| 11 | big scan/Big/none | titan | encodes | 113 | 0 / 0 | 0 / 0 | 15/12 us, 7 keys, 7 rows, 7.4 KiB | - |
| 11 | big scan/Keyword/none | europa | captures | 147200 | 0 / 0 | 0 / 0 | 11/10 us, 2 keys, 4 rows, 0.8 KiB | - |
| 11 | big scan/Keyword/none | europa | encodes | 164944 | 1 / 1 | 0 / 0 | 20/20 us, 1 keys, 240 rows, 38.0 KiB | 254/254 us, 1 keys, 304 rows, 46.4 KiB |
| 11 | big scan/Keyword/none | hyperion | captures | 60871 | 127 / 114 | 0 / 2 | 34/32 us, 1 keys, 0 rows, 0.1 KiB | 127/119 us, 1 keys, 1 rows, 0.1 KiB |
| 11 | big scan/Keyword/none | hyperion | encodes | 15918 | 32 / 28 | 1 / 0 | 29/28 us, 1 keys, 123 rows, 19.9 KiB | 128/119 us, 1 keys, 138 rows, 21.6 KiB |
| 11 | big scan/Keyword/none | titan | captures | 61064 | 100 / 84 | 0 / 0 | 29/27 us, 0 keys, 0 rows, 0.0 KiB | 123/114 us, 1 keys, 0 rows, 0.0 KiB |
| 11 | big scan/Keyword/none | titan | encodes | 6 | 0 / 0 | 0 / 0 | 16/14 us, 12 keys, 12 rows, 11.8 KiB | - |

### Scan captures by their parts, by arm and member

A capture's parts by the wall: its keys looked at, kept, selected and sorted; its plan of each key; its archive's view; and the rest of its step. *Long* is a capture past 100 us on its own cpu, and *held by* counts those by the part that took the most of each, those its view held by its view's delta, runs and rest; a mean is keys/plan/view/rest, then the keys it planned, the archive map's delta entries its view copied and the runs it took a cursor over, and where timed the view's delta/runs/rest.

| Round | Arm | Member | Captures | Long | Held by keys/plan/view/rest (view's delta/runs/rest) | Mean capture | Its plan and view | Mean long capture | Its plan and view |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2 | big rw50/b1/scan | europa | 27947 | 0 | 0/0/0/0 | 0.3/0.3/0.4/2.2 us | 2.3 planned, 1 delta, 1.2 runs, view 0.2/0.0/0.1 us | - | - |
| 2 | big rw50/b1/scan | hyperion | 14253 | 29 | 0/0/0/8 | 0.3/0.2/0.5/2.6 us | 0.2 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | 0.6/0.8/2.0/36.0 us | 1.0 planned, 1 delta, 1.9 runs, view 0.6/0.0/1.3 us |
| 2 | big rw50/b1/scan | titan | 14311 | 43 | 0/0/2/6 (2/0/0) | 0.2/0.1/0.6/2.3 us | 0.1 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.3 us | 0.5/0.3/5.5/16.1 us | 0.3 planned, 0 delta, 1.0 runs, view 5.0/0.1/0.4 us |
| 2 | big scan/Big/none | europa | 310896 | 0 | 0/0/0/0 | 0.9/0.9/0.8/6.3 us | 10.1 planned, 3 delta, 2.0 runs, view 0.6/0.0/0.2 us | - | - |
| 2 | big scan/Big/none | hyperion | 11191 | 23 | 3/0/3/17 (2/0/1) | 3.2/2.1/3.8/19.0 us | 8.2 planned, 4 delta, 1.2 runs, view 2.8/0.2/0.8 us | 16.4/2.8/20.0/81.2 us | 6.7 planned, 7 delta, 1.0 runs, view 13.7/0.1/6.2 us |
| 2 | big scan/Big/none | titan | 11039 | 25 | 3/5/3/14 (2/0/1) | 3.1/2.1/3.7/18.6 us | 8.1 planned, 4 delta, 1.2 runs, view 2.8/0.1/0.8 us | 15.6/22.5/16.4/78.7 us | 8.8 planned, 9 delta, 1.0 runs, view 11.4/0.1/4.9 us |
| 2 | big scan/Keyword/none | europa | 1256454 | 0 | 0/0/0/0 | 0.1/0.1/0.2/1.0 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 2 | big scan/Keyword/none | hyperion | 541352 | 641 | 5/5/13/66 (7/3/3) | 0.2/0.2/0.5/2.3 us | 0.0 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | 1.0/0.9/2.6/12.9 us | 0.1 planned, 0 delta, 2.0 runs, view 1.4/0.4/0.8 us |
| 2 | big scan/Keyword/none | titan | 660347 | 690 | 5/4/16/65 (3/2/11) | 0.2/0.1/0.5/2.1 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 0.9/0.6/2.8/11.4 us | 0.0 planned, 0 delta, 1.0 runs, view 0.6/0.3/1.8 us |
| 5 | big rw50/b1/scan | europa | 28450 | 0 | 0/0/0/0 | 0.3/0.3/0.3/2.1 us | 2.2 planned, 1 delta, 1.2 runs, view 0.2/0.0/0.1 us | - | - |
| 5 | big rw50/b1/scan | hyperion | 13187 | 16 | 1/1/0/1 | 0.2/0.2/0.5/2.5 us | 0.2 planned, 0 delta, 1.8 runs, view 0.2/0.1/0.3 us | 7.1/6.9/0.9/11.1 us | 1.6 planned, 2 delta, 1.0 runs, view 0.6/0.1/0.3 us |
| 5 | big rw50/b1/scan | titan | 11936 | 0 | 0/0/0/0 | 0.2/0.1/0.5/2.4 us | 0.2 planned, 0 delta, 1.2 runs, view 0.3/0.0/0.2 us | - | - |
| 5 | big scan/Big/none | europa | 312311 | 1 | 1/0/0/0 | 0.9/0.9/0.8/6.1 us | 9.8 planned, 3 delta, 2.0 runs, view 0.6/0.0/0.2 us | 96.4/4.8/0.3/3.4 us | 57.0 planned, 0 delta, 2.0 runs, view 0.1/0.0/0.1 us |
| 5 | big scan/Big/none | hyperion | 11280 | 25 | 2/1/1/21 (1/0/0) | 3.1/2.3/3.8/18.8 us | 8.0 planned, 4 delta, 1.2 runs, view 2.9/0.1/0.8 us | 13.2/8.9/7.6/97.2 us | 15.9 planned, 3 delta, 1.6 runs, view 6.3/0.1/1.2 us |
| 5 | big scan/Big/none | titan | 11070 | 19 | 3/0/6/10 (6/0/0) | 3.1/2.1/3.7/18.5 us | 8.1 planned, 4 delta, 1.2 runs, view 2.8/0.1/0.8 us | 18.4/1.8/36.6/67.4 us | 7.2 planned, 7 delta, 1.0 runs, view 35.3/0.4/1.0 us |
| 5 | big scan/Keyword/none | europa | 1261915 | 0 | 0/0/0/0 | 0.1/0.1/0.2/0.9 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 5 | big scan/Keyword/none | hyperion | 540467 | 500 | 3/3/11/44 (7/2/2) | 0.2/0.1/0.5/2.2 us | 0.0 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | 0.8/0.8/2.8/11.1 us | 0.0 planned, 0 delta, 1.6 runs, view 1.7/0.5/0.7 us |
| 5 | big scan/Keyword/none | titan | 639950 | 557 | 6/2/11/58 (6/0/5) | 0.2/0.1/0.5/2.0 us | 0.0 planned, 0 delta, 1.2 runs, view 0.2/0.0/0.2 us | 1.3/0.5/2.7/12.6 us | 0.0 planned, 0 delta, 1.0 runs, view 1.4/0.1/1.3 us |
| 8 | big rw50/b1/scan | europa | 25137 | 0 | 0/0/0/0 | 0.3/0.3/0.4/2.2 us | 2.5 planned, 1 delta, 1.2 runs, view 0.2/0.0/0.1 us | - | - |
| 8 | big rw50/b1/scan | hyperion | 10821 | 1 | 0/0/0/1 | 0.3/0.2/0.6/2.7 us | 0.3 planned, 0 delta, 1.8 runs, view 0.3/0.0/0.3 us | 9.8/0.5/6.9/92.5 us | 0.0 planned, 0 delta, 2.0 runs, view 6.0/0.1/0.8 us |
| 8 | big rw50/b1/scan | titan | 16277 | 22 | 0/0/1/3 (1/0/0) | 0.2/0.2/0.5/2.5 us | 0.2 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 0.7/0.2/5.8/16.5 us | 0.2 planned, 0 delta, 1.0 runs, view 5.5/0.1/0.3 us |
| 8 | big scan/Big/none | europa | 307631 | 1 | 0/0/0/1 | 0.9/0.9/0.8/6.2 us | 10.0 planned, 3 delta, 2.0 runs, view 0.6/0.0/0.2 us | 1.7/2.3/0.4/104.7 us | 34.0 planned, 0 delta, 2.0 runs, view 0.2/0.0/0.2 us |
| 8 | big scan/Big/none | hyperion | 11289 | 31 | 6/4/4/17 (3/0/1) | 3.3/2.2/3.7/18.7 us | 7.9 planned, 4 delta, 1.2 runs, view 2.8/0.1/0.8 us | 21.8/14.9/18.7/73.9 us | 7.2 planned, 7 delta, 1.0 runs, view 14.1/0.1/4.5 us |
| 8 | big scan/Big/none | titan | 11150 | 28 | 3/2/2/21 (1/1/0) | 3.1/2.1/3.8/18.4 us | 8.0 planned, 5 delta, 1.2 runs, view 2.9/0.1/0.7 us | 14.9/9.8/12.6/88.7 us | 9.8 planned, 3 delta, 1.3 runs, view 7.3/4.2/1.0 us |
| 8 | big scan/Keyword/none | europa | 1221039 | 0 | 0/0/0/0 | 0.1/0.1/0.2/0.9 us | 0.1 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 8 | big scan/Keyword/none | hyperion | 516752 | 344 | 1/3/6/37 (3/0/3) | 0.2/0.2/0.5/2.4 us | 0.1 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | 0.7/1.2/2.5/13.1 us | 0.1 planned, 0 delta, 2.0 runs, view 1.2/0.1/1.2 us |
| 8 | big scan/Keyword/none | titan | 642426 | 869 | 7/4/18/95 (8/0/10) | 0.2/0.2/0.5/2.2 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 0.9/0.6/2.8/13.4 us | 0.1 planned, 0 delta, 1.0 runs, view 1.3/0.1/1.5 us |
| 11 | big rw50/b1/scan | europa | 26836 | 0 | 0/0/0/0 | 0.3/0.3/0.4/2.2 us | 2.4 planned, 1 delta, 1.2 runs, view 0.2/0.0/0.1 us | - | - |
| 11 | big rw50/b1/scan | hyperion | 10820 | 23 | 0/1/1/2 (1/0/0) | 0.3/0.2/0.6/2.8 us | 0.2 planned, 0 delta, 1.0 runs, view 0.3/0.0/0.3 us | 0.4/4.8/6.0/11.8 us | 0.1 planned, 0 delta, 1.0 runs, view 5.7/0.0/0.3 us |
| 11 | big rw50/b1/scan | titan | 11690 | 1 | 1/0/0/0 | 0.2/0.1/0.5/2.4 us | 0.2 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 113.7/0.2/1.1/4.9 us | 0.0 planned, 0 delta, 1.0 runs, view 0.4/0.2/0.5 us |
| 11 | big scan/Big/none | europa | 309990 | 3 | 0/0/1/2 (1/0/0) | 1.0/1.0/0.8/6.4 us | 10.0 planned, 3 delta, 2.0 runs, view 0.6/0.0/0.2 us | 2.1/2.8/36.6/75.4 us | 26.7 planned, 3 delta, 2.0 runs, view 36.3/0.1/0.2 us |
| 11 | big scan/Big/none | hyperion | 11041 | 26 | 5/0/2/19 (2/0/0) | 3.3/2.2/3.8/19.0 us | 8.3 planned, 5 delta, 1.2 runs, view 2.8/0.1/0.8 us | 24.1/3.4/11.1/96.7 us | 7.5 planned, 7 delta, 1.0 runs, view 9.3/0.1/1.8 us |
| 11 | big scan/Big/none | titan | 11746 | 34 | 5/5/3/21 (3/0/0) | 3.1/2.2/3.7/18.7 us | 8.2 planned, 5 delta, 1.2 runs, view 2.8/0.1/0.8 us | 16.6/17.2/12.1/72.8 us | 11.7 planned, 4 delta, 1.4 runs, view 11.1/0.1/0.8 us |
| 11 | big scan/Keyword/none | europa | 1222171 | 0 | 0/0/0/0 | 0.1/0.1/0.2/0.9 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 11 | big scan/Keyword/none | hyperion | 636620 | 862 | 5/2/11/96 (3/2/6) | 0.2/0.2/0.5/2.4 us | 0.1 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.3 us | 1.0/0.5/2.0/13.4 us | 0.1 planned, 0 delta, 1.0 runs, view 0.7/0.3/1.1 us |
| 11 | big scan/Keyword/none | titan | 642020 | 562 | 4/2/15/63 (6/1/8) | 0.2/0.1/0.5/2.1 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 1.1/0.6/3.2/13.8 us | 0.1 planned, 0 delta, 1.0 runs, view 1.3/0.2/1.7 us |

### Long scan captures by the part that held them, every round

| Table scanned | Member | Captures | Long | Held by keys/plan/view/rest (view's delta/runs/rest) | Mean long capture | Its plan and view |
| --- | --- | --- | --- | --- | --- | --- |
| Big | europa | 1349198 | 5 | 1/0/1/3 (1/0/0) | 20.9/3.1/22.1/66.9 us | 34.2 planned, 2 delta, 2.0 runs, view 21.9/0.1/0.2 us |
| Big | hyperion | 93882 | 174 | 17/7/11/86 (9/0/2) | 12.4/6.2/10.0/61.4 us | 5.9 planned, 4 delta, 1.2 runs, view 7.6/0.1/2.4 us |
| Big | titan | 99219 | 172 | 15/12/17/75 (15/1/1) | 10.9/8.6/13.0/53.9 us | 6.1 planned, 3 delta, 1.1 runs, view 10.9/0.8/1.3 us |
| Keyword | europa | 4961579 | 0 | 0/0/0/0 | - | - |
| Keyword | hyperion | 2235191 | 2347 | 14/13/41/243 (20/7/14) | 0.9/0.8/2.4/12.7 us | 0.1 planned, 0 delta, 1.6 runs, view 1.2/0.3/0.9 us |
| Keyword | titan | 2584743 | 2678 | 22/12/60/281 (23/3/34) | 1.0/0.6/2.9/12.8 us | 0.0 planned, 0 delta, 1.0 runs, view 1.1/0.2/1.6 us |

### The exit's clauses, on the medians

| Clause | Measured | Held |
| --- | --- | --- |
| the cell's read p99 beside a scan of Big | 3.02 -> 3.08 ms | yes |
| (beside its drift) the cell's read p99 beside a scan of Big, against before and after | 3.02 -> 3.08 ms | yes |
| the cell's insert p99 beside a scan of Big | 31.90 -> 33.18 ms | yes |
| (beside its drift) the cell's insert p99 beside a scan of Big, against before and after | 32.25 -> 33.18 ms | yes |
| the cell's feed never wrapped inside an arm, the Big captures | 0 of 4 rounds wrapped | yes |
| the cell's inserts held their rate inside an arm, the Big captures | 0 of 4 rounds fell | yes |
| no eviction pass by the process's memory, the Big captures | 0 at most | yes |
| no scan step over 100 us on its own cpu, the Big captures | 397 at most | no |
| (O147's, not judged) scan steps over 100 us by the wall alone, the Big captures | 66 at most | |
| at least ten partitions a device read, Zen1 hosts, the rounds' Big alone, the paced stream beside it | 28.2 | yes |
| at most 15 us of a Zen1 host's cpu a partition, the rounds' Big alone, the paced stream beside it | 17.4 | no |