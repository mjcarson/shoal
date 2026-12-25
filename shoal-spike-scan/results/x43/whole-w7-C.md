# X43's leg 4: side C's Big rounds, judged as M23's exit judged them

<!-- written by m23-report.py over a directory linking side C's rounds (2, 5, 8, 11) of ../shoal-benchmarks/shoal-spike-scan/results/x43/whole/m23: mkdir l4/C; ln -s <whole>/m23/m23-r<N>-big.json <whole>/m23/m23-r<N>-load.json l4/C/; python3 -I shoal-spike-scan/results/m23-report.py l4/C -->

### Big alone

| Figure | Rounds |
| --- | --- |
| MiB a second | 943 [915, 958] (n 4) |
| Zen1 hosts' device KiB a read | 32.1 [29.2, 33.2] (n 4) |
| Zen1 hosts' device busy ms a second | 78.4 [74.7, 89.3] (n 4) |
| Zen1 hosts' node cpu a second | 0.525 [0.515, 0.526] (n 4) |
| Zen1 hosts' node cpu us a partition | 16.9 [16.5, 17] (n 4) |
| Zen1 hosts' partitions a device read | 29.7 [26.9, 30.8] (n 4) |
| Zen1 hosts' partitions a walk read | 30.6 [27.7, 31.7] (n 4) |
| Zen1 hosts' scan MiB a second | 36.4 [35.9, 37.1] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 2.13 [2.12, 2.15] (n 4) |
| Zen1 hosts' scans' busy ms a second | 77.6 [77.1, 78.9] (n 4) |
| europa's device KiB a read | 32.8 [32.1, 33.7] (n 4) |
| europa's device busy ms a second | 496 [475, 502] (n 4) |
| europa's node cpu a second | 1.64 [1.58, 1.69] (n 4) |
| europa's node cpu us a partition | 1.86 [1.85, 1.88] (n 4) |
| europa's partitions a device read | 30.2 [29.3, 31.2] (n 4) |
| europa's partitions a walk read | 32.2 [31.5, 33.2] (n 4) |
| europa's scan MiB a second | 1.03e+03 [993, 1.05e+03] (n 4) |
| europa's scans' busy ms a MiB | 0.551 [0.545, 0.555] (n 4) |
| europa's scans' busy ms a second | 565 [551, 575] (n 4) |
| pages shed a page | 0 [0, 0] (n 4) |
| partitions a second | 9.58e+05 [9.29e+05, 9.72e+05] (n 4) |

### Keyword alone

| Figure | Rounds |
| --- | --- |
| MiB a second | 180 [175, 182] (n 4) |
| Zen1 hosts' device KiB a read | 9.97 [7.75, 12.8] (n 4) |
| Zen1 hosts' device busy ms a second | 439 [393, 470] (n 4) |
| Zen1 hosts' node cpu a second | 1.39 [1.29, 1.46] (n 4) |
| Zen1 hosts' node cpu us a partition | 3.15 [2.84, 3.41] (n 4) |
| Zen1 hosts' partitions a device read | 49.6 [37.9, 64.8] (n 4) |
| Zen1 hosts' partitions a walk read | 3.14 [2.39, 4.21] (n 4) |
| Zen1 hosts' scan MiB a second | 118 [111, 125] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 4.24 [4.1, 4.38] (n 4) |
| Zen1 hosts' scans' busy ms a second | 504 [457, 542] (n 4) |
| europa's device KiB a read | 4.04 [3.99, 4.19] (n 4) |
| europa's device busy ms a second | 242 [239, 247] (n 4) |
| europa's node cpu a second | 1.17 [1.15, 1.18] (n 4) |
| europa's node cpu us a partition | 1.19 [1.18, 1.21] (n 4) |
| europa's partitions a device read | 25 [24.4, 25.1] (n 4) |
| europa's partitions a walk read | 1.5 [1.47, 1.51] (n 4) |
| europa's scan MiB a second | 290 [285, 298] (n 4) |
| europa's scans' busy ms a MiB | 1.38 [1.36, 1.39] (n 4) |
| europa's scans' busy ms a second | 401 [397, 406] (n 4) |
| pages shed a page | 0 [0, 0] (n 4) |
| partitions a second | 1.88e+06 [1.83e+06, 1.9e+06] (n 4) |

### cell

| Figure | Rounds |
| --- | --- |
| insert p99 ms, alone | 36.6 [35.2, 38.2] (n 4) |
| read p99 ms, alone | 4.86 [4.77, 4.96] (n 4) |
| reads a second, alone | 2.9e+03 [2.9e+03, 2.9e+03] (n 4) |

### cell beside Big

| Figure | Rounds |
| --- | --- |
| Resident evictions in the capture | 0 [0, 0] (n 4) |
| Zen1 hosts' partitions a walk read | 18.8 [9.96, 27.3] (n 4) |
| Zen1 hosts' scan MiB a second | 1 [0.788, 1.41] (n 4) |
| Zen1 hosts' scans' busy ms a MiB | 6.23 [5.28, 7.27] (n 4) |
| Zen1 hosts' scans' busy ms a second | 6.46 [5.16, 7.45] (n 4) |
| cell arms whose feed wrapped | 0 [0, 0] (n 4) |
| cell arms whose inserts fell | 0 [0, 0] (n 4) |
| cell insert pool, rows | 1e+06 [1e+06, 1e+06] (n 4) |
| cell inserts, its longest arm | 4.64e+05 [4.64e+05, 4.64e+05] (n 4) |
| europa's partitions a walk read | 32 [31.5, 33.1] (n 4) |
| europa's scan MiB a second | 20.2 [20.1, 20.4] (n 4) |
| europa's scans' busy ms a MiB | 0.607 [0.605, 0.614] (n 4) |
| europa's scans' busy ms a second | 12.3 [12.1, 12.5] (n 4) |
| event p99 ratio permille | 1.22e+03 [1.14e+03, 1.34e+03] (n 4) |
| insert p99 during / before | 1.16 [1.11, 1.28] (n 4) |
| insert p99 during / mean of before and after | 1.16 [1.1, 1.24] (n 4) |
| insert p99 ms after | 35.7 [35.4, 36] (n 4) |
| insert p99 ms before | 35.2 [33.9, 36.3] (n 4) |
| insert p99 ms during | 41.2 [39.5, 43.5] (n 4) |
| inserts a second before | 2.91e+03 [2.91e+03, 2.91e+03] (n 4) |
| inserts a second during | 2.88e+03 [2.87e+03, 2.88e+03] (n 4) |
| members' peak resident over the node's memory | 0.54 [0.535, 0.551] (n 4) |
| page paced p99 ms | 0 [0, 0] (n 4) |
| read p99 during / before | 1.22 [1.14, 1.35] (n 4) |
| read p99 during / mean of before and after | 1.22 [1.16, 1.33] (n 4) |
| read p99 ms after | 3.47 [3.43, 3.5] (n 4) |
| read p99 ms before | 3.47 [3.35, 3.57] (n 4) |
| read p99 ms during | 4.24 [4.09, 4.5] (n 4) |
| reads a second before | 2.89e+03 [2.89e+03, 2.89e+03] (n 4) |
| reads a second during | 2.92e+03 [2.92e+03, 2.92e+03] (n 4) |
| scan captures past 100 us in the capture, by the wall | 262 [248, 293] (n 4) |
| scan captures past 100 us in the capture, on their own cpu | 213 [203, 250] (n 4) |
| scan encode steps past 100 us in the capture, by the wall | 42.5 [3, 124] (n 4) |
| scan encode steps past 100 us in the capture, on their own cpu | 39 [3, 112] (n 4) |
| scan index steps past 100 us in the capture, by the wall | 0 [0, 0] (n 4) |
| scan index steps past 100 us in the capture, on their own cpu | 0 [0, 0] (n 4) |
| scan longest step us in the capture | 263 [243, 279] (n 4) |
| scan partitions a second | 6.75e+05 [6e+05, 7.5e+05] (n 4) |
| scan steps in the capture | 7.95e+05 [7.68e+05, 8.18e+05] (n 4) |
| scan steps past 100 us by the wall alone in the capture | 48.5 [43, 64] (n 4) |
| scan steps past 100 us in the capture | 294 [290, 397] (n 4) |
| scan steps past 100 us on their own cpu in the capture | 249 [241, 333] (n 4) |
| seconds of the scan before the wrap | 3.89 [3.76, 4.02] (n 4) |
| whole scan s | 3.89 [3.76, 4.01] (n 4) |

### Scan steps past 100 us, by arm and member

Each cell is a member's KiB a resident partition handed out, then its steps past 100 us of its steps.

| Round | Arm | europa | hyperion | titan |
| --- | --- | --- | --- | --- |
| 2 | big rw50/b1/scan | 6.7 KiB, 0 of 11567 | 2.1 KiB, 5 of 1754 | 1.9 KiB, 5 of 1723 |
| 2 | big scan/Big/none | 1.3 KiB, 0 of 297745 | 1.4 KiB, 34 of 11374 | 1.4 KiB, 19 of 11248 |
| 2 | big scan/Keyword/none | 50.5 KiB, 7 of 317155 | 14.8 KiB, 116 of 62354 | 6.9 KiB, 104 of 66286 |
| 5 | big rw50/b1/scan | 5.5 KiB, 0 of 10077 | 2.1 KiB, 2 of 1096 | 1.6 KiB, 5 of 1272 |
| 5 | big scan/Big/none | 1.3 KiB, 0 of 289853 | 1.4 KiB, 26 of 11515 | 1.4 KiB, 31 of 11685 |
| 5 | big scan/Keyword/none | 54.0 KiB, 9 of 315381 | 49.2 KiB, 76 of 54678 | 8.9 KiB, 144 of 72195 |
| 8 | big rw50/b1/scan | 3.2 KiB, 0 of 10828 | 2.1 KiB, 1 of 1127 | 1.4 KiB, 6 of 1681 |
| 8 | big scan/Big/none | 1.3 KiB, 1 of 313219 | 1.4 KiB, 31 of 11874 | 1.4 KiB, 31 of 11859 |
| 8 | big scan/Keyword/none | 41.6 KiB, 2 of 331975 | 13.9 KiB, 136 of 63030 | 5.8 KiB, 88 of 63070 |
| 11 | big rw50/b1/scan | 3.2 KiB, 0 of 10748 | 10.2 KiB, 5 of 1849 | 1.5 KiB, 4 of 1449 |
| 11 | big scan/Big/none | 1.3 KiB, 0 of 313325 | 1.4 KiB, 40 of 12083 | 1.4 KiB, 35 of 11189 |
| 11 | big scan/Keyword/none | 46.6 KiB, 0 of 311459 | 70.6 KiB, 197 of 90833 | 4.8 KiB, 116 of 65285 |

### Scan steps by kind, by arm and member

Past 100 us by the wall and on the step's own cpu; of those on their own cpu, the steps that took a page fault, and of those by the wall, the steps whose thread left its cpu inside them (item 353, `-` in a capture from before it); a mean step is its wall/own cpu, the keys it looked at, the rows and bytes it copied, for every step of the kind and for those past 100 us by the wall.

| Round | Arm | Member | Kind | Steps | Past 100 us, wall / own cpu | Faulted / switched | Mean step | Mean step past 100 us |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2 | big rw50/b1/scan | europa | captures | 8505 | 0 / 0 | 0 / 0 | 8/8 us, 7 keys, 4 rows, 3.1 KiB | - |
| 2 | big rw50/b1/scan | europa | encodes | 3062 | 0 / 0 | 0 / 0 | 21/20 us, 1 keys, 241 rows, 38.0 KiB | - |
| 2 | big rw50/b1/scan | hyperion | captures | 1688 | 5 / 3 | 0 / 2 | 31/28 us, 3 keys, 1 rows, 1.3 KiB | 137/99 us, 2 keys, 0 rows, 0.0 KiB |
| 2 | big rw50/b1/scan | hyperion | encodes | 66 | 0 / 0 | 0 / 0 | 33/31 us, 2 keys, 128 rows, 20.5 KiB | - |
| 2 | big rw50/b1/scan | titan | captures | 1580 | 4 / 3 | 0 / 1 | 31/29 us, 3 keys, 1 rows, 1.3 KiB | 127/108 us, 7 keys, 0 rows, 0.0 KiB |
| 2 | big rw50/b1/scan | titan | encodes | 143 | 1 / 1 | 0 / 0 | 21/20 us, 1 keys, 62 rows, 10.1 KiB | 105/104 us, 1 keys, 136 rows, 21.3 KiB |
| 2 | big scan/Big/none | europa | captures | 297740 | 0 / 0 | 0 / 0 | 7/6 us, 9 keys, 4 rows, 4.0 KiB | - |
| 2 | big scan/Big/none | europa | encodes | 5 | 0 / 0 | 0 / 0 | 3/2 us, 3 keys, 3 rows, 3.2 KiB | - |
| 2 | big scan/Big/none | hyperion | captures | 11280 | 34 / 28 | 0 / 0 | 29/26 us, 19 keys, 8 rows, 8.6 KiB | 136/123 us, 14 keys, 3 rows, 3.0 KiB |
| 2 | big scan/Big/none | hyperion | encodes | 94 | 0 / 0 | 0 / 0 | 14/11 us, 6 keys, 6 rows, 6.2 KiB | - |
| 2 | big scan/Big/none | titan | captures | 11149 | 19 / 19 | 0 / 0 | 28/26 us, 20 keys, 9 rows, 8.7 KiB | 132/130 us, 9 keys, 2 rows, 1.8 KiB |
| 2 | big scan/Big/none | titan | encodes | 99 | 0 / 0 | 0 / 0 | 13/11 us, 5 keys, 5 rows, 5.5 KiB | - |
| 2 | big scan/Keyword/none | europa | captures | 145359 | 0 / 0 | 0 / 0 | 11/11 us, 2 keys, 4 rows, 0.7 KiB | - |
| 2 | big scan/Keyword/none | europa | encodes | 171796 | 7 / 7 | 7 / 0 | 21/20 us, 1 keys, 239 rows, 37.4 KiB | 108/107 us, 1 keys, 310 rows, 48.1 KiB |
| 2 | big scan/Keyword/none | hyperion | captures | 59352 | 96 / 82 | 0 / 0 | 31/28 us, 0 keys, 0 rows, 0.1 KiB | 122/110 us, 0 keys, 0 rows, 0.0 KiB |
| 2 | big scan/Keyword/none | hyperion | encodes | 3002 | 20 / 20 | 0 / 0 | 32/31 us, 1 keys, 124 rows, 19.1 KiB | 131/129 us, 1 keys, 129 rows, 20.7 KiB |
| 2 | big scan/Keyword/none | titan | captures | 60137 | 90 / 70 | 0 / 0 | 31/29 us, 0 keys, 0 rows, 0.0 KiB | 122/112 us, 0 keys, 0 rows, 0.0 KiB |
| 2 | big scan/Keyword/none | titan | encodes | 6149 | 14 / 12 | 0 / 0 | 22/21 us, 1 keys, 74 rows, 11.7 KiB | 126/112 us, 1 keys, 136 rows, 21.1 KiB |
| 5 | big rw50/b1/scan | europa | captures | 7886 | 0 / 0 | 0 / 0 | 8/7 us, 7 keys, 4 rows, 3.0 KiB | - |
| 5 | big rw50/b1/scan | europa | encodes | 2191 | 0 / 0 | 0 / 0 | 21/20 us, 1 keys, 239 rows, 37.9 KiB | - |
| 5 | big rw50/b1/scan | hyperion | captures | 1046 | 2 / 1 | 0 / 1 | 29/27 us, 5 keys, 2 rows, 2.1 KiB | 114/80 us, 11 keys, 2 rows, 2.0 KiB |
| 5 | big rw50/b1/scan | hyperion | encodes | 50 | 0 / 0 | 0 / 0 | 37/35 us, 2 keys, 153 rows, 25.4 KiB | - |
| 5 | big rw50/b1/scan | titan | captures | 1143 | 5 / 4 | 0 / 1 | 33/31 us, 5 keys, 2 rows, 2.1 KiB | 125/109 us, 5 keys, 0 rows, 0.4 KiB |
| 5 | big rw50/b1/scan | titan | encodes | 129 | 0 / 0 | 0 / 0 | 15/13 us, 1 keys, 36 rows, 6.1 KiB | - |
| 5 | big scan/Big/none | europa | captures | 289851 | 0 / 0 | 0 / 0 | 7/6 us, 9 keys, 4 rows, 3.8 KiB | - |
| 5 | big scan/Big/none | europa | encodes | 2 | 0 / 0 | 0 / 0 | 4/4 us, 2 keys, 2 rows, 2.5 KiB | - |
| 5 | big scan/Big/none | hyperion | captures | 11426 | 26 / 22 | 0 / 0 | 28/26 us, 19 keys, 8 rows, 8.5 KiB | 127/113 us, 9 keys, 2 rows, 1.8 KiB |
| 5 | big scan/Big/none | hyperion | encodes | 89 | 0 / 0 | 0 / 0 | 12/9 us, 4 keys, 4 rows, 4.3 KiB | - |
| 5 | big scan/Big/none | titan | captures | 11566 | 31 / 28 | 0 / 0 | 28/26 us, 19 keys, 8 rows, 8.5 KiB | 124/120 us, 10 keys, 1 rows, 1.0 KiB |
| 5 | big scan/Big/none | titan | encodes | 119 | 0 / 0 | 0 / 0 | 14/12 us, 6 keys, 6 rows, 6.0 KiB | - |
| 5 | big scan/Keyword/none | europa | captures | 146790 | 1 / 1 | 0 / 0 | 11/10 us, 2 keys, 3 rows, 0.6 KiB | 102/101 us, 2 keys, 0 rows, 0.0 KiB |
| 5 | big scan/Keyword/none | europa | encodes | 168591 | 8 / 7 | 1 / 0 | 21/21 us, 1 keys, 238 rows, 37.5 KiB | 112/101 us, 1 keys, 224 rows, 35.3 KiB |
| 5 | big scan/Keyword/none | hyperion | captures | 50570 | 59 / 47 | 0 / 0 | 29/27 us, 0 keys, 0 rows, 0.1 KiB | 120/109 us, 0 keys, 0 rows, 0.0 KiB |
| 5 | big scan/Keyword/none | hyperion | encodes | 4108 | 17 / 15 | 0 / 0 | 44/42 us, 1 keys, 201 rows, 32.3 KiB | 133/127 us, 1 keys, 218 rows, 34.3 KiB |
| 5 | big scan/Keyword/none | titan | captures | 62201 | 126 / 100 | 0 / 0 | 33/31 us, 1 keys, 0 rows, 0.1 KiB | 121/113 us, 0 keys, 0 rows, 0.1 KiB |
| 5 | big scan/Keyword/none | titan | encodes | 9994 | 18 / 16 | 2 / 0 | 23/21 us, 1 keys, 92 rows, 14.5 KiB | 129/119 us, 1 keys, 156 rows, 24.2 KiB |
| 8 | big rw50/b1/scan | europa | captures | 8066 | 0 / 0 | 0 / 0 | 10/10 us, 18 keys, 8 rows, 7.8 KiB | - |
| 8 | big rw50/b1/scan | europa | encodes | 2762 | 0 / 0 | 0 / 0 | 20/20 us, 1 keys, 236 rows, 37.0 KiB | - |
| 8 | big rw50/b1/scan | hyperion | captures | 1068 | 1 / 0 | 0 / 1 | 30/28 us, 5 keys, 2 rows, 2.0 KiB | 178/47 us, 6 keys, 0 rows, 0.0 KiB |
| 8 | big rw50/b1/scan | hyperion | encodes | 59 | 0 / 0 | 0 / 0 | 31/30 us, 2 keys, 141 rows, 23.3 KiB | - |
| 8 | big rw50/b1/scan | titan | captures | 1655 | 6 / 5 | 0 / 1 | 30/27 us, 3 keys, 1 rows, 1.3 KiB | 135/110 us, 7 keys, 3 rows, 3.4 KiB |
| 8 | big rw50/b1/scan | titan | encodes | 26 | 0 / 0 | 0 / 0 | 18/16 us, 3 keys, 32 rows, 6.9 KiB | - |
| 8 | big scan/Big/none | europa | captures | 311679 | 1 / 1 | 0 / 0 | 9/9 us, 23 keys, 10 rows, 10.3 KiB | 119/119 us, 46 keys, 0 rows, 0.0 KiB |
| 8 | big scan/Big/none | europa | encodes | 1540 | 0 / 0 | 0 / 0 | 14/13 us, 33 keys, 33 rows, 33.5 KiB | - |
| 8 | big scan/Big/none | hyperion | captures | 11761 | 31 / 25 | 0 / 0 | 29/26 us, 19 keys, 8 rows, 8.6 KiB | 126/109 us, 15 keys, 3 rows, 2.9 KiB |
| 8 | big scan/Big/none | hyperion | encodes | 113 | 0 / 0 | 0 / 0 | 15/12 us, 7 keys, 7 rows, 6.8 KiB | - |
| 8 | big scan/Big/none | titan | captures | 11775 | 31 / 30 | 0 / 0 | 28/26 us, 19 keys, 9 rows, 8.6 KiB | 129/123 us, 19 keys, 6 rows, 5.7 KiB |
| 8 | big scan/Big/none | titan | encodes | 84 | 0 / 0 | 0 / 0 | 14/11 us, 6 keys, 6 rows, 6.5 KiB | - |
| 8 | big scan/Keyword/none | europa | captures | 145528 | 1 / 1 | 0 / 0 | 12/11 us, 3 keys, 4 rows, 0.9 KiB | 220/219 us, 1 keys, 0 rows, 0.0 KiB |
| 8 | big scan/Keyword/none | europa | encodes | 186447 | 1 / 1 | 0 / 0 | 20/20 us, 1 keys, 237 rows, 36.7 KiB | 256/256 us, 1 keys, 298 rows, 48.9 KiB |
| 8 | big scan/Keyword/none | hyperion | captures | 59540 | 134 / 113 | 0 / 0 | 31/29 us, 0 keys, 0 rows, 0.0 KiB | 124/115 us, 0 keys, 0 rows, 0.0 KiB |
| 8 | big scan/Keyword/none | hyperion | encodes | 3490 | 2 / 2 | 0 / 0 | 30/28 us, 1 keys, 127 rows, 20.0 KiB | 106/103 us, 1 keys, 142 rows, 22.2 KiB |
| 8 | big scan/Keyword/none | titan | captures | 61599 | 88 / 75 | 0 / 0 | 30/28 us, 0 keys, 0 rows, 0.0 KiB | 121/113 us, 0 keys, 0 rows, 0.0 KiB |
| 8 | big scan/Keyword/none | titan | encodes | 1471 | 0 / 0 | 0 / 0 | 20/18 us, 1 keys, 57 rows, 9.0 KiB | - |
| 11 | big rw50/b1/scan | europa | captures | 8180 | 0 / 0 | 0 / 0 | 10/9 us, 17 keys, 8 rows, 7.6 KiB | - |
| 11 | big rw50/b1/scan | europa | encodes | 2568 | 0 / 0 | 0 / 0 | 21/21 us, 1 keys, 247 rows, 38.8 KiB | - |
| 11 | big rw50/b1/scan | hyperion | captures | 1254 | 3 / 1 | 0 / 0 | 32/30 us, 4 keys, 2 rows, 1.8 KiB | 131/82 us, 8 keys, 2 rows, 2.0 KiB |
| 11 | big rw50/b1/scan | hyperion | encodes | 595 | 2 / 1 | 0 / 0 | 38/36 us, 1 keys, 182 rows, 29.0 KiB | 109/105 us, 1 keys, 156 rows, 24.3 KiB |
| 11 | big rw50/b1/scan | titan | captures | 1416 | 4 / 3 | 0 / 0 | 30/27 us, 4 keys, 2 rows, 1.5 KiB | 126/107 us, 0 keys, 0 rows, 0.0 KiB |
| 11 | big rw50/b1/scan | titan | encodes | 33 | 0 / 0 | 0 / 0 | 20/18 us, 2 keys, 55 rows, 9.0 KiB | - |
| 11 | big scan/Big/none | europa | captures | 311891 | 0 / 0 | 0 / 0 | 9/8 us, 23 keys, 10 rows, 10.3 KiB | - |
| 11 | big scan/Big/none | europa | encodes | 1434 | 0 / 0 | 0 / 0 | 16/15 us, 36 keys, 36 rows, 36.6 KiB | - |
| 11 | big scan/Big/none | hyperion | captures | 11893 | 39 / 33 | 0 / 0 | 29/27 us, 19 keys, 8 rows, 8.3 KiB | 129/122 us, 17 keys, 3 rows, 3.0 KiB |
| 11 | big scan/Big/none | hyperion | encodes | 190 | 1 / 1 | 0 / 0 | 17/15 us, 8 keys, 8 rows, 8.2 KiB | 126/123 us, 4 keys, 4 rows, 4.1 KiB |
| 11 | big scan/Big/none | titan | captures | 11065 | 35 / 33 | 0 / 0 | 28/26 us, 19 keys, 8 rows, 8.4 KiB | 130/124 us, 25 keys, 5 rows, 4.8 KiB |
| 11 | big scan/Big/none | titan | encodes | 124 | 0 / 0 | 0 / 0 | 15/13 us, 8 keys, 8 rows, 8.6 KiB | - |
| 11 | big scan/Keyword/none | europa | captures | 149390 | 0 / 0 | 0 / 0 | 11/10 us, 2 keys, 3 rows, 0.7 KiB | - |
| 11 | big scan/Keyword/none | europa | encodes | 162069 | 0 / 0 | 0 / 0 | 22/21 us, 1 keys, 246 rows, 38.2 KiB | - |
| 11 | big scan/Keyword/none | hyperion | captures | 52396 | 78 / 67 | 0 / 1 | 33/31 us, 1 keys, 2 rows, 0.3 KiB | 126/119 us, 1 keys, 0 rows, 0.1 KiB |
| 11 | big scan/Keyword/none | hyperion | encodes | 38437 | 119 / 108 | 5 / 0 | 40/38 us, 1 keys, 204 rows, 32.6 KiB | 133/129 us, 1 keys, 195 rows, 30.7 KiB |
| 11 | big scan/Keyword/none | titan | captures | 63550 | 114 / 84 | 0 / 1 | 30/28 us, 0 keys, 0 rows, 0.0 KiB | 121/104 us, 0 keys, 0 rows, 0.0 KiB |
| 11 | big scan/Keyword/none | titan | encodes | 1735 | 2 / 2 | 0 / 0 | 23/21 us, 1 keys, 73 rows, 11.2 KiB | 131/130 us, 1 keys, 186 rows, 30.1 KiB |

### Scan captures by their parts, by arm and member

A capture's parts by the wall: its keys looked at, kept, selected and sorted; its plan of each key; its archive's view; and the rest of its step. *Long* is a capture past 100 us on its own cpu, and *held by* counts those by the part that took the most of each, those its view held by its view's delta, runs and rest; a mean is keys/plan/view/rest, then the keys it planned, the archive map's delta entries its view copied and the runs it took a cursor over, and where timed the view's delta/runs/rest.

| Round | Arm | Member | Captures | Long | Held by keys/plan/view/rest (view's delta/runs/rest) | Mean capture | Its plan and view | Mean long capture | Its plan and view |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2 | big rw50/b1/scan | europa | 27557 | 0 | 0/0/0/0 | 0.2/0.2/0.4/1.8 us | 1.0 planned, 1 delta, 1.2 runs, view 0.3/0.0/0.1 us | - | - |
| 2 | big rw50/b1/scan | hyperion | 15422 | 21 | 0/1/1/1 (1/0/0) | 0.2/0.1/0.6/2.4 us | 0.1 planned, 0 delta, 1.0 runs, view 0.3/0.1/0.2 us | 0.3/3.7/5.1/7.4 us | 0.1 planned, 0 delta, 1.0 runs, view 4.8/0.0/0.3 us |
| 2 | big rw50/b1/scan | titan | 13847 | 5 | 0/0/0/3 | 0.2/0.2/0.6/2.5 us | 0.2 planned, 0 delta, 1.0 runs, view 0.3/0.0/0.2 us | 1.3/0.8/2.3/74.6 us | 3.6 planned, 4 delta, 1.0 runs, view 1.6/0.1/0.6 us |
| 2 | big scan/Big/none | europa | 297740 | 0 | 0/0/0/0 | 0.7/0.5/0.8/4.6 us | 4.0 planned, 4 delta, 2.0 runs, view 0.6/0.0/0.2 us | - | - |
| 2 | big scan/Big/none | hyperion | 11280 | 28 | 3/2/4/19 (3/0/1) | 3.4/2.1/4.0/19.2 us | 8.6 planned, 5 delta, 1.2 runs, view 2.9/0.2/0.9 us | 14.9/9.2/21.3/94.0 us | 9.4 planned, 4 delta, 1.2 runs, view 15.6/0.3/5.4 us |
| 2 | big scan/Big/none | titan | 11149 | 19 | 3/1/4/11 (4/0/0) | 3.3/2.1/4.1/18.9 us | 8.7 planned, 5 delta, 1.2 runs, view 3.1/0.2/0.9 us | 19.7/6.3/26.6/79.9 us | 6.6 planned, 7 delta, 1.0 runs, view 25.6/0.1/0.9 us |
| 2 | big scan/Keyword/none | europa | 1216100 | 0 | 0/0/0/0 | 0.1/0.1/0.2/0.9 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 2 | big scan/Keyword/none | hyperion | 623899 | 519 | 6/1/17/58 (5/1/11) | 0.2/0.1/0.5/2.1 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 1.4/0.4/3.9/13.8 us | 0.0 planned, 0 delta, 1.0 runs, view 1.2/0.3/2.3 us |
| 2 | big scan/Keyword/none | titan | 618975 | 575 | 1/5/8/56 (1/0/7) | 0.2/0.1/0.5/2.2 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 0.5/1.0/2.0/11.7 us | 0.0 planned, 0 delta, 1.0 runs, view 0.5/0.1/1.4 us |
| 5 | big rw50/b1/scan | europa | 21683 | 0 | 0/0/0/0 | 0.3/0.2/0.4/2.0 us | 1.2 planned, 1 delta, 1.3 runs, view 0.3/0.0/0.1 us | - | - |
| 5 | big rw50/b1/scan | hyperion | 8453 | 1 | 0/0/0/1 | 0.3/0.1/0.6/2.6 us | 0.3 planned, 0 delta, 1.8 runs, view 0.3/0.1/0.3 us | 2.5/1.6/4.2/109.0 us | 9.0 planned, 9 delta, 1.0 runs, view 3.4/0.1/0.8 us |
| 5 | big rw50/b1/scan | titan | 9491 | 20 | 1/0/0/3 | 0.3/0.2/0.6/2.9 us | 0.3 planned, 0 delta, 1.0 runs, view 0.3/0.1/0.3 us | 6.4/0.3/1.0/18.3 us | 0.6 planned, 0 delta, 1.0 runs, view 0.6/0.1/0.4 us |
| 5 | big scan/Big/none | europa | 289851 | 0 | 0/0/0/0 | 0.7/0.5/0.9/4.6 us | 3.8 planned, 4 delta, 2.0 runs, view 0.6/0.0/0.2 us | - | - |
| 5 | big scan/Big/none | hyperion | 11426 | 22 | 3/2/4/13 (4/0/0) | 3.2/2.1/3.9/18.9 us | 8.5 planned, 5 delta, 1.2 runs, view 2.8/0.2/0.9 us | 19.4/10.3/21.7/77.4 us | 5.7 planned, 6 delta, 1.0 runs, view 20.4/0.1/1.2 us |
| 5 | big scan/Big/none | titan | 11566 | 28 | 4/3/7/14 (6/0/1) | 3.2/2.1/4.1/19.0 us | 8.5 planned, 5 delta, 1.2 runs, view 3.1/0.1/0.9 us | 15.6/13.4/31.5/65.5 us | 7.4 planned, 7 delta, 1.0 runs, view 27.2/0.1/4.2 us |
| 5 | big scan/Keyword/none | europa | 1195390 | 12 | 0/1/0/0 | 0.1/0.1/0.2/0.9 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | 0.1/7.0/0.2/1.1 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us |
| 5 | big scan/Keyword/none | hyperion | 535459 | 296 | 3/1/7/36 (2/1/4) | 0.2/0.1/0.5/2.1 us | 0.0 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | 1.4/0.4/2.8/14.6 us | 0.0 planned, 0 delta, 1.9 runs, view 0.8/0.4/1.6 us |
| 5 | big scan/Keyword/none | titan | 648762 | 748 | 6/8/12/74 (8/0/4) | 0.2/0.2/0.5/2.3 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 1.1/1.1/2.3/12.1 us | 0.1 planned, 0 delta, 1.0 runs, view 1.3/0.1/0.9 us |
| 8 | big rw50/b1/scan | europa | 23135 | 0 | 0/0/0/0 | 0.3/0.4/0.4/2.5 us | 2.8 planned, 1 delta, 1.3 runs, view 0.3/0.0/0.1 us | - | - |
| 8 | big rw50/b1/scan | hyperion | 8571 | 0 | 0/0/0/0 | 0.3/0.2/0.6/2.7 us | 0.3 planned, 0 delta, 1.2 runs, view 0.3/0.1/0.3 us | - | - |
| 8 | big rw50/b1/scan | titan | 15046 | 29 | 0/0/0/5 | 0.2/0.1/0.5/2.4 us | 0.2 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 0.3/0.1/1.1/20.7 us | 0.2 planned, 0 delta, 1.0 runs, view 0.4/0.0/0.7 us |
| 8 | big scan/Big/none | europa | 311679 | 1 | 0/1/0/0 | 0.9/0.9/0.9/6.5 us | 10.4 planned, 4 delta, 2.0 runs, view 0.6/0.0/0.2 us | 1.4/113.8/0.4/3.7 us | 46.0 planned, 0 delta, 2.0 runs, view 0.2/0.0/0.2 us |
| 8 | big scan/Big/none | hyperion | 11761 | 25 | 5/1/2/17 (2/0/0) | 3.3/2.1/4.2/19.1 us | 8.6 planned, 5 delta, 1.2 runs, view 3.1/0.2/0.9 us | 26.5/6.2/12.0/80.9 us | 10.2 planned, 3 delta, 1.3 runs, view 11.0/0.1/0.8 us |
| 8 | big scan/Big/none | titan | 11775 | 30 | 1/4/4/21 (3/0/1) | 3.5/2.0/4.0/18.9 us | 8.6 planned, 5 delta, 1.2 runs, view 3.0/0.1/0.9 us | 7.8/15.7/17.5/87.6 us | 12.2 planned, 4 delta, 1.4 runs, view 12.8/0.1/4.6 us |
| 8 | big scan/Keyword/none | europa | 1206800 | 4 | 0/0/0/1 | 0.1/0.1/0.2/1.0 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | 0.1/0.2/0.2/54.4 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us |
| 8 | big scan/Keyword/none | hyperion | 616888 | 761 | 2/5/22/84 (10/4/8) | 0.2/0.1/0.5/2.2 us | 0.0 planned, 0 delta, 1.2 runs, view 0.2/0.1/0.2 us | 0.6/0.8/3.8/13.6 us | 0.0 planned, 0 delta, 1.0 runs, view 1.9/0.5/1.3 us |
| 8 | big scan/Keyword/none | titan | 653864 | 562 | 3/1/8/63 (5/0/3) | 0.2/0.1/0.5/2.1 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 0.8/0.3/1.9/13.3 us | 0.0 planned, 0 delta, 1.0 runs, view 1.0/0.1/0.8 us |
| 11 | big rw50/b1/scan | europa | 24121 | 0 | 0/0/0/0 | 0.3/0.3/0.4/2.3 us | 2.7 planned, 1 delta, 1.3 runs, view 0.3/0.0/0.1 us | - | - |
| 11 | big rw50/b1/scan | hyperion | 10465 | 12 | 0/0/0/1 | 0.3/0.2/0.6/2.7 us | 0.3 planned, 0 delta, 1.8 runs, view 0.3/0.1/0.3 us | 0.1/0.5/0.4/10.8 us | 0.0 planned, 0 delta, 2.0 runs, view 0.2/0.0/0.2 us |
| 11 | big rw50/b1/scan | titan | 12362 | 33 | 0/0/0/3 | 0.2/0.1/0.6/2.5 us | 0.2 planned, 0 delta, 1.0 runs, view 0.3/0.0/0.3 us | 0.2/0.1/0.4/11.3 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us |
| 11 | big scan/Big/none | europa | 311891 | 0 | 0/0/0/0 | 1.0/1.0/0.8/6.4 us | 10.3 planned, 4 delta, 2.0 runs, view 0.6/0.0/0.2 us | - | - |
| 11 | big scan/Big/none | hyperion | 11893 | 33 | 8/1/6/18 (4/0/2) | 3.4/2.2/4.1/19.3 us | 8.4 planned, 5 delta, 1.2 runs, view 3.0/0.2/0.9 us | 31.5/6.0/22.9/72.8 us | 13.2 planned, 6 delta, 1.3 runs, view 15.4/0.1/7.3 us |
| 11 | big scan/Big/none | titan | 11065 | 33 | 4/2/7/20 (5/0/2) | 3.2/2.1/4.1/18.9 us | 8.5 planned, 5 delta, 1.2 runs, view 3.1/0.2/0.9 us | 18.9/11.0/25.1/75.7 us | 17.6 planned, 2 delta, 1.7 runs, view 17.3/0.2/7.7 us |
| 11 | big scan/Keyword/none | europa | 1233309 | 0 | 0/0/0/0 | 0.1/0.1/0.2/0.9 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us | - | - |
| 11 | big scan/Keyword/none | hyperion | 541425 | 457 | 6/3/9/49 (2/1/6) | 0.2/0.2/0.5/2.3 us | 0.1 planned, 0 delta, 1.8 runs, view 0.2/0.0/0.2 us | 1.6/1.0/2.8/13.3 us | 0.1 planned, 0 delta, 1.8 runs, view 0.9/0.3/1.6 us |
| 11 | big scan/Keyword/none | titan | 658472 | 539 | 4/4/13/63 (9/0/4) | 0.2/0.1/0.5/2.1 us | 0.0 planned, 0 delta, 1.0 runs, view 0.2/0.0/0.2 us | 1.0/0.8/2.9/14.4 us | 0.0 planned, 0 delta, 1.0 runs, view 1.8/0.1/1.0 us |

### Long scan captures by the part that held them, every round

| Table scanned | Member | Captures | Long | Held by keys/plan/view/rest (view's delta/runs/rest) | Mean long capture | Its plan and view |
| --- | --- | --- | --- | --- | --- | --- |
| Big | europa | 1307657 | 1 | 0/1/0/0 | 1.4/113.8/0.4/3.7 us | 46.0 planned, 0 delta, 2.0 runs, view 0.2/0.0/0.2 us |
| Big | hyperion | 89271 | 142 | 19/7/17/70 (14/0/3) | 18.0/6.5/15.8/64.4 us | 7.7 planned, 4 delta, 1.3 runs, view 12.5/0.1/3.2 us |
| Big | titan | 96301 | 197 | 13/10/22/80 (18/0/4) | 9.2/6.8/14.3/51.7 us | 6.7 planned, 3 delta, 1.2 runs, view 11.4/0.1/2.9 us |
| Keyword | europa | 4851599 | 16 | 0/1/0/1 | 0.1/5.3/0.2/14.5 us | 0.2 planned, 0 delta, 1.0 runs, view 0.1/0.0/0.1 us |
| Keyword | hyperion | 2317671 | 2033 | 17/10/55/227 (19/7/29) | 1.1/0.7/3.4/13.7 us | 0.0 planned, 0 delta, 1.3 runs, view 1.4/0.4/1.7 us |
| Keyword | titan | 2580073 | 2424 | 14/18/41/256 (23/0/18) | 0.9/0.8/2.3/12.8 us | 0.0 planned, 0 delta, 1.0 runs, view 1.2/0.1/1.0 us |

### The exit's clauses, on the medians

| Clause | Measured | Held |
| --- | --- | --- |
| the cell's read p99 beside a scan of Big | 3.47 -> 4.24 ms | no |
| (beside its drift) the cell's read p99 beside a scan of Big, against before and after | 3.47 -> 4.24 ms | no |
| the cell's insert p99 beside a scan of Big | 35.23 -> 41.22 ms | no |
| (beside its drift) the cell's insert p99 beside a scan of Big, against before and after | 35.48 -> 41.22 ms | no |
| the cell's feed never wrapped inside an arm, the Big captures | 0 of 4 rounds wrapped | yes |
| the cell's inserts held their rate inside an arm, the Big captures | 0 of 4 rounds fell | yes |
| no eviction pass by the process's memory, the Big captures | 0 at most | yes |
| no scan step over 100 us on its own cpu, the Big captures | 333 at most | no |
| (O147's, not judged) scan steps over 100 us by the wall alone, the Big captures | 64 at most | |
| at least ten partitions a device read, Zen1 hosts, the rounds' Big alone, the paced stream beside it | 29.7 | yes |
| at most 15 us of a Zen1 host's cpu a partition, the rounds' Big alone, the paced stream beside it | 16.9 | no |