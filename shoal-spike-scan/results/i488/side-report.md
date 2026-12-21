# M27's exit again, its side cluster: 4 rounds, 64 streams of 65536 sequences

### cell alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| insert p99 ms | 32.3 [31.9, 34] (n 4) | 32.5 [32.1, 33.1] (n 4) |
| inserts a second | 1.71e+03 [1.66e+03, 1.74e+03] (n 4) | 1.7e+03 [1.68e+03, 1.75e+03] (n 4) |
| read p99 ms | 4.11 [3.45, 4.49] (n 4) | 4.11 [3.66, 4.47] (n 4) |
| reads a second | 1.7e+03 [1.67e+03, 1.74e+03] (n 4) | 1.7e+03 [1.68e+03, 1.75e+03] (n 4) |

### cell beside an ordered read of every stream's entries

| Figure | Rounds | The first run |
| --- | --- | --- |
| Resident evictions in the capture | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| captures steps in the capture | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| captures steps past 100 us by the wall | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| captures steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps in the capture | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps past 100 us by the wall | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| entries a second during | 1.43e+04 [1.37e+04, 1.59e+04] (n 4) | 1.83e+04 [1.64e+04, 1.87e+04] (n 4) |
| entries handed out | 4.19e+06 [4.19e+06, 4.19e+06] (n 4) | 4.19e+06 [4.19e+06, 4.19e+06] (n 4) |
| every stream's every sequence once (1 yes) | 1 [1, 1] (n 4) | 1 [1, 1] (n 4) |
| indexes steps in the capture | 1.43e+05 [1.4e+05, 1.48e+05] (n 4) | 9.51e+04 [9.26e+04, 9.64e+04] (n 4) |
| indexes steps past 100 us by the wall | 80 [66, 109] (n 4) | 895 [476, 1.02e+03] (n 4) |
| indexes steps past 100 us on their own cpu | 35.5 [28, 76] (n 4) | 742 [392, 907] (n 4) |
| insert p99 during / before | 0.99 [0.976, 1] (n 4) | 1.04 [1.02, 1.06] (n 4) |
| insert p99 during / mean of before and after | 0.997 [0.991, 1.02] (n 4) | 1.04 [1.03, 1.04] (n 4) |
| insert p99 ms after | 32.1 [31.6, 33] (n 4) | 31.7 [31.2, 32.3] (n 4) |
| insert p99 ms before | 32.8 [31.7, 34.5] (n 4) | 31.8 [31, 32] (n 4) |
| insert p99 ms during | 32.4 [31.9, 33.8] (n 4) | 32.8 [32.6, 33.5] (n 4) |
| insert p99 within W7's budget (1 yes) | 1 [1, 1] (n 4) | 1 [1, 1] (n 4) |
| inserts a second before | 1.71e+03 [1.68e+03, 1.76e+03] (n 4) | 1.74e+03 [1.73e+03, 1.77e+03] (n 4) |
| inserts a second during | 1.73e+03 [1.69e+03, 1.76e+03] (n 4) | 1.71e+03 [1.7e+03, 1.72e+03] (n 4) |
| read p99 during / before | 1.01 [0.961, 1.05] (n 4) | 1.04 [0.985, 1.08] (n 4) |
| read p99 during / mean of before and after | 1.12 [1.06, 1.17] (n 4) | 1.1 [1.04, 1.12] (n 4) |
| read p99 ms after | 2.49 [2.4, 2.75] (n 4) | 2.83 [2.7, 3.07] (n 4) |
| read p99 ms after its first 300 s, median of its seconds | 2.82 [2.54, 2.88] (n 3) | none |
| read p99 ms before | 3.13 [3.01, 3.31] (n 4) | 3.14 [3, 3.42] (n 4) |
| read p99 ms during | 3.17 [3.04, 3.28] (n 4) | 3.27 [3.22, 3.37] (n 4) |
| read p99 ms in the read's first 300 s, median of its seconds | 3.07 [3.06, 3.16] (n 3) | none |
| read p99 within W7's budget (1 yes) | 1 [1, 1] (n 4) | 1 [1, 1] (n 4) |
| reads a second before | 1.69e+03 [1.65e+03, 1.74e+03] (n 4) | 1.72e+03 [1.72e+03, 1.76e+03] (n 4) |
| reads a second during | 1.73e+03 [1.7e+03, 1.76e+03] (n 4) | 1.72e+03 [1.71e+03, 1.72e+03] (n 4) |
| scan longest step us in the capture | 312 [191, 336] (n 4) | 590 [443, 3.3e+03] (n 4) |
| scan steps past 1 ms in the capture | 0 [0, 0] (n 4) | 0 [0, 2] (n 4) |
| scan steps past 100 us in the capture | 80 [66, 109] (n 4) | 904 [479, 1.04e+03] (n 4) |
| streams read | 1 [1, 1] (n 4) | 1 [1, 1] (n 4) |
| whole read s | 293 [263, 305] (n 4) | 229 [223, 255] (n 4) |

### cell beside an ordered read of every stream's rows

| Figure | Rounds | The first run |
| --- | --- | --- |
| Resident evictions in the capture | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| captures steps in the capture | 3.05e+04 [2.54e+04, 3.18e+04] (n 4) | 3.37e+04 [2.76e+04, 4.02e+04] (n 4) |
| captures steps past 100 us by the wall | 1.5 [1, 4] (n 4) | 0 [0, 1] (n 4) |
| captures steps past 100 us on their own cpu | 0.5 [0, 1] (n 4) | 0 [0, 0] (n 4) |
| encodes steps in the capture | 118 [104, 137] (n 4) | 150 [106, 175] (n 4) |
| encodes steps past 100 us by the wall | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| every stream's every sequence once (1 yes) | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| indexes steps in the capture | 4.28e+04 [3.58e+04, 4.48e+04] (n 4) | 4.7e+04 [3.9e+04, 5.57e+04] (n 4) |
| indexes steps past 100 us by the wall | 10.5 [5, 18] (n 4) | 17 [10, 29] (n 4) |
| indexes steps past 100 us on their own cpu | 3 [0, 5] (n 4) | 10 [3, 19] (n 4) |
| insert p99 during / before | 1.06 [1.02, 1.09] (n 4) | 1.03 [1.01, 1.07] (n 4) |
| insert p99 ms after | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| insert p99 ms before | 32.6 [32.2, 34.6] (n 4) | 33.3 [32.1, 34.4] (n 4) |
| insert p99 ms during | 35 [34.1, 35.2] (n 4) | 34.5 [33.9, 34.7] (n 4) |
| insert p99 within W7's budget (1 yes) | 1 [1, 1] (n 4) | 1 [1, 1] (n 4) |
| inserts a second before | 1.73e+03 [1.71e+03, 1.74e+03] (n 4) | 1.73e+03 [1.7e+03, 1.74e+03] (n 4) |
| inserts a second during | 1.67e+03 [1.67e+03, 1.81e+03] (n 4) | 1.7e+03 [1.68e+03, 1.71e+03] (n 4) |
| read p99 during / before | 1.18 [1.04, 1.24] (n 4) | 1.19 [1.11, 1.26] (n 4) |
| read p99 ms after | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| read p99 ms after its first 300 s, median of its seconds | 0.901 [0.834, 0.941] (n 4) | 0.875 [0.862, 0.96] (n 4) |
| read p99 ms before | 0.827 [0.723, 0.932] (n 4) | 0.834 [0.764, 0.87] (n 4) |
| read p99 ms during | 0.956 [0.895, 1.01] (n 4) | 0.962 [0.948, 1.04] (n 4) |
| read p99 ms in the read's first 300 s, median of its seconds | 0.776 [0.745, 0.821] (n 4) | 0.842 [0.792, 0.905] (n 4) |
| read p99 within W7's budget (1 yes) | 0 [0, 1] (n 4) | 0 [0, 1] (n 4) |
| reads a second before | 1.7e+03 [1.68e+03, 1.71e+03] (n 4) | 1.71e+03 [1.68e+03, 1.71e+03] (n 4) |
| reads a second during | 1.68e+03 [1.67e+03, 1.81e+03] (n 4) | 1.7e+03 [1.68e+03, 1.71e+03] (n 4) |
| rows a second during | 807 [672, 841] (n 4) | 891 [733, 1.06e+03] (n 4) |
| rows handed out | 9.69e+05 [8.07e+05, 1.01e+06] (n 4) | 1.07e+06 [8.81e+05, 1.27e+06] (n 4) |
| scan longest step us in the capture | 448 [313, 630] (n 4) | 590 [443, 3.3e+03] (n 4) |
| scan steps past 1 ms in the capture | 0 [0, 0] (n 4) | 0 [0, 2] (n 4) |
| scan steps past 100 us in the capture | 97.5 [75, 117] (n 4) | 920 [491, 1.07e+03] (n 4) |
| streams read | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |

### ordered scans alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| captures steps in the capture | 2.27e+04 [1.63e+04, 2.33e+04] (n 4) | 1.81e+04 [1.51e+04, 2.34e+04] (n 4) |
| captures steps past 100 us by the wall | 0 [0, 1] (n 4) | 0 [0, 0] (n 4) |
| captures steps past 100 us on their own cpu | 0 [0, 1] (n 4) | 0 [0, 0] (n 4) |
| encodes steps in the capture | 4.56e+03 [1.13e+03, 5.34e+03] (n 4) | 2.53e+03 [1.12e+03, 4.81e+03] (n 4) |
| encodes steps past 100 us by the wall | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| indexes steps in the capture | 4.36e+05 [3.79e+05, 4.47e+05] (n 4) | 2.9e+05 [2.84e+05, 3.39e+05] (n 4) |
| indexes steps past 100 us by the wall | 3.5 [1, 4] (n 4) | 2.09e+03 [1.8e+03, 2.78e+03] (n 4) |
| indexes steps past 100 us on their own cpu | 2.5 [1, 4] (n 4) | 2.03e+03 [1.77e+03, 2.71e+03] (n 4) |

### ordered scans alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| captures steps in the capture | 1.64e+04 [1.48e+04, 1.78e+04] (n 4) | 1.33e+04 [1.13e+04, 1.75e+04] (n 4) |
| captures steps past 100 us by the wall | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| captures steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps in the capture | 41 [32, 49] (n 4) | 36.5 [29, 43] (n 4) |
| encodes steps past 100 us by the wall | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| indexes steps in the capture | 4.14e+05 [3.74e+05, 4.65e+05] (n 4) | 2.93e+05 [2.88e+05, 3.19e+05] (n 4) |
| indexes steps past 100 us by the wall | 17 [4, 33] (n 4) | 1.56e+03 [1.22e+03, 1.78e+03] (n 4) |
| indexes steps past 100 us on their own cpu | 15.5 [4, 28] (n 4) | 1.52e+03 [1.19e+03, 1.75e+03] (n 4) |

### ordered scans of entries alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| entries a second | 1.44e+05 [1.22e+05, 1.52e+05] (n 4) | 1.24e+05 [1.23e+05, 1.49e+05] (n 4) |
| first page s, median | 0.0211 [0.0188, 0.0227] (n 4) | 0.0225 [0.0212, 0.023] (n 4) |
| whole streams read | 262 [222, 278] (n 4) | 227 [225, 272] (n 4) |

### ordered scans of entries alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| entries a second | 1.4e+05 [1.23e+05, 1.63e+05] (n 4) | 1.3e+05 [1.26e+05, 1.45e+05] (n 4) |
| first page s, median | 0.0204 [0.0188, 0.0252] (n 4) | 0.0214 [0.0202, 0.0234] (n 4) |
| whole streams read | 256 [226, 298] (n 4) | 238 [230, 266] (n 4) |

### ordered scans of rows alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| first page s, median | 0.876 [0.722, 0.925] (n 4) | 0.969 [0.88, 1.01] (n 4) |
| rows a second | 5.95e+03 [4.59e+03, 6.13e+03] (n 4) | 4.76e+03 [3.97e+03, 6.11e+03] (n 4) |
| whole streams read | 10.5 [8, 11] (n 4) | 8 [7, 11] (n 4) |

### ordered scans of rows alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| first page s, median | 0.95 [0.928, 1.06] (n 4) | 1.06 [1.02, 1.06] (n 4) |
| rows a second | 4.32e+03 [3.95e+03, 4.68e+03] (n 4) | 3.51e+03 [2.99e+03, 4.56e+03] (n 4) |
| whole streams read | 7.5 [7, 8] (n 4) | 6 [5, 8] (n 4) |

### scan pace beside the cell's ordered read of entries

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 6.69 [6.62, 8.05] (n 4) | 7.12 [7.04, 7.21] (n 4) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 0.854 [0.619, 1.3] (n 4) | 1.25 [0.998, 1.41] (n 4) |
| europa: device scan busy 120 to 300 s, ms a second (share 75) | 0.905 [0.769, 1.08] (n 4) | 1.49 [1.22, 1.71] (n 4) |
| europa: device scan busy, ms a second (share 75) | 0.928 [0.69, 1.05] (n 4) | 1.34 [1.17, 1.56] (n 4) |
| europa: of them taught, a second | 2.14 [1.85, 2.62] (n 4) | none |
| europa: pages' takes waited, s | 0.00102 [0, 0.0873] (n 4) | 0 [0, 0.103] (n 4) |
| europa: reads taken for wakes, a second | 2.38 [2.12, 2.91] (n 4) | none |
| hyperion: cost a byte learned by the end, ns | 231 [151, 278] (n 4) | 197 [147, 221] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 55.2 [43.9, 66.9] (n 4) | 43.8 [40, 53.8] (n 4) |
| hyperion: device scan busy 120 to 300 s, ms a second (share 75) | 51.5 [35.9, 61.4] (n 4) | 45.3 [38.1, 50.8] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 52.8 [38.5, 62.7] (n 4) | 44.6 [39.1, 52.1] (n 4) |
| hyperion: of them taught, a second | 1.38 [0.847, 1.61] (n 4) | none |
| hyperion: pages' takes waited, s | 140 [81.2, 185] (n 4) | 92.7 [72.7, 120] (n 4) |
| hyperion: reads taken for wakes, a second | 1.9 [1.18, 2.28] (n 4) | none |
| titan: cost a byte learned by the end, ns | 272 [176, 300] (n 3) | 218 [156, 265] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 64 [41.9, 68.8] (n 3) | 62.5 [53.7, 64.6] (n 4) |
| titan: device scan busy 120 to 300 s, ms a second (share 75) | 49.3 [36.9, 60.8] (n 4) | 47 [42.2, 57] (n 4) |
| titan: device scan busy, ms a second (share 75) | 59.3 [39.1, 63.1] (n 3) | 54.5 [48, 60.2] (n 4) |
| titan: of them taught, a second | 1.01 [0.938, 1.35] (n 3) | none |
| titan: pages' takes waited, s | 186 [73.2, 197] (n 3) | 126 [104, 140] (n 4) |
| titan: reads taken for wakes, a second | 1.3 [1.29, 1.96] (n 3) | none |

### scan pace beside the cell's ordered read of rows

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 1.34 [1.26, 1.41] (n 4) | 1.36 [1.31, 1.66] (n 4) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 0.411 [0, 0.888] (n 4) | 1.63 [0.81, 2.36] (n 4) |
| europa: device scan busy 120 to 300 s, ms a second (share 75) | 1.16 [0.56, 1.42] (n 4) | 1.75 [0, 2.66] (n 4) |
| europa: device scan busy, ms a second (share 75) | 0.867 [0.712, 1.02] (n 4) | 1.43 [0.686, 2.27] (n 4) |
| europa: of them taught, a second | 0.000758 [0.000758, 0.00152] (n 4) | none |
| europa: pages' takes waited, s | 2.46 [1.21, 2.75] (n 4) | 6.24 [0.862, 14.8] (n 4) |
| europa: reads taken for wakes, a second | 1.33 [1.04, 1.58] (n 4) | none |
| hyperion: cost a byte learned by the end, ns | 23.8 [12.5, 35.6] (n 4) | 26.9 [22.3, 35.8] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 33.1 [13.3, 41.3] (n 4) | 33.6 [24.2, 45] (n 4) |
| hyperion: device scan busy 120 to 300 s, ms a second (share 75) | 37.3 [35, 48] (n 4) | 27 [15.5, 34.9] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 33.4 [28.4, 39.9] (n 4) | 25.6 [24.9, 39.2] (n 4) |
| hyperion: of them taught, a second | 2.33 [1.89, 15.6] (n 4) | none |
| hyperion: pages' takes waited, s | 552 [458, 703] (n 4) | 417 [404, 628] (n 4) |
| hyperion: reads taken for wakes, a second | 6.49 [4.81, 30.5] (n 4) | none |
| titan: cost a byte learned by the end, ns | 38.9 [11.9, 41.8] (n 4) | 31.8 [28.4, 34.1] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 26.7 [19.4, 45.1] (n 4) | 30.4 [23.7, 40.9] (n 4) |
| titan: device scan busy 120 to 300 s, ms a second (share 75) | 41.1 [31.9, 44.2] (n 4) | 50.2 [44.6, 61.6] (n 4) |
| titan: device scan busy, ms a second (share 75) | 35.8 [27.3, 41.5] (n 4) | 44.1 [31, 45.1] (n 4) |
| titan: of them taught, a second | 3.99 [3.28, 5.17] (n 4) | none |
| titan: pages' takes waited, s | 594 [443, 687] (n 4) | 722 [503, 741] (n 4) |
| titan: reads taken for wakes, a second | 9.24 [7.86, 10.7] (n 4) | none |

### scan pace, ordered scans of entries alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 6.44 [6.34, 6.64] (n 4) | 6.77 [6.64, 6.92] (n 4) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 8.19 [4.88, 9.4] (n 4) | 6.88 [5.82, 10.5] (n 4) |
| europa: device scan busy, ms a second (share 75) | 8.19 [4.88, 9.31] (n 4) | 6.82 [5.82, 10.5] (n 4) |
| europa: of them taught, a second | 0.733 [0.449, 1.07] (n 4) | none |
| europa: pages' takes waited, s | 0.0402 [0, 0.158] (n 4) | 0.0439 [0.00609, 0.0776] (n 4) |
| europa: reads taken for wakes, a second | 1.67 [1.11, 1.71] (n 4) | none |
| hyperion: cost a byte learned by the end, ns | 29.6 [22.9, 30.3] (n 4) | 30.7 [28.2, 33.7] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 59 [55.6, 63.3] (n 4) | 52.3 [49.1, 57.3] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 59.2 [55.6, 62.3] (n 4) | 52.3 [49.1, 57.2] (n 4) |
| hyperion: of them taught, a second | 0.67 [0.533, 0.914] (n 4) | none |
| hyperion: pages' takes waited, s | 37.1 [36.1, 43.7] (n 4) | 33.6 [29.5, 43.2] (n 4) |
| hyperion: reads taken for wakes, a second | 1.32 [0.866, 1.44] (n 4) | none |
| titan: cost a byte learned by the end, ns | 29.4 [25.4, 31.6] (n 4) | 31.4 [28.8, 31.9] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 54.4 [50.1, 55] (n 4) | 56 [48.5, 57.6] (n 4) |
| titan: device scan busy, ms a second (share 75) | 54.1 [50.6, 54.9] (n 4) | 56 [48.7, 57.5] (n 4) |
| titan: of them taught, a second | 0.828 [0.624, 1.3] (n 4) | none |
| titan: pages' takes waited, s | 30.8 [25.9, 36.1] (n 4) | 35.9 [30.3, 44.5] (n 4) |
| titan: reads taken for wakes, a second | 1.37 [1.27, 1.77] (n 4) | none |

### scan pace, ordered scans of entries alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 6.29 [6.28, 6.42] (n 4) | 6.67 [6.51, 6.79] (n 3) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 7.46 [4.63, 10.2] (n 4) | 6.97 [6.43, 7.72] (n 3) |
| europa: device scan busy, ms a second (share 75) | 7.46 [4.63, 10.2] (n 4) | 6.97 [6.43, 7.72] (n 3) |
| europa: of them taught, a second | 0.66 [0.567, 0.83] (n 4) | none |
| europa: pages' takes waited, s | 0.0172 [0.00711, 0.0662] (n 4) | 0.076 [0.00203, 0.159] (n 3) |
| europa: reads taken for wakes, a second | 1.38 [1.24, 1.53] (n 4) | none |
| hyperion: cost a byte learned by the end, ns | 27.7 [24.8, 29.1] (n 3) | 31 [27.8, 33.1] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 61.1 [54.2, 63.2] (n 3) | 55 [51.2, 58.2] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 61.1 [54.2, 63.2] (n 3) | 55 [51.2, 58.2] (n 4) |
| hyperion: of them taught, a second | 0.508 [0.381, 0.897] (n 3) | none |
| hyperion: pages' takes waited, s | 38.4 [31.4, 45.2] (n 3) | 35.6 [27.9, 42.7] (n 4) |
| hyperion: reads taken for wakes, a second | 1.06 [0.838, 1.41] (n 3) | none |
| titan: cost a byte learned by the end, ns | 27.2 [25.6, 31.4] (n 4) | 29.4 [25.7, 34.8] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 55.6 [50, 58.4] (n 4) | 54.2 [49.5, 58] (n 4) |
| titan: device scan busy, ms a second (share 75) | 55.6 [50, 58.4] (n 4) | 54.2 [49.5, 58] (n 4) |
| titan: of them taught, a second | 0.758 [0.466, 1.23] (n 4) | none |
| titan: pages' takes waited, s | 31.3 [25.4, 41.9] (n 4) | 35.1 [29.3, 37.7] (n 4) |
| titan: reads taken for wakes, a second | 1.35 [0.991, 1.78] (n 4) | none |

### scan pace, ordered scans of rows alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 1.19 [1.16, 1.83] (n 4) | 1.26 [1.21, 1.31] (n 4) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 5.97 [4, 7.3] (n 4) | 8.18 [6, 12.2] (n 4) |
| europa: device scan busy, ms a second (share 75) | 5.94 [4.05, 7.25] (n 4) | 8.05 [6.12, 12.2] (n 4) |
| europa: of them taught, a second | 0 [0, 0] (n 4) | none |
| europa: pages' takes waited, s | 1.44 [0.431, 2.74] (n 4) | 3.24 [1.37, 5.84] (n 4) |
| europa: reads taken for wakes, a second | 10.3 [5.82, 11.2] (n 4) | none |
| hyperion: cost a byte learned by the end, ns | 5.72 [5.57, 7.84] (n 4) | 9.94 [6.52, 40.5] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 52.2 [38.8, 57.5] (n 4) | 39.6 [34.6, 60.1] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 52.3 [38.8, 57.6] (n 4) | 39.3 [34.7, 59.5] (n 4) |
| hyperion: of them taught, a second | 0 [0, 0.00832] (n 4) | none |
| hyperion: pages' takes waited, s | 54.9 [42.8, 72.4] (n 4) | 53.2 [45.4, 83.7] (n 4) |
| hyperion: reads taken for wakes, a second | 10.1 [5.69, 12.4] (n 4) | none |
| titan: cost a byte learned by the end, ns | 5.6 [5.56, 5.72] (n 4) | 6.21 [5.67, 9.53] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 52.7 [45, 59] (n 4) | 43.9 [21, 49.1] (n 4) |
| titan: device scan busy, ms a second (share 75) | 52.8 [44.2, 59.1] (n 4) | 44.2 [21.9, 48.8] (n 4) |
| titan: of them taught, a second | 0 [0, 0] (n 4) | none |
| titan: pages' takes waited, s | 59.2 [41.2, 72.2] (n 4) | 59.6 [29.4, 69.9] (n 4) |
| titan: reads taken for wakes, a second | 13 [7.98, 13.8] (n 4) | none |

### scan pace, ordered scans of rows alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 1.18 [1.17, 1.2] (n 4) | 1.25 [1.23, 1.26] (n 4) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 4.87 [2.94, 8.43] (n 4) | 4.63 [2.28, 9.62] (n 4) |
| europa: device scan busy, ms a second (share 75) | 4.79 [2.97, 8.29] (n 4) | 4.61 [2.25, 9.55] (n 4) |
| europa: of them taught, a second | 0 [0, 0] (n 4) | none |
| europa: pages' takes waited, s | 0.726 [0.223, 1.98] (n 4) | 0.563 [0.262, 5.03] (n 4) |
| europa: reads taken for wakes, a second | 8.81 [6.27, 14] (n 4) | none |
| hyperion: cost a byte learned by the end, ns | 5.56 [5.45, 6.63] (n 4) | 9.21 [7.75, 10.7] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 46.1 [37.8, 65.5] (n 4) | 49 [28.5, 56.1] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 45.6 [37.9, 65.2] (n 4) | 48.9 [28.7, 55.7] (n 4) |
| hyperion: of them taught, a second | 0 [0, 0] (n 4) | none |
| hyperion: pages' takes waited, s | 60.1 [41.6, 92.5] (n 4) | 69.6 [37.9, 77.6] (n 4) |
| hyperion: reads taken for wakes, a second | 8.2 [6.41, 9.35] (n 4) | none |
| titan: cost a byte learned by the end, ns | 6.92 [5.61, 8.49] (n 4) | 7.54 [5.91, 8.51] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 46.1 [28.7, 59.5] (n 4) | 35.8 [26, 55] (n 4) |
| titan: device scan busy, ms a second (share 75) | 46.6 [29.3, 59.5] (n 4) | 35.9 [26.6, 55] (n 4) |
| titan: of them taught, a second | 0 [0, 0] (n 4) | none |
| titan: pages' takes waited, s | 56.1 [25.1, 75.9] (n 4) | 47.7 [35.7, 81] (n 4) |
| titan: reads taken for wakes, a second | 9 [8.04, 9.22] (n 4) | none |

### who answered ordered scans of entries alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 0 [0, 0] (n 4) | 154 [17, 195] (n 4) |
| europa: pages answered | 4.52e+03 [2.86e+03, 5.17e+03] (n 4) | 3.71e+03 [3.19e+03, 5.78e+03] (n 4) |
| europa: share of the pages | 0.248 [0.188, 0.28] (n 4) | 0.239 [0.208, 0.312] (n 4) |
| hyperion: pages a leader's copy answered | 0 [0, 0] (n 4) | 8 [0, 17] (n 4) |
| hyperion: pages answered | 7.09e+03 [6.2e+03, 7.32e+03] (n 4) | 5.94e+03 [5.5e+03, 6.28e+03] (n 4) |
| hyperion: share of the pages | 0.398 [0.372, 0.421] (n 4) | 0.371 [0.322, 0.402] (n 4) |
| titan: pages a leader's copy answered | 0 [0, 0] (n 4) | 16 [0, 51] (n 4) |
| titan: pages answered | 6.25e+03 [6.05e+03, 6.61e+03] (n 4) | 6.28e+03 [5.48e+03, 6.78e+03] (n 4) |
| titan: share of the pages | 0.348 [0.347, 0.402] (n 4) | 0.387 [0.351, 0.41] (n 4) |

### who answered ordered scans of entries alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 0 [0, 0] (n 4) | 81 [49, 163] (n 4) |
| europa: pages answered | 4.32e+03 [2.74e+03, 6.05e+03] (n 4) | 4.02e+03 [3.56e+03, 5.35e+03] (n 4) |
| europa: share of the pages | 0.247 [0.178, 0.298] (n 4) | 0.251 [0.222, 0.296] (n 4) |
| hyperion: pages a leader's copy answered | 0 [0, 0] (n 4) | 8 [0, 17] (n 4) |
| hyperion: pages answered | 6.94e+03 [6.16e+03, 7.39e+03] (n 4) | 6.18e+03 [6.09e+03, 6.26e+03] (n 4) |
| hyperion: share of the pages | 0.389 [0.364, 0.419] (n 4) | 0.386 [0.337, 0.391] (n 4) |
| titan: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 17] (n 4) |
| titan: pages answered | 6.43e+03 [6e+03, 6.84e+03] (n 4) | 6.11e+03 [5.64e+03, 6.65e+03] (n 4) |
| titan: share of the pages | 0.354 [0.337, 0.421] (n 4) | 0.367 [0.36, 0.388] (n 4) |

### who answered ordered scans of rows alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| europa: pages answered | 185 [150, 224] (n 4) | 194 [138, 346] (n 4) |
| europa: share of the pages | 0.267 [0.226, 0.293] (n 4) | 0.33 [0.267, 0.454] (n 4) |
| hyperion: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| hyperion: pages answered | 263 [176, 319] (n 4) | 193 [145, 320] (n 4) |
| hyperion: share of the pages | 0.354 [0.309, 0.418] (n 4) | 0.305 [0.29, 0.478] (n 4) |
| titan: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| titan: pages answered | 252 [221, 327] (n 4) | 197 [114, 214] (n 4) |
| titan: share of the pages | 0.385 [0.289, 0.453] (n 4) | 0.328 [0.17, 0.414] (n 4) |

### who answered ordered scans of rows alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| europa: pages answered | 119 [72, 204] (n 4) | 109 [51, 227] (n 4) |
| europa: share of the pages | 0.219 [0.146, 0.349] (n 4) | 0.248 [0.136, 0.4] (n 4) |
| hyperion: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| hyperion: pages answered | 208 [175, 292] (n 4) | 192 [109, 244] (n 4) |
| hyperion: share of the pages | 0.378 [0.32, 0.568] (n 4) | 0.428 [0.248, 0.523] (n 4) |
| titan: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| titan: pages answered | 199 [120, 245] (n 4) | 136 [97, 222] (n 4) |
| titan: share of the pages | 0.345 [0.233, 0.498] (n 4) | 0.334 [0.171, 0.505] (n 4) |

### who answered the cell's ordered read of entries

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 0 [0, 0] (n 4) | 24.5 [0, 49] (n 4) |
| europa: pages answered | 1.06e+03 [816, 1.12e+03] (n 4) | 1.19e+03 [1.02e+03, 1.34e+03] (n 4) |
| europa: share of the pages | 0.244 [0.188, 0.258] (n 4) | 0.273 [0.234, 0.308] (n 4) |
| hyperion: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 16] (n 4) |
| hyperion: pages answered | 1.81e+03 [1.55e+03, 1.87e+03] (n 4) | 1.56e+03 [1.22e+03, 1.7e+03] (n 4) |
| hyperion: share of the pages | 0.416 [0.355, 0.43] (n 4) | 0.358 [0.281, 0.391] (n 4) |
| titan: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 16] (n 4) |
| titan: pages answered | 1.58e+03 [1.36e+03, 1.78e+03] (n 4) | 1.67e+03 [1.51e+03, 1.79e+03] (n 4) |
| titan: share of the pages | 0.363 [0.312, 0.41] (n 4) | 0.383 [0.348, 0.411] (n 4) |

### who answered the cell's ordered read of rows

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| europa: pages answered | 210 [175, 247] (n 4) | 338 [160, 531] (n 4) |
| europa: share of the pages | 0.153 [0.135, 0.179] (n 4) | 0.229 [0.124, 0.322] (n 4) |
| hyperion: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| hyperion: pages answered | 561 [456, 681] (n 4) | 411 [403, 619] (n 4) |
| hyperion: share of the pages | 0.407 [0.333, 0.526] (n 4) | 0.301 [0.251, 0.407] (n 4) |
| titan: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| titan: pages answered | 602 [439, 678] (n 4) | 714 [499, 731] (n 4) |
| titan: share of the pages | 0.436 [0.339, 0.496] (n 4) | 0.474 [0.328, 0.56] (n 4) |

### The predictions

| Prediction | Held |
| --- | --- |
| 8. W7's read clause beside an ordered read of entries, the ratio 0.95 to 1.05 (3.1710000000000003 against 3.135, 1.0077482500966006) | yes |
| 9. W7's insert clause beside it (32.447 against 32.831) | yes |
| 10. both W7 clauses beside whole rows (reads 0.956 against 0.827, inserts 34.959 against 32.607) | no |
| 11. no Resident eviction pass in a capture with an ordered read | yes |
| 12. every stream's every sequence once beside entries; rows 700 to 3,500 a second beside the cell (806.7412423922938), cut at 1,200 s | yes |
| 13. alone within 0.80 to 1.25 of after a restart (entries 143822.5 and 140135.13333333333, rows 5954.4 and 4317.7); entries 30,000 to 150,000, rows 2,000 to 10,000 a second | no |
| criterion 5. whole rows alone after a restart past the first run's 1,315.2 a second (4317.7) | yes |
| 14. no scan step past 100 us on its own cpu beside an ordered read ([('entries', 'captures', 0.0), ('entries', 'encodes', 0.0), ('entries', 'indexes', 35.5), ('rows', 'captures', 0.5), ('rows', 'encodes', 0.0), ('rows', 'indexes', 3.0)]) | no |
| 16. no member's scans busy past 80 ms a second in a read's first 120 s or the 180 s after ([('entries', 'europa', '0 to 120 s', 0.8543824555763134), ('entries', 'titan', '0 to 120 s', 64.00670915511154), ('entries', 'hyperion', '0 to 120 s', 55.239067943451005), ('entries', 'europa', '120 to 300 s', 0.9049404725022674), ('entries', 'titan', '120 to 300 s', 49.33771125034726), ('entries', 'hyperion', '120 to 300 s', 51.53096943601874), ('rows', 'europa', '0 to 120 s', 0.41124802264590793), ('rows', 'titan', '0 to 120 s', 26.673950164619004), ('rows', 'hyperion', '0 to 120 s', 33.071264546591834), ('rows', 'europa', '120 to 300 s', 1.1561717609812368), ('rows', 'titan', '120 to 300 s', 41.09083334920147), ('rows', 'hyperion', '120 to 300 s', 37.27116985822174)]) | yes |