# M27's exit again, its side cluster: 4 rounds, 64 streams of 65536 sequences

### cell alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| insert p99 ms | 32.5 [32.1, 33.1] (n 4) | 32.3 [31.6, 32.9] (n 4) |
| inserts a second | 1.7e+03 [1.68e+03, 1.75e+03] (n 4) | 1.72e+03 [1.7e+03, 1.74e+03] (n 4) |
| read p99 ms | 4.11 [3.66, 4.47] (n 4) | 3.58 [3.53, 3.6] (n 4) |
| reads a second | 1.7e+03 [1.68e+03, 1.75e+03] (n 4) | 1.72e+03 [1.7e+03, 1.74e+03] (n 4) |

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
| entries a second during | 1.83e+04 [1.64e+04, 1.87e+04] (n 4) | 1.33e+05 [1.31e+05, 1.4e+05] (n 4) |
| entries handed out | 4.19e+06 [4.19e+06, 4.19e+06] (n 4) | 4.19e+06 [4.19e+06, 4.19e+06] (n 4) |
| every stream's every sequence once (1 yes) | 1 [1, 1] (n 4) | 1 [1, 1] (n 4) |
| indexes steps in the capture | 9.51e+04 [9.26e+04, 9.64e+04] (n 4) | none |
| indexes steps past 100 us by the wall | 895 [476, 1.02e+03] (n 4) | none |
| indexes steps past 100 us on their own cpu | 742 [392, 907] (n 4) | none |
| insert p99 during / before | 1.04 [1.02, 1.06] (n 4) | 1.04 [1.03, 1.05] (n 4) |
| insert p99 during / mean of before and after | 1.04 [1.03, 1.04] (n 4) | 1.02 [1, 1.04] (n 4) |
| insert p99 ms after | 31.7 [31.2, 32.3] (n 4) | 33.3 [31.4, 34] (n 4) |
| insert p99 ms before | 31.8 [31, 32] (n 4) | 31.9 [31.4, 32.3] (n 4) |
| insert p99 ms during | 32.8 [32.6, 33.5] (n 4) | 33.1 [33, 33.2] (n 4) |
| insert p99 within W7's budget (1 yes) | 1 [1, 1] (n 4) | 1 [1, 1] (n 4) |
| inserts a second before | 1.74e+03 [1.73e+03, 1.77e+03] (n 4) | 1.73e+03 [1.71e+03, 1.75e+03] (n 4) |
| inserts a second during | 1.71e+03 [1.7e+03, 1.72e+03] (n 4) | 1.7e+03 [1.69e+03, 1.7e+03] (n 4) |
| read p99 during / before | 1.04 [0.985, 1.08] (n 4) | 1 [0.997, 1.04] (n 4) |
| read p99 during / mean of before and after | 1.1 [1.04, 1.12] (n 4) | 0.953 [0.938, 0.959] (n 4) |
| read p99 ms after | 2.83 [2.7, 3.07] (n 4) | 3.38 [3.29, 3.4] (n 4) |
| read p99 ms before | 3.14 [3, 3.42] (n 4) | 3.01 [2.91, 3.04] (n 4) |
| read p99 ms during | 3.27 [3.22, 3.37] (n 4) | 3.03 [2.98, 3.03] (n 4) |
| read p99 within W7's budget (1 yes) | 1 [1, 1] (n 4) | 1 [1, 1] (n 4) |
| reads a second before | 1.72e+03 [1.72e+03, 1.76e+03] (n 4) | 1.71e+03 [1.68e+03, 1.73e+03] (n 4) |
| reads a second during | 1.72e+03 [1.71e+03, 1.72e+03] (n 4) | 1.71e+03 [1.71e+03, 1.72e+03] (n 4) |
| scan longest step us in the capture | 590 [443, 3.3e+03] (n 4) | 0 [0, 0] (n 4) |
| scan steps past 1 ms in the capture | 0 [0, 2] (n 4) | 0 [0, 0] (n 4) |
| scan steps past 100 us in the capture | 904 [479, 1.04e+03] (n 4) | 0 [0, 0] (n 4) |
| streams read | 1 [1, 1] (n 4) | 1 [1, 1] (n 4) |
| whole read s | 229 [223, 255] (n 4) | 30.8 [29.6, 31.4] (n 4) |

### cell beside an ordered read of every stream's rows

| Figure | Rounds | The first run |
| --- | --- | --- |
| Resident evictions in the capture | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| captures steps in the capture | 3.37e+04 [2.76e+04, 4.02e+04] (n 4) | 2.59e+05 [2.37e+05, 3.28e+05] (n 4) |
| captures steps past 100 us by the wall | 0 [0, 1] (n 4) | 7.5 [5, 10] (n 4) |
| captures steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 1.5 [1, 4] (n 4) |
| encodes steps in the capture | 150 [106, 175] (n 4) | 30 [24, 35] (n 4) |
| encodes steps past 100 us by the wall | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| every stream's every sequence once (1 yes) | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| indexes steps in the capture | 4.7e+04 [3.9e+04, 5.57e+04] (n 4) | none |
| indexes steps past 100 us by the wall | 17 [10, 29] (n 4) | none |
| indexes steps past 100 us on their own cpu | 10 [3, 19] (n 4) | none |
| insert p99 during / before | 1.03 [1.01, 1.07] (n 4) | 0.939 [0.9, 0.952] (n 4) |
| insert p99 ms after | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| insert p99 ms before | 33.3 [32.1, 34.4] (n 4) | 36.4 [35.8, 37.8] (n 4) |
| insert p99 ms during | 34.5 [33.9, 34.7] (n 4) | 34.1 [34, 34.2] (n 4) |
| insert p99 within W7's budget (1 yes) | 1 [1, 1] (n 4) | 1 [1, 1] (n 4) |
| inserts a second before | 1.73e+03 [1.7e+03, 1.74e+03] (n 4) | 1.61e+03 [1.57e+03, 1.63e+03] (n 4) |
| inserts a second during | 1.7e+03 [1.68e+03, 1.71e+03] (n 4) | 1.66e+03 [1.6e+03, 1.69e+03] (n 4) |
| read p99 during / before | 1.19 [1.11, 1.26] (n 4) | 1.67 [1.41, 1.7] (n 4) |
| read p99 ms after | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| read p99 ms after its first 300 s, median of its seconds | 0.875 [0.862, 0.96] (n 4) | 0.923 [0.889, 0.957] (n 4) |
| read p99 ms before | 0.834 [0.764, 0.87] (n 4) | 0.84 [0.829, 1.01] (n 4) |
| read p99 ms during | 0.962 [0.948, 1.04] (n 4) | 1.41 [1.39, 1.43] (n 4) |
| read p99 ms in the read's first 300 s, median of its seconds | 0.842 [0.792, 0.905] (n 4) | 2.96 [2.95, 2.99] (n 4) |
| read p99 within W7's budget (1 yes) | 0 [0, 1] (n 4) | 0 [0, 0] (n 4) |
| reads a second before | 1.71e+03 [1.68e+03, 1.71e+03] (n 4) | 1.59e+03 [1.56e+03, 1.61e+03] (n 4) |
| reads a second during | 1.7e+03 [1.68e+03, 1.71e+03] (n 4) | 1.66e+03 [1.61e+03, 1.69e+03] (n 4) |
| rows a second during | 891 [733, 1.06e+03] (n 4) | 210 [196, 257] (n 4) |
| rows handed out | 1.07e+06 [8.81e+05, 1.27e+06] (n 4) | 2.58e+05 [2.36e+05, 3.28e+05] (n 4) |
| scan longest step us in the capture | 590 [443, 3.3e+03] (n 4) | 196 [161, 249] (n 4) |
| scan steps past 1 ms in the capture | 0 [0, 2] (n 4) | 0 [0, 0] (n 4) |
| scan steps past 100 us in the capture | 920 [491, 1.07e+03] (n 4) | 7.5 [5, 10] (n 4) |
| streams read | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |

### ordered scans alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| captures steps in the capture | 1.81e+04 [1.51e+04, 2.34e+04] (n 4) | 808 [289, 2.18e+03] (n 4) |
| captures steps past 100 us by the wall | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| captures steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps in the capture | 2.53e+03 [1.12e+03, 4.81e+03] (n 4) | 0 [0, 0] (n 4) |
| encodes steps past 100 us by the wall | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| indexes steps in the capture | 2.9e+05 [2.84e+05, 3.39e+05] (n 4) | none |
| indexes steps past 100 us by the wall | 2.09e+03 [1.8e+03, 2.78e+03] (n 4) | none |
| indexes steps past 100 us on their own cpu | 2.03e+03 [1.77e+03, 2.71e+03] (n 4) | none |

### ordered scans alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| captures steps in the capture | 1.33e+04 [1.13e+04, 1.75e+04] (n 4) | 1.59e+05 [1.32e+05, 1.94e+05] (n 4) |
| captures steps past 100 us by the wall | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| captures steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps in the capture | 36.5 [29, 43] (n 4) | 15.5 [9, 18] (n 4) |
| encodes steps past 100 us by the wall | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| indexes steps in the capture | 2.93e+05 [2.88e+05, 3.19e+05] (n 4) | none |
| indexes steps past 100 us by the wall | 1.56e+03 [1.22e+03, 1.78e+03] (n 4) | none |
| indexes steps past 100 us on their own cpu | 1.52e+03 [1.19e+03, 1.75e+03] (n 4) | none |

### ordered scans of entries alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| entries a second | 1.24e+05 [1.23e+05, 1.49e+05] (n 4) | 429 [395, 634] (n 4) |
| first page s, median | 0.0225 [0.0212, 0.023] (n 4) | 4.25 [2.91, 6.59] (n 4) |
| whole streams read | 227 [225, 272] (n 4) | 0 [0, 1] (n 4) |

### ordered scans of entries alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| entries a second | 1.3e+05 [1.26e+05, 1.45e+05] (n 4) | 2.85e+05 [2.76e+05, 3e+05] (n 4) |
| first page s, median | 0.0214 [0.0202, 0.0234] (n 4) | 0.00557 [0.00551, 0.00598] (n 4) |
| whole streams read | 238 [230, 266] (n 4) | 520 [506, 548] (n 4) |

### ordered scans of rows alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| first page s, median | 0.969 [0.88, 1.01] (n 4) | 120 [120, 120] (n 4) |
| rows a second | 4.76e+03 [3.97e+03, 6.11e+03] (n 4) | 2.13 [2.13, 2.13] (n 4) |
| whole streams read | 8 [7, 11] (n 4) | 0 [0, 0] (n 4) |

### ordered scans of rows alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| first page s, median | 1.06 [1.02, 1.06] (n 4) | 7.07 [3.26, 7.5] (n 4) |
| rows a second | 3.51e+03 [2.99e+03, 4.56e+03] (n 4) | 1.32e+03 [1.09e+03, 1.61e+03] (n 4) |
| whole streams read | 6 [5, 8] (n 4) | 2 [2, 2] (n 4) |

### scan pace beside the cell's ordered read of entries

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 7.12 [7.04, 7.21] (n 4) | 0 [0, 0] (n 4) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 1.25 [0.998, 1.41] (n 4) | 0 [0, 0] (n 4) |
| europa: device scan busy 120 to 300 s, ms a second (share 75) | 1.49 [1.22, 1.71] (n 4) | none |
| europa: device scan busy, ms a second (share 75) | 1.34 [1.17, 1.56] (n 4) | 0 [0, 0] (n 4) |
| europa: pages' takes waited, s | 0 [0, 0.103] (n 4) | 0 [0, 0.00102] (n 4) |
| hyperion: cost a byte learned by the end, ns | 197 [147, 221] (n 4) | 0 [0, 0] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 43.8 [40, 53.8] (n 4) | 0 [0, 0] (n 4) |
| hyperion: device scan busy 120 to 300 s, ms a second (share 75) | 45.3 [38.1, 50.8] (n 4) | none |
| hyperion: device scan busy, ms a second (share 75) | 44.6 [39.1, 52.1] (n 4) | 0 [0, 0] (n 4) |
| hyperion: pages' takes waited, s | 92.7 [72.7, 120] (n 4) | 0.000521 [0, 0.00428] (n 4) |
| titan: cost a byte learned by the end, ns | 218 [156, 265] (n 4) | 0 [0, 0] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 62.5 [53.7, 64.6] (n 4) | 0 [0, 0] (n 4) |
| titan: device scan busy 120 to 300 s, ms a second (share 75) | 47 [42.2, 57] (n 4) | none |
| titan: device scan busy, ms a second (share 75) | 54.5 [48, 60.2] (n 4) | 0 [0, 0] (n 4) |
| titan: pages' takes waited, s | 126 [104, 140] (n 4) | 0.0021 [0, 0.00523] (n 4) |

### scan pace beside the cell's ordered read of rows

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 1.36 [1.31, 1.66] (n 4) | 85.7 [47.9, 98.3] (n 4) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 1.63 [0.81, 2.36] (n 4) | 4.6 [2.01, 9.67] (n 4) |
| europa: device scan busy 120 to 300 s, ms a second (share 75) | 1.75 [0, 2.66] (n 4) | 1.06 [0.847, 4.76] (n 4) |
| europa: device scan busy, ms a second (share 75) | 1.43 [0.686, 2.27] (n 4) | 0.91 [0.69, 2.38] (n 4) |
| europa: pages' takes waited, s | 6.24 [0.862, 14.8] (n 4) | 3.64 [0.484, 25] (n 4) |
| hyperion: cost a byte learned by the end, ns | 26.9 [22.3, 35.8] (n 4) | 6.34e+03 [6.09e+03, 7.32e+03] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 33.6 [24.2, 45] (n 4) | 223 [78, 267] (n 4) |
| hyperion: device scan busy 120 to 300 s, ms a second (share 75) | 27 [15.5, 34.9] (n 4) | 52.1 [32.9, 70.7] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 25.6 [24.9, 39.2] (n 4) | 71.2 [51, 86.3] (n 4) |
| hyperion: pages' takes waited, s | 417 [404, 628] (n 4) | 601 [430, 916] (n 4) |
| titan: cost a byte learned by the end, ns | 31.8 [28.4, 34.1] (n 4) | 5.43e+03 [3.03e+03, 6.2e+03] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 30.4 [23.7, 40.9] (n 4) | 329 [269, 377] (n 4) |
| titan: device scan busy 120 to 300 s, ms a second (share 75) | 50.2 [44.6, 61.6] (n 4) | 88.2 [33.8, 98.8] (n 4) |
| titan: device scan busy, ms a second (share 75) | 44.1 [31, 45.1] (n 4) | 61.3 [46.6, 69.6] (n 4) |
| titan: pages' takes waited, s | 722 [503, 741] (n 4) | 495 [124, 637] (n 4) |

### scan pace, ordered scans of entries alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 6.77 [6.64, 6.92] (n 4) | 85.7 [47.9, 98.3] (n 4) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 6.88 [5.82, 10.5] (n 4) | 0 [0, 0] (n 4) |
| europa: device scan busy, ms a second (share 75) | 6.82 [5.82, 10.5] (n 4) | 0 [0, 0] (n 4) |
| europa: pages' takes waited, s | 0.0439 [0.00609, 0.0776] (n 4) | 0 [0, 0] (n 4) |
| hyperion: cost a byte learned by the end, ns | 30.7 [28.2, 33.7] (n 4) | 6.34e+03 [6.09e+03, 7.32e+03] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 52.3 [49.1, 57.3] (n 4) | 0 [0, 0] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 52.3 [49.1, 57.2] (n 4) | 0 [0, 0] (n 4) |
| hyperion: pages' takes waited, s | 33.6 [29.5, 43.2] (n 4) | 76.3 [50.1, 83.3] (n 4) |
| titan: cost a byte learned by the end, ns | 31.4 [28.8, 31.9] (n 4) | 5e+03 [3.03e+03, 5.65e+03] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 56 [48.5, 57.6] (n 4) | 0 [0, 0] (n 4) |
| titan: device scan busy, ms a second (share 75) | 56 [48.7, 57.5] (n 4) | 0 [0, 0] (n 4) |
| titan: pages' takes waited, s | 35.9 [30.3, 44.5] (n 4) | 44.6 [35.8, 68.2] (n 4) |

### scan pace, ordered scans of entries alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 6.67 [6.51, 6.79] (n 3) | 0 [0, 0] (n 4) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 6.97 [6.43, 7.72] (n 3) | 0 [0, 0] (n 4) |
| europa: device scan busy, ms a second (share 75) | 6.97 [6.43, 7.72] (n 3) | 0 [0, 0] (n 4) |
| europa: pages' takes waited, s | 0.076 [0.00203, 0.159] (n 3) | 0.00153 [0, 0.00711] (n 4) |
| hyperion: cost a byte learned by the end, ns | 31 [27.8, 33.1] (n 4) | 0 [0, 0] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 55 [51.2, 58.2] (n 4) | 0 [0, 0] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 55 [51.2, 58.2] (n 4) | 0 [0, 0] (n 4) |
| hyperion: pages' takes waited, s | 35.6 [27.9, 42.7] (n 4) | 0.0083 [0.00415, 0.0219] (n 4) |
| titan: cost a byte learned by the end, ns | 29.4 [25.7, 34.8] (n 4) | 0 [0, 0] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 54.2 [49.5, 58] (n 4) | 0 [0, 0] (n 4) |
| titan: device scan busy, ms a second (share 75) | 54.2 [49.5, 58] (n 4) | 0 [0, 0] (n 4) |
| titan: pages' takes waited, s | 35.1 [29.3, 37.7] (n 4) | 0.00312 [0, 0.00842] (n 4) |

### scan pace, ordered scans of rows alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 1.26 [1.21, 1.31] (n 4) | 75.2 [32, 122] (n 4) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 8.18 [6, 12.2] (n 4) | 0.0345 [0, 0.432] (n 4) |
| europa: device scan busy, ms a second (share 75) | 8.05 [6.12, 12.2] (n 4) | 0.0898 [0, 0.326] (n 4) |
| europa: pages' takes waited, s | 3.24 [1.37, 5.84] (n 4) | 1.8 [0, 2.76] (n 4) |
| hyperion: cost a byte learned by the end, ns | 9.94 [6.52, 40.5] (n 4) | 7.1e+03 [3.56e+03, 7.32e+03] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 39.6 [34.6, 60.1] (n 4) | 0.238 [0.21, 1.57] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 39.3 [34.7, 59.5] (n 4) | 0.16 [0.152, 2.04] (n 4) |
| hyperion: pages' takes waited, s | 53.2 [45.4, 83.7] (n 4) | 45 [30, 144] (n 4) |
| titan: cost a byte learned by the end, ns | 6.21 [5.67, 9.53] (n 4) | 2.24e+03 [1.89e+03, 4.58e+03] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 43.9 [21, 49.1] (n 4) | 2.52 [1.93, 3.17] (n 4) |
| titan: device scan busy, ms a second (share 75) | 44.2 [21.9, 48.8] (n 4) | 3.26 [2.42, 4.38] (n 4) |
| titan: pages' takes waited, s | 59.6 [29.4, 69.9] (n 4) | 177 [142, 181] (n 4) |

### scan pace, ordered scans of rows alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 1.25 [1.23, 1.26] (n 4) | 11.7 [4.21, 76.2] (n 4) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 4.63 [2.28, 9.62] (n 4) | 5.44 [3.1, 9.17] (n 4) |
| europa: device scan busy, ms a second (share 75) | 4.61 [2.25, 9.55] (n 4) | 5.35 [2.9, 9.21] (n 4) |
| europa: pages' takes waited, s | 0.563 [0.262, 5.03] (n 4) | 0.0384 [0, 0.581] (n 4) |
| hyperion: cost a byte learned by the end, ns | 9.21 [7.75, 10.7] (n 4) | 324 [88.8, 883] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 49 [28.5, 56.1] (n 4) | 83.1 [40.9, 112] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 48.9 [28.7, 55.7] (n 4) | 80.3 [41.4, 111] (n 4) |
| hyperion: pages' takes waited, s | 69.6 [37.9, 77.6] (n 4) | 70.8 [0.891, 105] (n 4) |
| titan: cost a byte learned by the end, ns | 7.54 [5.91, 8.51] (n 4) | 276 [61.2, 825] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 35.8 [26, 55] (n 4) | 73.8 [38.5, 98.7] (n 4) |
| titan: device scan busy, ms a second (share 75) | 35.9 [26.6, 55] (n 4) | 72.8 [37.3, 99.5] (n 4) |
| titan: pages' takes waited, s | 47.7 [35.7, 81] (n 4) | 25.1 [4.34, 100] (n 4) |

### who answered ordered scans of entries alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 154 [17, 195] (n 4) | 0 [0, 0] (n 4) |
| europa: pages answered | 3.71e+03 [3.19e+03, 5.78e+03] (n 4) | 201 [185, 297] (n 4) |
| europa: share of the pages | 0.239 [0.208, 0.312] (n 4) | 1 [1, 1] (n 4) |
| hyperion: pages a leader's copy answered | 8 [0, 17] (n 4) | none |
| hyperion: pages answered | 5.94e+03 [5.5e+03, 6.28e+03] (n 4) | none |
| hyperion: share of the pages | 0.371 [0.322, 0.402] (n 4) | none |
| titan: pages a leader's copy answered | 16 [0, 51] (n 4) | none |
| titan: pages answered | 6.28e+03 [5.48e+03, 6.78e+03] (n 4) | none |
| titan: share of the pages | 0.387 [0.351, 0.41] (n 4) | none |

### who answered ordered scans of entries alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 81 [49, 163] (n 4) | 0 [0, 0] (n 4) |
| europa: pages answered | 4.02e+03 [3.56e+03, 5.35e+03] (n 4) | 1.33e+05 [1.3e+05, 1.4e+05] (n 4) |
| europa: share of the pages | 0.251 [0.222, 0.296] (n 4) | 1 [1, 1] (n 4) |
| hyperion: pages a leader's copy answered | 8 [0, 17] (n 4) | none |
| hyperion: pages answered | 6.18e+03 [6.09e+03, 6.26e+03] (n 4) | none |
| hyperion: share of the pages | 0.386 [0.337, 0.391] (n 4) | none |
| titan: pages a leader's copy answered | 0 [0, 17] (n 4) | none |
| titan: pages answered | 6.11e+03 [5.64e+03, 6.65e+03] (n 4) | none |
| titan: share of the pages | 0.367 [0.36, 0.388] (n 4) | none |

### who answered ordered scans of rows alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| europa: pages answered | 194 [138, 346] (n 4) | 1 [1, 1] (n 4) |
| europa: share of the pages | 0.33 [0.267, 0.454] (n 4) | 1 [1, 1] (n 4) |
| hyperion: pages a leader's copy answered | 0 [0, 0] (n 4) | none |
| hyperion: pages answered | 193 [145, 320] (n 4) | none |
| hyperion: share of the pages | 0.305 [0.29, 0.478] (n 4) | none |
| titan: pages a leader's copy answered | 0 [0, 0] (n 4) | none |
| titan: pages answered | 197 [114, 214] (n 4) | none |
| titan: share of the pages | 0.328 [0.17, 0.414] (n 4) | none |

### who answered ordered scans of rows alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| europa: pages answered | 109 [51, 227] (n 4) | 616 [513, 756] (n 4) |
| europa: share of the pages | 0.248 [0.136, 0.4] (n 4) | 1 [1, 1] (n 4) |
| hyperion: pages a leader's copy answered | 0 [0, 0] (n 4) | none |
| hyperion: pages answered | 192 [109, 244] (n 4) | none |
| hyperion: share of the pages | 0.428 [0.248, 0.523] (n 4) | none |
| titan: pages a leader's copy answered | 0 [0, 0] (n 4) | none |
| titan: pages answered | 136 [97, 222] (n 4) | none |
| titan: share of the pages | 0.334 [0.171, 0.505] (n 4) | none |

### who answered the cell's ordered read of entries

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 24.5 [0, 49] (n 4) | 0 [0, 0] (n 4) |
| europa: pages answered | 1.19e+03 [1.02e+03, 1.34e+03] (n 4) | 1.64e+04 [1.64e+04, 1.64e+04] (n 4) |
| europa: share of the pages | 0.273 [0.234, 0.308] (n 4) | 1 [1, 1] (n 4) |
| hyperion: pages a leader's copy answered | 0 [0, 16] (n 4) | none |
| hyperion: pages answered | 1.56e+03 [1.22e+03, 1.7e+03] (n 4) | none |
| hyperion: share of the pages | 0.358 [0.281, 0.391] (n 4) | none |
| titan: pages a leader's copy answered | 0 [0, 16] (n 4) | none |
| titan: pages answered | 1.67e+03 [1.51e+03, 1.79e+03] (n 4) | none |
| titan: share of the pages | 0.383 [0.348, 0.411] (n 4) | none |

### who answered the cell's ordered read of rows

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| europa: pages answered | 338 [160, 531] (n 4) | 1.01e+03 [922, 1.28e+03] (n 4) |
| europa: share of the pages | 0.229 [0.124, 0.322] (n 4) | 1 [1, 1] (n 4) |
| hyperion: pages a leader's copy answered | 0 [0, 0] (n 4) | none |
| hyperion: pages answered | 411 [403, 619] (n 4) | none |
| hyperion: share of the pages | 0.301 [0.251, 0.407] (n 4) | none |
| titan: pages a leader's copy answered | 0 [0, 0] (n 4) | none |
| titan: pages answered | 714 [499, 731] (n 4) | none |
| titan: share of the pages | 0.474 [0.328, 0.56] (n 4) | none |

### The predictions

| Prediction | Held |
| --- | --- |
| 8. W7's read clause beside an ordered read of entries, the ratio 0.95 to 1.05 (3.271 against 3.138, 1.0366199460264944) | yes |
| 9. W7's insert clause beside it (32.847 against 31.831) | yes |
| 10. both W7 clauses beside whole rows (reads 0.9624999999999999 against 0.8335, inserts 34.479 against 33.263) | no |
| 11. no Resident eviction pass in a capture with an ordered read | yes |
| 12. every stream's every sequence once beside entries; rows 700 to 3,500 a second beside the cell (891.4504579517069), cut at 1,200 s | yes |
| 13. alone within 0.80 to 1.25 of after a restart (entries 124393.1 and 130085.83333333333, rows 4764.9 and 3513.4333333333334); entries 30,000 to 150,000, rows 2,000 to 10,000 a second | no |
| criterion 5. whole rows alone after a restart past the first run's 1,315.2 a second (3513.4333333333334) | yes |
| 14. no scan step past 100 us on its own cpu beside an ordered read ([('entries', 'captures', 0.0), ('entries', 'encodes', 0.0), ('entries', 'indexes', 742.5), ('rows', 'captures', 0.0), ('rows', 'encodes', 0.0), ('rows', 'indexes', 10.0)]) | no |
| 16. no member's scans busy past 80 ms a second in a read's first 120 s or the 180 s after ([('entries', 'europa', '0 to 120 s', 1.2459750642101797), ('entries', 'titan', '0 to 120 s', 62.54070098274994), ('entries', 'hyperion', '0 to 120 s', 43.779851421322775), ('entries', 'europa', '120 to 300 s', 1.4858603847443619), ('entries', 'titan', '120 to 300 s', 47.0438634771998), ('entries', 'hyperion', '120 to 300 s', 45.307708572313615), ('rows', 'europa', '0 to 120 s', 1.627938381428943), ('rows', 'titan', '0 to 120 s', 30.448814694644135), ('rows', 'hyperion', '0 to 120 s', 33.62075162241223), ('rows', 'europa', '120 to 300 s', 1.750782311297109), ('rows', 'titan', '120 to 300 s', 50.238324937227084), ('rows', 'hyperion', '120 to 300 s', 26.954675000388896)]) | yes |
