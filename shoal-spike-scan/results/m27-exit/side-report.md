# M27's exit, its side cluster: 4 rounds, 64 streams of 65536 sequences

### cell alone

| Figure | Rounds |
| --- | --- |
| insert p99 ms | 32.3 [31.6, 32.9] (n 4) |
| inserts a second | 1.72e+03 [1.7e+03, 1.74e+03] (n 4) |
| read p99 ms | 3.58 [3.53, 3.6] (n 4) |
| reads a second | 1.72e+03 [1.7e+03, 1.74e+03] (n 4) |

### cell beside an ordered read of every stream's entries

| Figure | Rounds |
| --- | --- |
| Resident evictions in the capture | 0 [0, 0] (n 4) |
| entries a second during | 1.33e+05 [1.31e+05, 1.4e+05] (n 4) |
| entries handed out | 4.19e+06 [4.19e+06, 4.19e+06] (n 4) |
| every stream's every sequence once (1 yes) | 1 [1, 1] (n 4) |
| insert p99 during / before | 1.04 [1.03, 1.05] (n 4) |
| insert p99 during / mean of before and after | 1.02 [1, 1.04] (n 4) |
| insert p99 ms after | 33.3 [31.4, 34] (n 4) |
| insert p99 ms before | 31.9 [31.4, 32.3] (n 4) |
| insert p99 ms during | 33.1 [33, 33.2] (n 4) |
| insert p99 within W7's budget (1 yes) | 1 [1, 1] (n 4) |
| inserts a second before | 1.73e+03 [1.71e+03, 1.75e+03] (n 4) |
| inserts a second during | 1.7e+03 [1.69e+03, 1.7e+03] (n 4) |
| read p99 during / before | 1 [0.997, 1.04] (n 4) |
| read p99 during / mean of before and after | 0.953 [0.938, 0.959] (n 4) |
| read p99 ms after | 3.38 [3.29, 3.4] (n 4) |
| read p99 ms before | 3.01 [2.91, 3.04] (n 4) |
| read p99 ms during | 3.03 [2.98, 3.03] (n 4) |
| read p99 within W7's budget (1 yes) | 1 [1, 1] (n 4) |
| reads a second before | 1.71e+03 [1.68e+03, 1.73e+03] (n 4) |
| reads a second during | 1.71e+03 [1.71e+03, 1.72e+03] (n 4) |
| scan longest step us in the capture | 0 [0, 0] (n 4) |
| scan steps past 1 ms in the capture | 0 [0, 0] (n 4) |
| scan steps past 100 us in the capture | 0 [0, 0] (n 4) |
| streams read | 1 [1, 1] (n 4) |
| whole read s | 30.8 [29.6, 31.4] (n 4) |

### cell beside an ordered read of every stream's rows

| Figure | Rounds |
| --- | --- |
| Resident evictions in the capture | 0 [0, 0] (n 4) |
| every stream's every sequence once (1 yes) | 0 [0, 0] (n 4) |
| insert p99 during / before | 0.939 [0.9, 0.952] (n 4) |
| insert p99 ms after | 0 [0, 0] (n 4) |
| insert p99 ms before | 36.4 [35.8, 37.8] (n 4) |
| insert p99 ms during | 34.1 [34, 34.2] (n 4) |
| insert p99 within W7's budget (1 yes) | 1 [1, 1] (n 4) |
| inserts a second before | 1.61e+03 [1.57e+03, 1.63e+03] (n 4) |
| inserts a second during | 1.66e+03 [1.6e+03, 1.69e+03] (n 4) |
| read p99 during / before | 1.67 [1.41, 1.7] (n 4) |
| read p99 ms after | 0 [0, 0] (n 4) |
| read p99 ms after its first 300 s, median of its seconds | 0.923 [0.889, 0.957] (n 4) |
| read p99 ms before | 0.84 [0.829, 1.01] (n 4) |
| read p99 ms during | 1.41 [1.39, 1.43] (n 4) |
| read p99 ms in the read's first 300 s, median of its seconds | 2.96 [2.95, 2.99] (n 4) |
| read p99 within W7's budget (1 yes) | 0 [0, 0] (n 4) |
| reads a second before | 1.59e+03 [1.56e+03, 1.61e+03] (n 4) |
| reads a second during | 1.66e+03 [1.61e+03, 1.69e+03] (n 4) |
| rows a second during | 210 [196, 257] (n 4) |
| rows handed out | 2.58e+05 [2.36e+05, 3.28e+05] (n 4) |
| scan longest step us in the capture | 196 [161, 249] (n 4) |
| scan steps past 1 ms in the capture | 0 [0, 0] (n 4) |
| scan steps past 100 us in the capture | 7.5 [5, 10] (n 4) |
| streams read | 0 [0, 0] (n 4) |

### ordered scans of entries alone

| Figure | Rounds |
| --- | --- |
| entries a second | 429 [395, 634] (n 4) |
| first page s, median | 4.25 [2.91, 6.59] (n 4) |
| whole streams read | 0 [0, 1] (n 4) |

### ordered scans of entries alone after a restart

| Figure | Rounds |
| --- | --- |
| entries a second | 2.85e+05 [2.76e+05, 3e+05] (n 4) |
| first page s, median | 0.00557 [0.00551, 0.00598] (n 4) |
| whole streams read | 520 [506, 548] (n 4) |

### ordered scans of rows alone

| Figure | Rounds |
| --- | --- |
| first page s, median | 120 [120, 120] (n 4) |
| rows a second | 2.13 [2.13, 2.13] (n 4) |
| whole streams read | 0 [0, 0] (n 4) |

### ordered scans of rows alone after a restart

| Figure | Rounds |
| --- | --- |
| first page s, median | 7.07 [3.26, 7.5] (n 4) |
| rows a second | 1.32e+03 [1.09e+03, 1.61e+03] (n 4) |
| whole streams read | 2 [2, 2] (n 4) |

### scan pace beside the cell's ordered read of entries

| Figure | Rounds |
| --- | --- |
| europa: cost a byte learned by the end, ns | 0 [0, 0] (n 4) |
| europa: device scan busy, ms a second (share 75) | 0 [0, 0] (n 4) |
| europa: pages' takes waited, s | 0 [0, 0.00102] (n 4) |
| hyperion: cost a byte learned by the end, ns | 0 [0, 0] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 0 [0, 0] (n 4) |
| hyperion: pages' takes waited, s | 0.000521 [0, 0.00428] (n 4) |
| titan: cost a byte learned by the end, ns | 0 [0, 0] (n 4) |
| titan: device scan busy, ms a second (share 75) | 0 [0, 0] (n 4) |
| titan: pages' takes waited, s | 0.0021 [0, 0.00523] (n 4) |

### scan pace beside the cell's ordered read of rows

| Figure | Rounds |
| --- | --- |
| europa: cost a byte learned by the end, ns | 85.7 [47.9, 98.3] (n 4) |
| europa: device scan busy, ms a second (share 75) | 0.91 [0.69, 2.38] (n 4) |
| europa: pages' takes waited, s | 3.64 [0.484, 25] (n 4) |
| hyperion: cost a byte learned by the end, ns | 6.34e+03 [6.09e+03, 7.32e+03] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 71.2 [51, 86.3] (n 4) |
| hyperion: pages' takes waited, s | 601 [430, 916] (n 4) |
| titan: cost a byte learned by the end, ns | 5.43e+03 [3.03e+03, 6.2e+03] (n 4) |
| titan: device scan busy, ms a second (share 75) | 61.3 [46.6, 69.6] (n 4) |
| titan: pages' takes waited, s | 495 [124, 637] (n 4) |

### scan pace, ordered scans of entries alone

| Figure | Rounds |
| --- | --- |
| europa: cost a byte learned by the end, ns | 85.7 [47.9, 98.3] (n 4) |
| europa: device scan busy, ms a second (share 75) | 0 [0, 0] (n 4) |
| europa: pages' takes waited, s | 0 [0, 0] (n 4) |
| hyperion: cost a byte learned by the end, ns | 6.34e+03 [6.09e+03, 7.32e+03] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 0 [0, 0] (n 4) |
| hyperion: pages' takes waited, s | 76.3 [50.1, 83.3] (n 4) |
| titan: cost a byte learned by the end, ns | 5e+03 [3.03e+03, 5.65e+03] (n 4) |
| titan: device scan busy, ms a second (share 75) | 0 [0, 0] (n 4) |
| titan: pages' takes waited, s | 44.6 [35.8, 68.2] (n 4) |

### scan pace, ordered scans of entries alone after a restart

| Figure | Rounds |
| --- | --- |
| europa: cost a byte learned by the end, ns | 0 [0, 0] (n 4) |
| europa: device scan busy, ms a second (share 75) | 0 [0, 0] (n 4) |
| europa: pages' takes waited, s | 0.00153 [0, 0.00711] (n 4) |
| hyperion: cost a byte learned by the end, ns | 0 [0, 0] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 0 [0, 0] (n 4) |
| hyperion: pages' takes waited, s | 0.0083 [0.00415, 0.0219] (n 4) |
| titan: cost a byte learned by the end, ns | 0 [0, 0] (n 4) |
| titan: device scan busy, ms a second (share 75) | 0 [0, 0] (n 4) |
| titan: pages' takes waited, s | 0.00312 [0, 0.00842] (n 4) |

### scan pace, ordered scans of rows alone

| Figure | Rounds |
| --- | --- |
| europa: cost a byte learned by the end, ns | 75.2 [32, 122] (n 4) |
| europa: device scan busy, ms a second (share 75) | 0.0898 [0, 0.326] (n 4) |
| europa: pages' takes waited, s | 1.8 [0, 2.76] (n 4) |
| hyperion: cost a byte learned by the end, ns | 7.1e+03 [3.56e+03, 7.32e+03] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 0.16 [0.152, 2.04] (n 4) |
| hyperion: pages' takes waited, s | 45 [30, 144] (n 4) |
| titan: cost a byte learned by the end, ns | 2.24e+03 [1.89e+03, 4.58e+03] (n 4) |
| titan: device scan busy, ms a second (share 75) | 3.26 [2.42, 4.38] (n 4) |
| titan: pages' takes waited, s | 177 [142, 181] (n 4) |

### scan pace, ordered scans of rows alone after a restart

| Figure | Rounds |
| --- | --- |
| europa: cost a byte learned by the end, ns | 11.7 [4.21, 76.2] (n 4) |
| europa: device scan busy, ms a second (share 75) | 5.35 [2.9, 9.21] (n 4) |
| europa: pages' takes waited, s | 0.0384 [0, 0.581] (n 4) |
| hyperion: cost a byte learned by the end, ns | 324 [88.8, 883] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 80.3 [41.4, 111] (n 4) |
| hyperion: pages' takes waited, s | 70.8 [0.891, 105] (n 4) |
| titan: cost a byte learned by the end, ns | 276 [61.2, 825] (n 4) |
| titan: device scan busy, ms a second (share 75) | 72.8 [37.3, 99.5] (n 4) |
| titan: pages' takes waited, s | 25.1 [4.34, 100] (n 4) |

### The predictions

| Prediction | Held |
| --- | --- |
| 8. W7's read clause beside an ordered read of entries, at the median (3.029 against 3.0060000000000002) | yes |
| 9. W7's insert clause beside an ordered read of entries, at the median (33.087 against 31.903) | yes |
| 10. beside whole rows the insert clause holds and the read p99 is within 1.15 times (1.6708253549353627) | no |
| 11. no Resident eviction pass in a capture with an ordered read | yes |
| 12. every ordered read hands out every stream's every sequence once | no |
| 13. alone, at least 200,000 entries and 20,000 whole rows a second (428.79999999999995, 2.1333333333333333; after a restart 284584.5333333333, 1315.2) | no |
| 14. no scan step past 100 us in a capture with an ordered read ([0.0, 7.5]) | no |
