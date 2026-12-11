# I468 at `43f82639`, M27's exit side cluster: 4 rounds, 64 streams of 65536 sequences

Written by `m27-exit-report.py ../shoal-benchmarks/shoal-spike-scan/results/i468/side/captures --again --before ../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again/captures`: *Rounds* is this run, *The first run* M27's exit again (2026-11-28).

### cell alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| insert p99 ms | 32.1 [31.7, 32.4] (n 4) | 32.5 [32.1, 33.1] (n 4) |
| inserts a second | 1.73e+03 [1.71e+03, 1.75e+03] (n 4) | 1.7e+03 [1.68e+03, 1.75e+03] (n 4) |
| read p99 ms | 3.48 [3.46, 3.75] (n 4) | 4.11 [3.66, 4.47] (n 4) |
| reads a second | 1.73e+03 [1.71e+03, 1.75e+03] (n 4) | 1.7e+03 [1.68e+03, 1.75e+03] (n 4) |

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
| entries a second during | 1.76e+04 [1.73e+04, 1.81e+04] (n 4) | 1.83e+04 [1.64e+04, 1.87e+04] (n 4) |
| entries handed out | 4.19e+06 [4.19e+06, 4.19e+06] (n 4) | 4.19e+06 [4.19e+06, 4.19e+06] (n 4) |
| every stream's every sequence once (1 yes) | 1 [1, 1] (n 4) | 1 [1, 1] (n 4) |
| indexes steps in the capture | 1.17e+05 [1.16e+05, 1.19e+05] (n 4) | 9.51e+04 [9.26e+04, 9.64e+04] (n 4) |
| indexes steps past 100 us by the wall | 66.5 [52, 88] (n 4) | 895 [476, 1.02e+03] (n 4) |
| indexes steps past 100 us on their own cpu | 27 [22, 38] (n 4) | 742 [392, 907] (n 4) |
| insert p99 during / before | 1.01 [0.94, 1.02] (n 4) | 1.04 [1.02, 1.06] (n 4) |
| insert p99 during / mean of before and after | 1.01 [0.976, 1.02] (n 4) | 1.04 [1.03, 1.04] (n 4) |
| insert p99 ms after | 31.8 [31.6, 32.2] (n 4) | 31.7 [31.2, 32.3] (n 4) |
| insert p99 ms before | 32.1 [31.6, 34.1] (n 4) | 31.8 [31, 32] (n 4) |
| insert p99 ms during | 32.2 [32, 32.8] (n 4) | 32.8 [32.6, 33.5] (n 4) |
| insert p99 within W7's budget (1 yes) | 1 [1, 1] (n 4) | 1 [1, 1] (n 4) |
| inserts a second before | 1.76e+03 [1.7e+03, 1.76e+03] (n 4) | 1.74e+03 [1.73e+03, 1.77e+03] (n 4) |
| inserts a second during | 1.74e+03 [1.73e+03, 1.74e+03] (n 4) | 1.71e+03 [1.7e+03, 1.72e+03] (n 4) |
| read p99 during / before | 1.01 [0.997, 1.04] (n 4) | 1.04 [0.985, 1.08] (n 4) |
| read p99 during / mean of before and after | 1.07 [1.07, 1.09] (n 4) | 1.1 [1.04, 1.12] (n 4) |
| read p99 ms after | 2.7 [2.64, 2.77] (n 4) | 2.83 [2.7, 3.07] (n 4) |
| read p99 ms before | 3.05 [2.99, 3.13] (n 4) | 3.14 [3, 3.42] (n 4) |
| read p99 ms during | 3.1 [3.04, 3.15] (n 4) | 3.27 [3.22, 3.37] (n 4) |
| read p99 within W7's budget (1 yes) | 1 [1, 1] (n 4) | 1 [1, 1] (n 4) |
| reads a second before | 1.74e+03 [1.68e+03, 1.74e+03] (n 4) | 1.72e+03 [1.72e+03, 1.76e+03] (n 4) |
| reads a second during | 1.74e+03 [1.74e+03, 1.75e+03] (n 4) | 1.72e+03 [1.71e+03, 1.72e+03] (n 4) |
| scan longest step us in the capture | 2.24e+03 [983, 2.95e+03] (n 4) | 590 [443, 3.3e+03] (n 4) |
| scan steps past 1 ms in the capture | 2.5 [0, 3] (n 4) | 0 [0, 2] (n 4) |
| scan steps past 100 us in the capture | 67 [52, 88] (n 4) | 904 [479, 1.04e+03] (n 4) |
| streams read | 1 [1, 1] (n 4) | 1 [1, 1] (n 4) |
| whole read s | 238 [232, 242] (n 4) | 229 [223, 255] (n 4) |

### cell beside an ordered read of every stream's rows

| Figure | Rounds | The first run |
| --- | --- | --- |
| Resident evictions in the capture | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| captures steps in the capture | 9.47e+03 [6.36e+03, 1.56e+04] (n 4) | 3.37e+04 [2.76e+04, 4.02e+04] (n 4) |
| captures steps past 100 us by the wall | 0 [0, 0] (n 4) | 0 [0, 1] (n 4) |
| captures steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps in the capture | 41.5 [34, 51] (n 4) | 150 [106, 175] (n 4) |
| encodes steps past 100 us by the wall | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| every stream's every sequence once (1 yes) | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| indexes steps in the capture | 1.41e+04 [9.63e+03, 2.27e+04] (n 4) | 4.7e+04 [3.9e+04, 5.57e+04] (n 4) |
| indexes steps past 100 us by the wall | 3 [1, 5] (n 4) | 17 [10, 29] (n 4) |
| indexes steps past 100 us on their own cpu | 1 [0, 2] (n 4) | 10 [3, 19] (n 4) |
| insert p99 during / before | 1.08 [1.02, 1.11] (n 4) | 1.03 [1.01, 1.07] (n 4) |
| insert p99 ms after | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| insert p99 ms before | 32.1 [31.7, 33.3] (n 4) | 33.3 [32.1, 34.4] (n 4) |
| insert p99 ms during | 34.5 [34, 35.3] (n 4) | 34.5 [33.9, 34.7] (n 4) |
| insert p99 within W7's budget (1 yes) | 1 [0, 1] (n 4) | 1 [1, 1] (n 4) |
| inserts a second before | 1.74e+03 [1.72e+03, 1.75e+03] (n 4) | 1.73e+03 [1.7e+03, 1.74e+03] (n 4) |
| inserts a second during | 1.69e+03 [1.67e+03, 1.7e+03] (n 4) | 1.7e+03 [1.68e+03, 1.71e+03] (n 4) |
| read p99 during / before | 1.21 [1.05, 1.3] (n 4) | 1.19 [1.11, 1.26] (n 4) |
| read p99 ms after | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| read p99 ms after its first 300 s, median of its seconds | 0.921 [0.893, 0.97] (n 4) | 0.875 [0.862, 0.96] (n 4) |
| read p99 ms before | 0.819 [0.802, 0.947] (n 4) | 0.834 [0.764, 0.87] (n 4) |
| read p99 ms during | 0.998 [0.984, 1.04] (n 4) | 0.962 [0.948, 1.04] (n 4) |
| read p99 ms in the read's first 300 s, median of its seconds | 0.866 [0.855, 0.909] (n 4) | 0.842 [0.792, 0.905] (n 4) |
| read p99 within W7's budget (1 yes) | 0 [0, 1] (n 4) | 0 [0, 1] (n 4) |
| reads a second before | 1.72e+03 [1.7e+03, 1.73e+03] (n 4) | 1.71e+03 [1.68e+03, 1.71e+03] (n 4) |
| reads a second during | 1.7e+03 [1.67e+03, 1.7e+03] (n 4) | 1.7e+03 [1.68e+03, 1.71e+03] (n 4) |
| rows a second during | 250 [168, 410] (n 4) | 891 [733, 1.06e+03] (n 4) |
| rows handed out | 3.01e+05 [2.02e+05, 4.93e+05] (n 4) | 1.07e+06 [8.81e+05, 1.27e+06] (n 4) |
| scan longest step us in the capture | 2.24e+03 [983, 2.95e+03] (n 4) | 590 [443, 3.3e+03] (n 4) |
| scan steps past 1 ms in the capture | 2.5 [0, 3] (n 4) | 0 [0, 2] (n 4) |
| scan steps past 100 us in the capture | 70 [53, 93] (n 4) | 920 [491, 1.07e+03] (n 4) |
| streams read | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |

### ordered scans alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| captures steps in the capture | 1.82e+04 [1.61e+04, 2.19e+04] (n 4) | 1.81e+04 [1.51e+04, 2.34e+04] (n 4) |
| captures steps past 100 us by the wall | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| captures steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps in the capture | 2.64e+03 [608, 4.81e+03] (n 4) | 2.53e+03 [1.12e+03, 4.81e+03] (n 4) |
| encodes steps past 100 us by the wall | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| indexes steps in the capture | 3.28e+05 [3.2e+05, 3.33e+05] (n 4) | 2.9e+05 [2.84e+05, 3.39e+05] (n 4) |
| indexes steps past 100 us by the wall | 3.5 [2, 7] (n 4) | 2.09e+03 [1.8e+03, 2.78e+03] (n 4) |
| indexes steps past 100 us on their own cpu | 3 [2, 4] (n 4) | 2.03e+03 [1.77e+03, 2.71e+03] (n 4) |

### ordered scans alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| captures steps in the capture | 1.61e+04 [1.48e+04, 2.03e+04] (n 4) | 1.33e+04 [1.13e+04, 1.75e+04] (n 4) |
| captures steps past 100 us by the wall | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| captures steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps in the capture | 34 [26, 52] (n 4) | 36.5 [29, 43] (n 4) |
| encodes steps past 100 us by the wall | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| encodes steps past 100 us on their own cpu | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| indexes steps in the capture | 3.36e+05 [3.25e+05, 3.61e+05] (n 4) | 2.93e+05 [2.88e+05, 3.19e+05] (n 4) |
| indexes steps past 100 us by the wall | 22 [19, 29] (n 4) | 1.56e+03 [1.22e+03, 1.78e+03] (n 4) |
| indexes steps past 100 us on their own cpu | 20 [17, 24] (n 4) | 1.52e+03 [1.19e+03, 1.75e+03] (n 4) |

### ordered scans of entries alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| entries a second | 1.31e+05 [1.28e+05, 1.34e+05] (n 4) | 1.24e+05 [1.23e+05, 1.49e+05] (n 4) |
| first page s, median | 0.0216 [0.0209, 0.0228] (n 4) | 0.0225 [0.0212, 0.023] (n 4) |
| whole streams read | 240 [234, 245] (n 4) | 227 [225, 272] (n 4) |

### ordered scans of entries alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| entries a second | 1.38e+05 [1.31e+05, 1.53e+05] (n 4) | 1.3e+05 [1.26e+05, 1.45e+05] (n 4) |
| first page s, median | 0.0216 [0.0194, 0.0231] (n 4) | 0.0214 [0.0202, 0.0234] (n 4) |
| whole streams read | 252 [240, 280] (n 4) | 238 [230, 266] (n 4) |

### ordered scans of rows alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| first page s, median | 1 [0.817, 1.06] (n 4) | 0.969 [0.88, 1.01] (n 4) |
| rows a second | 4.82e+03 [4.28e+03, 5.76e+03] (n 4) | 4.76e+03 [3.97e+03, 6.11e+03] (n 4) |
| whole streams read | 8 [7, 10] (n 4) | 8 [7, 11] (n 4) |

### ordered scans of rows alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| first page s, median | 1.01 [0.93, 1.07] (n 4) | 1.06 [1.02, 1.06] (n 4) |
| rows a second | 4.23e+03 [3.89e+03, 5.37e+03] (n 4) | 3.51e+03 [2.99e+03, 4.56e+03] (n 4) |
| whole streams read | 7.5 [7, 9] (n 4) | 6 [5, 8] (n 4) |

### scan pace beside the cell's ordered read of entries

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 7.13 [6.87, 7.39] (n 3) | 7.12 [7.04, 7.21] (n 4) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 1.34 [0.781, 1.74] (n 3) | 1.25 [0.998, 1.41] (n 4) |
| europa: device scan busy 120 to 300 s, ms a second (share 75) | 1.46 [0.924, 1.53] (n 4) | 1.49 [1.22, 1.71] (n 4) |
| europa: device scan busy, ms a second (share 75) | 1.44 [1.13, 1.6] (n 3) | 1.34 [1.17, 1.56] (n 4) |
| europa: pages' takes waited, s | 0 [0, 0.00204] (n 3) | 0 [0, 0.103] (n 4) |
| hyperion: cost a byte learned by the end, ns | 203 [192, 214] (n 2) | 197 [147, 221] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 55 [53.2, 56.9] (n 2) | 43.8 [40, 53.8] (n 4) |
| hyperion: device scan busy 120 to 300 s, ms a second (share 75) | 52.2 [34.6, 55] (n 4) | 45.3 [38.1, 50.8] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 54 [53.9, 54.2] (n 2) | 44.6 [39.1, 52.1] (n 4) |
| hyperion: pages' takes waited, s | 125 [116, 134] (n 2) | 92.7 [72.7, 120] (n 4) |
| titan: cost a byte learned by the end, ns | 224 [196, 250] (n 3) | 218 [156, 265] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 58.9 [44.2, 59.3] (n 3) | 62.5 [53.7, 64.6] (n 4) |
| titan: device scan busy 120 to 300 s, ms a second (share 75) | 52.6 [45.2, 54.9] (n 4) | 47 [42.2, 57] (n 4) |
| titan: device scan busy, ms a second (share 75) | 54.5 [44.7, 56.9] (n 3) | 54.5 [48, 60.2] (n 4) |
| titan: pages' takes waited, s | 109 [86.8, 139] (n 3) | 126 [104, 140] (n 4) |

### scan pace beside the cell's ordered read of rows

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 1.29 [1.26, 1.3] (n 4) | 1.36 [1.31, 1.66] (n 4) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 0.216 [0, 3.72] (n 4) | 1.63 [0.81, 2.36] (n 4) |
| europa: device scan busy 120 to 300 s, ms a second (share 75) | 0.184 [0, 2.75] (n 4) | 1.75 [0, 2.66] (n 4) |
| europa: device scan busy, ms a second (share 75) | 0.396 [0.283, 0.988] (n 4) | 1.43 [0.686, 2.27] (n 4) |
| europa: pages' takes waited, s | 1.35 [0.491, 13.3] (n 4) | 6.24 [0.862, 14.8] (n 4) |
| hyperion: cost a byte learned by the end, ns | 164 [148, 185] (n 4) | 26.9 [22.3, 35.8] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 7.63 [0, 10.4] (n 4) | 33.6 [24.2, 45] (n 4) |
| hyperion: device scan busy 120 to 300 s, ms a second (share 75) | 7.7 [0, 11.7] (n 4) | 27 [15.5, 34.9] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 13.4 [6.81, 14.2] (n 4) | 25.6 [24.9, 39.2] (n 4) |
| hyperion: pages' takes waited, s | 804 [360, 827] (n 4) | 417 [404, 628] (n 4) |
| titan: cost a byte learned by the end, ns | 27.3 [23.8, 166] (n 4) | 31.8 [28.4, 34.1] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 14.9 [10.2, 18.6] (n 4) | 30.4 [23.7, 40.9] (n 4) |
| titan: device scan busy 120 to 300 s, ms a second (share 75) | 12.6 [10.3, 23.6] (n 4) | 50.2 [44.6, 61.6] (n 4) |
| titan: device scan busy, ms a second (share 75) | 13 [7.41, 15.6] (n 4) | 44.1 [31, 45.1] (n 4) |
| titan: pages' takes waited, s | 380 [362, 841] (n 4) | 722 [503, 741] (n 4) |

### scan pace, ordered scans of entries alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 6.94 [6.84, 7.15] (n 4) | 6.77 [6.64, 6.92] (n 4) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 8.19 [7.56, 11] (n 4) | 6.88 [5.82, 10.5] (n 4) |
| europa: device scan busy, ms a second (share 75) | 8.19 [7.54, 11] (n 4) | 6.82 [5.82, 10.5] (n 4) |
| europa: pages' takes waited, s | 0.0808 [0.0188, 0.0979] (n 4) | 0.0439 [0.00609, 0.0776] (n 4) |
| hyperion: cost a byte learned by the end, ns | 27 [21.5, 31.3] (n 4) | 30.7 [28.2, 33.7] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 56.2 [44.6, 59.4] (n 4) | 52.3 [49.1, 57.3] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 56.5 [44.6, 59.6] (n 4) | 52.3 [49.1, 57.2] (n 4) |
| hyperion: pages' takes waited, s | 45.2 [30.1, 52] (n 4) | 33.6 [29.5, 43.2] (n 4) |
| titan: cost a byte learned by the end, ns | 29 [27.9, 30.1] (n 4) | 31.4 [28.8, 31.9] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 51.4 [45.9, 53.8] (n 4) | 56 [48.5, 57.6] (n 4) |
| titan: device scan busy, ms a second (share 75) | 51.4 [45.9, 53.5] (n 4) | 56 [48.7, 57.5] (n 4) |
| titan: pages' takes waited, s | 28.4 [22.1, 42.8] (n 4) | 35.9 [30.3, 44.5] (n 4) |

### scan pace, ordered scans of entries alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 7.02 [6.86, 7.06] (n 3) | 6.67 [6.51, 6.79] (n 3) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 8.74 [7.54, 10.6] (n 3) | 6.97 [6.43, 7.72] (n 3) |
| europa: device scan busy, ms a second (share 75) | 8.74 [7.54, 10.6] (n 3) | 6.97 [6.43, 7.72] (n 3) |
| europa: pages' takes waited, s | 0.0877 [0.081, 0.409] (n 3) | 0.076 [0.00203, 0.159] (n 3) |
| hyperion: cost a byte learned by the end, ns | 30.6 [30.1, 31.4] (n 4) | 31 [27.8, 33.1] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 58.4 [54.6, 61.7] (n 4) | 55 [51.2, 58.2] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 58.4 [54.6, 61.7] (n 4) | 55 [51.2, 58.2] (n 4) |
| hyperion: pages' takes waited, s | 36.3 [31.6, 43.8] (n 4) | 35.6 [27.9, 42.7] (n 4) |
| titan: cost a byte learned by the end, ns | 29 [24.3, 30.3] (n 4) | 29.4 [25.7, 34.8] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 55.6 [51.2, 59.3] (n 4) | 54.2 [49.5, 58] (n 4) |
| titan: device scan busy, ms a second (share 75) | 55.6 [51.2, 59.3] (n 4) | 54.2 [49.5, 58] (n 4) |
| titan: pages' takes waited, s | 30.6 [25.7, 40] (n 4) | 35.1 [29.3, 37.7] (n 4) |

### scan pace, ordered scans of rows alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 1.21 [1.17, 1.99] (n 4) | 1.26 [1.21, 1.31] (n 4) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 4.94 [3.84, 7.01] (n 4) | 8.18 [6, 12.2] (n 4) |
| europa: device scan busy, ms a second (share 75) | 4.98 [3.77, 6.98] (n 4) | 8.05 [6.12, 12.2] (n 4) |
| europa: pages' takes waited, s | 1.27 [0.57, 2.76] (n 4) | 3.24 [1.37, 5.84] (n 4) |
| hyperion: cost a byte learned by the end, ns | 5.53 [5.48, 12.3] (n 4) | 9.94 [6.52, 40.5] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 46.1 [42.4, 52.8] (n 4) | 39.6 [34.6, 60.1] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 45.9 [42.4, 52.9] (n 4) | 39.3 [34.7, 59.5] (n 4) |
| hyperion: pages' takes waited, s | 50 [45.9, 76] (n 4) | 53.2 [45.4, 83.7] (n 4) |
| titan: cost a byte learned by the end, ns | 5.87 [5.55, 6.9] (n 4) | 6.21 [5.67, 9.53] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 52.8 [31.4, 55.1] (n 4) | 43.9 [21, 49.1] (n 4) |
| titan: device scan busy, ms a second (share 75) | 52.9 [31.8, 55.5] (n 4) | 44.2 [21.9, 48.8] (n 4) |
| titan: pages' takes waited, s | 64.3 [42.5, 69.2] (n 4) | 59.6 [29.4, 69.9] (n 4) |

### scan pace, ordered scans of rows alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: cost a byte learned by the end, ns | 1.26 [1.22, 1.4] (n 4) | 1.25 [1.23, 1.26] (n 4) |
| europa: device scan busy 0 to 120 s, ms a second (share 75) | 4.99 [3.66, 7.96] (n 4) | 4.63 [2.28, 9.62] (n 4) |
| europa: device scan busy, ms a second (share 75) | 5.03 [3.6, 7.83] (n 4) | 4.61 [2.25, 9.55] (n 4) |
| europa: pages' takes waited, s | 0.879 [0.567, 2.72] (n 4) | 0.563 [0.262, 5.03] (n 4) |
| hyperion: cost a byte learned by the end, ns | 7.06 [5.64, 8.8] (n 4) | 9.21 [7.75, 10.7] (n 4) |
| hyperion: device scan busy 0 to 120 s, ms a second (share 75) | 45.7 [37.3, 58.7] (n 4) | 49 [28.5, 56.1] (n 4) |
| hyperion: device scan busy, ms a second (share 75) | 45.8 [37.8, 58.9] (n 4) | 48.9 [28.7, 55.7] (n 4) |
| hyperion: pages' takes waited, s | 61.6 [40.3, 71.5] (n 4) | 69.6 [37.9, 77.6] (n 4) |
| titan: cost a byte learned by the end, ns | 6.67 [5.58, 8.77] (n 4) | 7.54 [5.91, 8.51] (n 4) |
| titan: device scan busy 0 to 120 s, ms a second (share 75) | 47 [42.1, 59] (n 4) | 35.8 [26, 55] (n 4) |
| titan: device scan busy, ms a second (share 75) | 47.1 [42.5, 58.7] (n 4) | 35.9 [26.6, 55] (n 4) |
| titan: pages' takes waited, s | 56.6 [43, 78.7] (n 4) | 47.7 [35.7, 81] (n 4) |

### who answered ordered scans of entries alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 0 [0, 0] (n 4) | 154 [17, 195] (n 4) |
| europa: pages answered | 4.08e+03 [3.83e+03, 5.22e+03] (n 4) | 3.71e+03 [3.19e+03, 5.78e+03] (n 4) |
| europa: share of the pages | 0.252 [0.235, 0.312] (n 4) | 0.239 [0.208, 0.312] (n 4) |
| hyperion: pages a leader's copy answered | 0 [0, 0] (n 4) | 8 [0, 17] (n 4) |
| hyperion: pages answered | 6.44e+03 [5.27e+03, 6.85e+03] (n 4) | 5.94e+03 [5.5e+03, 6.28e+03] (n 4) |
| hyperion: share of the pages | 0.4 [0.315, 0.417] (n 4) | 0.371 [0.322, 0.402] (n 4) |
| titan: pages a leader's copy answered | 0 [0, 0] (n 4) | 16 [0, 51] (n 4) |
| titan: pages answered | 5.82e+03 [5.29e+03, 6.24e+03] (n 4) | 6.28e+03 [5.48e+03, 6.78e+03] (n 4) |
| titan: share of the pages | 0.36 [0.324, 0.373] (n 4) | 0.387 [0.351, 0.41] (n 4) |

### who answered ordered scans of entries alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 0 [0, 0] (n 4) | 81 [49, 163] (n 4) |
| europa: pages answered | 4.25e+03 [3.74e+03, 5.49e+03] (n 4) | 4.02e+03 [3.56e+03, 5.35e+03] (n 4) |
| europa: share of the pages | 0.247 [0.228, 0.287] (n 4) | 0.251 [0.222, 0.296] (n 4) |
| hyperion: pages a leader's copy answered | 0 [0, 0] (n 4) | 8 [0, 17] (n 4) |
| hyperion: pages answered | 6.68e+03 [6.2e+03, 7.09e+03] (n 4) | 6.18e+03 [6.09e+03, 6.26e+03] (n 4) |
| hyperion: share of the pages | 0.381 [0.371, 0.395] (n 4) | 0.386 [0.337, 0.391] (n 4) |
| titan: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 17] (n 4) |
| titan: pages answered | 6.38e+03 [6.2e+03, 6.53e+03] (n 4) | 6.11e+03 [5.64e+03, 6.65e+03] (n 4) |
| titan: share of the pages | 0.365 [0.342, 0.393] (n 4) | 0.367 [0.36, 0.388] (n 4) |

### who answered ordered scans of rows alone

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| europa: pages answered | 126 [116, 213] (n 4) | 194 [138, 346] (n 4) |
| europa: share of the pages | 0.233 [0.18, 0.296] (n 4) | 0.33 [0.267, 0.454] (n 4) |
| hyperion: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| hyperion: pages answered | 224 [185, 235] (n 4) | 193 [145, 320] (n 4) |
| hyperion: share of the pages | 0.336 [0.321, 0.439] (n 4) | 0.305 [0.29, 0.478] (n 4) |
| titan: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| titan: pages answered | 246 [184, 327] (n 4) | 197 [114, 214] (n 4) |
| titan: share of the pages | 0.394 [0.344, 0.494] (n 4) | 0.328 [0.17, 0.414] (n 4) |

### who answered ordered scans of rows alone after a restart

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| europa: pages answered | 120 [85, 187] (n 4) | 109 [51, 227] (n 4) |
| europa: share of the pages | 0.232 [0.168, 0.28] (n 4) | 0.248 [0.136, 0.4] (n 4) |
| hyperion: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| hyperion: pages answered | 202 [140, 284] (n 4) | 192 [109, 244] (n 4) |
| hyperion: share of the pages | 0.389 [0.277, 0.425] (n 4) | 0.428 [0.248, 0.523] (n 4) |
| titan: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| titan: pages answered | 210 [173, 280] (n 4) | 136 [97, 222] (n 4) |
| titan: share of the pages | 0.38 [0.295, 0.554] (n 4) | 0.334 [0.171, 0.505] (n 4) |

### who answered the cell's ordered read of entries

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 0 [0, 0] (n 4) | 24.5 [0, 49] (n 4) |
| europa: pages answered | 1.13e+03 [1.05e+03, 1.43e+03] (n 4) | 1.19e+03 [1.02e+03, 1.34e+03] (n 4) |
| europa: share of the pages | 0.26 [0.242, 0.328] (n 4) | 0.273 [0.234, 0.308] (n 4) |
| hyperion: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 16] (n 4) |
| hyperion: pages answered | 1.69e+03 [1.38e+03, 1.7e+03] (n 4) | 1.56e+03 [1.22e+03, 1.7e+03] (n 4) |
| hyperion: share of the pages | 0.389 [0.316, 0.391] (n 4) | 0.358 [0.281, 0.391] (n 4) |
| titan: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 16] (n 4) |
| titan: pages answered | 1.56e+03 [1.48e+03, 1.6e+03] (n 4) | 1.67e+03 [1.51e+03, 1.79e+03] (n 4) |
| titan: share of the pages | 0.359 [0.34, 0.367] (n 4) | 0.383 [0.348, 0.411] (n 4) |

### who answered the cell's ordered read of rows

| Figure | Rounds | The first run |
| --- | --- | --- |
| europa: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| europa: pages answered | 95 [68, 238] (n 4) | 338 [160, 531] (n 4) |
| europa: share of the pages | 0.0809 [0.0608, 0.181] (n 4) | 0.229 [0.124, 0.322] (n 4) |
| hyperion: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| hyperion: pages answered | 719 [313, 759] (n 4) | 411 [403, 619] (n 4) |
| hyperion: share of the pages | 0.587 [0.28, 0.636] (n 4) | 0.301 [0.251, 0.407] (n 4) |
| titan: pages a leader's copy answered | 0 [0, 0] (n 4) | 0 [0, 0] (n 4) |
| titan: pages answered | 352 [330, 738] (n 4) | 714 [499, 731] (n 4) |
| titan: share of the pages | 0.286 [0.276, 0.66] (n 4) | 0.474 [0.328, 0.56] (n 4) |

### The predictions

| Prediction | Held |
| --- | --- |
| 8. W7's read clause beside an ordered read of entries, the ratio 0.95 to 1.05 (3.101 against 3.0540000000000003, 1.0118080243372667) | yes |
| 9. W7's insert clause beside it (32.239000000000004 against 32.119) | yes |
| 10. both W7 clauses beside whole rows (reads 0.9984999999999999 against 0.8185, inserts 34.543 against 32.086999999999996) | no |
| 11. no Resident eviction pass in a capture with an ordered read | yes |
| 12. every stream's every sequence once beside entries; rows 700 to 3,500 a second beside the cell (250.29664528658924), cut at 1,200 s | no |
| 13. alone within 0.80 to 1.25 of after a restart (entries 131401.16666666666 and 138157.0, rows 4819.066666666667 and 4231.066666666667); entries 30,000 to 150,000, rows 2,000 to 10,000 a second | yes |
| criterion 5. whole rows alone after a restart past the first run's 1,315.2 a second (4231.066666666667) | yes |
| 14. no scan step past 100 us on its own cpu beside an ordered read ([('entries', 'captures', 0.0), ('entries', 'encodes', 0.0), ('entries', 'indexes', 27.0), ('rows', 'captures', 0.0), ('rows', 'encodes', 0.0), ('rows', 'indexes', 1.0)]) | no |
| 16. no member's scans busy past 80 ms a second in a read's first 120 s or the 180 s after ([('entries', 'europa', '0 to 120 s', 1.3375708404389095), ('entries', 'titan', '0 to 120 s', 58.90162310447307), ('entries', 'europa', '120 to 300 s', 1.464310652229959), ('entries', 'titan', '120 to 300 s', 52.55032544323515), ('entries', 'hyperion', '120 to 300 s', 52.1934525580392), ('entries', 'hyperion', '0 to 120 s', 55.04658491514589), ('rows', 'europa', '0 to 120 s', 0.21587551924559328), ('rows', 'titan', '0 to 120 s', 14.941852468797133), ('rows', 'hyperion', '0 to 120 s', 7.62835239512604), ('rows', 'europa', '120 to 300 s', 0.18379043723151706), ('rows', 'titan', '120 to 300 s', 12.638660656949247), ('rows', 'hyperion', '120 to 300 s', 7.699865453286227)]) | yes |
