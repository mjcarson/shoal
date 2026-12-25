# X43's leg 1, every run

Read from `../shoal-benchmarks/shoal-spike-scan/results/x43/cpu/levels.jsonl` by `cpu-report.py`: 4 runs, medians over them with their ranges, in µs.

| Load | Side | Critical p50 | Critical p99 | Critical p999 | Standard gets/s | Bulk pages/s | Critical bundles, reads |
| --- | --- | --- | --- | --- | --- | --- | --- |
| alone | control | 164 [162, 167] | 216 [213, 219] | 237 [233, 279] | 0 [0, 0] | 0 [0, 0] | 0, 0 |
| alone | main | 163 [161, 166] | 219 [213, 227] | 263 [232, 336] | 0 [0, 0] | 0 [0, 0] | 16000, 16000 |
| alone | latency | 167 [157, 168] | 222 [214, 228] | 314 [230, 394] | 0 [0, 0] | 0 [0, 0] | 16000, 16000 |
| standard | control | 1,020 [1,014, 1,023] | 1,343 [1,337, 1,351] | 1,685 [1,664, 1,692] | 1,101,179 [1,097,847, 1,105,323] | 0 [0, 0] | 0, 0 |
| standard | main | 912 [910, 921] | 1,125 [1,121, 1,143] | 1,274 [1,241, 1,297] | 1,099,197 [1,092,485, 1,103,319] | 0 [0, 0] | 16000, 16000 |
| standard | latency | 607 [604, 612] | 806 [805, 822] | 859 [843, 888] | 1,088,716 [1,085,927, 1,092,231] | 0 [0, 0] | 16000, 16000 |
| bulk | control | 148 [136, 154] | 958 [943, 988] | 1,128 [1,111, 1,171] | 0 [0, 0] | 89.8 [89.6, 90.6] | 0, 0 |
| bulk | main | 148 [143, 153] | 932 [874, 964] | 1,130 [1,075, 1,147] | 0 [0, 0] | 89.6 [88.1, 90.8] | 16000, 16000 |
| bulk | latency | 146 [145, 150] | 882 [868, 889] | 1,016 [1,008, 1,033] | 0 [0, 0] | 90.2 [90.0, 90.7] | 16000, 16000 |
| both | control | 923 [792, 951] | 1,432 [1,418, 1,485] | 1,701 [1,688, 1,823] | 960,302 [956,580, 964,457] | 67.0 [66.3, 67.6] | 0, 0 |
| both | main | 778 [726, 831] | 1,364 [1,264, 1,377] | 1,536 [1,502, 1,548] | 956,486 [950,704, 965,726] | 67.1 [66.1, 67.3] | 16000, 16000 |
| both | latency | 587 [560, 614] | 1,160 [1,048, 1,220] | 1,411 [1,372, 1,424] | 956,764 [952,425, 959,787] | 67.8 [66.3, 68.4] | 16000, 16000 |

## Paired by run

Each run's p99 difference, the first side's less the second's; positive is the second side faster.

| Load | Pair | p99 difference, median [range] | p50 difference | Disjoint p99 |
| --- | --- | --- | --- | --- |
| alone | the latency ring on the main | -1.98 [-7.94, 3.41] | -4.23 [-6.61, 8.93] | no |
| alone | the Critical queue on the control | -4.20 [-8.37, 3.56] | 1.57 [-2.99, 4.81] | no |
| standard | the latency ring on the main | 318 [316, 321] | 304 [301, 316] | yes |
| standard | the Critical queue on the control | 214 [201, 230] | 105 [100, 110] | yes |
| bulk | the latency ring on the main | 58.7 [-10.6, 75.2] | 1.01 [-2.53, 3.87] | no |
| bulk | the Critical queue on the control | 36.7 [1.39, 68.7] | -1.48 [-6.20, 2.89] | no |
| both | the latency ring on the main | 208 [147, 216] | 191 [165, 217] | yes |
| both | the Critical queue on the control | 83.2 [53.0, 179] | 121 [60.8, 173] | yes |

## Standard's rate with Critical gets beside it

Each Critical side's Standard gets a second against the control's in the same run.

| Load | Side | Of the control's, median [range] |
| --- | --- | --- |
| standard | main | 0.997 [0.993, 1.00] |
| standard | latency | 0.990 [0.982, 0.993] |
| both | main | 0.997 [0.992, 1.00] |
| both | latency | 0.997 [0.991, 0.999] |
