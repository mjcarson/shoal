# m40-latency-ring's timing, every run

Read from `../shoal-benchmarks/shoal-spike-scan/results/m40/latency-ring.jsonl` by `latency-ring-report.py`: 4 runs, medians over them with their ranges, in µs.

| Load | Side | p50 | p99 | p999 | Standard gets/s | Bulk pages/s | Critical connections |
| --- | --- | --- | --- | --- | --- | --- | --- |
| alone | control (no level) | 193 [170, 205] | 256 [244, 259] | 271 [262, 281] | 0 [0, 0] | 0 [0, 0] | 0 |
| alone | Critical, main ring | 212 [210, 214] | 250 [247, 253] | 267 [257, 278] | 0 [0, 0] | 0 [0, 0] | 4 |
| alone | Critical, latency ring | 213 [211, 214] | 248 [246, 251] | 266 [261, 279] | 0 [0, 0] | 0 [0, 0] | 4 |
| standard | control (no level) | 678 [609, 692] | 1,050 [972, 1,065] | 1,186 [1,116, 1,294] | 1,273,529 [1,240,346, 1,300,254] | 0 [0, 0] | 0 |
| standard | Critical, main ring | 609 [537, 622] | 819 [759, 850] | 956 [828, 1,008] | 1,286,675 [1,252,909, 1,296,380] | 0 [0, 0] | 4 |
| standard | Critical, latency ring | 391 [377, 399] | 619 [594, 646] | 725 [717, 729] | 1,265,939 [1,244,109, 1,269,782] | 0 [0, 0] | 4 |
| both | control (no level) | 811 [799, 821] | 1,406 [1,400, 1,409] | 1,583 [1,548, 1,647] | 1,071,526 [1,056,183, 1,080,282] | 67.8 [66.8, 68.2] | 0 |
| both | Critical, main ring | 652 [636, 662] | 1,095 [1,075, 1,115] | 1,298 [1,261, 1,361] | 1,077,470 [1,037,176, 1,125,565] | 67.5 [65.7, 69.2] | 4 |
| both | Critical, latency ring | 400 [388, 404] | 861 [843, 863] | 1,040 [1,029, 1,077] | 1,037,430 [1,035,875, 1,039,625] | 69.3 [69.1, 69.6] | 4 |

## The latency ring against the main ring, paired by run

Each run's Critical, latency ring p99 over its Critical, main ring p99, and the difference, the main ring's less the latency ring's; positive is the latency ring faster.

| Load | p99 share of the main side's, median [range] | p99 difference | p50 difference | Disjoint p99 |
| --- | --- | --- | --- | --- |
| alone | 0.988 [0.984, 1.01] | 2.94 [-2.18, 4.05] | -0.697 [-1.72, 0.131] | no |
| standard | 0.763 [0.747, 0.782] | 197 [165, 208] | 218 [160, 223] | yes |
| both | 0.779 [0.772, 0.802] | 243 [212, 254] | 257 [236, 260] | yes |

## The latency ring against the control, paired by run

Each run's Critical, latency ring p99 over its control (no level) p99, and the difference, the control's less the latency ring's; positive is Critical faster.

| Load | p99 share of the control side's, median [range] | p99 difference | p50 difference | Disjoint p99 |
| --- | --- | --- | --- | --- |
| alone | 0.968 [0.956, 1.02] | 8.12 [-5.63, 11.4] | -20.2 [-44.3, -6.19] | no |
| standard | 0.602 [0.581, 0.611] | 419 [378, 443] | 287 [232, 293] | yes |
| both | 0.613 [0.599, 0.616] | 545 [537, 565] | 412 [403, 421] | yes |

## The main ring against the control, paired by run

Each run's Critical, main ring p99 over its control (no level) p99, and the difference, the control's less the main ring's; positive is Critical faster.

| Load | p99 share of the control side's, median [range] | p99 difference | p50 difference | Disjoint p99 |
| --- | --- | --- | --- | --- |
| alone | 0.980 [0.971, 1.01] | 5.10 [-3.45, 7.50] | -19.4 [-42.9, -6.20] | no |
| standard | 0.781 [0.778, 0.798] | 222 [212, 234] | 71.2 [64.1, 73.7] | yes |
| both | 0.780 [0.764, 0.793] | 309 [291, 332] | 154 [146, 185] | yes |

## Standard's rate with Critical gets beside it

Each Critical side's Standard gets a second against the control's in the same run.

| Load | Main ring, of the control's | Latency ring, of the control's |
| --- | --- | --- |
| standard | 1.01 [0.997, 1.01] | 0.987 [0.973, 1.02] |
| both | 1.00 [0.969, 1.07] | 0.967 [0.962, 0.984] |
