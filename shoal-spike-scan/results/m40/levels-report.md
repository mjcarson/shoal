# m40-shard's timing, every run

Read from `../shoal-benchmarks/shoal-spike-scan/results/m40/levels.jsonl` by `levels-report.py`: 4 runs, medians over them with their ranges, in µs.

| Load | Side | p50 | p99 | p999 | Standard gets/s | Bulk pages/s | Critical connections |
| --- | --- | --- | --- | --- | --- | --- | --- |
| alone | control | 219 [202, 223] | 253 [246, 256] | 272 [263, 281] | 0 [0, 0] | 0 [0, 0] | 0 |
| alone | critical | 213 [213, 214] | 245 [241, 253] | 259 [257, 282] | 0 [0, 0] | 0 [0, 0] | 4 |
| standard | control | 680 [674, 687] | 1,045 [1,037, 1,064] | 1,196 [1,141, 1,248] | 1,272,950 [1,259,444, 1,285,860] | 0 [0, 0] | 0 |
| standard | critical | 636 [629, 639] | 800 [789, 827] | 980 [970, 997] | 1,253,069 [1,237,119, 1,267,874] | 0 [0, 0] | 4 |
| bulk | control | 138 [131, 139] | 878 [829, 906] | 1,016 [998, 1,053] | 0 [0, 0] | 90.6 [87.6, 90.6] | 0 |
| bulk | critical | 135 [132, 136] | 857 [842, 870] | 1,020 [985, 1,045] | 0 [0, 0] | 89.4 [88.5, 89.9] | 4 |
| both | control | 771 [681, 789] | 1,300 [1,128, 1,400] | 1,560 [1,523, 1,631] | 1,073,406 [1,059,309, 1,093,648] | 68.0 [67.7, 68.5] | 0 |
| both | critical | 659 [601, 666] | 1,102 [1,007, 1,127] | 1,371 [1,308, 1,398] | 1,067,908 [1,051,228, 1,094,094] | 68.5 [67.2, 69.1] | 4 |

## Critical against the control, paired by run

Each run's Critical p99 over its control's, and the difference, the control's less Critical's; positive is Critical faster.

| Load | p99 share of the control's, median [range] | p99 difference | p50 difference | Disjoint p99 |
| --- | --- | --- | --- | --- |
| alone | 0.978 [0.952, 0.996] | 5.43 [1.00, 12.2] | 5.55 [-11.4, 10.1] | no |
| standard | 0.766 [0.742, 0.797] | 245 [210, 275] | 46.8 [36.3, 51.8] | yes |
| bulk | 0.975 [0.959, 1.02] | 21.6 [-13.6, 36.9] | 3.05 [-0.641, 4.10] | no |
| both | 0.856 [0.790, 0.893] | 188 [121, 294] | 107 [80.2, 134] | yes |

## Standard's rate with Critical gets beside it

The Critical side's Standard gets a second against the control's in the same run.

| Load | Of the control's, median [range] |
| --- | --- |
| standard | 0.986 [0.972, 0.994] |
| both | 0.991 [0.971, 1.03] |