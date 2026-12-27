# M40's exit: the Critical row, every run

`levels_timing` at `2384ebc4` (the product at `4a52dd19`, `m40-review`), europa in process, one shard on cpu 8, the client on cpus 12 to 14, storage on the Optane, the governor at performance and the tmdb node held from 06:21 to 06:35 on 2026-12-27; F174's defaults: control and critical, runs A B B A, 20 s arms, Critical gets at 200 a second. The row's rule: a Critical get's p99 beside Standard gets at saturation within W7's budget of its p99 alone, `max(1.10 × alone, alone + 0.1 ms)`, at the median over runs.

Read from `../shoal-benchmarks/shoal-spike-scan/results/m40/exit-critical.jsonl` by `levels-report.py`: 4 runs, medians over them with their ranges, in µs.

| Load | Side | p50 | p99 | p999 | Standard gets/s | Bulk pages/s | Critical connections |
| --- | --- | --- | --- | --- | --- | --- | --- |
| alone | control | 168 [157, 176] | 213 [209, 228] | 235 [231, 247] | 0 [0, 0] | 0 [0, 0] | 0 |
| alone | critical | 214 [203, 214] | 250 [246, 278] | 270 [268, 452] | 0 [0, 0] | 0 [0, 0] | 4 |
| standard | control | 686 [673, 707] | 1,044 [1,016, 1,075] | 1,197 [1,154, 1,251] | 1,260,041 [1,221,765, 1,287,570] | 0 [0, 0] | 0 |
| standard | critical | 398 [395, 399] | 631 [631, 642] | 732 [719, 1,151] | 1,231,125 [1,169,988, 1,251,239] | 0 [0, 0] | 4 |
| bulk | control | 152 [134, 168] | 912 [837, 960] | 1,094 [967, 1,168] | 0 [0, 0] | 91.3 [89.4, 92.4] | 0 |
| bulk | critical | 136 [133, 138] | 789 [788, 824] | 896 [877, 908] | 0 [0, 0] | 91.6 [91.1, 92.3] | 4 |
| both | control | 806 [695, 834] | 1,397 [1,269, 1,455] | 1,564 [1,511, 1,600] | 1,069,821 [1,031,888, 1,075,084] | 68.0 [67.4, 68.9] | 0 |
| both | critical | 414 [396, 418] | 860 [846, 886] | 1,099 [1,015, 1,109] | 1,008,235 [1,005,076, 1,033,649] | 69.3 [67.5, 70.0] | 4 |

## Critical against the control, paired by run

Each run's Critical p99 over its control's, and the difference, the control's less Critical's; positive is Critical faster.

| Load | p99 share of the control's, median [range] | p99 difference | p50 difference | Disjoint p99 |
| --- | --- | --- | --- | --- |
| alone | 1.18 [1.09, 1.32] | -37.2 [-66.8, -20.3] | -46.2 [-56.1, -27.2] | yes |
| standard | 0.609 [0.588, 0.621] | 408 [385, 443] | 289 [274, 309] | yes |
| bulk | 0.884 [0.820, 0.946] | 107 [47.0, 172] | 15.3 [0.482, 32.3] | yes |
| both | 0.627 [0.581, 0.672] | 520 [416, 609] | 389 [299, 423] | yes |

## Standard's rate with Critical gets beside it

The Critical side's Standard gets a second against the control's in the same run.

| Load | Of the control's, median [range] |
| --- | --- |
| standard | 0.973 [0.934, 1.01] |
| both | 0.941 [0.937, 1.00] |