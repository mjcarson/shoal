# I486's A/B: the fix with its lone map's path

`what_an_index_step_costs` (`shoal/tests/ordered_steps.rs`), `before` at `a69ca656` against `after2`, the fix with
its lone map's path (`975a0d90` with the change its follow-up commit holds), each built in a worktree beside the repo
for znver1 with one codegen unit, four rounds ABBA through [host.sh](host.sh), each host's tmdb node, timers and
governor held: titan 2026-12-20 20:13 to 20:17 UTC, europa 20:59 to 21:01 UTC (`DATA=/optane/i486`). Records:
`../shoal-benchmarks/shoal-spike-scan/results/i486/ab2/<host>`. Written by `python3 -I ab.py <records>`.

The runs after a restart find one open map and no delta's share, so they read only the runs; their cost a key moves
with how many runs each side's load left (`r<round>-<side>-<log>.txt`'s `restarted:` line), not with the change.

## titan

Median over the rounds, range in brackets; a later read is each run's second and third. Open maps are a
shard's most open generations as its load ended or its restart began.

| Logs | Read | Runs | Open maps | cost a key, ns: before | cost a key, ns: after2 | mean step on its cpu, us: before | mean step on its cpu, us: after2 | steps a read: before | steps a read: after2 | past 100 us on their cpu: before | past 100 us on their cpu: after2 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| default | resident, first | 0 | 1 to 1 | 161 [160, 165] | 151 [147, 155] | 24.1 [23.4, 24.4] | 22.6 [22.2, 23.3] | 336 [332, 345] | 332 [332, 337] | 0.0 | 0.0 |
| default | resident, later | 0 | 1 to 1 | 158 [156, 160] | 148 [145, 153] | 23.4 [22.8, 23.9] | 22.2 [22.0, 23.1] | 339 [331, 344] | 331 [331, 332] | 0.0 | 0.0 |
| default | after a restart, first | 0 | 1 to 1 | 194 [193, 200] | 182 [178, 184] | 27.9 [27.8, 28.6] | 26.4 [26.0, 27.3] | 348 [345, 351] | 340 [336, 351] | 1.0 [0.0, 2.0] | 0.0 [0.0, 1.0] |
| default | after a restart, later | 0 | 1 to 1 | 168 [160, 177] | 157 [150, 167] | 24.5 [20.0, 26.1] | 22.9 [21.5, 24.4] | 340 [337, 415] | 340 [339, 350] | 0.5 [0.0, 4.0] | 1.0 [0.0, 4.0] |
| 262144 | resident, first | 2,3,4 | 3 to 8 | 777 [593, 954] | 388 [345, 408] | 27.5 [24.5, 29.9] | 20.6 [19.2, 22.7] | 1,402 [1,208, 1,594] | 972 [759, 993] | 1.0 | 0.5 [0.0, 1.0] |
| 262144 | resident, later | 2,3,4 | 3 to 8 | 363 [315, 439] | 353 [293, 410] | 38.5 [19.3, 40.1] | 36.3 [17.0, 39.2] | 456 [419, 1,100] | 467 [392, 1,089] | 0.0 | 0.0 |
| 262144 | after a restart, first | 2,3,4 | 0 to 1 | 362 [334, 369] | 353 [329, 401] | 19.2 [18.2, 19.4] | 18.9 [18.1, 20.2] | 940 [917, 952] | 932 [905, 992] | 0.0 [0.0, 1.0] | 0.0 |
| 262144 | after a restart, later | 2,3,4 | 0 to 1 | 288 [260, 299] | 281 [260, 302] | 38.0 [36.5, 38.7] | 37.2 [36.7, 38.8] | 378 [354, 396] | 370 [352, 405] | 0.0 | 0.0 |
| 16384 | resident, first | 5,7,8,9 | 217 to 236 | 25,181 [24,678, 26,136] | 562 [551, 622] | 365 [357, 380] | 34.4 [33.6, 35.8] | 3,449 [3,438, 3,459] | 828 [802, 870] | 2,844 [2,830, 2,856] | 0.0 |
| 16384 | resident, later | 5,7,8,9 | 217 to 236 | 22,567 [20,571, 24,005] | 472 [389, 565] | 342 [293, 355] | 40.7 [39.1, 42.6] | 3,314 [3,279, 3,506] | 580 [497, 675] | 2,834 [2,821, 2,851] | 1.0 [0.0, 1.0] |
| 16384 | after a restart, first | 4,5,6 | 1 to 1 | 423 [411, 452] | 472 [465, 500] | 20.9 [20.7, 21.7] | 22.1 [22.1, 23.0] | 1,010 [992, 1,042] | 1,066 [1,052, 1,088] | 0.0 [0.0, 1.0] | 1.0 [0.0, 1.0] |
| 16384 | after a restart, later | 4,5,6 | 1 to 1 | 358 [350, 457] | 401 [307, 409] | 40.0 [39.3, 42.1] | 40.6 [37.7, 40.8] | 446 [444, 543] | 493 [404, 503] | 0.0 | 0.0 |

## europa

Median over the rounds, range in brackets; a later read is each run's second and third. Open maps are a
shard's most open generations as its load ended or its restart began.

| Logs | Read | Runs | Open maps | cost a key, ns: before | cost a key, ns: after2 | mean step on its cpu, us: before | mean step on its cpu, us: after2 | steps a read: before | steps a read: after2 | past 100 us on their cpu: before | past 100 us on their cpu: after2 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| default | resident, first | 0 | 1 to 1 | 74.0 [73.0, 84.0] | 71.5 [69.0, 74.0] | 11.2 [11.1, 12.8] | 10.8 [10.4, 11.2] | 331 [331, 332] | 332 [331, 333] | 0.0 | 0.0 |
| default | resident, later | 0 | 1 to 1 | 67.0 [63.0, 71.0] | 61.0 [59.0, 65.0] | 10.1 [9.5, 10.7] | 9.2 [8.9, 9.8] | 331 | 331 | 0.0 [0.0, 1.0] | 0.0 [0.0, 1.0] |
| default | after a restart, first | 0 | 1 to 1 | 98 [95, 104] | 95.0 [92.0, 97.0] | 14.9 [14.3, 15.6] | 14.3 [13.8, 14.6] | 332 [331, 332] | 332 [331, 335] | 0.0 | 0.5 [0.0, 1.0] |
| default | after a restart, later | 0 | 1 to 1 | 80.5 [78.0, 89.0] | 75.0 [74.0, 82.0] | 12.1 [11.8, 13.4] | 11.4 [11.1, 12.3] | 331 | 331 [331, 333] | 0.0 | 0.0 [0.0, 1.0] |
| 262144 | resident, first | 2,3,4,5 | 1 to 9 | 196 [116, 366] | 110 [102, 139] | 12.2 [7.7, 22.8] | 7.3 [6.7, 10.1] | 788 [758, 823] | 758 [686, 763] | 0.0 [0.0, 1.0] | 0.0 |
| 262144 | resident, later | 2,3,4,5 | 1 to 9 | 114 [102, 273] | 93 [87, 153] | 15.5 [11.9, 18.6] | 13.1 [8.2, 14.8] | 331 [331, 733] | 331 [331, 937] | 0.0 | 0.0 |
| 262144 | after a restart, first | 2,3 | 1 to 1 | 110 [107, 114] | 104 [100, 109] | 7.0 [6.9, 7.2] | 6.7 [6.5, 7.0] | 776 [775, 806] | 776 [775, 776] | 0.0 | 0.0 |
| 262144 | after a restart, later | 2,3 | 1 to 1 | 91.0 [89.0, 93.0] | 82.5 [81.0, 92.0] | 13.8 [13.5, 14.0] | 12.4 [12.3, 13.9] | 331 | 331 | 0.0 | 0.0 |
| 16384 | resident, first | 4,5,6,7 | 268 to 274 | 9,648 [9,476, 9,720] | 127 [124, 131] | 149 [146, 150] | 14.3 [13.9, 14.6] | 3,251 [3,231, 3,255] | 444 [441, 450] | 2,190 [2,145, 2,197] | 0.0 |
| 16384 | resident, later | 4,5,6,7 | 268 to 274 | 8,548 [7,984, 9,198] | 120 [118, 124] | 131 [127, 144] | 17.9 [17.3, 18.2] | 3,214 [3,142, 3,281] | 339 [336, 343] | 2,120 [2,077, 2,176] | 0.0 |
| 16384 | after a restart, first | 7 | 1 to 1 | 124 [123, 126] | 126 [122, 129] | 8.0 [7.9, 8.1] | 8.1 [7.8, 8.3] | 780 [780, 781] | 780 [780, 781] | 0.0 | 0.0 |
| 16384 | after a restart, later | 7 | 1 to 1 | 103 [101, 105] | 104 [102, 105] | 15.6 [15.3, 15.9] | 15.6 [15.4, 15.9] | 331 [331, 332] | 331 | 0.0 | 0.0 |
