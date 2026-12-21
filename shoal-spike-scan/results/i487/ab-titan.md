# Item 487 in process on titan, before and after

`python3 -I ab.py ab/titan` over `../shoal-benchmarks/shoal-spike-scan/results/i487/ab/titan`: `what_an_index_step_costs`,
`4ecc9346` (before) against `8919b4d0` (after), four rounds turned ABBA, glibc's allocator, at the node's own intent
log and at 256 KiB and 16 KiB, the performance governor, titan's tmdb node and timers held (2026-12-20, 23:16 to 23:20 UTC).

## titan

Median over the rounds, range in brackets; a later read is each run's second and third. Open maps are a
shard's most open generations as its load ended or its restart began.

| Logs | Read | Runs | Open maps | cost a key, ns: before | cost a key, ns: after | mean step on its cpu, us: before | mean step on its cpu, us: after | steps a read: before | steps a read: after | past 100 us on their cpu: before | past 100 us on their cpu: after |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| default | resident, first | 0 | 1 to 1 | 148 [148, 167] | 163 [154, 166] | 22.3 [22.3, 24.7] | 17.0 [16.1, 17.3] | 332 [332, 338] | 478 [478, 481] | 0.0 | 0.0 |
| default | resident, later | 0 | 1 to 1 | 148 [146, 164] | 158 [152, 167] | 22.4 [22.0, 24.5] | 16.6 [16.0, 17.5] | 331 [331, 339] | 477 | 0.0 | 0.0 |
| default | after a restart, first | 0 | 1 to 1 | 183 [178, 188] | 194 [192, 208] | 26.8 [25.9, 27.0] | 19.8 [19.3, 21.2] | 344 [342, 349] | 490 [485, 497] | 0.5 [0.0, 2.0] | 0.0 [0.0, 1.0] |
| default | after a restart, later | 0 | 1 to 1 | 157 [148, 167] | 169 [156, 181] | 23.1 [21.8, 24.5] | 17.0 [15.1, 18.2] | 340 [339, 345] | 482 [479, 598] | 1.0 [0.0, 4.0] | 0.5 [0.0, 2.0] |
| 262144 | resident, first | 2,3,4,5,6 | 2 to 7 | 415 [366, 442] | 408 [358, 452] | 20.5 [19.7, 20.9] | 18.2 [17.6, 19.8] | 1,012 [929, 1,058] | 1,088 [1,012, 1,216] | 0.0 | 0.0 |
| 262144 | resident, later | 2,3,4,5,6 | 2 to 7 | 350 [346, 422] | 357 [315, 407] | 39.4 [19.2, 39.9] | 26.2 [15.4, 30.4] | 444 [434, 1,098] | 675 [545, 1,323] | 0.0 | 0.0 |
| 262144 | after a restart, first | 2,3,4 | 1 to 1 | 369 [367, 372] | 368 [337, 431] | 19.3 [19.3, 19.6] | 16.6 [16.2, 19.0] | 954 [946, 956] | 1,108 [1,042, 1,135] | 0.0 [0.0, 1.0] | 0.0 |
| 262144 | after a restart, later | 2,3,4 | 1 to 1 | 296 [275, 298] | 286 [272, 363] | 38.6 [37.1, 38.9] | 27.9 [27.3, 30.7] | 382 [371, 387] | 514 [498, 592] | 0.0 | 0.0 |
| 16384 | resident, first | 5,6,7,8,9 | 216 to 236 | 578 [573, 640] | 626 [575, 666] | 34.0 [33.5, 36.1] | 30.4 [28.9, 31.2] | 854 [848, 887] | 1,029 [994, 1,068] | 0.0 | 0.0 |
| 16384 | resident, later | 5,6,7,8,9 | 216 to 236 | 436 [390, 475] | 502 [348, 567] | 40.4 [39.5, 41.3] | 32.9 [28.1, 34.4] | 540 [494, 578] | 762 [620, 824] | 0.5 [0.0, 1.0] | 0.0 |
| 16384 | after a restart, first | 4,5 | 1 to 1 | 448 [418, 479] | 492 [483, 495] | 21.7 [20.9, 22.6] | 20.1 [20.0, 20.1] | 1,030 [997, 1,059] | 1,226 [1,208, 1,231] | 0.0 | 0.0 [0.0, 1.0] |
| 16384 | after a restart, later | 4,5 | 1 to 1 | 381 [358, 408] | 416 [411, 427] | 40.5 [39.7, 40.9] | 32.2 [31.9, 32.3] | 471 [446, 505] | 650 [640, 661] | 0.0 | 0.0 [0.0, 1.0] |
