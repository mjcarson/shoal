# I486's first A/B: the merge with each map's bounds kept, before its lone map's path

`what_an_index_step_costs` (`shoal/tests/ordered_steps.rs`), `before` at `a69ca656` against `after` at the fix's
commit `975a0d90`, each built in a worktree beside the repo for znver1 with one codegen unit, four rounds ABBA through
[host.sh](host.sh) on titan, 2026-12-20 20:04 to 20:08 UTC, its tmdb node, timers and governor held. Records:
`../shoal-benchmarks/shoal-spike-scan/results/i486/ab/titan`. Written by `python3 -I ab.py <records>`.

At one map (the default logs) a key cost 6 to 7% more than before, the two sides' ranges apart: the heap's step after
every entry, which a lone map never needs. The lone map's path ([ab2-report.md](ab2-report.md)) came of it.

## titan

Median over the rounds, range in brackets; a later read is each run's second and third. Open maps are a
shard's most open generations as its load ended or its restart began.

| Logs | Read | Runs | Open maps | cost a key, ns: before | cost a key, ns: after | mean step on its cpu, us: before | mean step on its cpu, us: after | steps a read: before | steps a read: after | past 100 us on their cpu: before | past 100 us on their cpu: after |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| default | resident, first | 0 | 1 to 1 | 159 [157, 167] | 171 [169, 175] | 23.8 [23.3, 24.5] | 25.6 [25.4, 26.4] | 336 [332, 344] | 333 [332, 335] | 0.0 | 0.0 |
| default | resident, later | 0 | 1 to 1 | 158 [157, 162] | 168 [167, 169] | 23.9 [22.9, 24.0] | 25.4 [24.9, 25.6] | 334 [331, 344] | 332 [331, 336] | 0.0 | 0.0 |
| default | after a restart, first | 0 | 1 to 1 | 193 [190, 197] | 205 [203, 207] | 28.0 [27.7, 28.5] | 30.4 [30.1, 30.4] | 344 [343, 346] | 338 [337, 341] | 0.5 [0.0, 2.0] | 2.0 [1.0, 3.0] |
| default | after a restart, later | 0 | 1 to 1 | 169 [160, 177] | 179 [174, 181] | 24.1 [18.7, 26.1] | 24.7 [19.7, 27.1] | 342 [339, 452] | 359 [334, 452] | 0.5 [0.0, 4.0] | 0.5 [0.0, 2.0] |
| 262144 | resident, first | 2,4,5 | 2 to 7 | 743 [522, 754] | 398 [373, 432] | 27.0 [23.2, 27.2] | 20.4 [19.9, 22.9] | 1,377 [1,124, 1,385] | 998 [813, 1,038] | 1.0 | 0.0 [0.0, 1.0] |
| 262144 | resident, later | 2,4,5 | 2 to 7 | 368 [311, 377] | 372 [326, 478] | 34.8 [19.5, 40.1] | 30.8 [17.7, 40.4] | 522 [413, 953] | 622 [409, 1,302] | 0.0 | 0.0 [0.0, 1.0] |
| 262144 | after a restart, first | 2,3 | 1 to 1 | 378 [336, 399] | 360 [343, 395] | 19.5 [18.0, 19.9] | 19.1 [18.5, 20.5] | 970 [934, 1,002] | 940 [926, 963] | 0.0 [0.0, 1.0] | 0.0 |
| 262144 | after a restart, later | 2,3 | 1 to 1 | 295 [255, 302] | 280 [261, 300] | 37.3 [36.9, 38.6] | 37.5 [36.9, 38.7] | 388 [345, 406] | 370 [351, 399] | 0.0 | 0.0 |
| 16384 | resident, first | 5,7,8,9 | 215 to 235 | 24,908 [24,252, 25,709] | 638 [548, 721] | 361 [351, 375] | 36.0 [33.7, 37.1] | 3,446 [3,432, 3,457] | 888 [814, 971] | 2,831 [2,822, 2,845] | 0.0 |
| 16384 | resident, later | 5,7,8,9 | 215 to 235 | 22,969 [21,779, 24,948] | 466 [376, 599] | 349 [333, 379] | 40.8 [38.3, 42.7] | 3,282 [3,267, 3,396] | 572 [491, 701] | 2,835 [2,821, 2,870] | 1.0 [0.0, 2.0] |
| 16384 | after a restart, first | 4,5 | 1 to 1 | 475 [464, 488] | 426 [405, 476] | 22.2 [22.0, 22.3] | 21.0 [20.6, 22.3] | 1,068 [1,039, 1,106] | 1,010 [981, 1,067] | 0.0 | 0.0 |
| 16384 | after a restart, later | 4,5 | 1 to 1 | 404 [341, 430] | 366 [343, 401] | 40.8 [39.0, 41.6] | 39.7 [39.3, 41.0] | 496 [438, 517] | 460 [433, 490] | 0.0 | 0.0 |
