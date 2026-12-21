# Item 487 in process on europa, before and after

`python3 -I ab.py ab/europa` over `../shoal-benchmarks/shoal-spike-scan/results/i487/ab/europa`: `what_an_index_step_costs`,
`4ecc9346` (before) against `8919b4d0` (after), four rounds turned ABBA, glibc's allocator, at the node's own intent
log and at 256 KiB and 16 KiB, the performance governor, europa's tmdb node and timers held, reef.service left running
(2026-12-21, 03:43 to 03:47 UTC).

## europa

Median over the rounds, range in brackets; a later read is each run's second and third. Open maps are a
shard's most open generations as its load ended or its restart began.

| Logs | Read | Runs | Open maps | cost a key, ns: before | cost a key, ns: after | mean step on its cpu, us: before | mean step on its cpu, us: after | steps a read: before | steps a read: after | past 100 us on their cpu: before | past 100 us on their cpu: after |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| default | resident, first | 0 | 1 to 1 | 70.0 [70.0, 73.0] | 75.5 [74.0, 77.0] | 10.6 [10.5, 11.1] | 8.0 [7.7, 8.1] | 331 | 477 | 0.0 [0.0, 1.0] | 0.0 |
| default | resident, later | 0 | 1 to 1 | 62.0 [59.0, 66.0] | 64.5 [62.0, 67.0] | 9.4 [9.0, 10.0] | 6.8 [6.5, 7.0] | 331 | 477 | 0.0 [0.0, 1.0] | 0.0 |
| default | after a restart, first | 0 | 1 to 1 | 94.0 [94.0, 95.0] | 97.0 [96.0, 99.0] | 14.2 [14.1, 14.3] | 10.1 [10.1, 10.3] | 331 [331, 334] | 477 [477, 480] | 0.0 | 0.0 [0.0, 1.0] |
| default | after a restart, later | 0 | 1 to 1 | 75.0 [74.0, 77.0] | 81.0 [79.0, 96.0] | 11.4 [11.1, 11.6] | 8.5 [8.3, 10.1] | 331 | 477 | 0.0 | 0.0 [0.0, 1.0] |
| 262144 | resident, first | 2,3,4,5 | 1 to 9 | 150 [104, 158] | 132 [106, 161] | 9.2 [6.9, 9.6] | 8.1 [5.9, 8.4] | 810 [759, 821] | 868 [784, 964] | 0.0 | 0.0 |
| 262144 | resident, later | 2,3,4,5 | 1 to 9 | 99 [88, 152] | 108 [91, 180] | 13.2 [8.8, 15.4] | 9.6 [7.3, 13.0] | 331 [331, 820] | 516 [477, 1,095] | 0.0 | 0.0 |
| 262144 | after a restart, first | 2,3 | 1 to 1 | 104 [98, 112] | 102 [100, 123] | 6.7 [6.3, 7.2] | 5.5 [5.4, 6.7] | 776 [775, 776] | 921 [921, 922] | 0.0 | 0.0 |
| 262144 | after a restart, later | 2,3 | 1 to 1 | 84.0 [80.0, 92.0] | 83.5 [82.0, 94.0] | 12.6 [12.1, 13.9] | 8.8 [8.6, 9.9] | 331 | 477 | 0.0 | 0.0 |
| 16384 | resident, first | 3,4,6,10 | 120 to 273 | 128 [124, 129] | 133 [128, 182] | 14.2 [14.0, 14.4] | 11.1 [10.8, 11.3] | 448 [444, 454] | 596 [590, 811] | 0.0 | 0.0 |
| 16384 | resident, later | 3,4,6,10 | 120 to 273 | 122 [118, 133] | 126 [122, 199] | 17.9 [17.2, 19.3] | 12.6 [8.1, 13.6] | 340 [338, 343] | 486 [481, 1,228] | 0.0 | 0.0 |
| 16384 | after a restart, first | 7 | 1 to 1 | 121 [118, 125] | 126 [124, 127] | 7.8 [7.6, 8.0] | 6.8 [6.7, 6.9] | 780 | 926 | 0.0 | 0.0 |
| 16384 | after a restart, later | 7 | 1 to 1 | 102 [100, 103] | 105 [104, 107] | 15.4 [15.0, 15.5] | 11.0 [10.9, 11.2] | 331 | 477 | 0.0 | 0.0 |
