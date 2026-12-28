# Item 549's cause: the drivers' failure arm, by side

<!-- written by exit-drivers.py: python3 -I shoal-spike-scan/results/m40/exit-drivers.py ../shoal-benchmarks/shoal-spike-scan/results/m40-i549/m23, and .../m40-i549/quick for the quick passes -->

Four rounds, 2026-12-27 21:48 to 23:30, on M40's exit's build (`2384ebc4`, the product at `4a52dd19`, every capture's
`program_sha256` `d226d93b…`, the build's): `get100` of 1 MiB objects at 2 in flight, a pool device failed 34.8 s
into each arm, a cluster of its own an arm, the tmdb schema's copy with `bulk` left out (item 548), the sides' order
reversed in even rounds. **base** is the defaults; **shut** is `levels.bulk.hold: 1s`, every gate shut; **ceiling** is
`recovery_ceiling: 16MiB` on every solid state pool device, titan's gate open as at the defaults. `--event-timeout
400`, so a shut side's moves are cut at 400 s, unfinished. F180's figures are each member's over the event's window,
from its asking to its done or its timeout and four seconds more. *Gets during over before* is each run's own, paired.
The predictions are [i549-predictions.md](i549-predictions.md), its addendum written after the quick passes below.

## The counted rounds
### base get100/s1m/c2/device_fail

| Figure | r1 | r2 | r3 | r4 | Median [range] |
| --- | --- | --- | --- | --- | --- |
| event done after s | 91.12 | 101.1 | 91.12 | 91.11 | 91.1 [91.1, 101] (n 4) |
| outcome | finished | finished | finished | finished | finished, finished, finished, finished |
| gets/s before | 241.4 | 296.9 | 201.7 | 218.4 | 230 [202, 297] (n 4) |
| get p99 ms before | 21.07 | 20.85 | 21.38 | 21.31 | 21.2 [20.8, 21.4] (n 4) |
| gets/s during | 140.3 | 153 | 113.8 | 129.8 | 135 [114, 153] (n 4) |
| get p99 ms during | 58.98 | 53.98 | 64.38 | 59.2 | 59.1 [54, 64.4] (n 4) |
| gets during over before | 0.5809 | 0.5152 | 0.5641 | 0.5945 | 0.573 [0.515, 0.594] (n 4) |
| get p99 during over before | 2.799 | 2.589 | 3.012 | 2.778 | 2.79 [2.59, 3.01] (n 4) |
| europa Bulk device I/Os | 1.164e+04 | 1.17e+04 | 1.146e+04 | 1.13e+04 | 1.16e+04 [1.13e+04, 1.17e+04] (n 4) |
| europa Bulk gate shut share | 0.8509 | 0.8563 | 0.8153 | 0.8289 | 0.84 [0.815, 0.856] (n 4) |
| europa Standard device I/Os | 1.638e+04 | 1.936e+04 | 1.419e+04 | 1.533e+04 | 1.59e+04 [1.42e+04, 1.94e+04] (n 4) |
| titan Bulk device I/Os | 8229 | 8281 | 8268 | 8179 | 8.25e+03 [8.18e+03, 8.28e+03] (n 4) |
| titan Bulk gate shut share | 0.01407 | 0.01667 | 0.01408 | 0.01433 | 0.0142 [0.0141, 0.0167] (n 4) |
| titan Standard device I/Os | 8266 | 8671 | 9210 | 8671 | 8.67e+03 [8.27e+03, 9.21e+03] (n 4) |
| hyperion Bulk device I/Os | 3248 | 3222 | 3413 | 3148 | 3.24e+03 [3.15e+03, 3.41e+03] (n 4) |
| hyperion Bulk gate shut share | 0.6154 | 0.6951 | 0.3089 | 0.52 | 0.568 [0.309, 0.695] (n 4) |
| hyperion Standard device I/Os | 1.038e+04 | 9384 | 9908 | 1.009e+04 | 1e+04 [9.38e+03, 1.04e+04] (n 4) |

### ceiling get100/s1m/c2/device_fail

| Figure | r1 | r2 | r3 | r4 | Median [range] |
| --- | --- | --- | --- | --- | --- |
| event done after s | 303.3 | 300.4 | 298.4 | 309.4 | 302 [298, 309] (n 4) |
| outcome | finished | finished | finished | finished | finished, finished, finished, finished |
| gets/s before | 271.7 | 189.1 | 223.5 | 219 | 221 [189, 272] (n 4) |
| get p99 ms before | 21.02 | 24.77 | 21.21 | 21.17 | 21.2 [21, 24.8] (n 4) |
| gets/s during | 216.3 | 153.3 | 183.4 | 172.9 | 178 [153, 216] (n 4) |
| get p99 ms during | 33.12 | 35.97 | 33.28 | 34.78 | 34 [33.1, 36] (n 4) |
| gets during over before | 0.7961 | 0.8106 | 0.8206 | 0.7896 | 0.803 [0.79, 0.821] (n 4) |
| get p99 during over before | 1.575 | 1.452 | 1.569 | 1.643 | 1.57 [1.45, 1.64] (n 4) |
| europa Bulk device I/Os | 1.083e+04 | 1.102e+04 | 1.099e+04 | 1.11e+04 | 1.1e+04 [1.08e+04, 1.11e+04] (n 4) |
| europa Bulk gate shut share | 0.9016 | 0.8556 | 0.8673 | 0.8618 | 0.865 [0.856, 0.902] (n 4) |
| europa Standard device I/Os | 5.484e+04 | 3.672e+04 | 4.25e+04 | 4.319e+04 | 4.28e+04 [3.67e+04, 5.48e+04] (n 4) |
| titan Bulk device I/Os | 8187 | 8129 | 8224 | 8209 | 8.2e+03 [8.13e+03, 8.22e+03] (n 4) |
| titan Bulk gate shut share | 0.109 | 0.1109 | 0.1082 | 0.1137 | 0.11 [0.108, 0.114] (n 4) |
| titan Standard device I/Os | 2.18e+04 | 2.529e+04 | 2.11e+04 | 2.402e+04 | 2.29e+04 [2.11e+04, 2.53e+04] (n 4) |
| hyperion Bulk device I/Os | 3348 | 3223 | 3305 | 3283 | 3.29e+03 [3.22e+03, 3.35e+03] (n 4) |
| hyperion Bulk gate shut share | 0.8398 | 0.6235 | 0.7022 | 0.7586 | 0.73 [0.624, 0.84] (n 4) |
| hyperion Standard device I/Os | 2.352e+04 | 2.012e+04 | 2.503e+04 | 2.335e+04 | 2.34e+04 [2.01e+04, 2.5e+04] (n 4) |

### shut get100/s1m/c2/device_fail

| Figure | r1 | r2 | r3 | r4 | Median [range] |
| --- | --- | --- | --- | --- | --- |
| outcome | unfinished | unfinished | unfinished | unfinished | unfinished, unfinished, unfinished, unfinished |
| gets/s before | 228.8 | 229.2 | 219.2 | 264.1 | 229 [219, 264] (n 4) |
| get p99 ms before | 21.18 | 21.17 | 21.36 | 21.17 | 21.2 [21.2, 21.4] (n 4) |
| gets/s during | 190.9 | 190.1 | 179.9 | 228.8 | 191 [180, 229] (n 4) |
| get p99 ms during | 31.7 | 31.86 | 32.93 | 28.16 | 31.8 [28.2, 32.9] (n 4) |
| gets during over before | 0.8345 | 0.8293 | 0.8206 | 0.8665 | 0.832 [0.821, 0.867] (n 4) |
| get p99 during over before | 1.496 | 1.505 | 1.542 | 1.33 | 1.5 [1.33, 1.54] (n 4) |
| europa Bulk device I/Os | 5329 | 5210 | 5278 | 5717 | 5.3e+03 [5.21e+03, 5.72e+03] (n 4) |
| europa Bulk gate shut share | 1 | 1 | 1 | 1 | 1 [1, 1] (n 4) |
| europa Standard device I/Os | 5.494e+04 | 5.396e+04 | 5.329e+04 | 6.466e+04 | 5.44e+04 [5.33e+04, 6.47e+04] (n 4) |
| titan Bulk device I/Os | 2541 | 2487 | 2492 | 2930 | 2.52e+03 [2.49e+03, 2.93e+03] (n 4) |
| titan Bulk gate shut share | 1 | 1 | 1 | 1 | 1 [1, 1] (n 4) |
| titan Standard device I/Os | 2.507e+04 | 2.367e+04 | 2.721e+04 | 1.699e+04 | 2.44e+04 [1.7e+04, 2.72e+04] (n 4) |
| hyperion Bulk device I/Os | 1434 | 1495 | 1411 | 1554 | 1.46e+03 [1.41e+03, 1.55e+03] (n 4) |
| hyperion Bulk gate shut share | 1 | 1 | 1 | 1 | 1 [1, 1] (n 4) |
| hyperion Standard device I/Os | 2.09e+04 | 2.256e+04 | 1.767e+04 | 3.1e+04 | 2.17e+04 [1.77e+04, 3.1e+04] (n 4) |

## The quick passes, a round a side

The first ran base, hold (`hold: 50ms`) and depth (`depth: 4`) at a 1,200 s timeout; the second shut and ceiling.
Their sides' captures were moved aside before the counted rounds took the same names.
### base get100/s1m/c2/device_fail

| Figure | r1 | Median [range] |
| --- | --- | --- |
| event done after s | 89.11 | 89.1 [89.1, 89.1] (n 1) |
| outcome | finished | finished |
| gets/s before | 226.6 | 227 [227, 227] (n 1) |
| get p99 ms before | 23.98 | 24 [24, 24] (n 1) |
| gets/s during | 137.5 | 137 [137, 137] (n 1) |
| get p99 ms during | 63.9 | 63.9 [63.9, 63.9] (n 1) |
| gets during over before | 0.6067 | 0.607 [0.607, 0.607] (n 1) |
| get p99 during over before | 2.665 | 2.66 [2.66, 2.66] (n 1) |
| europa Bulk device I/Os | 1.121e+04 | 1.12e+04 [1.12e+04, 1.12e+04] (n 1) |
| europa Bulk gate shut share | 0.8557 | 0.856 [0.856, 0.856] (n 1) |
| europa Standard device I/Os | 1.647e+04 | 1.65e+04 [1.65e+04, 1.65e+04] (n 1) |
| titan Bulk device I/Os | 8311 | 8.31e+03 [8.31e+03, 8.31e+03] (n 1) |
| titan Bulk gate shut share | 0.01296 | 0.013 [0.013, 0.013] (n 1) |
| titan Standard device I/Os | 9248 | 9.25e+03 [9.25e+03, 9.25e+03] (n 1) |
| hyperion Bulk device I/Os | 3181 | 3.18e+03 [3.18e+03, 3.18e+03] (n 1) |
| hyperion Bulk gate shut share | 0.3774 | 0.377 [0.377, 0.377] (n 1) |
| hyperion Standard device I/Os | 9674 | 9.67e+03 [9.67e+03, 9.67e+03] (n 1) |

### ceiling get100/s1m/c2/device_fail

| Figure | r1 | Median [range] |
| --- | --- | --- |
| event done after s | 294.4 | 294 [294, 294] (n 1) |
| outcome | finished | finished |
| gets/s before | 234.1 | 234 [234, 234] (n 1) |
| get p99 ms before | 24.25 | 24.3 [24.3, 24.3] (n 1) |
| gets/s during | 198.3 | 198 [198, 198] (n 1) |
| get p99 ms during | 33.41 | 33.4 [33.4, 33.4] (n 1) |
| gets during over before | 0.8471 | 0.847 [0.847, 0.847] (n 1) |
| get p99 during over before | 1.377 | 1.38 [1.38, 1.38] (n 1) |
| europa Bulk device I/Os | 1.073e+04 | 1.07e+04 [1.07e+04, 1.07e+04] (n 1) |
| europa Bulk gate shut share | 0.88 | 0.88 [0.88, 0.88] (n 1) |
| europa Standard device I/Os | 4.625e+04 | 4.63e+04 [4.63e+04, 4.63e+04] (n 1) |
| titan Bulk device I/Os | 8083 | 8.08e+03 [8.08e+03, 8.08e+03] (n 1) |
| titan Bulk gate shut share | 0.1171 | 0.117 [0.117, 0.117] (n 1) |
| titan Standard device I/Os | 2.05e+04 | 2.05e+04 [2.05e+04, 2.05e+04] (n 1) |
| hyperion Bulk device I/Os | 3251 | 3.25e+03 [3.25e+03, 3.25e+03] (n 1) |
| hyperion Bulk gate shut share | 0.8866 | 0.887 [0.887, 0.887] (n 1) |
| hyperion Standard device I/Os | 2.508e+04 | 2.51e+04 [2.51e+04, 2.51e+04] (n 1) |

### depth get100/s1m/c2/device_fail

| Figure | r1 | Median [range] |
| --- | --- | --- |
| event done after s | 87.11 | 87.1 [87.1, 87.1] (n 1) |
| outcome | finished | finished |
| gets/s before | 279.6 | 280 [280, 280] (n 1) |
| get p99 ms before | 21.01 | 21 [21, 21] (n 1) |
| gets/s during | 154.1 | 154 [154, 154] (n 1) |
| get p99 ms during | 55.74 | 55.7 [55.7, 55.7] (n 1) |
| gets during over before | 0.551 | 0.551 [0.551, 0.551] (n 1) |
| get p99 during over before | 2.654 | 2.65 [2.65, 2.65] (n 1) |
| europa Bulk device I/Os | 1.108e+04 | 1.11e+04 [1.11e+04, 1.11e+04] (n 1) |
| europa Bulk gate shut share | 0.8722 | 0.872 [0.872, 0.872] (n 1) |
| europa Standard device I/Os | 1.779e+04 | 1.78e+04 [1.78e+04, 1.78e+04] (n 1) |
| titan Bulk device I/Os | 8265 | 8.26e+03 [8.26e+03, 8.26e+03] (n 1) |
| titan Bulk gate shut share | 0.01308 | 0.0131 [0.0131, 0.0131] (n 1) |
| titan Standard device I/Os | 8227 | 8.23e+03 [8.23e+03, 8.23e+03] (n 1) |
| hyperion Bulk device I/Os | 3512 | 3.51e+03 [3.51e+03, 3.51e+03] (n 1) |
| hyperion Bulk gate shut share | 0.8148 | 0.815 [0.815, 0.815] (n 1) |
| hyperion Standard device I/Os | 9485 | 9.48e+03 [9.48e+03, 9.48e+03] (n 1) |

### hold get100/s1m/c2/device_fail

| Figure | r1 | Median [range] |
| --- | --- | --- |
| event done after s | 101.1 | 101 [101, 101] (n 1) |
| outcome | finished | finished |
| gets/s before | 250.5 | 251 [251, 251] (n 1) |
| get p99 ms before | 21.17 | 21.2 [21.2, 21.2] (n 1) |
| gets/s during | 148.3 | 148 [148, 148] (n 1) |
| get p99 ms during | 63.07 | 63.1 [63.1, 63.1] (n 1) |
| gets during over before | 0.5921 | 0.592 [0.592, 0.592] (n 1) |
| get p99 during over before | 2.98 | 2.98 [2.98, 2.98] (n 1) |
| europa Bulk device I/Os | 1.135e+04 | 1.14e+04 [1.14e+04, 1.14e+04] (n 1) |
| europa Bulk gate shut share | 0.9703 | 0.97 [0.97, 0.97] (n 1) |
| europa Standard device I/Os | 1.815e+04 | 1.82e+04 [1.82e+04, 1.82e+04] (n 1) |
| titan Bulk device I/Os | 8314 | 8.31e+03 [8.31e+03, 8.31e+03] (n 1) |
| titan Bulk gate shut share | 0.02267 | 0.0227 [0.0227, 0.0227] (n 1) |
| titan Standard device I/Os | 9754 | 9.75e+03 [9.75e+03, 9.75e+03] (n 1) |
| hyperion Bulk device I/Os | 3289 | 3.29e+03 [3.29e+03, 3.29e+03] (n 1) |
| hyperion Bulk gate shut share | 0.5547 | 0.555 [0.555, 0.555] (n 1) |
| hyperion Standard device I/Os | 9612 | 9.61e+03 [9.61e+03, 9.61e+03] (n 1) |

### shut get100/s1m/c2/device_fail

| Figure | r1 | Median [range] |
| --- | --- | --- |
| outcome | unfinished | unfinished |
| gets/s before | 267 | 267 [267, 267] (n 1) |
| get p99 ms before | 20.98 | 21 [21, 21] (n 1) |
| gets/s during | 228.5 | 229 [229, 229] (n 1) |
| get p99 ms during | 29.61 | 29.6 [29.6, 29.6] (n 1) |
| gets during over before | 0.8559 | 0.856 [0.856, 0.856] (n 1) |
| get p99 during over before | 1.412 | 1.41 [1.41, 1.41] (n 1) |
| europa Bulk device I/Os | 1.045e+04 | 1.04e+04 [1.04e+04, 1.04e+04] (n 1) |
| europa Bulk gate shut share | 1 | 1 [1, 1] (n 1) |
| europa Standard device I/Os | 2.014e+05 | 2.01e+05 [2.01e+05, 2.01e+05] (n 1) |
| titan Bulk device I/Os | 7530 | 7.53e+03 [7.53e+03, 7.53e+03] (n 1) |
| titan Bulk gate shut share | 1 | 1 [1, 1] (n 1) |
| titan Standard device I/Os | 6.577e+04 | 6.58e+04 [6.58e+04, 6.58e+04] (n 1) |
| hyperion Bulk device I/Os | 3063 | 3.06e+03 [3.06e+03, 3.06e+03] (n 1) |
| hyperion Bulk gate shut share | 1 | 1 [1, 1] (n 1) |
| hyperion Standard device I/Os | 7.915e+04 | 7.92e+04 [7.92e+04, 7.92e+04] (n 1) |
