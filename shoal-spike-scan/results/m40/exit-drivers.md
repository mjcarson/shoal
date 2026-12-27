# M40's exit: row 4, the drivers' events under Standard load

<!-- written by exit-drivers.py: python3 -I shoal-spike-scan/results/m40/exit-drivers.py ../shoal-benchmarks/shoal-spike-scan/results/m40-exit/m23 -->

Two rounds, 2026-12-27 12:37 to 13:24, on the exit's build (`2384ebc4`, the product at `4a52dd19`): `get100` of 1 MiB objects at 2 and 16 in flight (16 is saturation, the least within 5% of the best of 16, 64 and 256), beside no event, a failed pool device and a deep scrub, each arm on a cluster of its own, the tmdb schema's copy with `bulk` left out (item 548). F180's figures are each member's over the event's window, from its asking to its done and four seconds more for the series' lag. A level's device I/Os are every I/O it put on the member's devices, reads, writes and syncs.

### after get100/s1m/c16/deep_scrub

| Figure | r1 | r2 | Median [range] |
| --- | --- | --- | --- |
| event done after s | 80.08 | 90.1 | 85.1 [80.1, 90.1] (n 2) |
| outcome | finished | finished | finished, finished |
| gets/s before | 382.3 | 387.7 | 385 [382, 388] (n 2) |
| get p99 ms before | 160.8 | 160.8 | 161 [161, 161] (n 2) |
| gets/s during | 381.5 | 389.2 | 385 [381, 389] (n 2) |
| get p99 ms during | 161.2 | 160.9 | 161 [161, 161] (n 2) |
| europa Bulk device I/Os | 1.224e+04 | 1.224e+04 | 1.22e+04 [1.22e+04, 1.22e+04] (n 2) |
| europa Bulk gate shut share | 0.7867 | 0.7931 | 0.79 [0.787, 0.793] (n 2) |
| europa Standard device I/Os | 2.367e+04 | 2.61e+04 | 2.49e+04 [2.37e+04, 2.61e+04] (n 2) |
| titan Bulk device I/Os | 1.229e+04 | 1.229e+04 | 1.23e+04 [1.23e+04, 1.23e+04] (n 2) |
| titan Bulk gate shut share | 0.1235 | 0.1245 | 0.124 [0.124, 0.125] (n 2) |
| titan Standard device I/Os | 1.517e+04 | 1.821e+04 | 1.67e+04 [1.52e+04, 1.82e+04] (n 2) |
| hyperion Bulk device I/Os | 1.229e+04 | 1.229e+04 | 1.23e+04 [1.23e+04, 1.23e+04] (n 2) |
| hyperion Bulk gate shut share | 0.1274 | 0.1453 | 0.136 [0.127, 0.145] (n 2) |
| hyperion Standard device I/Os | 1.714e+04 | 1.62e+04 | 1.67e+04 [1.62e+04, 1.71e+04] (n 2) |

### after get100/s1m/c16/device_fail

| Figure | r1 | r2 | Median [range] |
| --- | --- | --- | --- |
| event done after s | 122.1 | 129.1 | 126 [122, 129] (n 2) |
| outcome | finished | finished | finished, finished |
| gets/s before | 448.5 | 376.9 | 413 [377, 449] (n 2) |
| get p99 ms before | 159.2 | 158.7 | 159 [159, 159] (n 2) |
| gets/s during | 380.4 | 329.9 | 355 [330, 380] (n 2) |
| get p99 ms during | 185 | 263.4 | 224 [185, 263] (n 2) |
| europa Bulk device I/Os | 1.119e+04 | 1.089e+04 | 1.1e+04 [1.09e+04, 1.12e+04] (n 2) |
| europa Bulk gate shut share | 0.9517 | 0.9369 | 0.944 [0.937, 0.952] (n 2) |
| europa Standard device I/Os | 3.932e+04 | 3.47e+04 | 3.7e+04 [3.47e+04, 3.93e+04] (n 2) |
| titan Bulk device I/Os | 8205 | 8152 | 8.18e+03 [8.15e+03, 8.2e+03] (n 2) |
| titan Bulk gate shut share | 0.02498 | 0.02897 | 0.027 [0.025, 0.029] (n 2) |
| titan Standard device I/Os | 1.637e+04 | 1.946e+04 | 1.79e+04 [1.64e+04, 1.95e+04] (n 2) |
| hyperion Bulk device I/Os | 3662 | 3147 | 3.4e+03 [3.15e+03, 3.66e+03] (n 2) |
| hyperion Bulk gate shut share | 0.6487 | 0.8158 | 0.732 [0.649, 0.816] (n 2) |
| hyperion Standard device I/Os | 1.937e+04 | 1.895e+04 | 1.92e+04 [1.9e+04, 1.94e+04] (n 2) |

### after get100/s1m/c16/none

| Figure | r1 | r2 | Median [range] |
| --- | --- | --- | --- |
| gets/s measured | 395.4 | 407 | 401 [395, 407] (n 2) |
| get p99 ms measured | 161.4 | 203.3 | 182 [161, 203] (n 2) |
| europa Bulk device I/Os | 0 | 0 | 0 [0, 0] (n 2) |
| europa Standard device I/Os | 2.019e+04 | 1.823e+04 | 1.92e+04 [1.82e+04, 2.02e+04] (n 2) |
| titan Bulk device I/Os | 0 | 0 | 0 [0, 0] (n 2) |
| titan Standard device I/Os | 1.032e+04 | 1.01e+04 | 1.02e+04 [1.01e+04, 1.03e+04] (n 2) |
| hyperion Bulk device I/Os | 0 | 0 | 0 [0, 0] (n 2) |
| hyperion Standard device I/Os | 6325 | 9710 | 8.02e+03 [6.32e+03, 9.71e+03] (n 2) |

### after get100/s1m/c2/deep_scrub

| Figure | r1 | r2 | Median [range] |
| --- | --- | --- | --- |
| event done after s | 68.08 | 68.08 | 68.1 [68.1, 68.1] (n 2) |
| outcome | finished | finished | finished, finished |
| gets/s before | 231.1 | 215.1 | 223 [215, 231] (n 2) |
| get p99 ms before | 21.21 | 21.31 | 21.3 [21.2, 21.3] (n 2) |
| gets/s during | 230.3 | 203.7 | 217 [204, 230] (n 2) |
| get p99 ms during | 23.31 | 23.55 | 23.4 [23.3, 23.6] (n 2) |
| europa Bulk device I/Os | 1.22e+04 | 1.218e+04 | 1.22e+04 [1.22e+04, 1.22e+04] (n 2) |
| europa Bulk gate shut share | 0.7217 | 0.7159 | 0.719 [0.716, 0.722] (n 2) |
| europa Standard device I/Os | 1.646e+04 | 1.457e+04 | 1.55e+04 [1.46e+04, 1.65e+04] (n 2) |
| titan Bulk device I/Os | 1.218e+04 | 1.229e+04 | 1.22e+04 [1.22e+04, 1.23e+04] (n 2) |
| titan Bulk gate shut share | 0.1049 | 0.1079 | 0.106 [0.105, 0.108] (n 2) |
| titan Standard device I/Os | 1.189e+04 | 1.197e+04 | 1.19e+04 [1.19e+04, 1.2e+04] (n 2) |
| hyperion Bulk device I/Os | 1.224e+04 | 1.229e+04 | 1.23e+04 [1.22e+04, 1.23e+04] (n 2) |
| hyperion Bulk gate shut share | 0.1009 | 0.101 | 0.101 [0.101, 0.101] (n 2) |
| hyperion Standard device I/Os | 1.196e+04 | 1.202e+04 | 1.2e+04 [1.2e+04, 1.2e+04] (n 2) |

### after get100/s1m/c2/device_fail

| Figure | r1 | r2 | Median [range] |
| --- | --- | --- | --- |
| event done after s | 75.09 | 76.11 | 75.6 [75.1, 76.1] (n 2) |
| outcome | finished | finished | finished, finished |
| gets/s before | 256.1 | 227.3 | 242 [227, 256] (n 2) |
| get p99 ms before | 21.17 | 21.34 | 21.3 [21.2, 21.3] (n 2) |
| gets/s during | 128.1 | 132.7 | 130 [128, 133] (n 2) |
| get p99 ms during | 97.28 | 76.48 | 86.9 [76.5, 97.3] (n 2) |
| europa Bulk device I/Os | 1.107e+04 | 1.097e+04 | 1.1e+04 [1.1e+04, 1.11e+04] (n 2) |
| europa Bulk gate shut share | 0.8465 | 0.8369 | 0.842 [0.837, 0.846] (n 2) |
| europa Standard device I/Os | 1.539e+04 | 1.433e+04 | 1.49e+04 [1.43e+04, 1.54e+04] (n 2) |
| titan Bulk device I/Os | 8236 | 8202 | 8.22e+03 [8.2e+03, 8.24e+03] (n 2) |
| titan Bulk gate shut share | 0.01638 | 0.01611 | 0.0162 [0.0161, 0.0164] (n 2) |
| titan Standard device I/Os | 8858 | 8773 | 8.82e+03 [8.77e+03, 8.86e+03] (n 2) |
| hyperion Bulk device I/Os | 3247 | 3222 | 3.23e+03 [3.22e+03, 3.25e+03] (n 2) |
| hyperion Bulk gate shut share | 0.512 | 0.6179 | 0.565 [0.512, 0.618] (n 2) |
| hyperion Standard device I/Os | 8881 | 9590 | 9.24e+03 [8.88e+03, 9.59e+03] (n 2) |

### after get100/s1m/c2/none

| Figure | r1 | r2 | Median [range] |
| --- | --- | --- | --- |
| gets/s measured | 256.2 | 230.6 | 243 [231, 256] (n 2) |
| get p99 ms measured | 21.05 | 21.26 | 21.2 [21.1, 21.3] (n 2) |
| europa Bulk device I/Os | 0 | 0 | 0 [0, 0] (n 2) |
| europa Standard device I/Os | 1.3e+04 | 1.032e+04 | 1.17e+04 [1.03e+04, 1.3e+04] (n 2) |
| titan Bulk device I/Os | 0 | 0 | 0 [0, 0] (n 2) |
| titan Standard device I/Os | 6666 | 5729 | 6.2e+03 [5.73e+03, 6.67e+03] (n 2) |
| hyperion Bulk device I/Os | 2 | 0 | 1 [0, 2] (n 2) |
| hyperion Standard device I/Os | 4471 | 5484 | 4.98e+03 [4.47e+03, 5.48e+03] (n 2) |