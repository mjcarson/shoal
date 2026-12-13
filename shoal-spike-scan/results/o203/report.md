# O203's lab A/B, the report

`python3 -I shoal-spike-scan/results/ab-report.py big ../shoal-benchmarks/shoal-spike-scan/results/o203/m23`, which
since O203 also reads each round's `Keyword` scanned alone (`scan/Keyword/none`). M23's harness and its side cluster
`m23` (europa, titan, hyperion), `BIG_ONLY=1 AB_SIDES=1`, both sides counting through client pages
(`--scan-path count`), eight side-rounds A B B A A B B A (2026-12-13), every row from its archives after a restart,
every host identical to its snapshot after. Side A is `7158c7f4`, side B is O203 (`d4c68a9f`), each built for znver1 in
its own worktree; each side's bootstrap activated its own wire, 26 and 27.

### Every big round

| Round | Side | cell inserts/s | cell read p99 ms | cell insert p99 ms | whole scan beside the cell s | europa share of pages, beside the cell | hyperion share of pages, beside the cell | titan share of pages, beside the cell | europa tablets taken from another lane, beside the cell | hyperion tablets taken from another lane, beside the cell | titan tablets taken from another lane, beside the cell | pages a leader's copy answered, beside the cell | tablets taken from another lane, beside the cell | paced insert p99 ms, median second before | paced insert p99 ms, median second during | Zen1 map bytes a partition, beside the cell | Zen1 map bytes a data byte, beside the cell | Zen1 map bytes a read, beside the cell | Zen1 map pages cached a page read, beside the cell | europa dry s a minute, beside the cell | europa paced MiB/s while reading, beside the cell | hyperion dry s a minute, beside the cell | hyperion paced MiB/s while reading, beside the cell | titan dry s a minute, beside the cell | titan paced MiB/s while reading, beside the cell | cell alone inserts/s | cell alone read p99 ms | cell alone insert p99 ms | Big alone partitions/s | Big alone MiB/s | Big alone pages a million partitions | europa share of pages, Big alone | hyperion share of pages, Big alone | titan share of pages, Big alone | europa tablets taken from another lane, Big alone | hyperion tablets taken from another lane, Big alone | titan tablets taken from another lane, Big alone | pages a leader's copy answered, Big alone | tablets taken from another lane, Big alone | Zen1 map bytes a partition, Big alone | Zen1 map bytes a read, Big alone | Zen1 map pages cached a page read, Big alone | europa dry s a minute, Big alone | europa paced MiB/s while reading, Big alone | hyperion dry s a minute, Big alone | hyperion paced MiB/s while reading, Big alone | titan dry s a minute, Big alone | titan paced MiB/s while reading, Big alone | Big alone partitions/s over its arm | Zen1 partitions/s, Big alone | node cpu ms a 1,000 partitions over its arm, Big alone | Zen1 partitions a device read, Big alone | node cpu ms a 1,000 partitions, Big alone | Zen1 long captures a 10,000 | Zen1 view-held captures a 10,000 | Keyword alone partitions/s | Keyword alone partitions/s over its arm | Keyword alone pages a million partitions | node cpu ms a 1,000 partitions, Keyword alone | Zen1 partitions a device read, Keyword alone | Zen1 steps past 100 us by the wall alone a 10,000, Big alone | steps past 100 us by the wall alone, Big alone | Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | steps past 100 us by the wall alone, cell beside Big | restart returned s | restart to every member up s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 3248 | 1.779 | 19.07 | 3.7 | 0.7915 | 0.1009 | 0.1076 | 1731 | 0 | 0 | 0.343 | 1731 | 15.28 | 19.63 | 41.15 | 2178 | 2.86e+04 | 0.1496 | 0.7494 | 1618 | 1.501 | 2.317 | 1.5 | 2.458 | 1625 | 4.823 | 35.17 | 1.202e+06 | - | 298.3 | 0.795 | 0.1011 | 0.1039 | 4.211e+04 | 0 | 2 | 0.3515 | 4.211e+04 | 40.61 | 2.83e+04 | 0.1533 | 0 | 40.87 | 0 | 5.538 | 0 | 5.59 | 1.206e+06 | 2.875e+05 | 1.887 | 649.1 | 5.048 | 0 | 0 | 4.378e+05 | 4.397e+05 | 114.6 | 11.52 | 50.68 | 0.3845 | 1 | 46.08 | 2 | 11.01 | 11.79 |
| 2 | B | 1750 | 2.897 | 31.61 | 3.9 | 0.8873 | 0.05746 | 0.05525 | 2212 | 0 | 0 | 0.3812 | 2212 | 28.07 | 27.76 | 41.25 | - | 2.945e+04 | 0.1732 | 0.75 | 29.01 | 0 | 1.294 | 0 | 1.203 | 1648 | 4.863 | 35.13 | 1.207e+06 | - | 297.1 | 0.7936 | 0.1031 | 0.1033 | 4.194e+04 | 0 | 3 | 0.3035 | 4.195e+04 | 40.22 | 2.812e+04 | 0.1548 | 0 | 40.76 | 0 | 5.671 | 0 | 5.51 | 1.206e+06 | 2.906e+05 | 1.912 | 663.4 | 5.093 | 0.6273 | 0 | 2.524e+06 | 2.552e+06 | 107 | 2.368 | 624.1 | 0.3822 | 1 | 0 | 0 | 12.27 | 13.26 |
| 3 | B | 1727 | 3.179 | 31.57 | 4.2 | 0.8979 | 0.05319 | 0.04894 | 2243 | 0 | 0 | 0.3479 | 2243 | 29.7 | 28.46 | 40.4 | - | 2.935e+04 | 0.1804 | 1.5 | 29.5 | 0.75 | 1.224 | 0.75 | 1.069 | 1617 | 4.923 | 35.45 | 1.202e+06 | - | 298.7 | 0.793 | 0.1036 | 0.1034 | 4.191e+04 | 0 | 0 | 0.2603 | 4.191e+04 | 40.46 | 2.82e+04 | 0.1525 | 0 | 40.54 | 0 | 5.548 | 0 | 5.488 | 1.2e+06 | 2.861e+05 | 1.925 | 647.2 | 5.126 | 0.9516 | 0 | 2.881e+06 | 2.897e+06 | 108.4 | 2.111 | 709.1 | 0.7808 | 2 | 0 | 0 | 9.843 | 12.21 |
| 4 | A | 1672 | 3.113 | 33.73 | 4.3 | 0.8847 | 0.05598 | 0.05928 | 2193 | 0 | 0 | 0.3743 | 2193 | 27.97 | 27.68 | 40.43 | - | 2.912e+04 | 0.1797 | 0.7501 | 29.29 | 0 | 1.201 | 0 | 1.329 | 1666 | 4.431 | 34.34 | 1.201e+06 | - | 301.2 | 0.7936 | 0.1033 | 0.1031 | 4.163e+04 | 0 | 0 | 0.2922 | 4.163e+04 | 40.13 | 2.809e+04 | 0.1574 | 0 | 40.46 | 0 | 5.533 | 0 | 5.578 | 1.2e+06 | 2.903e+05 | 1.904 | 663.3 | 5.073 | 0.4156 | 0 | 4.299e+05 | 4.18e+05 | 109.6 | 11.67 | 54.67 | 0.382 | 1 | 0 | 0 | 10.84 | 11.71 |
| 5 | A | 1655 | 3.499 | 33.89 | 4 | 0.8813 | 0.05668 | 0.06203 | 2164 | 0 | 0 | 0.4824 | 2164 | 29.08 | 31.41 | 40.98 | - | 2.966e+04 | 0.1804 | 0.7501 | 19.27 | 0.7497 | 1.319 | 0.7497 | 1.385 | 1641 | 4.739 | 34.98 | 1.196e+06 | - | 299.7 | 0.7951 | 0.1026 | 0.1023 | 4.166e+04 | 0 | 0 | 0.3925 | 4.166e+04 | 40.25 | 2.806e+04 | 0.1528 | 0 | 40.98 | 0 | 5.513 | 0 | 5.491 | 1.195e+06 | 2.87e+05 | 1.907 | 641.6 | 5.084 | 0 | 0 | 4.125e+05 | 4.136e+05 | 114.2 | 11.95 | 71.2 | 0.3872 | 1 | 0 | 0 | 14.63 | 16.17 |
| 6 | B | 1736 | 3.035 | 32.34 | 4.2 | 0.9096 | 0.04837 | 0.04206 | 2301 | 0 | 0 | 0.4711 | 2301 | 29.8 | 27.18 | 40.66 | - | 3.068e+04 | 0.2169 | 0.75 | 19.84 | 0.75 | 1.103 | 0.75 | 0.9341 | 1636 | 4.611 | 35.45 | 1.224e+06 | - | 302.7 | 0.7979 | 0.1016 | 0.1005 | 4.284e+04 | 4 | 10 | 0.3625 | 4.285e+04 | 40.21 | 2.817e+04 | 0.1586 | 0 | 41.44 | 0 | 5.6 | 0 | 5.615 | 1.222e+06 | 2.926e+05 | 1.882 | 661.7 | 5.01 | 0 | 0 | 3.558e+06 | 3.642e+06 | 110.9 | 1.841 | 1053 | 0 | 0 | 0 | 0 | 11.77 | 12.64 |
| 7 | B | 1687 | 2.999 | 33.15 | 4.3 | 0.9009 | 0.04742 | 0.05163 | 2253 | 0 | 0 | 0.5037 | 2253 | 30.48 | 32.66 | 40.98 | - | 2.931e+04 | 0.1678 | 0.7501 | 19.35 | 0.7501 | 1.059 | 0.7501 | 1.216 | 1655 | 4.767 | 33.18 | 1.206e+06 | - | 300 | 0.7959 | 0.102 | 0.1021 | 4.193e+04 | 0 | 1 | 0.3899 | 4.194e+04 | 40.33 | 2.814e+04 | 0.1531 | 0 | 40.84 | 0 | 5.555 | 0 | 5.572 | 1.202e+06 | 2.893e+05 | 1.918 | 653.3 | 5.097 | 0.7277 | 0 | 3.708e+06 | 3.68e+06 | 109.7 | 1.766 | 1027 | 0 | 0 | 0 | 0 | 12.1 | 13.28 |
| 8 | A | 1745 | 2.745 | 30.35 | 3.6 | 0.8691 | 0.06387 | 0.06702 | 2076 | 0 | 0 | 0.4545 | 2076 | 28.62 | 28.92 | 39.53 | - | 2.923e+04 | 0.1941 | 0.75 | 28.2 | 0 | 1.484 | 0 | 1.519 | 1688 | 3.947 | 32.51 | 1.209e+06 | - | 301.8 | 0.7969 | 0.1007 | 0.1024 | 4.25e+04 | 2 | 0 | 0.3759 | 4.25e+04 | 40.5 | 2.826e+04 | 0.155 | 0 | 41.28 | 0 | 5.671 | 0 | 5.585 | 1.213e+06 | 2.914e+05 | 1.882 | 658.7 | 5.035 | 0 | 0 | 4.222e+05 | 4.228e+05 | 110.9 | 11.87 | 51.96 | 0.3763 | 1 | 0 | 0 | 10.59 | 11.51 |

### Side A against side B

| Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| cell inserts/s | 1709 [1655, 3248] | 1732 [1687, 1750] | 1.014 | no |
| cell read p99 ms | 2.929 [1.779, 3.499] | 3.017 [2.897, 3.179] | 1.030 | no |
| cell insert p99 ms | 32.04 [19.07, 33.89] | 31.98 [31.57, 33.15] | 0.998 | no |
| whole scan beside the cell s | 3.85 [3.6, 4.3] | 4.2 [3.9, 4.3] | 1.091 | no |
| europa share of pages, beside the cell | 0.8752 [0.7915, 0.8847] | 0.8994 [0.8873, 0.9096] | 1.028 | yes |
| hyperion share of pages, beside the cell | 0.06028 [0.05598, 0.1009] | 0.05078 [0.04742, 0.05746] | 0.842 | no |
| titan share of pages, beside the cell | 0.06452 [0.05928, 0.1076] | 0.05028 [0.04206, 0.05525] | 0.779 | yes |
| europa tablets taken from another lane, beside the cell | 2120 [1731, 2193] | 2248 [2212, 2301] | 1.060 | yes |
| hyperion tablets taken from another lane, beside the cell | 0 [0, 0] | 0 [0, 0] | - | no |
| titan tablets taken from another lane, beside the cell | 0 [0, 0] | 0 [0, 0] | - | no |
| pages a leader's copy answered, beside the cell | 0.4144 [0.343, 0.4824] | 0.4261 [0.3479, 0.5037] | 1.028 | no |
| tablets taken from another lane, beside the cell | 2120 [1731, 2193] | 2248 [2212, 2301] | 1.060 | yes |
| paced insert p99 ms, median second before | 28.29 [15.28, 29.08] | 29.75 [28.07, 30.48] | 1.051 | no |
| paced insert p99 ms, median second during | 28.3 [19.63, 31.41] | 28.11 [27.18, 32.66] | 0.993 | no |
| Zen1 map bytes a partition, beside the cell | 40.7 [39.53, 41.15] | 40.82 [40.4, 41.25] | 1.003 | no |
| Zen1 map bytes a read, beside the cell | 2.918e+04 [2.86e+04, 2.966e+04] | 2.94e+04 [2.931e+04, 3.068e+04] | 1.008 | no |
| Zen1 map pages cached a page read, beside the cell | 0.1801 [0.1496, 0.1941] | 0.1768 [0.1678, 0.2169] | 0.982 | no |
| europa dry s a minute, beside the cell | 0.75 [0.7494, 0.7501] | 0.75 [0.75, 1.5] | 1.000 | no |
| europa paced MiB/s while reading, beside the cell | 28.74 [19.27, 1618] | 24.42 [19.35, 29.5] | 0.850 | no |
| hyperion dry s a minute, beside the cell | 0.3749 [0, 1.501] | 0.75 [0, 0.7501] | 2.001 | no |
| hyperion paced MiB/s while reading, beside the cell | 1.402 [1.201, 2.317] | 1.163 [1.059, 1.294] | 0.830 | no |
| titan dry s a minute, beside the cell | 0.3749 [0, 1.5] | 0.75 [0, 0.7501] | 2.001 | no |
| titan paced MiB/s while reading, beside the cell | 1.452 [1.329, 2.458] | 1.136 [0.9341, 1.216] | 0.782 | yes |
| cell alone inserts/s | 1653 [1625, 1688] | 1642 [1617, 1655] | 0.993 | no |
| cell alone read p99 ms | 4.585 [3.947, 4.823] | 4.815 [4.611, 4.923] | 1.050 | no |
| cell alone insert p99 ms | 34.66 [32.51, 35.17] | 35.3 [33.18, 35.45] | 1.018 | no |
| Big alone partitions/s | 1.202e+06 [1.196e+06, 1.209e+06] | 1.207e+06 [1.202e+06, 1.224e+06] | 1.004 | no |
| Big alone pages a million partitions | 300.4 [298.3, 301.8] | 299.3 [297.1, 302.7] | 0.996 | no |
| europa share of pages, Big alone | 0.795 [0.7936, 0.7969] | 0.7948 [0.793, 0.7979] | 1.000 | no |
| hyperion share of pages, Big alone | 0.1019 [0.1007, 0.1033] | 0.1026 [0.1016, 0.1036] | 1.007 | no |
| titan share of pages, Big alone | 0.1027 [0.1023, 0.1039] | 0.1027 [0.1005, 0.1034] | 0.999 | no |
| europa tablets taken from another lane, Big alone | 4.189e+04 [4.163e+04, 4.25e+04] | 4.194e+04 [4.191e+04, 4.284e+04] | 1.001 | no |
| hyperion tablets taken from another lane, Big alone | 0 [0, 2] | 0 [0, 4] | - | no |
| titan tablets taken from another lane, Big alone | 0 [0, 2] | 2 [0, 10] | - | no |
| pages a leader's copy answered, Big alone | 0.3637 [0.2922, 0.3925] | 0.333 [0.2603, 0.3899] | 0.916 | no |
| tablets taken from another lane, Big alone | 4.189e+04 [4.163e+04, 4.25e+04] | 4.194e+04 [4.191e+04, 4.285e+04] | 1.001 | no |
| Zen1 map bytes a partition, Big alone | 40.37 [40.13, 40.61] | 40.28 [40.21, 40.46] | 0.998 | no |
| Zen1 map bytes a read, Big alone | 2.818e+04 [2.806e+04, 2.83e+04] | 2.815e+04 [2.812e+04, 2.82e+04] | 0.999 | no |
| Zen1 map pages cached a page read, Big alone | 0.1541 [0.1528, 0.1574] | 0.154 [0.1525, 0.1586] | 0.999 | no |
| europa dry s a minute, Big alone | 0 [0, 0] | 0 [0, 0] | - | no |
| europa paced MiB/s while reading, Big alone | 40.92 [40.46, 41.28] | 40.8 [40.54, 41.44] | 0.997 | no |
| hyperion dry s a minute, Big alone | 0 [0, 0] | 0 [0, 0] | - | no |
| hyperion paced MiB/s while reading, Big alone | 5.536 [5.513, 5.671] | 5.578 [5.548, 5.671] | 1.008 | no |
| titan dry s a minute, Big alone | 0 [0, 0] | 0 [0, 0] | - | no |
| titan paced MiB/s while reading, Big alone | 5.581 [5.491, 5.59] | 5.541 [5.488, 5.615] | 0.993 | no |
| Big alone partitions/s over its arm | 1.203e+06 [1.195e+06, 1.213e+06] | 1.204e+06 [1.2e+06, 1.222e+06] | 1.001 | no |
| Zen1 partitions/s, Big alone | 2.889e+05 [2.87e+05, 2.914e+05] | 2.9e+05 [2.861e+05, 2.926e+05] | 1.004 | no |
| node cpu ms a 1,000 partitions over its arm, Big alone | 1.896 [1.882, 1.907] | 1.915 [1.882, 1.925] | 1.010 | no |
| Zen1 partitions a device read, Big alone | 653.9 [641.6, 663.3] | 657.5 [647.2, 663.4] | 1.005 | no |
| node cpu ms a 1,000 partitions, Big alone | 5.06 [5.035, 5.084] | 5.095 [5.01, 5.126] | 1.007 | no |
| Zen1 long captures a 10,000 | 0 [0, 0.4156] | 0.6775 [0, 0.9516] | - | no |
| Zen1 view-held captures a 10,000 | 0 [0, 0] | 0 [0, 0] | - | no |
| Keyword alone partitions/s | 4.26e+05 [4.125e+05, 4.378e+05] | 3.22e+06 [2.524e+06, 3.708e+06] | 7.558 | yes |
| Keyword alone partitions/s over its arm | 4.204e+05 [4.136e+05, 4.397e+05] | 3.269e+06 [2.552e+06, 3.68e+06] | 7.776 | yes |
| Keyword alone pages a million partitions | 112.5 [109.6, 114.6] | 109 [107, 110.9] | 0.969 | no |
| node cpu ms a 1,000 partitions, Keyword alone | 11.77 [11.52, 11.95] | 1.976 [1.766, 2.368] | 0.168 | yes |
| Zen1 partitions a device read, Keyword alone | 53.32 [50.68, 71.2] | 867.9 [624.1, 1053] | 16.278 | yes |
| Zen1 steps past 100 us by the wall alone a 10,000, Big alone | 0.3833 [0.3763, 0.3872] | 0.1911 [0, 0.7808] | 0.499 | no |
| steps past 100 us by the wall alone, Big alone | 1 [1, 1] | 0.5 [0, 2] | 0.500 | no |
| Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | 0 [0, 46.08] | 0 [0, 0] | - | no |
| steps past 100 us by the wall alone, cell beside Big | 0 [0, 2] | 0 [0, 0] | - | no |
| restart returned s | 10.92 [10.59, 14.63] | 11.94 [9.843, 12.27] | 1.092 | no |
| restart to every member up s | 11.75 [11.51, 16.17] | 12.95 [12.21, 13.28] | 1.103 | no |
