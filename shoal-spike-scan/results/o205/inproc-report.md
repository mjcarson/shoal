# O205's in-process A/B: the report

Written by `inproc-report.py` from `../shoal-benchmarks/shoal-spike-scan/results/o205/inproc/`: side A `e6589754` (the predictions' commit), side B `4c19c07c` (O205), four rounds a side in the order A B B A B A A B, a round's figure its median run of three by wall time. A difference is a result only when the ranges are disjoint.

Rounds: A 4, B 4

| State | Loop | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- |
| resident | control | seconds | 0.5000 [0.5000, 0.5000] | 0.5000 [0.5000, 0.5000] | 1.000 | no |
| resident | control | foreground gets a second | 87014 [86748, 87251] | 86894 [86708, 87097] | 0.999 | no |
| resident | control | foreground p50, µs | 46.3 [46.1, 46.5] | 46.4 [46.3, 46.5] | 1.002 | no |
| resident | control | foreground p99, µs | 60.8 [60.6, 61.1] | 60.9 [60.8, 61.3] | 1.002 | no |
| resident | control | foreground p99.9, µs | 68.0 [67.0, 69.8] | 71.4 [69.2, 73.1] | 1.050 | no |
| resident | control | foreground's longest get, µs | 103.1 [97.0, 114.2] | 106.4 [99.1, 1171.3] | 1.032 | no |
| resident | idle | seconds | 0.0024 [0.0024, 0.0025] | 0.0017 [0.0016, 0.0017] | 0.697 | yes |
| resident | idle | pages | 1 [1, 1] | 1 [1, 1] | 1.000 | no |
| resident | idle | tablets read | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| resident | idle | capture steps | 16 [16, 16] | 16 [16, 16] | 1.000 | no |
| resident | idle | encode steps | 256 [256, 256] | 0 [0, 0] | 0.000 | yes |
| resident | idle | captures past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | idle | captures past 100 µs on their own cpu | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | idle | steps past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | idle | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | idle | tablets taken ahead | 240 [240, 240] | 240 [240, 240] | 1.000 | no |
| resident | idle | taken ahead and read | 240 [240, 240] | 240 [240, 240] | 1.000 | no |
| resident | idle | taken ahead and let go | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | idle | partitions capture steps encoded | - | 256 [256, 256] | - | - |
| resident | idle | the scan's own cpu on its shard, ms | 1.06 [1.06, 1.06] | 0.79 [0.78, 0.79] | 0.743 | yes |
| resident | idle | of it, capture steps, ms | 0.11 [0.11, 0.11] | 0.17 [0.17, 0.18] | 1.528 | yes |
| resident | idle | of it, encode steps, ms | 0.17 [0.16, 0.17] | 0.00 [0.00, 0.00] | 0.000 | yes |
| resident | idle | of it, merges and readers, ms | 0.50 [0.50, 0.50] | 0.32 [0.32, 0.32] | 0.650 | yes |
| resident | idle | of it, page tasks, ms | 0.28 [0.28, 0.28] | 0.29 [0.29, 0.29] | 1.025 | yes |
| resident | idle | the scan's cpu over its run, % | 43.6 [43.1, 44.2] | 46.4 [45.9, 47.6] | 1.065 | yes |
| resident | idle | merges', readers' and tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | busy | seconds | 2.7142 [2.7140, 2.7143] | 0.1507 [0.1506, 0.1507] | 0.056 | yes |
| resident | busy | pages | 1 [1, 1] | 1 [1, 1] | 1.000 | no |
| resident | busy | tablets read | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| resident | busy | capture steps | 16 [16, 16] | 16 [16, 16] | 1.000 | no |
| resident | busy | encode steps | 256 [256, 256] | 0 [0, 0] | 0.000 | yes |
| resident | busy | captures past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | busy | captures past 100 µs on their own cpu | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | busy | steps past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | busy | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | busy | tablets taken ahead | 240 [240, 240] | 240 [240, 240] | 1.000 | no |
| resident | busy | taken ahead and read | 240 [240, 240] | 240 [240, 240] | 1.000 | no |
| resident | busy | taken ahead and let go | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | busy | partitions capture steps encoded | - | 256 [256, 256] | - | - |
| resident | busy | foreground gets a second | 85966 [85662, 86064] | 84354 [83680, 84624] | 0.981 | yes |
| resident | busy | foreground p50, µs | 46.8 [46.6, 46.9] | 47.1 [47.0, 47.2] | 1.007 | yes |
| resident | busy | foreground p99, µs | 63.5 [63.4, 64.0] | 67.1 [65.5, 71.0] | 1.058 | yes |
| resident | busy | foreground p99.9, µs | 75.3 [74.8, 77.3] | 178.4 [175.1, 182.0] | 2.368 | yes |
| resident | busy | foreground's longest get, µs | 268.0 [202.4, 1153.8] | 387.7 [325.8, 417.8] | 1.447 | no |
| resident | busy | over 6 s: gets a second | 86476 [86089, 86587] | 86577 [86570, 87184] | 1.001 | no |
| resident | busy | over 6 s: p99, µs | 62.1 [62.0, 62.6] | 61.1 [60.7, 61.2] | 0.985 | yes |
| resident | busy | over 6 s: p99.9, µs | 71.5 [71.1, 73.4] | 68.7 [68.6, 69.0] | 0.961 | yes |
| resident | busy | the scan's own cpu on its shard, ms | 2.26 [2.16, 2.33] | 1.00 [0.95, 1.01] | 0.441 | yes |
| resident | busy | of it, capture steps, ms | 0.21 [0.16, 0.22] | 0.29 [0.26, 0.30] | 1.381 | yes |
| resident | busy | of it, encode steps, ms | 0.34 [0.31, 0.35] | 0.00 [0.00, 0.00] | 0.000 | yes |
| resident | busy | of it, merges and readers, ms | 1.09 [1.08, 1.14] | 0.37 [0.36, 0.38] | 0.342 | yes |
| resident | busy | of it, page tasks, ms | 0.62 [0.59, 0.64] | 0.33 [0.32, 0.34] | 0.535 | yes |
| resident | busy | the scan's cpu over its run, % | 0.1 [0.1, 0.1] | 0.7 [0.6, 0.7] | 7.939 | yes |
| resident | busy | merges', readers' and tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | control | seconds | 0.5000 [0.5000, 0.5000] | 0.5000 [0.5000, 0.5000] | 1.000 | no |
| archived | control | foreground gets a second | 87338 [87132, 87470] | 87281 [86892, 87672] | 0.999 | no |
| archived | control | foreground p50, µs | 46.2 [46.0, 46.3] | 46.3 [46.0, 46.5] | 1.002 | no |
| archived | control | foreground p99, µs | 60.4 [60.3, 60.5] | 60.5 [60.3, 60.7] | 1.002 | no |
| archived | control | foreground p99.9, µs | 66.6 [66.4, 68.2] | 69.2 [67.9, 69.5] | 1.039 | no |
| archived | control | foreground's longest get, µs | 103.5 [96.6, 115.0] | 102.2 [95.0, 109.2] | 0.987 | no |
| archived | idle | seconds | 0.0024 [0.0024, 0.0024] | 0.0025 [0.0024, 0.0025] | 1.036 | yes |
| archived | idle | pages | 1 [1, 1] | 1 [1, 1] | 1.000 | no |
| archived | idle | tablets read | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| archived | idle | capture steps | 16 [16, 16] | 16 [16, 16] | 1.000 | no |
| archived | idle | encode steps | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | idle | captures past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | idle | captures past 100 µs on their own cpu | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | idle | steps past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | idle | archive reads | 4 [4, 4] | 4 [4, 4] | 1.000 | no |
| archived | idle | tablets taken ahead | 240 [240, 240] | 240 [240, 240] | 1.000 | no |
| archived | idle | taken ahead and read | 240 [240, 240] | 240 [240, 240] | 1.000 | no |
| archived | idle | taken ahead and let go | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | idle | partitions capture steps encoded | - | 0 [0, 0] | - | - |
| archived | idle | the scan's own cpu on its shard, ms | 1.58 [1.55, 1.67] | 1.62 [1.61, 1.66] | 1.027 | no |
| archived | idle | of it, capture steps, ms | 0.10 [0.10, 0.10] | 0.10 [0.10, 0.11] | 1.039 | yes |
| archived | idle | of it, encode steps, ms | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| archived | idle | of it, merges and readers, ms | 1.12 [1.09, 1.21] | 1.14 [1.13, 1.17] | 1.016 | no |
| archived | idle | of it, page tasks, ms | 0.36 [0.36, 0.37] | 0.38 [0.37, 0.39] | 1.055 | yes |
| archived | idle | the scan's cpu over its run, % | 66.7 [66.0, 69.9] | 66.4 [65.3, 67.0] | 0.995 | no |
| archived | idle | merges', readers' and tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | busy | seconds | 0.1505 [0.1505, 0.1505] | 0.1505 [0.1505, 0.1505] | 1.000 | no |
| archived | busy | pages | 1 [1, 1] | 1 [1, 1] | 1.000 | no |
| archived | busy | tablets read | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| archived | busy | capture steps | 16 [16, 16] | 16 [16, 16] | 1.000 | no |
| archived | busy | encode steps | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | busy | captures past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | busy | captures past 100 µs on their own cpu | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | busy | steps past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | busy | archive reads | 4 [4, 4] | 4 [4, 4] | 1.000 | no |
| archived | busy | tablets taken ahead | 240 [240, 240] | 240 [240, 240] | 1.000 | no |
| archived | busy | taken ahead and read | 240 [240, 240] | 240 [240, 240] | 1.000 | no |
| archived | busy | taken ahead and let go | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | busy | partitions capture steps encoded | - | 0 [0, 0] | - | - |
| archived | busy | foreground gets a second | 83825 [83652, 84875] | 83667 [83407, 83819] | 0.998 | no |
| archived | busy | foreground p50, µs | 47.1 [46.6, 47.2] | 47.2 [47.0, 47.3] | 1.003 | no |
| archived | busy | foreground p99, µs | 69.8 [65.7, 71.6] | 69.6 [66.7, 71.7] | 0.997 | no |
| archived | busy | foreground p99.9, µs | 204.7 [202.5, 209.0] | 210.9 [207.4, 216.8] | 1.030 | no |
| archived | busy | foreground's longest get, µs | 233.7 [225.6, 272.4] | 244.1 [234.0, 1149.9] | 1.044 | no |
| archived | busy | over 6 s: gets a second | 86826 [86452, 87089] | 86760 [86473, 86900] | 0.999 | no |
| archived | busy | over 6 s: p99, µs | 61.0 [60.8, 61.2] | 61.1 [61.0, 61.3] | 1.001 | no |
| archived | busy | over 6 s: p99.9, µs | 68.9 [68.1, 69.7] | 69.5 [68.7, 72.5] | 1.009 | no |
| archived | busy | the scan's own cpu on its shard, ms | 1.78 [1.73, 1.83] | 1.85 [1.85, 1.94] | 1.040 | yes |
| archived | busy | of it, capture steps, ms | 0.13 [0.12, 0.13] | 0.13 [0.12, 0.13] | 1.011 | no |
| archived | busy | of it, encode steps, ms | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| archived | busy | of it, merges and readers, ms | 1.24 [1.22, 1.29] | 1.30 [1.29, 1.36] | 1.046 | yes |
| archived | busy | of it, page tasks, ms | 0.41 [0.39, 0.42] | 0.43 [0.42, 0.45] | 1.040 | yes |
| archived | busy | the scan's cpu over its run, % | 1.2 [1.1, 1.2] | 1.2 [1.2, 1.3] | 1.041 | yes |
| archived | busy | merges', readers' and tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
