# O205's in-process A/B at one codegen unit: the report

Written by `inproc-report.py` from `../shoal-benchmarks/shoal-spike-scan/results/o205/inproc-cgu1/`: the same sides as [the first set](inproc-report.md), side A `e6589754` and side B `4c19c07c`, each built at `CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1` (`build-cgu1.sh`), four rounds a side in the order A B B A B A A B, a round's figure its median run of three by wall time. A difference is a result only when the ranges are disjoint.

Rounds: A 4, B 4

| State | Loop | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- |
| resident | control | seconds | 0.5000 [0.5000, 0.5000] | 0.5000 [0.5000, 0.5000] | 1.000 | no |
| resident | control | foreground gets a second | 88662 [88399, 88836] | 88833 [88067, 89261] | 1.002 | no |
| resident | control | foreground p50, µs | 45.4 [45.2, 45.5] | 45.3 [44.9, 45.8] | 0.997 | no |
| resident | control | foreground p99, µs | 59.5 [59.4, 59.8] | 59.6 [59.3, 60.0] | 1.001 | no |
| resident | control | foreground p99.9, µs | 67.6 [65.9, 73.4] | 67.4 [67.3, 67.6] | 0.997 | no |
| resident | control | foreground's longest get, µs | 100.0 [91.1, 2048.0] | 94.0 [89.8, 95.2] | 0.940 | no |
| resident | idle | seconds | 0.0024 [0.0024, 0.0025] | 0.0016 [0.0016, 0.0017] | 0.674 | yes |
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
| resident | idle | the scan's own cpu on its shard, ms | 1.06 [1.05, 1.07] | 0.77 [0.76, 0.77] | 0.726 | yes |
| resident | idle | of it, capture steps, ms | 0.12 [0.12, 0.12] | 0.18 [0.18, 0.18] | 1.484 | yes |
| resident | idle | of it, encode steps, ms | 0.17 [0.16, 0.17] | 0.00 [0.00, 0.00] | 0.000 | yes |
| resident | idle | of it, merges and readers, ms | 0.49 [0.48, 0.51] | 0.31 [0.31, 0.32] | 0.634 | yes |
| resident | idle | of it, page tasks, ms | 0.28 [0.27, 0.28] | 0.28 [0.27, 0.28] | 0.995 | no |
| resident | idle | the scan's cpu over its run, % | 43.4 [42.8, 44.1] | 46.5 [46.0, 47.0] | 1.072 | yes |
| resident | idle | merges', readers' and tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | busy | seconds | 2.7140 [2.7140, 2.7142] | 0.1506 [0.1506, 0.1507] | 0.056 | yes |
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
| resident | busy | foreground gets a second | 87571 [87341, 87955] | 86032 [85701, 86735] | 0.982 | yes |
| resident | busy | foreground p50, µs | 45.9 [45.7, 46.0] | 46.0 [45.6, 46.2] | 1.002 | no |
| resident | busy | foreground p99, µs | 62.5 [62.1, 62.6] | 65.1 [64.8, 65.2] | 1.042 | yes |
| resident | busy | foreground p99.9, µs | 73.0 [72.5, 73.8] | 176.5 [173.3, 179.9] | 2.419 | yes |
| resident | busy | foreground's longest get, µs | 288.6 [207.2, 1167.3] | 301.5 [234.8, 369.2] | 1.045 | no |
| resident | busy | over 6 s: gets a second | 88088 [87964, 88475] | 88580 [88002, 88799] | 1.006 | no |
| resident | busy | over 6 s: p99, µs | 61.0 [60.6, 61.1] | 59.9 [59.8, 60.3] | 0.982 | yes |
| resident | busy | over 6 s: p99.9, µs | 69.5 [69.4, 70.2] | 68.0 [67.7, 70.7] | 0.977 | no |
| resident | busy | the scan's own cpu on its shard, ms | 2.05 [1.99, 2.16] | 0.95 [0.92, 0.96] | 0.464 | yes |
| resident | busy | of it, capture steps, ms | 0.19 [0.16, 0.22] | 0.28 [0.26, 0.29] | 1.456 | yes |
| resident | busy | of it, encode steps, ms | 0.31 [0.30, 0.33] | 0.00 [0.00, 0.00] | 0.000 | yes |
| resident | busy | of it, merges and readers, ms | 1.03 [1.00, 1.06] | 0.36 [0.35, 0.37] | 0.350 | yes |
| resident | busy | of it, page tasks, ms | 0.53 [0.52, 0.55] | 0.31 [0.31, 0.32] | 0.587 | yes |
| resident | busy | the scan's cpu over its run, % | 0.1 [0.1, 0.1] | 0.6 [0.6, 0.6] | 8.364 | yes |
| resident | busy | merges', readers' and tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | control | seconds | 0.5000 [0.5000, 0.5000] | 0.5000 [0.5000, 0.5000] | 1.000 | no |
| archived | control | foreground gets a second | 88998 [88500, 89179] | 88842 [88319, 89332] | 0.998 | no |
| archived | control | foreground p50, µs | 45.3 [45.1, 45.6] | 45.3 [45.0, 45.6] | 1.000 | no |
| archived | control | foreground p99, µs | 59.4 [59.2, 59.9] | 59.4 [59.2, 59.7] | 1.000 | no |
| archived | control | foreground p99.9, µs | 67.6 [66.5, 68.3] | 66.8 [64.6, 69.0] | 0.988 | no |
| archived | control | foreground's longest get, µs | 99.9 [90.1, 115.8] | 103.2 [99.6, 125.0] | 1.033 | no |
| archived | idle | seconds | 0.0024 [0.0024, 0.0024] | 0.0024 [0.0023, 0.0024] | 1.010 | no |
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
| archived | idle | the scan's own cpu on its shard, ms | 1.56 [1.52, 1.66] | 1.56 [1.53, 1.59] | 0.994 | no |
| archived | idle | of it, capture steps, ms | 0.11 [0.10, 0.11] | 0.10 [0.10, 0.10] | 0.983 | no |
| archived | idle | of it, encode steps, ms | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| archived | idle | of it, merges and readers, ms | 1.10 [1.06, 1.20] | 1.10 [1.07, 1.13] | 0.995 | no |
| archived | idle | of it, page tasks, ms | 0.36 [0.35, 0.36] | 0.35 [0.35, 0.36] | 0.998 | no |
| archived | idle | the scan's cpu over its run, % | 65.8 [64.7, 68.8] | 65.3 [64.4, 65.3] | 0.991 | no |
| archived | idle | merges', readers' and tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | busy | seconds | 0.1505 [0.1505, 0.1505] | 0.1505 [0.1504, 0.1505] | 1.000 | no |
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
| archived | busy | foreground gets a second | 85598 [85395, 86504] | 85585 [84951, 85774] | 1.000 | no |
| archived | busy | foreground p50, µs | 46.1 [45.6, 46.2] | 46.0 [45.9, 46.5] | 0.997 | no |
| archived | busy | foreground p99, µs | 67.4 [66.1, 69.2] | 67.2 [65.8, 69.0] | 0.996 | no |
| archived | busy | foreground p99.9, µs | 203.0 [200.5, 205.1] | 203.1 [201.6, 204.7] | 1.000 | no |
| archived | busy | foreground's longest get, µs | 242.9 [226.2, 283.9] | 250.0 [226.3, 272.6] | 1.029 | no |
| archived | busy | over 6 s: gets a second | 88475 [87943, 88990] | 88367 [88046, 88859] | 0.999 | no |
| archived | busy | over 6 s: p99, µs | 59.9 [59.4, 60.3] | 60.0 [59.7, 60.2] | 1.003 | no |
| archived | busy | over 6 s: p99.9, µs | 67.8 [67.6, 67.9] | 69.4 [67.0, 71.8] | 1.024 | no |
| archived | busy | the scan's own cpu on its shard, ms | 1.76 [1.74, 1.84] | 1.77 [1.75, 1.79] | 1.004 | no |
| archived | busy | of it, capture steps, ms | 0.14 [0.13, 0.14] | 0.14 [0.13, 0.14] | 0.973 | no |
| archived | busy | of it, encode steps, ms | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| archived | busy | of it, merges and readers, ms | 1.23 [1.21, 1.28] | 1.23 [1.22, 1.26] | 1.001 | no |
| archived | busy | of it, page tasks, ms | 0.40 [0.39, 0.42] | 0.40 [0.40, 0.40] | 1.005 | no |
| archived | busy | the scan's cpu over its run, % | 1.2 [1.2, 1.2] | 1.2 [1.2, 1.2] | 1.004 | no |
| archived | busy | merges', readers' and tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
