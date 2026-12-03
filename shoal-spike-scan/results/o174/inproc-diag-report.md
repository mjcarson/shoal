Rounds: A 4, B 4

| State | Loop | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- |
| resident | control | seconds | 0.5000 [0.5000, 0.5000] | 0.5000 [0.5000, 0.5000] | 1.000 | no |
| resident | control | foreground gets a second | 88044 [87282, 88312] | 87277 [87245, 87698] | 0.991 | no |
| resident | control | foreground p50, µs | 45.8 [45.5, 46.2] | 46.2 [45.9, 46.2] | 1.009 | no |
| resident | control | foreground p99, µs | 60.2 [59.8, 60.6] | 60.5 [60.3, 60.8] | 1.006 | no |
| resident | control | foreground p99.9, µs | 68.1 [66.5, 68.8] | 69.0 [68.7, 69.0] | 1.013 | no |
| resident | control | foreground's longest get, µs | 101.7 [93.3, 110.5] | 99.7 [94.2, 103.6] | 0.980 | no |
| resident | idle | seconds | 0.0027 [0.0027, 0.0027] | 0.0025 [0.0024, 0.0025] | 0.920 | yes |
| resident | idle | pages | 1 [1, 1] | 1 [1, 1] | 1.000 | no |
| resident | idle | tablets read | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| resident | idle | capture steps | 256 [256, 256] | 16 [16, 16] | 0.062 | yes |
| resident | idle | encode steps | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| resident | idle | captures past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | idle | captures past 100 µs on their own cpu | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | idle | steps past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | idle | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | idle | tablets taken ahead | - | 240 [240, 240] | - | - |
| resident | idle | taken ahead and read | - | 240 [240, 240] | - | - |
| resident | idle | taken ahead and let go | - | 0 [0, 0] | - | - |
| resident | idle | the scan's own cpu on its shard, ms | 1.08 [1.08, 1.14] | 1.05 [1.04, 1.06] | 0.971 | yes |
| resident | idle | of it, capture steps, ms | 0.21 [0.21, 0.27] | 0.12 [0.12, 0.12] | 0.580 | yes |
| resident | idle | of it, encode steps, ms | 0.16 [0.16, 0.16] | 0.16 [0.16, 0.16] | 0.997 | no |
| resident | idle | of it, merges and readers, ms | 0.49 [0.49, 0.49] | 0.50 [0.49, 0.51] | 1.025 | yes |
| resident | idle | of it, page tasks, ms | 0.22 [0.22, 0.22] | 0.27 [0.26, 0.27] | 1.207 | yes |
| resident | idle | the scan's cpu over its run, % | 40.5 [39.5, 42.0] | 42.2 [42.1, 43.4] | 1.042 | yes |
| resident | idle | merges', readers' and tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | busy | seconds | 5.1179 [5.1178, 5.1180] | 2.7143 [2.7142, 2.7144] | 0.530 | yes |
| resident | busy | pages | 2 [2, 2] | 1 [1, 1] | 0.500 | yes |
| resident | busy | tablets read | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| resident | busy | capture steps | 256 [256, 256] | 16 [16, 16] | 0.062 | yes |
| resident | busy | encode steps | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| resident | busy | captures past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | busy | captures past 100 µs on their own cpu | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | busy | steps past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | busy | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | busy | tablets taken ahead | - | 240 [240, 240] | - | - |
| resident | busy | taken ahead and read | - | 240 [240, 240] | - | - |
| resident | busy | taken ahead and let go | - | 0 [0, 0] | - | - |
| resident | busy | foreground gets a second | 87082 [86370, 87723] | 86297 [86177, 86586] | 0.991 | no |
| resident | busy | foreground p50, µs | 46.1 [45.8, 46.6] | 46.6 [46.4, 46.7] | 1.011 | no |
| resident | busy | foreground p99, µs | 62.7 [62.1, 62.9] | 63.2 [63.1, 63.3] | 1.009 | yes |
| resident | busy | foreground p99.9, µs | 68.2 [67.2, 73.7] | 74.4 [73.4, 74.7] | 1.090 | no |
| resident | busy | foreground's longest get, µs | 497.6 [467.3, 2549.9] | 281.0 [242.7, 295.0] | 0.565 | yes |
| resident | busy | over 6 s: gets a second | 87186 [86482, 87768] | 86854 [86699, 87122] | 0.996 | no |
| resident | busy | over 6 s: p99, µs | 62.5 [61.9, 62.7] | 61.9 [61.7, 62.0] | 0.991 | no |
| resident | busy | over 6 s: p99.9, µs | 68.1 [67.1, 72.8] | 70.5 [70.1, 71.8] | 1.035 | no |
| resident | busy | the scan's own cpu on its shard, ms | 2.43 [2.37, 2.53] | 2.16 [2.11, 2.23] | 0.891 | yes |
| resident | busy | of it, capture steps, ms | 0.52 [0.47, 0.55] | 0.25 [0.21, 0.26] | 0.473 | yes |
| resident | busy | of it, encode steps, ms | 0.35 [0.34, 0.36] | 0.36 [0.35, 0.38] | 1.051 | no |
| resident | busy | of it, merges and readers, ms | 1.11 [1.08, 1.13] | 1.01 [0.97, 1.05] | 0.914 | yes |
| resident | busy | of it, page tasks, ms | 0.46 [0.45, 0.48] | 0.54 [0.54, 0.56] | 1.173 | yes |
| resident | busy | the scan's cpu over its run, % | 0.0 [0.0, 0.0] | 0.1 [0.1, 0.1] | 1.679 | yes |
| resident | busy | merges', readers' and tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | control | seconds | 0.5000 [0.5000, 0.5000] | 0.5000 [0.5000, 0.5000] | 1.000 | no |
| archived | control | foreground gets a second | 88167 [87468, 88337] | 87644 [87503, 87931] | 0.994 | no |
| archived | control | foreground p50, µs | 45.7 [45.5, 46.1] | 45.9 [45.8, 46.1] | 1.005 | no |
| archived | control | foreground p99, µs | 60.0 [59.8, 60.3] | 60.4 [60.1, 60.5] | 1.007 | no |
| archived | control | foreground p99.9, µs | 67.3 [67.0, 68.6] | 66.7 [66.5, 67.8] | 0.990 | no |
| archived | control | foreground's longest get, µs | 103.7 [94.4, 115.7] | 96.7 [94.9, 103.4] | 0.932 | no |
| archived | idle | seconds | 0.0527 [0.0511, 0.0533] | 0.0539 [0.0491, 0.0554] | 1.023 | no |
| archived | idle | pages | 1 [1, 1] | 1 [1, 1] | 1.000 | no |
| archived | idle | tablets read | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| archived | idle | capture steps | 256 [256, 256] | 16 [16, 16] | 0.062 | yes |
| archived | idle | encode steps | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | idle | captures past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | idle | captures past 100 µs on their own cpu | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | idle | steps past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | idle | archive reads | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| archived | idle | tablets taken ahead | - | 240 [240, 240] | - | - |
| archived | idle | taken ahead and read | - | 240 [240, 240] | - | - |
| archived | idle | taken ahead and let go | - | 0 [0, 0] | - | - |
| archived | idle | the scan's own cpu on its shard, ms | 2.68 [2.66, 2.72] | 2.61 [2.61, 2.62] | 0.977 | yes |
| archived | idle | of it, capture steps, ms | 0.22 [0.21, 0.22] | 0.11 [0.10, 0.11] | 0.488 | yes |
| archived | idle | of it, encode steps, ms | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| archived | idle | of it, merges and readers, ms | 2.19 [2.18, 2.25] | 2.18 [2.16, 2.19] | 0.991 | no |
| archived | idle | of it, page tasks, ms | 0.27 [0.26, 0.27] | 0.33 [0.31, 0.35] | 1.255 | yes |
| archived | idle | the scan's cpu over its run, % | 5.1 [5.0, 5.2] | 4.9 [4.7, 5.3] | 0.947 | no |
| archived | idle | merges', readers' and tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | busy | seconds | 2.5542 [2.5541, 2.5543] | 0.1506 [0.1506, 0.1506] | 0.059 | yes |
| archived | busy | pages | 1 [1, 1] | 1 [1, 1] | 1.000 | no |
| archived | busy | tablets read | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| archived | busy | capture steps | 256 [256, 256] | 16 [16, 16] | 0.062 | yes |
| archived | busy | encode steps | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | busy | captures past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | busy | captures past 100 µs on their own cpu | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | busy | steps past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | busy | archive reads | 256 [256, 256] | 256 [256, 256] | 1.000 | no |
| archived | busy | tablets taken ahead | - | 240 [240, 240] | - | - |
| archived | busy | taken ahead and read | - | 240 [240, 240] | - | - |
| archived | busy | taken ahead and let go | - | 0 [0, 0] | - | - |
| archived | busy | foreground gets a second | 86747 [86507, 87179] | 82312 [82059, 82913] | 0.949 | yes |
| archived | busy | foreground p50, µs | 46.2 [45.9, 46.4] | 46.9 [46.6, 47.0] | 1.015 | yes |
| archived | busy | foreground p99, µs | 63.3 [63.1, 63.5] | 89.8 [85.5, 91.9] | 1.419 | yes |
| archived | busy | foreground p99.9, µs | 84.7 [84.0, 85.8] | 127.7 [117.4, 135.0] | 1.508 | yes |
| archived | busy | foreground's longest get, µs | 242.4 [171.3, 1158.6] | 250.0 [213.7, 268.9] | 1.031 | no |
| archived | busy | over 6 s: gets a second | 87543 [87125, 87813] | 87326 [87210, 87785] | 0.998 | no |
| archived | busy | over 6 s: p99, µs | 61.7 [61.5, 61.8] | 60.8 [60.4, 61.0] | 0.986 | yes |
| archived | busy | over 6 s: p99.9, µs | 75.2 [75.0, 76.3] | 73.0 [72.6, 73.6] | 0.971 | yes |
| archived | busy | the scan's own cpu on its shard, ms | 4.60 [4.40, 4.64] | 3.32 [3.26, 3.42] | 0.722 | yes |
| archived | busy | of it, capture steps, ms | 0.41 [0.39, 0.42] | 0.14 [0.14, 0.14] | 0.335 | yes |
| archived | busy | of it, encode steps, ms | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| archived | busy | of it, merges and readers, ms | 3.73 [3.57, 3.77] | 2.75 [2.69, 2.83] | 0.736 | yes |
| archived | busy | of it, page tasks, ms | 0.45 [0.44, 0.47] | 0.44 [0.43, 0.46] | 0.967 | no |
| archived | busy | the scan's cpu over its run, % | 0.2 [0.2, 0.2] | 2.2 [2.2, 2.3] | 12.251 | yes |
| archived | busy | merges', readers' and tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
