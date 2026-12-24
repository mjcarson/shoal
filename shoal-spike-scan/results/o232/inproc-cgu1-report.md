# O232's in-process A/B, the tables

Written by [inproc-report.py](inproc-report.py) from `../shoal-benchmarks/shoal-spike-scan/results/o232/inproc-cgu1/`.

# mimalloc: rounds A 4, B 4

## The shard's cpu a row

| State | Row | Way | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- |
| resident | 1000 B | rows, max page | 1158.1 [1152.5, 1256.5] | 1158.6 [1156.7, 1160.9] | 1.000 | no |
| resident | 1000 B | partitions, default page | 1127.3 [1116.8, 1168.1] | 1139.4 [1134.7, 1144.6] | 1.011 | no |
| resident | 1000 B | partitions, max page | 1120.4 [1116.8, 1220.8] | 1132.7 [1118.3, 1190.9] | 1.011 | no |
| archived | 1000 B | rows, max page | 1969.2 [1950.7, 1978.1] | 1947.8 [1935.6, 1961.0] | 0.989 | no |
| archived | 1000 B | partitions, default page | 2189.0 [2184.2, 2196.2] | 2188.1 [2157.0, 2197.8] | 1.000 | no |
| archived | 1000 B | partitions, max page | 1948.3 [1925.5, 1960.6] | 1939.6 [1924.8, 1949.9] | 0.996 | no |
| resident | 64 B | rows, max page | 826.6 [822.7, 861.2] | 822.0 [815.9, 828.7] | 0.994 | no |
| resident | 64 B | partitions, default page | 850.5 [848.1, 859.1] | 849.2 [840.3, 855.5] | 0.998 | no |
| resident | 64 B | partitions, max page | 789.5 [779.6, 797.1] | 786.1 [781.8, 792.6] | 0.996 | no |
| archived | 64 B | rows, max page | 1048.8 [1039.5, 1053.7] | 1050.3 [1048.5, 1050.6] | 1.001 | no |
| archived | 64 B | partitions, default page | 1126.7 [1118.2, 1127.8] | 1121.7 [1115.5, 1127.0] | 0.996 | no |
| archived | 64 B | partitions, max page | 1026.3 [1020.9, 1038.1] | 1026.0 [1023.2, 1029.0] | 1.000 | no |

**The rule.**

1. Resident kibibyte in partitions at the largest page: B's median 1132.7 at or under the top of B's rows (1160.9): yes; lower than A, disjoint: no. Clause 1 failed.
2. No way slower beyond its ranges, by the shard's cpu a row or the wall time: held.

## Partitions at the largest page against rows at the largest page, each side's medians

| State | Row | A, partitions/rows | B, partitions/rows | A, ns a row more | B, ns a row more | B's rows' top |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| resident | 1000 B | 0.967 | 0.978 | -37.7 | -25.9 | 1160.9 |
| resident | 64 B | 0.955 | 0.956 | -37.1 | -35.9 | 828.7 |
| archived | 1000 B | 0.989 | 0.996 | -21.0 | -8.2 | 1961.0 |
| archived | 64 B | 0.979 | 0.977 | -22.5 | -24.3 | 1050.6 |

## Every figure

| State | Row | Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- | --- |
| resident | 1000 B | rows, max page | shard's cpu, ns a row | 1158.1 [1152.5, 1256.5] | 1158.6 [1156.7, 1160.9] | 1.000 | no |
| resident | 1000 B | rows, max page | seconds | 0.2600 [0.2588, 0.2774] | 0.2602 [0.2595, 0.2610] | 1.001 | no |
| resident | 1000 B | rows, max page | loop steps, ns a row | 405.2 [403.4, 432.6] | 405.6 [402.1, 408.9] | 1.001 | no |
| resident | 1000 B | rows, max page | merges and readers, ns a row | 292.9 [290.7, 332.2] | 292.8 [290.3, 293.6] | 1.000 | no |
| resident | 1000 B | rows, max page | tasks, ns a row | 121.3 [119.4, 132.6] | 121.0 [118.2, 123.0] | 0.997 | no |
| resident | 1000 B | rows, max page | outside them, ns a row | 339.2 [338.1, 359.1] | 340.2 [336.6, 342.9] | 1.003 | no |
| resident | 1000 B | rows, max page | the client's cpu, ns a row | 278.1 [273.6, 279.8] | 278.0 [277.4, 286.0] | 1.000 | no |
| resident | 1000 B | rows, max page | the shard's minor faults a 1,000 rows | 0.08 [0.00, 0.14] | 0.42 [0.10, 1.16] | 5.219 | no |
| resident | 1000 B | rows, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| resident | 1000 B | rows, max page | MB answered | 211.92 [211.92, 211.92] | 211.92 [211.92, 211.92] | 1.000 | no |
| resident | 1000 B | rows, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | rows, max page | tasks' polls past 100 µs | 2 [0, 4] | 1 [0, 2] | 0.667 | no |
| resident | 1000 B | partitions, default page | shard's cpu, ns a row | 1127.3 [1116.8, 1168.1] | 1139.4 [1134.7, 1144.6] | 1.011 | no |
| resident | 1000 B | partitions, default page | seconds | 0.2480 [0.2454, 0.2553] | 0.2504 [0.2485, 0.2511] | 1.009 | no |
| resident | 1000 B | partitions, default page | loop steps, ns a row | 423.2 [417.1, 429.4] | 430.9 [429.2, 432.5] | 1.018 | no |
| resident | 1000 B | partitions, default page | merges and readers, ns a row | 288.0 [285.7, 321.6] | 290.7 [290.5, 290.8] | 1.009 | no |
| resident | 1000 B | partitions, default page | tasks, ns a row | 24.6 [23.8, 25.4] | 24.5 [24.3, 25.6] | 0.995 | no |
| resident | 1000 B | partitions, default page | outside them, ns a row | 391.8 [387.5, 393.7] | 392.8 [390.5, 397.2] | 1.003 | no |
| resident | 1000 B | partitions, default page | the client's cpu, ns a row | 255.1 [251.5, 257.9] | 255.0 [251.6, 260.0] | 0.999 | no |
| resident | 1000 B | partitions, default page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| resident | 1000 B | partitions, default page | pages | 205 [205, 205] | 205 [205, 205] | 1.000 | no |
| resident | 1000 B | partitions, default page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| resident | 1000 B | partitions, default page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 1] | 0 [0, 1] | - | no |
| resident | 1000 B | partitions, max page | shard's cpu, ns a row | 1120.4 [1116.8, 1220.8] | 1132.7 [1118.3, 1190.9] | 1.011 | no |
| resident | 1000 B | partitions, max page | seconds | 0.2570 [0.2560, 0.2759] | 0.2604 [0.2572, 0.2692] | 1.013 | no |
| resident | 1000 B | partitions, max page | loop steps, ns a row | 445.1 [439.0, 465.4] | 445.8 [438.1, 460.3] | 1.002 | no |
| resident | 1000 B | partitions, max page | merges and readers, ns a row | 293.7 [289.6, 321.0] | 293.1 [291.9, 295.8] | 0.998 | no |
| resident | 1000 B | partitions, max page | tasks, ns a row | 24.1 [24.1, 25.5] | 24.9 [23.7, 25.5] | 1.032 | no |
| resident | 1000 B | partitions, max page | outside them, ns a row | 360.1 [359.0, 408.9] | 370.4 [360.8, 409.9] | 1.029 | no |
| resident | 1000 B | partitions, max page | the client's cpu, ns a row | 303.7 [299.8, 305.5] | 308.0 [303.0, 310.7] | 1.014 | no |
| resident | 1000 B | partitions, max page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| resident | 1000 B | partitions, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| resident | 1000 B | partitions, max page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| resident | 1000 B | partitions, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 1] | - | no |
| archived | 1000 B | rows, max page | shard's cpu, ns a row | 1969.2 [1950.7, 1978.1] | 1947.8 [1935.6, 1961.0] | 0.989 | no |
| archived | 1000 B | rows, max page | seconds | 1.5879 [1.5622, 1.6311] | 1.5765 [1.5639, 1.5858] | 0.993 | no |
| archived | 1000 B | rows, max page | loop steps, ns a row | 10.6 [10.5, 10.7] | 10.6 [10.6, 10.7] | 1.003 | no |
| archived | 1000 B | rows, max page | merges and readers, ns a row | 1055.3 [1046.3, 1070.2] | 1053.4 [1044.9, 1057.1] | 0.998 | no |
| archived | 1000 B | rows, max page | tasks, ns a row | 258.4 [256.2, 259.1] | 254.9 [251.2, 256.1] | 0.986 | yes |
| archived | 1000 B | rows, max page | outside them, ns a row | 641.0 [637.5, 646.1] | 630.3 [625.1, 638.2] | 0.983 | no |
| archived | 1000 B | rows, max page | the client's cpu, ns a row | 316.1 [304.1, 322.0] | 307.6 [305.3, 324.0] | 0.973 | no |
| archived | 1000 B | rows, max page | the shard's minor faults a 1,000 rows | 2.80 [0.00, 8.41] | 0.12 [0.00, 9.14] | 0.041 | no |
| archived | 1000 B | rows, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| archived | 1000 B | rows, max page | MB answered | 211.92 [211.92, 211.92] | 211.92 [211.92, 211.92] | 1.000 | no |
| archived | 1000 B | rows, max page | archive reads | 3150 [3129, 3184] | 3126 [3049, 3156] | 0.993 | no |
| archived | 1000 B | rows, max page | tasks' polls past 100 µs | 19 [16, 22] | 16 [13, 18] | 0.868 | no |
| archived | 1000 B | partitions, default page | shard's cpu, ns a row | 2189.0 [2184.2, 2196.2] | 2188.1 [2157.0, 2197.8] | 1.000 | no |
| archived | 1000 B | partitions, default page | seconds | 1.9163 [1.9051, 1.9288] | 1.9017 [1.8875, 1.9140] | 0.992 | no |
| archived | 1000 B | partitions, default page | loop steps, ns a row | 14.0 [13.8, 14.1] | 13.9 [13.6, 14.1] | 0.993 | no |
| archived | 1000 B | partitions, default page | merges and readers, ns a row | 1128.6 [1125.0, 1150.5] | 1134.3 [1114.7, 1140.7] | 1.005 | no |
| archived | 1000 B | partitions, default page | tasks, ns a row | 167.2 [166.0, 167.8] | 167.7 [165.5, 169.8] | 1.003 | no |
| archived | 1000 B | partitions, default page | outside them, ns a row | 877.4 [865.9, 881.0] | 871.0 [863.2, 875.8] | 0.993 | no |
| archived | 1000 B | partitions, default page | the client's cpu, ns a row | 394.9 [387.7, 420.0] | 401.0 [385.1, 403.8] | 1.015 | no |
| archived | 1000 B | partitions, default page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.01] | - | no |
| archived | 1000 B | partitions, default page | pages | 205 [205, 205] | 205 [205, 205] | 1.000 | no |
| archived | 1000 B | partitions, default page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| archived | 1000 B | partitions, default page | archive reads | 6366 [6339, 6397] | 6336 [6286, 6371] | 0.995 | no |
| archived | 1000 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 1000 B | partitions, max page | shard's cpu, ns a row | 1948.3 [1925.5, 1960.6] | 1939.6 [1924.8, 1949.9] | 0.996 | no |
| archived | 1000 B | partitions, max page | seconds | 1.5937 [1.5865, 1.6046] | 1.5768 [1.5633, 1.5817] | 0.989 | yes |
| archived | 1000 B | partitions, max page | loop steps, ns a row | 10.8 [10.7, 11.0] | 10.7 [10.6, 10.8] | 0.997 | no |
| archived | 1000 B | partitions, max page | merges and readers, ns a row | 1067.9 [1054.1, 1075.4] | 1054.1 [1048.9, 1062.3] | 0.987 | no |
| archived | 1000 B | partitions, max page | tasks, ns a row | 182.7 [180.9, 184.7] | 182.3 [180.3, 187.1] | 0.998 | no |
| archived | 1000 B | partitions, max page | outside them, ns a row | 682.6 [679.6, 698.5] | 692.2 [680.5, 694.7] | 1.014 | no |
| archived | 1000 B | partitions, max page | the client's cpu, ns a row | 336.1 [327.5, 347.5] | 340.2 [324.6, 349.6] | 1.012 | no |
| archived | 1000 B | partitions, max page | the shard's minor faults a 1,000 rows | 2.80 [0.00, 6.83] | 8.54 [0.00, 15.96] | 3.047 | no |
| archived | 1000 B | partitions, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| archived | 1000 B | partitions, max page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| archived | 1000 B | partitions, max page | archive reads | 3150 [3129, 3184] | 3126 [3049, 3156] | 0.993 | no |
| archived | 1000 B | partitions, max page | tasks' polls past 100 µs | 23 [18, 25] | 22 [19, 27] | 0.935 | no |
| resident | 64 B | rows, max page | shard's cpu, ns a row | 826.6 [822.7, 861.2] | 822.0 [815.9, 828.7] | 0.994 | no |
| resident | 64 B | rows, max page | seconds | 0.1817 [0.1801, 0.1877] | 0.1791 [0.1778, 0.1841] | 0.986 | no |
| resident | 64 B | rows, max page | loop steps, ns a row | 313.8 [311.6, 316.2] | 316.7 [312.4, 319.9] | 1.009 | no |
| resident | 64 B | rows, max page | merges and readers, ns a row | 262.2 [260.1, 265.1] | 257.2 [256.9, 260.7] | 0.981 | no |
| resident | 64 B | rows, max page | tasks, ns a row | 80.6 [78.8, 106.9] | 78.4 [77.3, 79.6] | 0.973 | no |
| resident | 64 B | rows, max page | outside them, ns a row | 171.1 [170.1, 173.0] | 169.2 [168.2, 170.6] | 0.989 | no |
| resident | 64 B | rows, max page | the client's cpu, ns a row | 100.9 [99.0, 111.7] | 96.6 [95.0, 117.8] | 0.957 | no |
| resident | 64 B | rows, max page | the shard's minor faults a 1,000 rows | 0.45 [0.33, 3.29] | 0.46 [0.26, 2.18] | 1.011 | no |
| resident | 64 B | rows, max page | pages | 21 [21, 21] | 21 [21, 21] | 1.000 | no |
| resident | 64 B | rows, max page | MB answered | 24.71 [24.71, 24.71] | 24.71 [24.71, 24.71] | 1.000 | no |
| resident | 64 B | rows, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | rows, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, default page | shard's cpu, ns a row | 850.5 [848.1, 859.1] | 849.2 [840.3, 855.5] | 0.998 | no |
| resident | 64 B | partitions, default page | seconds | 0.1834 [0.1827, 0.1860] | 0.1833 [0.1810, 0.1851] | 1.000 | no |
| resident | 64 B | partitions, default page | loop steps, ns a row | 327.2 [326.4, 329.0] | 330.9 [324.4, 334.9] | 1.011 | no |
| resident | 64 B | partitions, default page | merges and readers, ns a row | 257.3 [253.6, 263.9] | 254.0 [252.9, 255.7] | 0.987 | no |
| resident | 64 B | partitions, default page | tasks, ns a row | 23.0 [22.1, 23.4] | 21.6 [21.5, 21.6] | 0.937 | yes |
| resident | 64 B | partitions, default page | outside them, ns a row | 243.6 [243.3, 244.2] | 242.7 [241.3, 243.4] | 0.996 | no |
| resident | 64 B | partitions, default page | the client's cpu, ns a row | 113.4 [111.3, 117.6] | 114.1 [111.5, 117.2] | 1.006 | no |
| resident | 64 B | partitions, default page | the shard's minor faults a 1,000 rows | 0.28 [0.00, 0.76] | 0.11 [0.00, 0.97] | 0.384 | no |
| resident | 64 B | partitions, default page | pages | 201 [201, 201] | 201 [201, 201] | 1.000 | no |
| resident | 64 B | partitions, default page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| resident | 64 B | partitions, default page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, max page | shard's cpu, ns a row | 789.5 [779.6, 797.1] | 786.1 [781.8, 792.6] | 0.996 | no |
| resident | 64 B | partitions, max page | seconds | 0.1757 [0.1733, 0.1782] | 0.1738 [0.1729, 0.1763] | 0.989 | no |
| resident | 64 B | partitions, max page | loop steps, ns a row | 325.9 [325.1, 329.3] | 327.4 [323.9, 330.2] | 1.005 | no |
| resident | 64 B | partitions, max page | merges and readers, ns a row | 260.4 [255.5, 266.7] | 256.3 [255.0, 258.0] | 0.984 | no |
| resident | 64 B | partitions, max page | tasks, ns a row | 24.3 [22.0, 25.5] | 24.3 [24.0, 27.1] | 0.999 | no |
| resident | 64 B | partitions, max page | outside them, ns a row | 177.1 [176.4, 179.8] | 177.9 [177.3, 179.3] | 1.004 | no |
| resident | 64 B | partitions, max page | the client's cpu, ns a row | 117.1 [116.0, 121.1] | 111.2 [108.7, 116.0] | 0.950 | no |
| resident | 64 B | partitions, max page | the shard's minor faults a 1,000 rows | 0.59 [0.06, 2.19] | 2.53 [2.21, 5.24] | 4.274 | yes |
| resident | 64 B | partitions, max page | pages | 21 [21, 21] | 21 [21, 21] | 1.000 | no |
| resident | 64 B | partitions, max page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| resident | 64 B | partitions, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, max page | tasks' polls past 100 µs | 0 [0, 0] | 1 [1, 2] | - | yes |
| archived | 64 B | rows, max page | shard's cpu, ns a row | 1048.8 [1039.5, 1053.7] | 1050.3 [1048.5, 1050.6] | 1.001 | no |
| archived | 64 B | rows, max page | seconds | 0.4043 [0.3967, 0.4065] | 0.4083 [0.4054, 0.4095] | 1.010 | no |
| archived | 64 B | rows, max page | loop steps, ns a row | 9.3 [9.2, 9.4] | 9.4 [9.3, 9.5] | 1.009 | no |
| archived | 64 B | rows, max page | merges and readers, ns a row | 666.2 [660.3, 668.8] | 665.7 [664.8, 666.9] | 0.999 | no |
| archived | 64 B | rows, max page | tasks, ns a row | 211.8 [209.9, 213.0] | 213.1 [211.7, 214.6] | 1.006 | no |
| archived | 64 B | rows, max page | outside them, ns a row | 161.4 [160.1, 162.7] | 161.6 [160.4, 162.8] | 1.001 | no |
| archived | 64 B | rows, max page | the client's cpu, ns a row | 96.0 [94.3, 99.0] | 94.2 [88.8, 98.2] | 0.981 | no |
| archived | 64 B | rows, max page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.01] | 0.00 [0.00, 0.56] | - | no |
| archived | 64 B | rows, max page | pages | 20 [20, 20] | 20 [20, 20] | 1.000 | no |
| archived | 64 B | rows, max page | MB answered | 24.71 [24.71, 24.71] | 24.71 [24.71, 24.71] | 1.000 | no |
| archived | 64 B | rows, max page | archive reads | 425 [425, 425] | 425 [425, 425] | 1.000 | no |
| archived | 64 B | rows, max page | tasks' polls past 100 µs | 60 [57, 63] | 60 [59, 61] | 0.992 | no |
| archived | 64 B | partitions, default page | shard's cpu, ns a row | 1126.7 [1118.2, 1127.8] | 1121.7 [1115.5, 1127.0] | 0.996 | no |
| archived | 64 B | partitions, default page | seconds | 0.4697 [0.4663, 0.4760] | 0.4760 [0.4727, 0.4770] | 1.013 | no |
| archived | 64 B | partitions, default page | loop steps, ns a row | 12.1 [11.9, 12.1] | 12.0 [11.9, 12.2] | 0.997 | no |
| archived | 64 B | partitions, default page | merges and readers, ns a row | 665.9 [661.0, 666.6] | 662.9 [657.0, 667.0] | 0.996 | no |
| archived | 64 B | partitions, default page | tasks, ns a row | 146.8 [146.1, 147.4] | 146.9 [144.5, 147.7] | 1.001 | no |
| archived | 64 B | partitions, default page | outside them, ns a row | 301.4 [299.1, 302.8] | 300.9 [298.0, 302.2] | 0.998 | no |
| archived | 64 B | partitions, default page | the client's cpu, ns a row | 166.1 [159.0, 177.0] | 159.5 [150.8, 162.3] | 0.960 | no |
| archived | 64 B | partitions, default page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| archived | 64 B | partitions, default page | pages | 200 [200, 200] | 200 [200, 200] | 1.000 | no |
| archived | 64 B | partitions, default page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| archived | 64 B | partitions, default page | archive reads | 1133 [1133, 1133] | 1133 [1133, 1133] | 1.000 | no |
| archived | 64 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 64 B | partitions, max page | shard's cpu, ns a row | 1026.3 [1020.9, 1038.1] | 1026.0 [1023.2, 1029.0] | 1.000 | no |
| archived | 64 B | partitions, max page | seconds | 0.4096 [0.3918, 0.4204] | 0.4077 [0.4061, 0.4143] | 0.995 | no |
| archived | 64 B | partitions, max page | loop steps, ns a row | 9.3 [9.3, 9.4] | 9.4 [9.3, 9.5] | 1.002 | no |
| archived | 64 B | partitions, max page | merges and readers, ns a row | 664.9 [661.8, 670.4] | 664.2 [662.1, 668.1] | 0.999 | no |
| archived | 64 B | partitions, max page | tasks, ns a row | 170.7 [169.3, 177.4] | 172.9 [170.7, 173.8] | 1.013 | no |
| archived | 64 B | partitions, max page | outside them, ns a row | 180.2 [179.6, 184.1] | 179.4 [178.6, 180.4] | 0.996 | no |
| archived | 64 B | partitions, max page | the client's cpu, ns a row | 109.7 [108.2, 121.2] | 108.5 [107.9, 110.5] | 0.990 | no |
| archived | 64 B | partitions, max page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 4.26] | 0.32 [0.00, 0.52] | - | no |
| archived | 64 B | partitions, max page | pages | 20 [20, 20] | 20 [20, 20] | 1.000 | no |
| archived | 64 B | partitions, max page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| archived | 64 B | partitions, max page | archive reads | 425 [425, 425] | 425 [425, 425] | 1.000 | no |
| archived | 64 B | partitions, max page | tasks' polls past 100 µs | 66 [64, 68] | 62 [61, 67] | 0.954 | no |

# node: rounds A 4, B 4

## The shard's cpu a row

| State | Row | Way | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- |
| resident | 1000 B | rows, max page | 1158.6 [1131.2, 1184.3] | 1134.3 [1115.0, 1165.8] | 0.979 | no |
| resident | 1000 B | partitions, default page | 1113.1 [1105.8, 1117.8] | 1103.1 [1090.6, 1117.6] | 0.991 | no |
| resident | 1000 B | partitions, max page | 1124.8 [1081.3, 1157.6] | 1076.8 [1071.1, 1086.3] | 0.957 | no |
| archived | 1000 B | rows, max page | 1936.1 [1925.0, 1944.0] | 1949.7 [1938.5, 2060.4] | 1.007 | no |
| archived | 1000 B | partitions, default page | 2176.4 [2157.4, 2183.8] | 2181.5 [2164.6, 2190.0] | 1.002 | no |
| archived | 1000 B | partitions, max page | 1922.0 [1911.0, 1937.7] | 1938.3 [1934.4, 1945.0] | 1.009 | no |
| resident | 64 B | rows, max page | 810.0 [805.2, 813.9] | 819.1 [815.5, 823.3] | 1.011 | yes |
| resident | 64 B | partitions, default page | 833.5 [832.9, 841.4] | 844.4 [836.7, 848.9] | 1.013 | no |
| resident | 64 B | partitions, max page | 767.8 [764.0, 770.5] | 773.2 [765.7, 783.2] | 1.007 | no |
| archived | 64 B | rows, max page | 1052.5 [1051.1, 1058.1] | 1054.7 [1037.2, 1058.6] | 1.002 | no |
| archived | 64 B | partitions, default page | 1127.5 [1117.7, 1132.1] | 1126.3 [1120.8, 1130.4] | 0.999 | no |
| archived | 64 B | partitions, max page | 1029.7 [1028.8, 1031.8] | 1031.9 [1029.2, 1041.6] | 1.002 | no |

**The rule.**

2. No way slower beyond its ranges, by the shard's cpu a row or the wall time: failed: ('resident', 64, 'rows, max page') shard's cpu.

## Partitions at the largest page against rows at the largest page, each side's medians

| State | Row | A, partitions/rows | B, partitions/rows | A, ns a row more | B, ns a row more | B's rows' top |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| resident | 1000 B | 0.971 | 0.949 | -33.7 | -57.5 | 1165.8 |
| resident | 64 B | 0.948 | 0.944 | -42.2 | -45.9 | 823.3 |
| archived | 1000 B | 0.993 | 0.994 | -14.1 | -11.3 | 2060.4 |
| archived | 64 B | 0.978 | 0.978 | -22.8 | -22.9 | 1058.6 |

## Every figure

| State | Row | Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- | --- |
| resident | 1000 B | rows, max page | shard's cpu, ns a row | 1158.6 [1131.2, 1184.3] | 1134.3 [1115.0, 1165.8] | 0.979 | no |
| resident | 1000 B | rows, max page | seconds | 0.2586 [0.2543, 0.2644] | 0.2543 [0.2516, 0.2608] | 0.983 | no |
| resident | 1000 B | rows, max page | loop steps, ns a row | 407.6 [388.0, 417.8] | 390.8 [385.1, 408.2] | 0.959 | no |
| resident | 1000 B | rows, max page | merges and readers, ns a row | 288.0 [287.3, 289.0] | 288.6 [287.2, 289.3] | 1.002 | no |
| resident | 1000 B | rows, max page | tasks, ns a row | 122.4 [117.8, 127.2] | 120.0 [117.0, 122.3] | 0.980 | no |
| resident | 1000 B | rows, max page | outside them, ns a row | 340.8 [337.5, 350.2] | 335.2 [324.9, 346.1] | 0.984 | no |
| resident | 1000 B | rows, max page | the client's cpu, ns a row | 278.1 [269.1, 282.3] | 274.8 [273.6, 279.8] | 0.988 | no |
| resident | 1000 B | rows, max page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.00] | 0.01 [0.00, 0.06] | - | no |
| resident | 1000 B | rows, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| resident | 1000 B | rows, max page | MB answered | 211.92 [211.92, 211.92] | 211.92 [211.92, 211.92] | 1.000 | no |
| resident | 1000 B | rows, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | rows, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, default page | shard's cpu, ns a row | 1113.1 [1105.8, 1117.8] | 1103.1 [1090.6, 1117.6] | 0.991 | no |
| resident | 1000 B | partitions, default page | seconds | 0.2440 [0.2432, 0.2458] | 0.2421 [0.2398, 0.2451] | 0.992 | no |
| resident | 1000 B | partitions, default page | loop steps, ns a row | 415.2 [412.7, 416.8] | 409.7 [402.4, 418.0] | 0.987 | no |
| resident | 1000 B | partitions, default page | merges and readers, ns a row | 286.0 [282.9, 287.0] | 285.4 [283.9, 286.4] | 0.998 | no |
| resident | 1000 B | partitions, default page | tasks, ns a row | 24.3 [23.6, 24.7] | 24.4 [23.7, 24.9] | 1.005 | no |
| resident | 1000 B | partitions, default page | outside them, ns a row | 388.9 [383.1, 390.3] | 383.5 [377.5, 391.6] | 0.986 | no |
| resident | 1000 B | partitions, default page | the client's cpu, ns a row | 252.1 [246.1, 257.2] | 249.2 [247.6, 251.5] | 0.988 | no |
| resident | 1000 B | partitions, default page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.05] | - | no |
| resident | 1000 B | partitions, default page | pages | 205 [205, 205] | 205 [205, 205] | 1.000 | no |
| resident | 1000 B | partitions, default page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| resident | 1000 B | partitions, default page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, max page | shard's cpu, ns a row | 1124.8 [1081.3, 1157.6] | 1076.8 [1071.1, 1086.3] | 0.957 | no |
| resident | 1000 B | partitions, max page | seconds | 0.2556 [0.2469, 0.2620] | 0.2464 [0.2457, 0.2478] | 0.964 | no |
| resident | 1000 B | partitions, max page | loop steps, ns a row | 425.0 [412.9, 435.5] | 412.9 [408.8, 414.4] | 0.971 | no |
| resident | 1000 B | partitions, max page | merges and readers, ns a row | 291.5 [286.3, 291.9] | 288.6 [288.0, 289.1] | 0.990 | no |
| resident | 1000 B | partitions, max page | tasks, ns a row | 24.7 [23.5, 26.1] | 23.7 [23.4, 24.4] | 0.959 | no |
| resident | 1000 B | partitions, max page | outside them, ns a row | 383.2 [358.6, 404.9] | 351.4 [349.4, 360.3] | 0.917 | no |
| resident | 1000 B | partitions, max page | the client's cpu, ns a row | 297.2 [289.8, 302.8] | 289.3 [288.3, 295.3] | 0.974 | no |
| resident | 1000 B | partitions, max page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.01] | 0.01 [0.00, 0.01] | - | no |
| resident | 1000 B | partitions, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| resident | 1000 B | partitions, max page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| resident | 1000 B | partitions, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 1000 B | rows, max page | shard's cpu, ns a row | 1936.1 [1925.0, 1944.0] | 1949.7 [1938.5, 2060.4] | 1.007 | no |
| archived | 1000 B | rows, max page | seconds | 1.5736 [1.5645, 1.5999] | 1.5888 [1.5785, 1.5972] | 1.010 | no |
| archived | 1000 B | rows, max page | loop steps, ns a row | 10.7 [10.6, 10.8] | 10.6 [10.5, 11.4] | 0.992 | no |
| archived | 1000 B | rows, max page | merges and readers, ns a row | 1042.0 [1034.2, 1052.7] | 1045.0 [1040.7, 1112.6] | 1.003 | no |
| archived | 1000 B | rows, max page | tasks, ns a row | 253.7 [250.7, 254.4] | 254.1 [253.2, 282.6] | 1.002 | no |
| archived | 1000 B | rows, max page | outside them, ns a row | 627.5 [624.4, 635.6] | 640.0 [634.1, 653.8] | 1.020 | no |
| archived | 1000 B | rows, max page | the client's cpu, ns a row | 296.4 [293.0, 299.6] | 302.8 [294.0, 329.4] | 1.021 | no |
| archived | 1000 B | rows, max page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 4.92] | 3.78 [0.00, 4.60] | - | no |
| archived | 1000 B | rows, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| archived | 1000 B | rows, max page | MB answered | 211.92 [211.92, 211.92] | 211.92 [211.92, 211.92] | 1.000 | no |
| archived | 1000 B | rows, max page | archive reads | 3124 [3025, 3137] | 3132 [3125, 3191] | 1.003 | no |
| archived | 1000 B | rows, max page | tasks' polls past 100 µs | 18 [17, 19] | 16 [16, 24] | 0.892 | no |
| archived | 1000 B | partitions, default page | shard's cpu, ns a row | 2176.4 [2157.4, 2183.8] | 2181.5 [2164.6, 2190.0] | 1.002 | no |
| archived | 1000 B | partitions, default page | seconds | 1.9055 [1.8897, 1.9347] | 1.8922 [1.8834, 1.9150] | 0.993 | no |
| archived | 1000 B | partitions, default page | loop steps, ns a row | 14.0 [13.8, 14.1] | 13.8 [13.6, 14.1] | 0.986 | no |
| archived | 1000 B | partitions, default page | merges and readers, ns a row | 1123.8 [1110.1, 1128.2] | 1136.4 [1118.1, 1141.0] | 1.011 | no |
| archived | 1000 B | partitions, default page | tasks, ns a row | 166.9 [165.7, 168.9] | 168.2 [165.6, 169.7] | 1.007 | no |
| archived | 1000 B | partitions, default page | outside them, ns a row | 869.1 [867.6, 877.9] | 866.4 [853.1, 872.8] | 0.997 | no |
| archived | 1000 B | partitions, default page | the client's cpu, ns a row | 390.3 [383.8, 403.7] | 391.5 [381.9, 428.6] | 1.003 | no |
| archived | 1000 B | partitions, default page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| archived | 1000 B | partitions, default page | pages | 205 [205, 205] | 205 [205, 205] | 1.000 | no |
| archived | 1000 B | partitions, default page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| archived | 1000 B | partitions, default page | archive reads | 6333 [6242, 6408] | 6343 [6331, 6391] | 1.002 | no |
| archived | 1000 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 1000 B | partitions, max page | shard's cpu, ns a row | 1922.0 [1911.0, 1937.7] | 1938.3 [1934.4, 1945.0] | 1.009 | no |
| archived | 1000 B | partitions, max page | seconds | 1.5614 [1.5550, 1.5938] | 1.5747 [1.5505, 1.5832] | 1.009 | no |
| archived | 1000 B | partitions, max page | loop steps, ns a row | 10.8 [10.5, 10.9] | 10.7 [10.7, 10.8] | 0.992 | no |
| archived | 1000 B | partitions, max page | merges and readers, ns a row | 1043.8 [1043.4, 1062.4] | 1059.4 [1055.3, 1063.3] | 1.015 | no |
| archived | 1000 B | partitions, max page | tasks, ns a row | 181.8 [180.3, 182.3] | 184.7 [182.0, 186.4] | 1.016 | no |
| archived | 1000 B | partitions, max page | outside them, ns a row | 680.4 [675.0, 694.1] | 686.9 [675.0, 689.2] | 1.010 | no |
| archived | 1000 B | partitions, max page | the client's cpu, ns a row | 311.7 [311.0, 326.8] | 316.1 [302.8, 324.1] | 1.014 | no |
| archived | 1000 B | partitions, max page | the shard's minor faults a 1,000 rows | 0.01 [0.00, 3.20] | 0.00 [0.00, 6.97] | 0.000 | no |
| archived | 1000 B | partitions, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| archived | 1000 B | partitions, max page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| archived | 1000 B | partitions, max page | archive reads | 3124 [3025, 3137] | 3132 [3125, 3191] | 1.003 | no |
| archived | 1000 B | partitions, max page | tasks' polls past 100 µs | 25 [20, 27] | 24 [19, 25] | 0.940 | no |
| resident | 64 B | rows, max page | shard's cpu, ns a row | 810.0 [805.2, 813.9] | 819.1 [815.5, 823.3] | 1.011 | yes |
| resident | 64 B | rows, max page | seconds | 0.1768 [0.1755, 0.1779] | 0.1789 [0.1777, 0.1791] | 1.012 | no |
| resident | 64 B | rows, max page | loop steps, ns a row | 308.7 [303.7, 312.7] | 318.2 [314.3, 319.6] | 1.031 | yes |
| resident | 64 B | rows, max page | merges and readers, ns a row | 255.2 [255.0, 256.7] | 255.8 [255.7, 256.3] | 1.003 | no |
| resident | 64 B | rows, max page | tasks, ns a row | 77.9 [77.5, 78.6] | 78.0 [77.7, 78.6] | 1.001 | no |
| resident | 64 B | rows, max page | outside them, ns a row | 167.8 [167.6, 167.9] | 168.3 [165.2, 169.0] | 1.003 | no |
| resident | 64 B | rows, max page | the client's cpu, ns a row | 96.8 [92.3, 98.8] | 95.9 [94.1, 100.3] | 0.991 | no |
| resident | 64 B | rows, max page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.04] | 0.00 [0.00, 0.00] | - | no |
| resident | 64 B | rows, max page | pages | 21 [21, 21] | 21 [21, 21] | 1.000 | no |
| resident | 64 B | rows, max page | MB answered | 24.71 [24.71, 24.71] | 24.71 [24.71, 24.71] | 1.000 | no |
| resident | 64 B | rows, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | rows, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, default page | shard's cpu, ns a row | 833.5 [832.9, 841.4] | 844.4 [836.7, 848.9] | 1.013 | no |
| resident | 64 B | partitions, default page | seconds | 0.1800 [0.1796, 0.1813] | 0.1822 [0.1804, 0.1830] | 1.012 | no |
| resident | 64 B | partitions, default page | loop steps, ns a row | 318.9 [318.7, 322.4] | 328.3 [325.5, 330.9] | 1.029 | yes |
| resident | 64 B | partitions, default page | merges and readers, ns a row | 251.6 [251.2, 252.6] | 252.3 [251.9, 253.7] | 1.003 | no |
| resident | 64 B | partitions, default page | tasks, ns a row | 21.8 [21.5, 23.0] | 21.8 [21.1, 22.4] | 1.003 | no |
| resident | 64 B | partitions, default page | outside them, ns a row | 241.5 [240.9, 243.3] | 241.7 [238.1, 242.6] | 1.001 | no |
| resident | 64 B | partitions, default page | the client's cpu, ns a row | 111.3 [111.0, 113.6] | 111.6 [110.7, 113.2] | 1.002 | no |
| resident | 64 B | partitions, default page | the shard's minor faults a 1,000 rows | 0.06 [0.01, 0.40] | 0.01 [0.00, 0.10] | 0.130 | no |
| resident | 64 B | partitions, default page | pages | 201 [201, 201] | 201 [201, 201] | 1.000 | no |
| resident | 64 B | partitions, default page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| resident | 64 B | partitions, default page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, max page | shard's cpu, ns a row | 767.8 [764.0, 770.5] | 773.2 [765.7, 783.2] | 1.007 | no |
| resident | 64 B | partitions, max page | seconds | 0.1702 [0.1693, 0.1706] | 0.1716 [0.1698, 0.1739] | 1.008 | no |
| resident | 64 B | partitions, max page | loop steps, ns a row | 317.4 [315.7, 318.2] | 320.8 [320.0, 326.9] | 1.011 | yes |
| resident | 64 B | partitions, max page | merges and readers, ns a row | 253.7 [252.8, 254.9] | 254.9 [253.9, 255.3] | 1.005 | no |
| resident | 64 B | partitions, max page | tasks, ns a row | 22.3 [21.8, 22.4] | 21.8 [21.1, 23.3] | 0.979 | no |
| resident | 64 B | partitions, max page | outside them, ns a row | 174.1 [173.8, 175.5] | 175.3 [170.8, 178.3] | 1.007 | no |
| resident | 64 B | partitions, max page | the client's cpu, ns a row | 110.0 [109.4, 111.7] | 112.0 [109.1, 116.0] | 1.018 | no |
| resident | 64 B | partitions, max page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.01] | 0.01 [0.00, 0.01] | - | no |
| resident | 64 B | partitions, max page | pages | 21 [21, 21] | 21 [21, 21] | 1.000 | no |
| resident | 64 B | partitions, max page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| resident | 64 B | partitions, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 64 B | rows, max page | shard's cpu, ns a row | 1052.5 [1051.1, 1058.1] | 1054.7 [1037.2, 1058.6] | 1.002 | no |
| archived | 64 B | rows, max page | seconds | 0.4222 [0.4212, 0.4295] | 0.4207 [0.3919, 0.4326] | 0.997 | no |
| archived | 64 B | rows, max page | loop steps, ns a row | 9.4 [9.3, 9.4] | 9.4 [9.4, 9.5] | 1.007 | no |
| archived | 64 B | rows, max page | merges and readers, ns a row | 668.3 [665.2, 669.4] | 669.5 [656.9, 673.8] | 1.002 | no |
| archived | 64 B | rows, max page | tasks, ns a row | 213.2 [211.7, 216.0] | 213.2 [211.4, 215.2] | 1.000 | no |
| archived | 64 B | rows, max page | outside them, ns a row | 162.8 [162.6, 163.3] | 161.0 [159.5, 163.4] | 0.989 | no |
| archived | 64 B | rows, max page | the client's cpu, ns a row | 89.2 [84.9, 99.1] | 90.3 [87.3, 94.5] | 1.012 | no |
| archived | 64 B | rows, max page | the shard's minor faults a 1,000 rows | 0.24 [0.00, 0.34] | 0.00 [0.00, 0.25] | 0.000 | no |
| archived | 64 B | rows, max page | pages | 20 [20, 20] | 20 [20, 20] | 1.000 | no |
| archived | 64 B | rows, max page | MB answered | 24.71 [24.71, 24.71] | 24.71 [24.71, 24.71] | 1.000 | no |
| archived | 64 B | rows, max page | archive reads | 425 [425, 425] | 425 [425, 425] | 1.000 | no |
| archived | 64 B | rows, max page | tasks' polls past 100 µs | 64 [62, 66] | 59 [56, 61] | 0.922 | yes |
| archived | 64 B | partitions, default page | shard's cpu, ns a row | 1127.5 [1117.7, 1132.1] | 1126.3 [1120.8, 1130.4] | 0.999 | no |
| archived | 64 B | partitions, default page | seconds | 0.4791 [0.4763, 0.4828] | 0.4780 [0.4749, 0.4807] | 0.998 | no |
| archived | 64 B | partitions, default page | loop steps, ns a row | 12.0 [12.0, 12.1] | 12.0 [11.9, 12.1] | 0.995 | no |
| archived | 64 B | partitions, default page | merges and readers, ns a row | 665.6 [660.7, 670.0] | 667.2 [665.1, 668.0] | 1.002 | no |
| archived | 64 B | partitions, default page | tasks, ns a row | 148.0 [146.3, 148.8] | 147.3 [146.4, 148.2] | 0.996 | no |
| archived | 64 B | partitions, default page | outside them, ns a row | 301.2 [298.7, 302.7] | 300.9 [294.3, 303.1] | 0.999 | no |
| archived | 64 B | partitions, default page | the client's cpu, ns a row | 157.9 [156.4, 158.5] | 158.4 [152.1, 168.8] | 1.003 | no |
| archived | 64 B | partitions, default page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| archived | 64 B | partitions, default page | pages | 200 [200, 200] | 200 [200, 200] | 1.000 | no |
| archived | 64 B | partitions, default page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| archived | 64 B | partitions, default page | archive reads | 1133 [1133, 1133] | 1133 [1133, 1133] | 1.000 | no |
| archived | 64 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 64 B | partitions, max page | shard's cpu, ns a row | 1029.7 [1028.8, 1031.8] | 1031.9 [1029.2, 1041.6] | 1.002 | no |
| archived | 64 B | partitions, max page | seconds | 0.4199 [0.4139, 0.4231] | 0.4132 [0.4031, 0.4231] | 0.984 | no |
| archived | 64 B | partitions, max page | loop steps, ns a row | 9.3 [9.2, 9.5] | 9.4 [9.3, 9.4] | 1.004 | no |
| archived | 64 B | partitions, max page | merges and readers, ns a row | 666.8 [661.7, 667.7] | 668.3 [663.1, 672.9] | 1.002 | no |
| archived | 64 B | partitions, max page | tasks, ns a row | 173.2 [171.3, 177.8] | 176.0 [173.6, 176.9] | 1.016 | no |
| archived | 64 B | partitions, max page | outside them, ns a row | 180.8 [180.3, 182.1] | 180.4 [177.1, 184.0] | 0.998 | no |
| archived | 64 B | partitions, max page | the client's cpu, ns a row | 106.2 [103.5, 111.7] | 107.3 [106.2, 109.3] | 1.010 | no |
| archived | 64 B | partitions, max page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 7.53] | 0.76 [0.06, 2.08] | - | no |
| archived | 64 B | partitions, max page | pages | 20 [20, 20] | 20 [20, 20] | 1.000 | no |
| archived | 64 B | partitions, max page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| archived | 64 B | partitions, max page | archive reads | 425 [425, 425] | 425 [425, 425] | 1.000 | no |
| archived | 64 B | partitions, max page | tasks' polls past 100 µs | 68 [66, 70] | 64 [62, 65] | 0.934 | yes |

# system: rounds A 4, B 4

## The shard's cpu a row

| State | Row | Way | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- |
| resident | 1000 B | rows, max page | 1167.7 [1154.7, 1195.8] | 1172.3 [1161.1, 1178.0] | 1.004 | no |
| resident | 1000 B | partitions, default page | 1120.9 [1113.7, 1132.3] | 1126.4 [1117.4, 1141.4] | 1.005 | no |
| resident | 1000 B | partitions, max page | 1127.7 [1117.0, 1135.9] | 1115.3 [1108.4, 1129.8] | 0.989 | no |
| archived | 1000 B | rows, max page | 2008.8 [1996.8, 2023.0] | 2012.1 [1995.1, 2023.4] | 1.002 | no |
| archived | 1000 B | partitions, default page | 2256.6 [2241.0, 2274.3] | 2252.0 [2242.2, 2267.9] | 0.998 | no |
| archived | 1000 B | partitions, max page | 1972.6 [1958.7, 1990.9] | 1977.5 [1973.9, 1988.5] | 1.002 | no |
| resident | 64 B | rows, max page | 832.7 [827.1, 841.2] | 836.9 [834.7, 839.9] | 1.005 | no |
| resident | 64 B | partitions, default page | 859.0 [852.6, 865.7] | 863.6 [859.2, 872.7] | 1.005 | no |
| resident | 64 B | partitions, max page | 786.7 [780.3, 789.5] | 787.4 [784.8, 795.5] | 1.001 | no |
| archived | 64 B | rows, max page | 1095.8 [1094.2, 1144.8] | 1103.4 [1094.6, 1110.9] | 1.007 | no |
| archived | 64 B | partitions, default page | 1177.9 [1174.8, 1179.5] | 1181.1 [1173.8, 1187.2] | 1.003 | no |
| archived | 64 B | partitions, max page | 1073.4 [1071.0, 1075.2] | 1078.8 [1065.0, 1088.3] | 1.005 | no |

**The rule.**

2. No way slower beyond its ranges, by the shard's cpu a row or the wall time: held.

## Partitions at the largest page against rows at the largest page, each side's medians

| State | Row | A, partitions/rows | B, partitions/rows | A, ns a row more | B, ns a row more | B's rows' top |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| resident | 1000 B | 0.966 | 0.951 | -40.0 | -57.0 | 1178.0 |
| resident | 64 B | 0.945 | 0.941 | -46.0 | -49.5 | 839.9 |
| archived | 1000 B | 0.982 | 0.983 | -36.2 | -34.7 | 2023.4 |
| archived | 64 B | 0.980 | 0.978 | -22.4 | -24.6 | 1110.9 |

## Every figure

| State | Row | Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- | --- |
| resident | 1000 B | rows, max page | shard's cpu, ns a row | 1167.7 [1154.7, 1195.8] | 1172.3 [1161.1, 1178.0] | 1.004 | no |
| resident | 1000 B | rows, max page | seconds | 0.2715 [0.2688, 0.2743] | 0.2724 [0.2663, 0.2780] | 1.003 | no |
| resident | 1000 B | rows, max page | loop steps, ns a row | 406.3 [399.9, 420.8] | 401.1 [400.5, 411.4] | 0.987 | no |
| resident | 1000 B | rows, max page | merges and readers, ns a row | 293.8 [292.3, 296.6] | 296.4 [293.5, 308.0] | 1.009 | no |
| resident | 1000 B | rows, max page | tasks, ns a row | 130.9 [127.8, 134.3] | 128.5 [126.7, 135.3] | 0.982 | no |
| resident | 1000 B | rows, max page | outside them, ns a row | 336.6 [334.0, 344.9] | 337.5 [334.1, 346.8] | 1.003 | no |
| resident | 1000 B | rows, max page | the client's cpu, ns a row | 317.2 [295.8, 322.0] | 314.3 [295.9, 345.1] | 0.991 | no |
| resident | 1000 B | rows, max page | the shard's minor faults a 1,000 rows | 0.19 [0.05, 2.62] | 0.09 [0.01, 2.58] | 0.467 | no |
| resident | 1000 B | rows, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| resident | 1000 B | rows, max page | MB answered | 211.92 [211.92, 211.92] | 211.92 [211.92, 211.92] | 1.000 | no |
| resident | 1000 B | rows, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | rows, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, default page | shard's cpu, ns a row | 1120.9 [1113.7, 1132.3] | 1126.4 [1117.4, 1141.4] | 1.005 | no |
| resident | 1000 B | partitions, default page | seconds | 0.2527 [0.2494, 0.2547] | 0.2523 [0.2481, 0.2561] | 0.998 | no |
| resident | 1000 B | partitions, default page | loop steps, ns a row | 417.1 [415.9, 418.2] | 414.6 [412.7, 418.6] | 0.994 | no |
| resident | 1000 B | partitions, default page | merges and readers, ns a row | 288.6 [286.2, 290.9] | 289.4 [287.2, 294.7] | 1.003 | no |
| resident | 1000 B | partitions, default page | tasks, ns a row | 23.4 [20.9, 25.0] | 23.4 [21.4, 24.8] | 1.001 | no |
| resident | 1000 B | partitions, default page | outside them, ns a row | 392.3 [387.8, 399.9] | 396.9 [390.2, 413.5] | 1.012 | no |
| resident | 1000 B | partitions, default page | the client's cpu, ns a row | 262.9 [246.8, 280.0] | 249.9 [245.7, 282.7] | 0.951 | no |
| resident | 1000 B | partitions, default page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.30] | 0.08 [0.00, 0.22] | - | no |
| resident | 1000 B | partitions, default page | pages | 205 [205, 205] | 205 [205, 205] | 1.000 | no |
| resident | 1000 B | partitions, default page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| resident | 1000 B | partitions, default page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, max page | shard's cpu, ns a row | 1127.7 [1117.0, 1135.9] | 1115.3 [1108.4, 1129.8] | 0.989 | no |
| resident | 1000 B | partitions, max page | seconds | 0.2645 [0.2632, 0.2660] | 0.2610 [0.2577, 0.2626] | 0.986 | yes |
| resident | 1000 B | partitions, max page | loop steps, ns a row | 440.6 [436.6, 447.3] | 434.9 [434.7, 449.0] | 0.987 | no |
| resident | 1000 B | partitions, max page | merges and readers, ns a row | 295.5 [293.9, 297.3] | 292.7 [290.9, 297.2] | 0.990 | no |
| resident | 1000 B | partitions, max page | tasks, ns a row | 21.8 [20.4, 23.0] | 21.6 [19.6, 21.9] | 0.994 | no |
| resident | 1000 B | partitions, max page | outside them, ns a row | 367.3 [366.0, 373.3] | 361.1 [359.1, 375.8] | 0.983 | no |
| resident | 1000 B | partitions, max page | the client's cpu, ns a row | 332.7 [323.9, 335.8] | 322.0 [312.8, 328.0] | 0.968 | no |
| resident | 1000 B | partitions, max page | the shard's minor faults a 1,000 rows | 0.16 [0.07, 8.28] | 0.00 [0.00, 0.08] | 0.016 | no |
| resident | 1000 B | partitions, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| resident | 1000 B | partitions, max page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| resident | 1000 B | partitions, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, max page | tasks' polls past 100 µs | 0 [0, 1] | 0 [0, 0] | - | no |
| archived | 1000 B | rows, max page | shard's cpu, ns a row | 2008.8 [1996.8, 2023.0] | 2012.1 [1995.1, 2023.4] | 1.002 | no |
| archived | 1000 B | rows, max page | seconds | 1.6051 [1.5864, 1.6496] | 1.6319 [1.6064, 1.6555] | 1.017 | no |
| archived | 1000 B | rows, max page | loop steps, ns a row | 10.8 [10.8, 11.0] | 10.6 [10.5, 10.7] | 0.979 | yes |
| archived | 1000 B | rows, max page | merges and readers, ns a row | 1080.4 [1071.0, 1094.2] | 1087.0 [1069.4, 1095.9] | 1.006 | no |
| archived | 1000 B | rows, max page | tasks, ns a row | 289.1 [286.4, 291.9] | 289.0 [284.9, 290.2] | 1.000 | no |
| archived | 1000 B | rows, max page | outside them, ns a row | 629.1 [622.0, 631.3] | 627.4 [623.0, 630.3] | 0.997 | no |
| archived | 1000 B | rows, max page | the client's cpu, ns a row | 325.1 [307.2, 336.8] | 313.3 [304.3, 339.9] | 0.963 | no |
| archived | 1000 B | rows, max page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| archived | 1000 B | rows, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| archived | 1000 B | rows, max page | MB answered | 211.92 [211.92, 211.92] | 211.92 [211.92, 211.92] | 1.000 | no |
| archived | 1000 B | rows, max page | archive reads | 3130 [3096, 3160] | 3148 [3115, 3175] | 1.006 | no |
| archived | 1000 B | rows, max page | tasks' polls past 100 µs | 18 [15, 21] | 19 [13, 23] | 1.056 | no |
| archived | 1000 B | partitions, default page | shard's cpu, ns a row | 2256.6 [2241.0, 2274.3] | 2252.0 [2242.2, 2267.9] | 0.998 | no |
| archived | 1000 B | partitions, default page | seconds | 1.9743 [1.9318, 1.9757] | 1.9535 [1.9514, 1.9748] | 0.989 | no |
| archived | 1000 B | partitions, default page | loop steps, ns a row | 14.0 [13.8, 14.2] | 13.8 [13.6, 14.1] | 0.980 | no |
| archived | 1000 B | partitions, default page | merges and readers, ns a row | 1181.1 [1160.4, 1192.4] | 1177.4 [1171.9, 1189.1] | 0.997 | no |
| archived | 1000 B | partitions, default page | tasks, ns a row | 180.9 [178.5, 184.7] | 179.9 [178.5, 181.1] | 0.995 | no |
| archived | 1000 B | partitions, default page | outside them, ns a row | 883.2 [876.8, 889.1] | 881.6 [876.9, 883.6] | 0.998 | no |
| archived | 1000 B | partitions, default page | the client's cpu, ns a row | 410.2 [387.3, 441.8] | 388.4 [385.5, 433.8] | 0.947 | no |
| archived | 1000 B | partitions, default page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| archived | 1000 B | partitions, default page | pages | 205 [205, 205] | 205 [205, 205] | 1.000 | no |
| archived | 1000 B | partitions, default page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| archived | 1000 B | partitions, default page | archive reads | 6370 [6330, 6379] | 6365 [6322, 6385] | 0.999 | no |
| archived | 1000 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 1000 B | partitions, max page | shard's cpu, ns a row | 1972.6 [1958.7, 1990.9] | 1977.5 [1973.9, 1988.5] | 1.002 | no |
| archived | 1000 B | partitions, max page | seconds | 1.6143 [1.5977, 1.6735] | 1.6146 [1.6027, 1.6240] | 1.000 | no |
| archived | 1000 B | partitions, max page | loop steps, ns a row | 10.9 [10.9, 11.1] | 10.7 [10.6, 10.8] | 0.979 | yes |
| archived | 1000 B | partitions, max page | merges and readers, ns a row | 1087.3 [1073.9, 1096.7] | 1089.3 [1087.0, 1098.8] | 1.002 | no |
| archived | 1000 B | partitions, max page | tasks, ns a row | 191.8 [191.1, 196.2] | 194.6 [193.4, 196.2] | 1.015 | no |
| archived | 1000 B | partitions, max page | outside them, ns a row | 684.5 [678.5, 687.4] | 682.8 [682.7, 682.9] | 0.998 | no |
| archived | 1000 B | partitions, max page | the client's cpu, ns a row | 338.4 [324.2, 362.0] | 325.3 [317.4, 347.0] | 0.961 | no |
| archived | 1000 B | partitions, max page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| archived | 1000 B | partitions, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| archived | 1000 B | partitions, max page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| archived | 1000 B | partitions, max page | archive reads | 3130 [3096, 3160] | 3148 [3115, 3175] | 1.006 | no |
| archived | 1000 B | partitions, max page | tasks' polls past 100 µs | 26 [15, 32] | 26 [23, 28] | 1.000 | no |
| resident | 64 B | rows, max page | shard's cpu, ns a row | 832.7 [827.1, 841.2] | 836.9 [834.7, 839.9] | 1.005 | no |
| resident | 64 B | rows, max page | seconds | 0.1895 [0.1852, 0.1898] | 0.1869 [0.1863, 0.1928] | 0.986 | no |
| resident | 64 B | rows, max page | loop steps, ns a row | 312.0 [310.5, 315.1] | 320.0 [317.2, 320.4] | 1.026 | yes |
| resident | 64 B | rows, max page | merges and readers, ns a row | 261.6 [259.6, 265.5] | 259.5 [258.5, 260.3] | 0.992 | no |
| resident | 64 B | rows, max page | tasks, ns a row | 86.2 [85.2, 93.2] | 87.1 [86.2, 87.3] | 1.011 | no |
| resident | 64 B | rows, max page | outside them, ns a row | 171.1 [170.2, 172.5] | 171.6 [169.6, 172.4] | 1.003 | no |
| resident | 64 B | rows, max page | the client's cpu, ns a row | 134.0 [117.1, 142.1] | 121.3 [118.0, 150.2] | 0.905 | no |
| resident | 64 B | rows, max page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| resident | 64 B | rows, max page | pages | 21 [21, 21] | 21 [21, 21] | 1.000 | no |
| resident | 64 B | rows, max page | MB answered | 24.71 [24.71, 24.71] | 24.71 [24.71, 24.71] | 1.000 | no |
| resident | 64 B | rows, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | rows, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, default page | shard's cpu, ns a row | 859.0 [852.6, 865.7] | 863.6 [859.2, 872.7] | 1.005 | no |
| resident | 64 B | partitions, default page | seconds | 0.1901 [0.1882, 0.1922] | 0.1909 [0.1891, 0.1921] | 1.004 | no |
| resident | 64 B | partitions, default page | loop steps, ns a row | 325.0 [324.0, 330.5] | 330.3 [325.2, 335.3] | 1.016 | no |
| resident | 64 B | partitions, default page | merges and readers, ns a row | 258.1 [253.8, 266.5] | 262.0 [255.7, 266.6] | 1.015 | no |
| resident | 64 B | partitions, default page | tasks, ns a row | 25.1 [24.0, 25.5] | 24.3 [22.7, 25.4] | 0.968 | no |
| resident | 64 B | partitions, default page | outside them, ns a row | 248.3 [247.6, 251.2] | 248.9 [247.6, 249.6] | 1.002 | no |
| resident | 64 B | partitions, default page | the client's cpu, ns a row | 136.5 [131.3, 142.1] | 133.4 [132.4, 140.8] | 0.977 | no |
| resident | 64 B | partitions, default page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| resident | 64 B | partitions, default page | pages | 201 [201, 201] | 201 [201, 201] | 1.000 | no |
| resident | 64 B | partitions, default page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| resident | 64 B | partitions, default page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, max page | shard's cpu, ns a row | 786.7 [780.3, 789.5] | 787.4 [784.8, 795.5] | 1.001 | no |
| resident | 64 B | partitions, max page | seconds | 0.1804 [0.1800, 0.1806] | 0.1801 [0.1798, 0.1805] | 0.998 | no |
| resident | 64 B | partitions, max page | loop steps, ns a row | 324.0 [320.9, 326.2] | 326.9 [321.2, 328.6] | 1.009 | no |
| resident | 64 B | partitions, max page | merges and readers, ns a row | 262.6 [256.2, 264.1] | 263.6 [256.2, 264.5] | 1.004 | no |
| resident | 64 B | partitions, max page | tasks, ns a row | 23.7 [19.0, 25.3] | 23.8 [22.1, 24.7] | 1.004 | no |
| resident | 64 B | partitions, max page | outside them, ns a row | 177.6 [176.9, 178.9] | 177.6 [175.9, 178.0] | 1.000 | no |
| resident | 64 B | partitions, max page | the client's cpu, ns a row | 142.9 [138.2, 146.7] | 140.2 [133.7, 141.7] | 0.981 | no |
| resident | 64 B | partitions, max page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| resident | 64 B | partitions, max page | pages | 21 [21, 21] | 21 [21, 21] | 1.000 | no |
| resident | 64 B | partitions, max page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| resident | 64 B | partitions, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 64 B | rows, max page | shard's cpu, ns a row | 1095.8 [1094.2, 1144.8] | 1103.4 [1094.6, 1110.9] | 1.007 | no |
| archived | 64 B | rows, max page | seconds | 0.4158 [0.4109, 0.4192] | 0.4108 [0.4059, 0.4190] | 0.988 | no |
| archived | 64 B | rows, max page | loop steps, ns a row | 9.3 [9.2, 9.8] | 9.3 [9.3, 9.4] | 1.007 | no |
| archived | 64 B | rows, max page | merges and readers, ns a row | 687.5 [685.3, 709.9] | 691.4 [685.2, 699.8] | 1.006 | no |
| archived | 64 B | rows, max page | tasks, ns a row | 238.9 [238.0, 251.2] | 241.7 [240.9, 243.3] | 1.012 | no |
| archived | 64 B | rows, max page | outside them, ns a row | 161.0 [160.0, 173.9] | 159.4 [159.2, 161.6] | 0.990 | no |
| archived | 64 B | rows, max page | the client's cpu, ns a row | 118.9 [113.9, 122.5] | 113.0 [110.7, 129.5] | 0.950 | no |
| archived | 64 B | rows, max page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 2.81] | - | no |
| archived | 64 B | rows, max page | pages | 20 [20, 20] | 20 [20, 20] | 1.000 | no |
| archived | 64 B | rows, max page | MB answered | 24.71 [24.71, 24.71] | 24.71 [24.71, 24.71] | 1.000 | no |
| archived | 64 B | rows, max page | archive reads | 425 [425, 425] | 425 [425, 425] | 1.000 | no |
| archived | 64 B | rows, max page | tasks' polls past 100 µs | 63 [57, 65] | 61 [60, 62] | 0.968 | no |
| archived | 64 B | partitions, default page | shard's cpu, ns a row | 1177.9 [1174.8, 1179.5] | 1181.1 [1173.8, 1187.2] | 1.003 | no |
| archived | 64 B | partitions, default page | seconds | 0.4847 [0.4832, 0.4855] | 0.4851 [0.4790, 0.4863] | 1.001 | no |
| archived | 64 B | partitions, default page | loop steps, ns a row | 12.0 [12.0, 12.0] | 11.9 [11.8, 12.1] | 0.993 | no |
| archived | 64 B | partitions, default page | merges and readers, ns a row | 693.3 [692.9, 694.4] | 696.1 [691.8, 700.0] | 1.004 | no |
| archived | 64 B | partitions, default page | tasks, ns a row | 160.9 [160.2, 163.1] | 161.8 [160.6, 162.1] | 1.005 | no |
| archived | 64 B | partitions, default page | outside them, ns a row | 311.0 [308.2, 312.9] | 311.2 [309.3, 313.5] | 1.001 | no |
| archived | 64 B | partitions, default page | the client's cpu, ns a row | 202.4 [175.2, 221.5] | 200.7 [186.1, 224.7] | 0.992 | no |
| archived | 64 B | partitions, default page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| archived | 64 B | partitions, default page | pages | 200 [200, 200] | 200 [200, 200] | 1.000 | no |
| archived | 64 B | partitions, default page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| archived | 64 B | partitions, default page | archive reads | 1133 [1133, 1133] | 1133 [1133, 1133] | 1.000 | no |
| archived | 64 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 64 B | partitions, max page | shard's cpu, ns a row | 1073.4 [1071.0, 1075.2] | 1078.8 [1065.0, 1088.3] | 1.005 | no |
| archived | 64 B | partitions, max page | seconds | 0.4138 [0.4081, 0.4188] | 0.4160 [0.4128, 0.4301] | 1.005 | no |
| archived | 64 B | partitions, max page | loop steps, ns a row | 9.2 [9.1, 9.3] | 9.2 [9.2, 9.4] | 1.003 | no |
| archived | 64 B | partitions, max page | merges and readers, ns a row | 686.0 [684.1, 688.0] | 690.0 [679.1, 698.7] | 1.006 | no |
| archived | 64 B | partitions, max page | tasks, ns a row | 189.8 [187.2, 190.8] | 190.0 [184.9, 192.6] | 1.001 | no |
| archived | 64 B | partitions, max page | outside them, ns a row | 188.3 [187.8, 190.2] | 189.2 [188.6, 191.7] | 1.005 | no |
| archived | 64 B | partitions, max page | the client's cpu, ns a row | 129.8 [122.3, 139.7] | 127.9 [120.4, 132.0] | 0.986 | no |
| archived | 64 B | partitions, max page | the shard's minor faults a 1,000 rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - | no |
| archived | 64 B | partitions, max page | pages | 20 [20, 20] | 20 [20, 20] | 1.000 | no |
| archived | 64 B | partitions, max page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| archived | 64 B | partitions, max page | archive reads | 425 [425, 425] | 425 [425, 425] | 1.000 | no |
| archived | 64 B | partitions, max page | tasks' polls past 100 µs | 70 [68, 70] | 67 [66, 68] | 0.964 | no |
