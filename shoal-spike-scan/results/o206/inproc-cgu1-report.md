
# mimalloc: rounds A 4, B 4

## The shard's cpu a row

| State | Row | Way | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- |
| resident | 1000 B | rows, max page | 1171.5 [1167.2, 1213.7] | 1177.0 [1167.5, 1208.0] | 1.005 | no |
| resident | 1000 B | partitions, default page | 1262.1 [1260.8, 1267.2] | 1181.1 [1170.7, 1188.6] | 0.936 | yes |
| resident | 1000 B | partitions, max page | 1251.5 [1241.0, 1262.7] | 1216.5 [1171.5, 1239.2] | 0.972 | yes |
| archived | 1000 B | rows, max page | 2071.2 [2059.7, 2100.1] | 2061.8 [2035.9, 2084.6] | 0.995 | no |
| archived | 1000 B | partitions, default page | 2305.5 [2294.7, 2321.1] | 2245.6 [2229.0, 2263.0] | 0.974 | yes |
| archived | 1000 B | partitions, max page | 2101.7 [2087.1, 2134.6] | 2031.1 [2016.8, 2062.3] | 0.966 | yes |
| resident | 64 B | rows, max page | 853.8 [849.5, 858.3] | 844.6 [838.7, 849.1] | 0.989 | yes |
| resident | 64 B | partitions, default page | 976.8 [975.2, 978.1] | 918.5 [913.0, 920.6] | 0.940 | yes |
| resident | 64 B | partitions, max page | 919.5 [917.7, 921.7] | 851.3 [848.8, 852.6] | 0.926 | yes |
| archived | 64 B | rows, max page | 1085.6 [1079.5, 1089.4] | 1096.6 [1089.5, 1100.6] | 1.010 | yes |
| archived | 64 B | partitions, default page | 1270.8 [1246.9, 1286.0] | 1197.9 [1189.2, 1210.3] | 0.943 | yes |
| archived | 64 B | partitions, max page | 1163.5 [1159.0, 1173.4] | 1093.3 [1083.9, 1097.1] | 0.940 | yes |

**The rule.**

1. Resident in partitions at the largest page lower, disjoint, at 64 B and a kibibyte: held.
2. No way slower beyond its ranges, by the shard's cpu a row or the wall time: failed: ('archived', 64, 'rows, max page') shard's cpu.

## Partitions at the largest page against rows at the largest page, each side's medians

| State | Row | A, partitions/rows | B, partitions/rows | A, ns a row more | B, ns a row more |
| --- | --- | ---: | ---: | ---: | ---: |
| resident | 1000 B | 1.068 | 1.034 | +80.0 | +39.5 |
| resident | 64 B | 1.077 | 1.008 | +65.7 | +6.6 |
| archived | 1000 B | 1.015 | 0.985 | +30.5 | -30.7 |
| archived | 64 B | 1.072 | 0.997 | +77.9 | -3.3 |

## Every figure

| State | Row | Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- | --- |
| resident | 1000 B | rows, max page | shard's cpu, ns a row | 1171.5 [1167.2, 1213.7] | 1177.0 [1167.5, 1208.0] | 1.005 | no |
| resident | 1000 B | rows, max page | seconds | 0.2648 [0.2641, 0.2720] | 0.2654 [0.2618, 0.2703] | 1.002 | no |
| resident | 1000 B | rows, max page | loop steps, ns a row | 406.1 [404.0, 437.1] | 409.5 [402.7, 434.5] | 1.008 | no |
| resident | 1000 B | rows, max page | merges and readers, ns a row | 307.1 [301.4, 309.9] | 308.5 [306.5, 309.5] | 1.005 | no |
| resident | 1000 B | rows, max page | tasks, ns a row | 153.6 [148.7, 155.5] | 154.9 [153.3, 157.1] | 1.008 | no |
| resident | 1000 B | rows, max page | outside them, ns a row | 308.3 [304.6, 312.5] | 305.5 [299.1, 309.9] | 0.991 | no |
| resident | 1000 B | rows, max page | the client's cpu, ns a row | 288.3 [287.3, 289.1] | 281.6 [275.0, 291.9] | 0.977 | no |
| resident | 1000 B | rows, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| resident | 1000 B | rows, max page | MB answered | 211.92 [211.92, 211.92] | 211.92 [211.92, 211.92] | 1.000 | no |
| resident | 1000 B | rows, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | rows, max page | tasks' polls past 100 µs | 3 [1, 3] | 3 [2, 4] | 1.000 | no |
| resident | 1000 B | partitions, default page | shard's cpu, ns a row | 1262.1 [1260.8, 1267.2] | 1181.1 [1170.7, 1188.6] | 0.936 | yes |
| resident | 1000 B | partitions, default page | seconds | 0.2734 [0.2728, 0.2743] | 0.2584 [0.2572, 0.2614] | 0.945 | yes |
| resident | 1000 B | partitions, default page | loop steps, ns a row | 462.5 [461.2, 464.2] | 424.9 [420.8, 433.9] | 0.919 | yes |
| resident | 1000 B | partitions, default page | merges and readers, ns a row | 298.2 [296.5, 299.9] | 298.6 [298.1, 299.6] | 1.002 | no |
| resident | 1000 B | partitions, default page | tasks, ns a row | 37.1 [37.0, 38.0] | 37.7 [36.8, 38.2] | 1.016 | no |
| resident | 1000 B | partitions, default page | outside them, ns a row | 465.2 [463.3, 466.2] | 417.8 [414.9, 421.0] | 0.898 | yes |
| resident | 1000 B | partitions, default page | the client's cpu, ns a row | 273.2 [270.9, 275.8] | 256.9 [254.5, 261.3] | 0.940 | yes |
| resident | 1000 B | partitions, default page | pages | 205 [205, 205] | 205 [205, 205] | 1.000 | no |
| resident | 1000 B | partitions, default page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| resident | 1000 B | partitions, default page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 2] | 0 [0, 2] | 1.000 | no |
| resident | 1000 B | partitions, max page | shard's cpu, ns a row | 1251.5 [1241.0, 1262.7] | 1216.5 [1171.5, 1239.2] | 0.972 | yes |
| resident | 1000 B | partitions, max page | seconds | 0.2796 [0.2761, 0.2831] | 0.2765 [0.2693, 0.2797] | 0.989 | no |
| resident | 1000 B | partitions, max page | loop steps, ns a row | 488.6 [484.5, 491.4] | 460.9 [443.1, 474.1] | 0.943 | yes |
| resident | 1000 B | partitions, max page | merges and readers, ns a row | 306.3 [305.2, 307.8] | 308.5 [304.2, 312.3] | 1.007 | no |
| resident | 1000 B | partitions, max page | tasks, ns a row | 34.3 [32.9, 35.8] | 37.3 [34.8, 38.4] | 1.089 | no |
| resident | 1000 B | partitions, max page | outside them, ns a row | 421.3 [417.9, 430.3] | 407.4 [382.6, 426.0] | 0.967 | no |
| resident | 1000 B | partitions, max page | the client's cpu, ns a row | 314.8 [309.5, 323.1] | 308.9 [304.3, 312.7] | 0.981 | no |
| resident | 1000 B | partitions, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| resident | 1000 B | partitions, max page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| resident | 1000 B | partitions, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 2] | - | no |
| archived | 1000 B | rows, max page | shard's cpu, ns a row | 2071.2 [2059.7, 2100.1] | 2061.8 [2035.9, 2084.6] | 0.995 | no |
| archived | 1000 B | rows, max page | seconds | 2.2541 [2.2536, 2.2548] | 2.2516 [2.2481, 2.2558] | 0.999 | no |
| archived | 1000 B | rows, max page | loop steps, ns a row | 10.6 [10.5, 10.8] | 10.7 [10.6, 10.8] | 1.006 | no |
| archived | 1000 B | rows, max page | merges and readers, ns a row | 1126.1 [1119.8, 1135.0] | 1125.4 [1120.2, 1128.0] | 0.999 | no |
| archived | 1000 B | rows, max page | tasks, ns a row | 322.7 [319.5, 341.7] | 319.5 [307.5, 341.2] | 0.990 | no |
| archived | 1000 B | rows, max page | outside them, ns a row | 610.5 [608.2, 616.7] | 603.7 [594.6, 612.7] | 0.989 | no |
| archived | 1000 B | rows, max page | the client's cpu, ns a row | 320.9 [303.4, 328.7] | 318.5 [310.2, 321.3] | 0.993 | no |
| archived | 1000 B | rows, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| archived | 1000 B | rows, max page | MB answered | 211.92 [211.92, 211.92] | 211.92 [211.92, 211.92] | 1.000 | no |
| archived | 1000 B | rows, max page | archive reads | 3124 [3114, 3143] | 3095 [3027, 3176] | 0.991 | no |
| archived | 1000 B | rows, max page | tasks' polls past 100 µs | 22 [21, 24] | 25 [19, 30] | 1.111 | no |
| archived | 1000 B | partitions, default page | shard's cpu, ns a row | 2305.5 [2294.7, 2321.1] | 2245.6 [2229.0, 2263.0] | 0.974 | yes |
| archived | 1000 B | partitions, default page | seconds | 2.3795 [2.3783, 2.3802] | 2.3780 [2.3736, 2.3819] | 0.999 | no |
| archived | 1000 B | partitions, default page | loop steps, ns a row | 13.6 [13.5, 13.6] | 13.6 [13.2, 13.7] | 1.001 | no |
| archived | 1000 B | partitions, default page | merges and readers, ns a row | 1213.2 [1204.5, 1217.0] | 1194.1 [1182.1, 1215.3] | 0.984 | no |
| archived | 1000 B | partitions, default page | tasks, ns a row | 184.4 [180.6, 189.4] | 180.1 [179.5, 181.1] | 0.977 | no |
| archived | 1000 B | partitions, default page | outside them, ns a row | 893.8 [893.2, 905.2] | 855.8 [853.0, 858.2] | 0.958 | yes |
| archived | 1000 B | partitions, default page | the client's cpu, ns a row | 431.1 [421.4, 436.4] | 403.5 [400.3, 409.5] | 0.936 | yes |
| archived | 1000 B | partitions, default page | pages | 205 [205, 205] | 205 [205, 205] | 1.000 | no |
| archived | 1000 B | partitions, default page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| archived | 1000 B | partitions, default page | archive reads | 6334 [6322, 6351] | 6325 [6256, 6394] | 0.999 | no |
| archived | 1000 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 1000 B | partitions, max page | shard's cpu, ns a row | 2101.7 [2087.1, 2134.6] | 2031.1 [2016.8, 2062.3] | 0.966 | yes |
| archived | 1000 B | partitions, max page | seconds | 2.2542 [2.2539, 2.2546] | 2.2517 [2.2477, 2.2558] | 0.999 | no |
| archived | 1000 B | partitions, max page | loop steps, ns a row | 10.7 [10.6, 10.8] | 10.7 [10.6, 10.8] | 1.000 | no |
| archived | 1000 B | partitions, max page | merges and readers, ns a row | 1159.0 [1151.8, 1173.5] | 1127.5 [1116.5, 1129.2] | 0.973 | yes |
| archived | 1000 B | partitions, max page | tasks, ns a row | 204.8 [203.5, 218.1] | 199.9 [196.2, 208.8] | 0.976 | no |
| archived | 1000 B | partitions, max page | outside them, ns a row | 727.3 [720.6, 732.5] | 693.0 [680.8, 726.2] | 0.953 | no |
| archived | 1000 B | partitions, max page | the client's cpu, ns a row | 346.2 [342.3, 348.4] | 328.4 [327.2, 333.1] | 0.949 | yes |
| archived | 1000 B | partitions, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| archived | 1000 B | partitions, max page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| archived | 1000 B | partitions, max page | archive reads | 3124 [3114, 3143] | 3095 [3027, 3176] | 0.991 | no |
| archived | 1000 B | partitions, max page | tasks' polls past 100 µs | 26 [20, 38] | 27 [23, 35] | 1.038 | no |
| resident | 64 B | rows, max page | shard's cpu, ns a row | 853.8 [849.5, 858.3] | 844.6 [838.7, 849.1] | 0.989 | yes |
| resident | 64 B | rows, max page | seconds | 0.1843 [0.1837, 0.1882] | 0.1829 [0.1810, 0.1850] | 0.992 | no |
| resident | 64 B | rows, max page | loop steps, ns a row | 323.8 [315.5, 325.4] | 324.4 [318.5, 327.3] | 1.002 | no |
| resident | 64 B | rows, max page | merges and readers, ns a row | 273.6 [271.6, 275.0] | 272.2 [271.1, 273.5] | 0.995 | no |
| resident | 64 B | rows, max page | tasks, ns a row | 97.3 [96.5, 98.8] | 90.5 [89.7, 91.2] | 0.930 | yes |
| resident | 64 B | rows, max page | outside them, ns a row | 160.8 [160.1, 161.4] | 157.8 [157.7, 158.1] | 0.981 | yes |
| resident | 64 B | rows, max page | the client's cpu, ns a row | 91.2 [85.7, 104.9] | 87.8 [84.4, 93.5] | 0.963 | no |
| resident | 64 B | rows, max page | pages | 21 [21, 21] | 21 [21, 21] | 1.000 | no |
| resident | 64 B | rows, max page | MB answered | 24.71 [24.71, 24.71] | 24.71 [24.71, 24.71] | 1.000 | no |
| resident | 64 B | rows, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | rows, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, default page | shard's cpu, ns a row | 976.8 [975.2, 978.1] | 918.5 [913.0, 920.6] | 0.940 | yes |
| resident | 64 B | partitions, default page | seconds | 0.2065 [0.2057, 0.2077] | 0.1969 [0.1952, 0.1984] | 0.954 | yes |
| resident | 64 B | partitions, default page | loop steps, ns a row | 342.1 [341.0, 343.6] | 341.4 [336.4, 344.2] | 0.998 | no |
| resident | 64 B | partitions, default page | merges and readers, ns a row | 265.7 [264.5, 266.2] | 266.4 [264.4, 266.6] | 1.003 | no |
| resident | 64 B | partitions, default page | tasks, ns a row | 34.2 [33.4, 34.5] | 34.2 [34.0, 34.6] | 1.000 | no |
| resident | 64 B | partitions, default page | outside them, ns a row | 335.1 [333.8, 335.8] | 276.7 [275.3, 277.9] | 0.826 | yes |
| resident | 64 B | partitions, default page | the client's cpu, ns a row | 114.7 [111.8, 120.8] | 106.6 [105.6, 115.5] | 0.929 | no |
| resident | 64 B | partitions, default page | pages | 201 [201, 201] | 201 [201, 201] | 1.000 | no |
| resident | 64 B | partitions, default page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| resident | 64 B | partitions, default page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, max page | shard's cpu, ns a row | 919.5 [917.7, 921.7] | 851.3 [848.8, 852.6] | 0.926 | yes |
| resident | 64 B | partitions, max page | seconds | 0.1990 [0.1987, 0.1994] | 0.1874 [0.1864, 0.1878] | 0.941 | yes |
| resident | 64 B | partitions, max page | loop steps, ns a row | 342.6 [341.7, 343.6] | 338.0 [336.3, 339.0] | 0.987 | yes |
| resident | 64 B | partitions, max page | merges and readers, ns a row | 272.7 [271.6, 272.9] | 272.9 [271.6, 273.9] | 1.001 | no |
| resident | 64 B | partitions, max page | tasks, ns a row | 33.1 [31.9, 33.6] | 33.5 [32.2, 35.1] | 1.014 | no |
| resident | 64 B | partitions, max page | outside them, ns a row | 271.4 [270.7, 272.6] | 206.7 [206.4, 207.3] | 0.761 | yes |
| resident | 64 B | partitions, max page | the client's cpu, ns a row | 112.0 [110.7, 114.3] | 108.7 [104.1, 111.9] | 0.970 | no |
| resident | 64 B | partitions, max page | pages | 21 [21, 21] | 21 [21, 21] | 1.000 | no |
| resident | 64 B | partitions, max page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| resident | 64 B | partitions, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 64 B | rows, max page | shard's cpu, ns a row | 1085.6 [1079.5, 1089.4] | 1096.6 [1089.5, 1100.6] | 1.010 | yes |
| archived | 64 B | rows, max page | seconds | 0.4161 [0.4071, 0.4259] | 0.4230 [0.4115, 0.4279] | 1.017 | no |
| archived | 64 B | rows, max page | loop steps, ns a row | 9.0 [8.9, 9.1] | 9.1 [9.0, 9.1] | 1.005 | no |
| archived | 64 B | rows, max page | merges and readers, ns a row | 700.9 [696.6, 702.2] | 705.7 [701.2, 716.0] | 1.007 | no |
| archived | 64 B | rows, max page | tasks, ns a row | 228.8 [227.8, 230.7] | 229.4 [226.2, 243.7] | 1.003 | no |
| archived | 64 B | rows, max page | outside them, ns a row | 146.6 [145.6, 148.5] | 147.8 [145.1, 149.2] | 1.008 | no |
| archived | 64 B | rows, max page | the client's cpu, ns a row | 95.0 [84.8, 97.4] | 90.0 [85.0, 91.3] | 0.948 | no |
| archived | 64 B | rows, max page | pages | 20 [20, 20] | 20 [20, 20] | 1.000 | no |
| archived | 64 B | rows, max page | MB answered | 24.71 [24.71, 24.71] | 24.71 [24.71, 24.71] | 1.000 | no |
| archived | 64 B | rows, max page | archive reads | 425 [425, 425] | 425 [425, 425] | 1.000 | no |
| archived | 64 B | rows, max page | tasks' polls past 100 µs | 66 [63, 67] | 64 [60, 67] | 0.977 | no |
| archived | 64 B | partitions, default page | shard's cpu, ns a row | 1270.8 [1246.9, 1286.0] | 1197.9 [1189.2, 1210.3] | 0.943 | yes |
| archived | 64 B | partitions, default page | seconds | 0.4915 [0.4805, 0.4973] | 0.4847 [0.4819, 0.4894] | 0.986 | no |
| archived | 64 B | partitions, default page | loop steps, ns a row | 11.5 [11.4, 11.7] | 11.5 [11.2, 11.7] | 0.994 | no |
| archived | 64 B | partitions, default page | merges and readers, ns a row | 718.6 [702.3, 728.4] | 706.4 [704.6, 722.5] | 0.983 | no |
| archived | 64 B | partitions, default page | tasks, ns a row | 162.2 [159.1, 163.2] | 160.6 [159.8, 161.9] | 0.990 | no |
| archived | 64 B | partitions, default page | outside them, ns a row | 378.4 [374.0, 382.7] | 317.6 [313.0, 318.6] | 0.839 | yes |
| archived | 64 B | partitions, default page | the client's cpu, ns a row | 165.1 [164.0, 170.8] | 160.7 [158.1, 205.7] | 0.973 | no |
| archived | 64 B | partitions, default page | pages | 200 [200, 200] | 200 [200, 200] | 1.000 | no |
| archived | 64 B | partitions, default page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| archived | 64 B | partitions, default page | archive reads | 1133 [1133, 1133] | 1133 [1133, 1133] | 1.000 | no |
| archived | 64 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 64 B | partitions, max page | shard's cpu, ns a row | 1163.5 [1159.0, 1173.4] | 1093.3 [1083.9, 1097.1] | 0.940 | yes |
| archived | 64 B | partitions, max page | seconds | 0.4115 [0.4067, 0.4153] | 0.4177 [0.4077, 0.4224] | 1.015 | no |
| archived | 64 B | partitions, max page | loop steps, ns a row | 9.1 [8.9, 9.3] | 9.0 [8.9, 9.1] | 0.992 | no |
| archived | 64 B | partitions, max page | merges and readers, ns a row | 696.8 [692.9, 703.8] | 701.1 [696.5, 707.9] | 1.006 | no |
| archived | 64 B | partitions, max page | tasks, ns a row | 187.5 [187.2, 190.0] | 185.8 [183.6, 188.5] | 0.991 | no |
| archived | 64 B | partitions, max page | outside them, ns a row | 270.1 [269.4, 270.9] | 194.8 [193.4, 198.0] | 0.721 | yes |
| archived | 64 B | partitions, max page | the client's cpu, ns a row | 115.1 [113.6, 117.8] | 107.2 [102.2, 110.8] | 0.932 | yes |
| archived | 64 B | partitions, max page | pages | 20 [20, 20] | 20 [20, 20] | 1.000 | no |
| archived | 64 B | partitions, max page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| archived | 64 B | partitions, max page | archive reads | 425 [425, 425] | 425 [425, 425] | 1.000 | no |
| archived | 64 B | partitions, max page | tasks' polls past 100 µs | 66 [65, 70] | 62 [57, 65] | 0.925 | no |

# system: rounds A 4, B 4

## The shard's cpu a row

| State | Row | Way | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- |
| resident | 1000 B | rows, max page | 1186.5 [1162.8, 1204.9] | 1173.4 [1172.1, 1201.2] | 0.989 | no |
| resident | 1000 B | partitions, default page | 1266.2 [1255.3, 1267.7] | 1183.1 [1180.8, 1209.3] | 0.934 | yes |
| resident | 1000 B | partitions, max page | 1248.8 [1246.0, 1255.8] | 1170.0 [1159.4, 1200.0] | 0.937 | yes |
| archived | 1000 B | rows, max page | 2096.6 [2087.5, 2099.0] | 2081.7 [2060.6, 2091.0] | 0.993 | no |
| archived | 1000 B | partitions, default page | 2381.4 [2371.2, 2384.1] | 2325.9 [2304.6, 2330.9] | 0.977 | yes |
| archived | 1000 B | partitions, max page | 2169.2 [2140.5, 2183.0] | 2054.2 [2006.9, 2064.8] | 0.947 | yes |
| resident | 64 B | rows, max page | 863.6 [858.3, 866.4] | 858.7 [856.3, 860.7] | 0.994 | no |
| resident | 64 B | partitions, default page | 1011.3 [996.8, 1046.7] | 925.7 [918.3, 929.4] | 0.915 | yes |
| resident | 64 B | partitions, max page | 932.0 [926.3, 938.5] | 851.6 [846.5, 854.3] | 0.914 | yes |
| archived | 64 B | rows, max page | 1137.4 [1123.3, 1141.7] | 1139.5 [1133.8, 1145.9] | 1.002 | no |
| archived | 64 B | partitions, default page | 1309.0 [1302.5, 1312.8] | 1249.4 [1244.1, 1269.2] | 0.954 | yes |
| archived | 64 B | partitions, max page | 1203.0 [1172.6, 1207.4] | 1136.1 [1127.2, 1149.4] | 0.944 | yes |

**The rule.**

2. No way slower beyond its ranges, by the shard's cpu a row or the wall time: held.

## Partitions at the largest page against rows at the largest page, each side's medians

| State | Row | A, partitions/rows | B, partitions/rows | A, ns a row more | B, ns a row more |
| --- | --- | ---: | ---: | ---: | ---: |
| resident | 1000 B | 1.053 | 0.997 | +62.3 | -3.3 |
| resident | 64 B | 1.079 | 0.992 | +68.4 | -7.1 |
| archived | 1000 B | 1.035 | 0.987 | +72.6 | -27.5 |
| archived | 64 B | 1.058 | 0.997 | +65.6 | -3.3 |

## Every figure

| State | Row | Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- | --- |
| resident | 1000 B | rows, max page | shard's cpu, ns a row | 1186.5 [1162.8, 1204.9] | 1173.4 [1172.1, 1201.2] | 0.989 | no |
| resident | 1000 B | rows, max page | seconds | 0.2718 [0.2702, 0.2817] | 0.2715 [0.2700, 0.2734] | 0.999 | no |
| resident | 1000 B | rows, max page | loop steps, ns a row | 400.4 [396.8, 419.5] | 399.0 [398.1, 420.3] | 0.997 | no |
| resident | 1000 B | rows, max page | merges and readers, ns a row | 309.4 [305.9, 310.2] | 312.2 [311.3, 313.7] | 1.009 | yes |
| resident | 1000 B | rows, max page | tasks, ns a row | 160.8 [156.2, 179.2] | 158.9 [157.4, 161.8] | 0.988 | no |
| resident | 1000 B | rows, max page | outside them, ns a row | 305.3 [302.8, 318.6] | 304.2 [301.1, 307.7] | 0.996 | no |
| resident | 1000 B | rows, max page | the client's cpu, ns a row | 308.2 [293.1, 332.2] | 303.7 [290.9, 315.2] | 0.985 | no |
| resident | 1000 B | rows, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| resident | 1000 B | rows, max page | MB answered | 211.92 [211.92, 211.92] | 211.92 [211.92, 211.92] | 1.000 | no |
| resident | 1000 B | rows, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | rows, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, default page | shard's cpu, ns a row | 1266.2 [1255.3, 1267.7] | 1183.1 [1180.8, 1209.3] | 0.934 | yes |
| resident | 1000 B | partitions, default page | seconds | 0.2773 [0.2754, 0.2826] | 0.2645 [0.2614, 0.2691] | 0.954 | yes |
| resident | 1000 B | partitions, default page | loop steps, ns a row | 447.6 [445.9, 449.9] | 417.7 [414.7, 428.3] | 0.933 | yes |
| resident | 1000 B | partitions, default page | merges and readers, ns a row | 301.7 [300.6, 306.5] | 304.0 [300.2, 314.9] | 1.008 | no |
| resident | 1000 B | partitions, default page | tasks, ns a row | 36.6 [36.2, 37.0] | 35.0 [34.8, 37.0] | 0.956 | no |
| resident | 1000 B | partitions, default page | outside them, ns a row | 477.8 [471.8, 480.2] | 427.5 [427.1, 430.8] | 0.895 | yes |
| resident | 1000 B | partitions, default page | the client's cpu, ns a row | 276.1 [259.8, 296.3] | 252.3 [249.1, 283.8] | 0.914 | no |
| resident | 1000 B | partitions, default page | pages | 205 [205, 205] | 205 [205, 205] | 1.000 | no |
| resident | 1000 B | partitions, default page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| resident | 1000 B | partitions, default page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, max page | shard's cpu, ns a row | 1248.8 [1246.0, 1255.8] | 1170.0 [1159.4, 1200.0] | 0.937 | yes |
| resident | 1000 B | partitions, max page | seconds | 0.2841 [0.2821, 0.2867] | 0.2734 [0.2693, 0.2751] | 0.962 | yes |
| resident | 1000 B | partitions, max page | loop steps, ns a row | 462.9 [462.4, 467.2] | 439.0 [434.3, 450.3] | 0.948 | yes |
| resident | 1000 B | partitions, max page | merges and readers, ns a row | 311.2 [309.6, 315.8] | 309.5 [308.3, 312.5] | 0.994 | no |
| resident | 1000 B | partitions, max page | tasks, ns a row | 33.5 [33.0, 33.7] | 32.8 [30.6, 33.3] | 0.977 | no |
| resident | 1000 B | partitions, max page | outside them, ns a row | 439.9 [438.2, 444.2] | 389.1 [381.9, 407.5] | 0.884 | yes |
| resident | 1000 B | partitions, max page | the client's cpu, ns a row | 346.5 [333.7, 353.8] | 323.8 [308.1, 333.6] | 0.934 | yes |
| resident | 1000 B | partitions, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| resident | 1000 B | partitions, max page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| resident | 1000 B | partitions, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 1000 B | rows, max page | shard's cpu, ns a row | 2096.6 [2087.5, 2099.0] | 2081.7 [2060.6, 2091.0] | 0.993 | no |
| archived | 1000 B | rows, max page | seconds | 2.2552 [2.2539, 2.2559] | 2.2541 [2.2534, 2.2570] | 0.999 | no |
| archived | 1000 B | rows, max page | loop steps, ns a row | 10.6 [10.6, 10.7] | 10.7 [10.5, 10.8] | 1.002 | no |
| archived | 1000 B | rows, max page | merges and readers, ns a row | 1161.1 [1158.0, 1169.0] | 1155.6 [1128.7, 1162.4] | 0.995 | no |
| archived | 1000 B | rows, max page | tasks, ns a row | 338.3 [335.8, 339.9] | 333.3 [330.2, 337.8] | 0.985 | no |
| archived | 1000 B | rows, max page | outside them, ns a row | 584.4 [580.4, 586.4] | 582.2 [580.0, 591.2] | 0.996 | no |
| archived | 1000 B | rows, max page | the client's cpu, ns a row | 311.6 [302.7, 322.6] | 310.9 [301.9, 330.7] | 0.998 | no |
| archived | 1000 B | rows, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| archived | 1000 B | rows, max page | MB answered | 211.92 [211.92, 211.92] | 211.92 [211.92, 211.92] | 1.000 | no |
| archived | 1000 B | rows, max page | archive reads | 3156 [3122, 3176] | 3129 [3109, 3189] | 0.991 | no |
| archived | 1000 B | rows, max page | tasks' polls past 100 µs | 25 [21, 26] | 24 [20, 24] | 0.940 | no |
| archived | 1000 B | partitions, default page | shard's cpu, ns a row | 2381.4 [2371.2, 2384.1] | 2325.9 [2304.6, 2330.9] | 0.977 | yes |
| archived | 1000 B | partitions, default page | seconds | 2.3805 [2.3789, 2.3815] | 2.3810 [2.3792, 2.3824] | 1.000 | no |
| archived | 1000 B | partitions, default page | loop steps, ns a row | 13.7 [13.6, 13.8] | 13.3 [13.2, 13.6] | 0.975 | no |
| archived | 1000 B | partitions, default page | merges and readers, ns a row | 1253.7 [1248.0, 1259.9] | 1251.9 [1219.9, 1257.1] | 0.999 | no |
| archived | 1000 B | partitions, default page | tasks, ns a row | 196.1 [195.1, 203.8] | 195.7 [193.2, 198.0] | 0.998 | no |
| archived | 1000 B | partitions, default page | outside them, ns a row | 916.1 [905.9, 918.9] | 864.8 [862.5, 878.3] | 0.944 | yes |
| archived | 1000 B | partitions, default page | the client's cpu, ns a row | 414.6 [404.5, 430.9] | 387.3 [386.1, 437.8] | 0.934 | no |
| archived | 1000 B | partitions, default page | pages | 205 [205, 205] | 205 [205, 205] | 1.000 | no |
| archived | 1000 B | partitions, default page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| archived | 1000 B | partitions, default page | archive reads | 6364 [6327, 6398] | 6372 [6322, 6402] | 1.001 | no |
| archived | 1000 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 1000 B | partitions, max page | shard's cpu, ns a row | 2169.2 [2140.5, 2183.0] | 2054.2 [2006.9, 2064.8] | 0.947 | yes |
| archived | 1000 B | partitions, max page | seconds | 2.2550 [2.2540, 2.2561] | 2.2539 [2.2531, 2.2563] | 1.000 | no |
| archived | 1000 B | partitions, max page | loop steps, ns a row | 10.6 [10.5, 10.9] | 10.7 [10.6, 10.8] | 1.004 | no |
| archived | 1000 B | partitions, max page | merges and readers, ns a row | 1195.0 [1186.4, 1203.6] | 1160.2 [1118.2, 1166.1] | 0.971 | yes |
| archived | 1000 B | partitions, max page | tasks, ns a row | 212.5 [211.7, 223.5] | 211.7 [204.0, 213.6] | 0.996 | no |
| archived | 1000 B | partitions, max page | outside them, ns a row | 745.4 [731.5, 756.8] | 674.2 [668.2, 675.1] | 0.905 | yes |
| archived | 1000 B | partitions, max page | the client's cpu, ns a row | 331.3 [315.8, 340.0] | 320.4 [315.6, 346.4] | 0.967 | no |
| archived | 1000 B | partitions, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| archived | 1000 B | partitions, max page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| archived | 1000 B | partitions, max page | archive reads | 3156 [3122, 3176] | 3129 [3109, 3189] | 0.991 | no |
| archived | 1000 B | partitions, max page | tasks' polls past 100 µs | 30 [29, 34] | 26 [25, 27] | 0.867 | yes |
| resident | 64 B | rows, max page | shard's cpu, ns a row | 863.6 [858.3, 866.4] | 858.7 [856.3, 860.7] | 0.994 | no |
| resident | 64 B | rows, max page | seconds | 0.1922 [0.1920, 0.1931] | 0.1910 [0.1904, 0.1945] | 0.994 | no |
| resident | 64 B | rows, max page | loop steps, ns a row | 313.6 [312.3, 319.5] | 318.1 [312.7, 320.0] | 1.014 | no |
| resident | 64 B | rows, max page | merges and readers, ns a row | 280.0 [277.7, 281.2] | 279.5 [278.4, 285.5] | 0.998 | no |
| resident | 64 B | rows, max page | tasks, ns a row | 103.8 [102.4, 104.5] | 99.5 [98.7, 100.8] | 0.958 | yes |
| resident | 64 B | rows, max page | outside them, ns a row | 164.7 [163.3, 166.6] | 160.1 [159.3, 164.4] | 0.972 | no |
| resident | 64 B | rows, max page | the client's cpu, ns a row | 120.4 [113.3, 122.1] | 116.0 [111.5, 128.7] | 0.963 | no |
| resident | 64 B | rows, max page | pages | 21 [21, 21] | 21 [21, 21] | 1.000 | no |
| resident | 64 B | rows, max page | MB answered | 24.71 [24.71, 24.71] | 24.71 [24.71, 24.71] | 1.000 | no |
| resident | 64 B | rows, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | rows, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, default page | shard's cpu, ns a row | 1011.3 [996.8, 1046.7] | 925.7 [918.3, 929.4] | 0.915 | yes |
| resident | 64 B | partitions, default page | seconds | 0.2164 [0.2141, 0.2198] | 0.2026 [0.2008, 0.2036] | 0.937 | yes |
| resident | 64 B | partitions, default page | loop steps, ns a row | 340.5 [337.3, 347.2] | 330.8 [328.1, 334.3] | 0.972 | yes |
| resident | 64 B | partitions, default page | merges and readers, ns a row | 278.0 [268.9, 280.5] | 273.8 [271.0, 275.3] | 0.985 | no |
| resident | 64 B | partitions, default page | tasks, ns a row | 38.4 [37.8, 40.1] | 36.5 [36.5, 38.2] | 0.950 | no |
| resident | 64 B | partitions, default page | outside them, ns a row | 354.4 [350.9, 380.6] | 283.0 [282.3, 285.3] | 0.799 | yes |
| resident | 64 B | partitions, default page | the client's cpu, ns a row | 136.6 [134.5, 139.4] | 126.4 [125.3, 134.4] | 0.925 | yes |
| resident | 64 B | partitions, default page | pages | 201 [201, 201] | 201 [201, 201] | 1.000 | no |
| resident | 64 B | partitions, default page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| resident | 64 B | partitions, default page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, max page | shard's cpu, ns a row | 932.0 [926.3, 938.5] | 851.6 [846.5, 854.3] | 0.914 | yes |
| resident | 64 B | partitions, max page | seconds | 0.2045 [0.2025, 0.2071] | 0.1911 [0.1905, 0.1977] | 0.934 | yes |
| resident | 64 B | partitions, max page | loop steps, ns a row | 335.3 [332.8, 338.1] | 328.1 [325.3, 329.4] | 0.978 | yes |
| resident | 64 B | partitions, max page | merges and readers, ns a row | 279.1 [275.0, 286.8] | 280.7 [278.0, 281.7] | 1.006 | no |
| resident | 64 B | partitions, max page | tasks, ns a row | 34.0 [32.5, 36.1] | 33.3 [31.2, 35.1] | 0.979 | no |
| resident | 64 B | partitions, max page | outside them, ns a row | 283.3 [279.7, 284.4] | 208.9 [208.6, 212.9] | 0.737 | yes |
| resident | 64 B | partitions, max page | the client's cpu, ns a row | 131.1 [124.2, 137.6] | 128.3 [124.2, 156.7] | 0.978 | no |
| resident | 64 B | partitions, max page | pages | 21 [21, 21] | 21 [21, 21] | 1.000 | no |
| resident | 64 B | partitions, max page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| resident | 64 B | partitions, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 64 B | rows, max page | shard's cpu, ns a row | 1137.4 [1123.3, 1141.7] | 1139.5 [1133.8, 1145.9] | 1.002 | no |
| archived | 64 B | rows, max page | seconds | 0.4128 [0.4058, 0.4147] | 0.4178 [0.4035, 0.4203] | 1.012 | no |
| archived | 64 B | rows, max page | loop steps, ns a row | 9.0 [8.9, 9.2] | 8.9 [8.9, 9.0] | 0.995 | no |
| archived | 64 B | rows, max page | merges and readers, ns a row | 724.4 [714.6, 728.1] | 728.2 [723.5, 740.8] | 1.005 | no |
| archived | 64 B | rows, max page | tasks, ns a row | 257.2 [255.4, 259.3] | 256.1 [253.2, 257.3] | 0.996 | no |
| archived | 64 B | rows, max page | outside them, ns a row | 145.6 [144.3, 147.7] | 145.2 [143.0, 146.0] | 0.998 | no |
| archived | 64 B | rows, max page | the client's cpu, ns a row | 115.3 [104.7, 119.0] | 109.3 [106.7, 115.0] | 0.948 | no |
| archived | 64 B | rows, max page | pages | 20 [20, 20] | 20 [20, 20] | 1.000 | no |
| archived | 64 B | rows, max page | MB answered | 24.71 [24.71, 24.71] | 24.71 [24.71, 24.71] | 1.000 | no |
| archived | 64 B | rows, max page | archive reads | 425 [425, 425] | 425 [425, 425] | 1.000 | no |
| archived | 64 B | rows, max page | tasks' polls past 100 µs | 66 [65, 68] | 65 [61, 67] | 0.985 | no |
| archived | 64 B | partitions, default page | shard's cpu, ns a row | 1309.0 [1302.5, 1312.8] | 1249.4 [1244.1, 1269.2] | 0.954 | yes |
| archived | 64 B | partitions, default page | seconds | 0.4899 [0.4827, 0.4912] | 0.4921 [0.4897, 0.4958] | 1.004 | no |
| archived | 64 B | partitions, default page | loop steps, ns a row | 11.5 [11.4, 11.6] | 11.5 [11.4, 11.7] | 1.006 | no |
| archived | 64 B | partitions, default page | merges and readers, ns a row | 732.5 [725.0, 733.4] | 737.0 [731.0, 755.6] | 1.006 | no |
| archived | 64 B | partitions, default page | tasks, ns a row | 176.4 [175.6, 178.9] | 175.2 [175.1, 176.9] | 0.993 | no |
| archived | 64 B | partitions, default page | outside them, ns a row | 389.2 [388.5, 389.9] | 326.6 [322.8, 327.0] | 0.839 | yes |
| archived | 64 B | partitions, default page | the client's cpu, ns a row | 189.2 [183.7, 195.2] | 207.2 [192.7, 230.7] | 1.095 | no |
| archived | 64 B | partitions, default page | pages | 200 [200, 200] | 200 [200, 200] | 1.000 | no |
| archived | 64 B | partitions, default page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| archived | 64 B | partitions, default page | archive reads | 1133 [1133, 1133] | 1133 [1133, 1133] | 1.000 | no |
| archived | 64 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 64 B | partitions, max page | shard's cpu, ns a row | 1203.0 [1172.6, 1207.4] | 1136.1 [1127.2, 1149.4] | 0.944 | yes |
| archived | 64 B | partitions, max page | seconds | 0.4048 [0.3995, 0.4225] | 0.4134 [0.4044, 0.4143] | 1.021 | no |
| archived | 64 B | partitions, max page | loop steps, ns a row | 8.9 [8.9, 9.1] | 8.9 [8.9, 9.0] | 1.001 | no |
| archived | 64 B | partitions, max page | merges and readers, ns a row | 714.2 [709.1, 719.9] | 723.3 [715.3, 747.4] | 1.013 | no |
| archived | 64 B | partitions, max page | tasks, ns a row | 197.7 [191.7, 201.3] | 201.2 [191.3, 202.9] | 1.018 | no |
| archived | 64 B | partitions, max page | outside them, ns a row | 279.1 [262.9, 283.4] | 202.0 [201.1, 202.2] | 0.724 | yes |
| archived | 64 B | partitions, max page | the client's cpu, ns a row | 131.4 [128.4, 139.6] | 127.4 [125.1, 131.0] | 0.969 | no |
| archived | 64 B | partitions, max page | pages | 20 [20, 20] | 20 [20, 20] | 1.000 | no |
| archived | 64 B | partitions, max page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| archived | 64 B | partitions, max page | archive reads | 425 [425, 425] | 425 [425, 425] | 1.000 | no |
| archived | 64 B | partitions, max page | tasks' polls past 100 µs | 67 [66, 68] | 66 [64, 70] | 0.993 | no |
