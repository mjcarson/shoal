Rounds: A 4, B 4

## The cut partition

| State | Body | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- |
| archived | rows | seconds | 0.6606 [0.6605, 0.6607] | 0.6606 [0.6605, 0.6607] | 1.000 | no |
| archived | rows | shard threads' cpu, ms | 22.6 [22.1, 22.9] | 20.2 [19.8, 20.4] | 0.896 | yes |
| archived | rows | merges' cpu, ms | 5.7 [5.6, 5.8] | 4.8 [4.7, 4.9] | 0.849 | yes |
| archived | rows | tasks' cpu, ms | 6.1 [5.7, 6.2] | 4.6 [4.3, 4.7] | 0.763 | yes |
| archived | rows | records validated | 169 [169, 169] | 68 [68, 68] | 0.402 | yes |
| archived | rows | MB validated | 171.93 [171.93, 171.93] | 69.04 [69.04, 69.04] | 0.402 | yes |
| archived | rows | records read | 68 [68, 68] | 68 [68, 68] | 1.000 | no |
| archived | rows | MB read or handed out | 69.04 [69.04, 69.04] | 69.04 [69.04, 69.04] | 1.000 | no |
| archived | rows | merges' polls past 100 µs | 33 [33, 33] | 21 [20, 22] | 0.636 | yes |
| archived | rows | merges' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | rows | tasks' polls past 100 µs | 24 [22, 30] | 2 [1, 3] | 0.106 | yes |
| archived | rows | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | rows | pages | 34 [34, 34] | 34 [34, 34] | 1.000 | no |
| archived | partitions | seconds | 0.6607 [0.6606, 0.6607] | 0.6607 [0.6607, 0.6607] | 1.000 | no |
| archived | partitions | shard threads' cpu, ms | 16.1 [15.9, 16.4] | 15.5 [15.2, 15.6] | 0.961 | yes |
| archived | partitions | merges' cpu, ms | 5.7 [5.6, 5.7] | 4.8 [4.8, 4.8] | 0.849 | yes |
| archived | partitions | tasks' cpu, ms | 0.1 [0.1, 0.1] | 0.1 [0.1, 0.1] | 0.956 | no |
| archived | partitions | records validated | 101 [101, 101] | 68 [68, 68] | 0.673 | yes |
| archived | partitions | MB validated | 102.90 [102.90, 102.90] | 69.04 [69.04, 69.04] | 0.671 | yes |
| archived | partitions | records read | 68 [68, 68] | 68 [68, 68] | 1.000 | no |
| archived | partitions | MB read or handed out | 69.04 [69.04, 69.04] | 69.04 [69.04, 69.04] | 1.000 | no |
| archived | partitions | merges' polls past 100 µs | 33 [33, 33] | 22 [21, 23] | 0.652 | yes |
| archived | partitions | merges' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | partitions | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | partitions | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | partitions | pages | 34 [34, 34] | 34 [34, 34] | 1.000 | no |
| resident | rows | seconds | 0.0126 [0.0125, 0.0126] | 0.0103 [0.0101, 0.0104] | 0.818 | yes |
| resident | rows | shard threads' cpu, ms | 12.6 [12.5, 12.6] | 10.3 [10.1, 10.4] | 0.818 | yes |
| resident | rows | merges' cpu, ms | 6.0 [6.0, 6.0] | 3.7 [3.6, 3.7] | 0.614 | yes |
| resident | rows | tasks' cpu, ms | 4.8 [4.7, 4.9] | 4.9 [4.6, 5.1] | 1.009 | no |
| resident | rows | records validated | 202 [202, 202] | 68 [68, 68] | 0.337 | yes |
| resident | rows | MB validated | 205.79 [205.79, 205.79] | 69.04 [69.04, 69.04] | 0.335 | yes |
| resident | rows | records read | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | rows | MB read or handed out | 69.04 [69.04, 69.04] | 69.04 [69.04, 69.04] | 1.000 | no |
| resident | rows | merges' polls past 100 µs | 34 [34, 34] | 32 [24, 33] | 0.941 | yes |
| resident | rows | merges' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | rows | tasks' polls past 100 µs | 33 [33, 33] | 33 [33, 34] | 1.000 | no |
| resident | rows | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | rows | pages | 35 [35, 35] | 35 [35, 35] | 1.000 | no |
| resident | partitions | seconds | 0.0077 [0.0077, 0.0077] | 0.0046 [0.0046, 0.0046] | 0.602 | yes |
| resident | partitions | shard threads' cpu, ms | 7.7 [7.7, 7.7] | 4.6 [4.6, 4.6] | 0.600 | yes |
| resident | partitions | merges' cpu, ms | 6.0 [5.9, 6.0] | 2.9 [2.9, 2.9] | 0.482 | yes |
| resident | partitions | tasks' cpu, ms | 0.1 [0.1, 0.1] | 0.1 [0.1, 0.1] | 0.933 | yes |
| resident | partitions | records validated | 134 [134, 134] | 0 [0, 0] | 0.000 | yes |
| resident | partitions | MB validated | 136.75 [136.75, 136.75] | 0.00 [0.00, 0.00] | 0.000 | yes |
| resident | partitions | records read | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | partitions | MB read or handed out | 69.04 [69.04, 69.04] | 69.04 [69.04, 69.04] | 1.000 | no |
| resident | partitions | merges' polls past 100 µs | 34 [34, 34] | 0 [0, 0] | 0.000 | yes |
| resident | partitions | merges' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | partitions | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | partitions | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | partitions | pages | 35 [35, 35] | 35 [35, 35] | 1.000 | no |

## Where a scan's cpu lands

| State | Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- |
| resident | rows | seconds | 0.210 [0.179, 0.227] | 0.203 [0.173, 0.228] | 0.967 | no |
| resident | rows | shard threads, ns a row | 1560 [1549, 1565] | 1552 [1549, 1555] | 0.995 | no |
| resident | rows | merges, ns a row | 434 [428, 439] | 434 [434, 436] | 1.000 | no |
| resident | rows | tasks, ns a row | 168 [167, 174] | 172 [170, 173] | 1.021 | no |
| resident | rows | validated, bytes a row | 1072 [1072, 1072] | 1072 [1072, 1072] | 1.000 | no |
| resident | filtered, one kind in a hundred | seconds | 0.149 [0.136, 0.161] | 0.149 [0.136, 0.162] | 1.003 | no |
| resident | filtered, one kind in a hundred | shard threads, ns a row | 1252 [1235, 1260] | 1246 [1241, 1258] | 0.994 | no |
| resident | filtered, one kind in a hundred | merges, ns a row | 422 [414, 429] | 423 [418, 428] | 1.001 | no |
| resident | filtered, one kind in a hundred | tasks, ns a row | 106 [100, 110] | 106 [105, 107] | 1.009 | no |
| resident | filtered, one kind in a hundred | validated, bytes a row | 1072 [1072, 1072] | 1072 [1072, 1072] | 1.000 | no |
| resident | projected to its title | seconds | 0.161 [0.154, 0.170] | 0.162 [0.156, 0.176] | 1.009 | no |
| resident | projected to its title | shard threads, ns a row | 1366 [1362, 1369] | 1370 [1357, 1383] | 1.003 | no |
| resident | projected to its title | merges, ns a row | 424 [423, 428] | 427 [424, 429] | 1.007 | no |
| resident | projected to its title | tasks, ns a row | 154 [149, 159] | 156 [155, 158] | 1.016 | no |
| resident | projected to its title | validated, bytes a row | 1072 [1072, 1072] | 1072 [1072, 1072] | 1.000 | no |
| resident | a sum of every row's kind | seconds | 0.145 [0.136, 0.152] | 0.145 [0.133, 0.155] | 1.000 | no |
| resident | a sum of every row's kind | shard threads, ns a row | 1226 [1217, 1235] | 1232 [1226, 1237] | 1.005 | no |
| resident | a sum of every row's kind | merges, ns a row | 418 [411, 420] | 420 [416, 421] | 1.005 | no |
| resident | a sum of every row's kind | tasks, ns a row | 99 [94, 103] | 100 [99, 100] | 1.005 | no |
| resident | a sum of every row's kind | validated, bytes a row | 1072 [1072, 1072] | 1072 [1072, 1072] | 1.000 | no |
| archived | rows | seconds | 4.979 [4.973, 4.988] | 4.974 [4.968, 4.992] | 0.999 | no |
| archived | rows | shard threads, ns a row | 3971 [3947, 3987] | 3928 [3920, 3946] | 0.989 | yes |
| archived | rows | merges, ns a row | 1236 [1220, 1266] | 1229 [1226, 1231] | 0.995 | no |
| archived | rows | tasks, ns a row | 194 [193, 196] | 167 [166, 167] | 0.859 | yes |
| archived | rows | validated, bytes a row | 2144 [2144, 2144] | 1072 [1072, 1072] | 0.500 | yes |
| archived | filtered, one kind in a hundred | seconds | 4.841 [4.835, 4.847] | 4.829 [4.824, 4.837] | 0.998 | no |
| archived | filtered, one kind in a hundred | shard threads, ns a row | 3560 [3544, 3627] | 3522 [3517, 3526] | 0.989 | yes |
| archived | filtered, one kind in a hundred | merges, ns a row | 1206 [1192, 1277] | 1198 [1193, 1201] | 0.993 | no |
| archived | filtered, one kind in a hundred | tasks, ns a row | 118 [116, 119] | 88 [87, 89] | 0.746 | yes |
| archived | filtered, one kind in a hundred | validated, bytes a row | 2144 [2144, 2144] | 1072 [1072, 1072] | 0.500 | yes |
| archived | projected to its title | seconds | 4.953 [4.941, 4.954] | 4.947 [4.937, 4.963] | 0.999 | no |
| archived | projected to its title | shard threads, ns a row | 3787 [3782, 3796] | 3756 [3750, 3773] | 0.992 | yes |
| archived | projected to its title | merges, ns a row | 1220 [1217, 1230] | 1218 [1213, 1227] | 0.999 | no |
| archived | projected to its title | tasks, ns a row | 178 [175, 178] | 152 [148, 153] | 0.854 | yes |
| archived | projected to its title | validated, bytes a row | 2144 [2144, 2144] | 1072 [1072, 1072] | 0.500 | yes |
| archived | a sum of every row's kind | seconds | 4.827 [4.820, 4.831] | 4.822 [4.819, 4.830] | 0.999 | no |
| archived | a sum of every row's kind | shard threads, ns a row | 3526 [3517, 3532] | 3500 [3490, 3519] | 0.992 | no |
| archived | a sum of every row's kind | merges, ns a row | 1192 [1190, 1196] | 1200 [1190, 1208] | 1.006 | no |
| archived | a sum of every row's kind | tasks, ns a row | 108 [107, 108] | 74 [72, 76] | 0.684 | yes |
| archived | a sum of every row's kind | validated, bytes a row | 2144 [2144, 2144] | 1072 [1072, 1072] | 0.500 | yes |
