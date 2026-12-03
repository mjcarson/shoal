Rounds: A 4, B 4

## The shard's cpu a row

| State | Row | Way | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- |
| resident | 1000 B | rows, max page | 1507.1 [1480.2, 1533.5] | 1521.2 [1508.8, 1525.7] | 1.009 | no |
| resident | 1000 B | partitions, default page | 1651.1 [1631.0, 1664.5] | 1567.1 [1564.2, 1573.8] | 0.949 | yes |
| resident | 1000 B | partitions, max page | 1808.4 [1780.4, 1854.3] | 1704.6 [1694.4, 1711.9] | 0.943 | yes |
| archived | 1000 B | rows, max page | 5127.3 [5096.3, 5211.3] | 5129.4 [5101.2, 5145.3] | 1.000 | no |
| archived | 1000 B | partitions, default page | 5335.1 [5282.1, 5381.4] | 5270.0 [5230.0, 5277.4] | 0.988 | yes |
| archived | 1000 B | partitions, max page | 5343.6 [5297.6, 5387.6] | 5255.3 [5231.6, 5265.6] | 0.983 | yes |
| resident | 64 B | rows, max page | 1066.3 [1051.0, 1076.0] | 1051.2 [1048.2, 1055.6] | 0.986 | no |
| resident | 64 B | partitions, default page | 1336.6 [1320.6, 1356.1] | 1230.0 [1225.6, 1235.1] | 0.920 | yes |
| resident | 64 B | partitions, max page | 1261.5 [1245.4, 1301.7] | 1133.2 [1125.0, 1140.3] | 0.898 | yes |
| archived | 64 B | rows, max page | 1985.3 [1980.0, 1992.7] | 1974.4 [1962.1, 1983.1] | 0.995 | no |
| archived | 64 B | partitions, default page | 2267.2 [2259.2, 2291.0] | 2176.9 [2172.4, 2183.6] | 0.960 | yes |
| archived | 64 B | partitions, max page | 2152.2 [2138.1, 2177.9] | 2027.9 [2026.9, 2036.6] | 0.942 | yes |

## Every figure

| State | Row | Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- | --- |
| resident | 1000 B | rows, max page | shard's cpu, ns a row | 1507.1 [1480.2, 1533.5] | 1521.2 [1508.8, 1525.7] | 1.009 | no |
| resident | 1000 B | rows, max page | seconds | 0.3374 [0.3323, 0.3463] | 0.3374 [0.3326, 0.3386] | 1.000 | no |
| resident | 1000 B | rows, max page | loop steps, ns a row | 566.9 [553.9, 579.0] | 575.6 [570.3, 589.0] | 1.015 | no |
| resident | 1000 B | rows, max page | merges and readers, ns a row | 444.2 [435.6, 448.6] | 445.7 [443.3, 449.1] | 1.003 | no |
| resident | 1000 B | rows, max page | tasks, ns a row | 179.3 [174.6, 183.0] | 174.9 [171.7, 178.1] | 0.976 | no |
| resident | 1000 B | rows, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| resident | 1000 B | rows, max page | MB answered | 211.92 [211.92, 211.92] | 211.92 [211.92, 211.92] | 1.000 | no |
| resident | 1000 B | rows, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | rows, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, default page | shard's cpu, ns a row | 1651.1 [1631.0, 1664.5] | 1567.1 [1564.2, 1573.8] | 0.949 | yes |
| resident | 1000 B | partitions, default page | seconds | 0.3660 [0.3606, 0.3701] | 0.3510 [0.3499, 0.3521] | 0.959 | yes |
| resident | 1000 B | partitions, default page | loop steps, ns a row | 567.9 [558.0, 572.2] | 570.3 [564.3, 571.0] | 1.004 | no |
| resident | 1000 B | partitions, default page | merges and readers, ns a row | 454.7 [448.3, 459.4] | 456.0 [450.6, 460.4] | 1.003 | no |
| resident | 1000 B | partitions, default page | tasks, ns a row | 35.4 [34.8, 35.8] | 35.5 [35.5, 35.9] | 1.004 | no |
| resident | 1000 B | partitions, default page | pages | 205 [205, 205] | 205 [205, 205] | 1.000 | no |
| resident | 1000 B | partitions, default page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| resident | 1000 B | partitions, default page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, max page | shard's cpu, ns a row | 1808.4 [1780.4, 1854.3] | 1704.6 [1694.4, 1711.9] | 0.943 | yes |
| resident | 1000 B | partitions, max page | seconds | 0.4097 [0.4066, 0.4103] | 0.3896 [0.3886, 0.3906] | 0.951 | yes |
| resident | 1000 B | partitions, max page | loop steps, ns a row | 653.2 [643.8, 660.6] | 661.3 [658.3, 664.9] | 1.012 | no |
| resident | 1000 B | partitions, max page | merges and readers, ns a row | 464.6 [454.7, 473.3] | 470.0 [465.2, 479.1] | 1.012 | no |
| resident | 1000 B | partitions, max page | tasks, ns a row | 37.2 [36.7, 37.3] | 37.5 [37.1, 38.2] | 1.010 | no |
| resident | 1000 B | partitions, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| resident | 1000 B | partitions, max page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| resident | 1000 B | partitions, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | partitions, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 1000 B | rows, max page | shard's cpu, ns a row | 5127.3 [5096.3, 5211.3] | 5129.4 [5101.2, 5145.3] | 1.000 | no |
| archived | 1000 B | rows, max page | seconds | 8.0431 [8.0102, 8.1384] | 8.0526 [8.0295, 8.0800] | 1.001 | no |
| archived | 1000 B | rows, max page | loop steps, ns a row | 11.2 [10.9, 11.2] | 11.3 [11.2, 11.5] | 1.014 | no |
| archived | 1000 B | rows, max page | merges and readers, ns a row | 1683.9 [1676.1, 1702.3] | 1681.6 [1679.7, 1695.0] | 0.999 | no |
| archived | 1000 B | rows, max page | tasks, ns a row | 216.7 [210.0, 221.1] | 219.0 [215.0, 220.5] | 1.011 | no |
| archived | 1000 B | rows, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| archived | 1000 B | rows, max page | MB answered | 211.92 [211.92, 211.92] | 211.92 [211.92, 211.92] | 1.000 | no |
| archived | 1000 B | rows, max page | archive reads | 80580 [80580, 80582] | 80580 [80579, 80582] | 1.000 | no |
| archived | 1000 B | rows, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 1000 B | partitions, default page | shard's cpu, ns a row | 5335.1 [5282.1, 5381.4] | 5270.0 [5230.0, 5277.4] | 0.988 | yes |
| archived | 1000 B | partitions, default page | seconds | 8.1523 [8.1080, 8.2349] | 8.1886 [8.1493, 8.1903] | 1.004 | no |
| archived | 1000 B | partitions, default page | loop steps, ns a row | 12.5 [12.5, 12.6] | 12.5 [12.5, 12.6] | 0.999 | no |
| archived | 1000 B | partitions, default page | merges and readers, ns a row | 1711.1 [1693.0, 1729.2] | 1718.6 [1710.2, 1728.2] | 1.004 | no |
| archived | 1000 B | partitions, default page | tasks, ns a row | 59.1 [58.5, 60.5] | 58.8 [57.7, 59.4] | 0.994 | no |
| archived | 1000 B | partitions, default page | pages | 205 [205, 205] | 205 [205, 205] | 1.000 | no |
| archived | 1000 B | partitions, default page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| archived | 1000 B | partitions, default page | archive reads | 81532 [81531, 81534] | 81532 [81531, 81533] | 1.000 | no |
| archived | 1000 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 1000 B | partitions, max page | shard's cpu, ns a row | 5343.6 [5297.6, 5387.6] | 5255.3 [5231.6, 5265.6] | 0.983 | yes |
| archived | 1000 B | partitions, max page | seconds | 8.1553 [8.0846, 8.2297] | 8.1778 [8.1597, 8.2012] | 1.003 | no |
| archived | 1000 B | partitions, max page | loop steps, ns a row | 11.4 [11.3, 11.5] | 11.3 [11.1, 11.5] | 0.988 | no |
| archived | 1000 B | partitions, max page | merges and readers, ns a row | 1732.1 [1709.4, 1741.2] | 1740.1 [1733.6, 1758.6] | 1.005 | no |
| archived | 1000 B | partitions, max page | tasks, ns a row | 60.4 [59.3, 61.6] | 60.3 [59.2, 61.2] | 0.998 | no |
| archived | 1000 B | partitions, max page | pages | 52 [52, 52] | 52 [52, 52] | 1.000 | no |
| archived | 1000 B | partitions, max page | MB answered | 220.78 [220.78, 220.78] | 220.78 [220.78, 220.78] | 1.000 | no |
| archived | 1000 B | partitions, max page | archive reads | 80580 [80580, 80582] | 80580 [80579, 80582] | 1.000 | no |
| archived | 1000 B | partitions, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 1] | - | no |
| resident | 64 B | rows, max page | shard's cpu, ns a row | 1066.3 [1051.0, 1076.0] | 1051.2 [1048.2, 1055.6] | 0.986 | no |
| resident | 64 B | rows, max page | seconds | 0.2330 [0.2283, 0.2372] | 0.2286 [0.2279, 0.2295] | 0.981 | no |
| resident | 64 B | rows, max page | loop steps, ns a row | 379.9 [370.0, 382.3] | 369.8 [368.5, 374.2] | 0.973 | no |
| resident | 64 B | rows, max page | merges and readers, ns a row | 408.5 [408.0, 416.2] | 407.2 [406.0, 412.4] | 0.997 | no |
| resident | 64 B | rows, max page | tasks, ns a row | 111.8 [110.7, 115.9] | 110.1 [109.6, 110.4] | 0.985 | yes |
| resident | 64 B | rows, max page | pages | 21 [21, 21] | 21 [21, 21] | 1.000 | no |
| resident | 64 B | rows, max page | MB answered | 24.71 [24.71, 24.71] | 24.71 [24.71, 24.71] | 1.000 | no |
| resident | 64 B | rows, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | rows, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, default page | shard's cpu, ns a row | 1336.6 [1320.6, 1356.1] | 1230.0 [1225.6, 1235.1] | 0.920 | yes |
| resident | 64 B | partitions, default page | seconds | 0.2854 [0.2811, 0.3003] | 0.2673 [0.2664, 0.2679] | 0.937 | yes |
| resident | 64 B | partitions, default page | loop steps, ns a row | 407.2 [398.7, 409.9] | 392.4 [390.1, 400.4] | 0.964 | no |
| resident | 64 B | partitions, default page | merges and readers, ns a row | 419.2 [416.6, 429.9] | 417.9 [417.1, 423.6] | 0.997 | no |
| resident | 64 B | partitions, default page | tasks, ns a row | 37.5 [36.8, 37.6] | 37.2 [37.1, 37.4] | 0.992 | no |
| resident | 64 B | partitions, default page | pages | 201 [201, 201] | 201 [201, 201] | 1.000 | no |
| resident | 64 B | partitions, default page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| resident | 64 B | partitions, default page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, max page | shard's cpu, ns a row | 1261.5 [1245.4, 1301.7] | 1133.2 [1125.0, 1140.3] | 0.898 | yes |
| resident | 64 B | partitions, max page | seconds | 0.2764 [0.2712, 0.2808] | 0.2524 [0.2510, 0.2539] | 0.913 | yes |
| resident | 64 B | partitions, max page | loop steps, ns a row | 403.6 [395.4, 412.6] | 392.0 [390.1, 393.5] | 0.971 | yes |
| resident | 64 B | partitions, max page | merges and readers, ns a row | 411.1 [403.8, 427.3] | 411.4 [408.0, 415.3] | 1.001 | no |
| resident | 64 B | partitions, max page | tasks, ns a row | 30.5 [29.8, 31.5] | 31.8 [30.5, 32.3] | 1.043 | no |
| resident | 64 B | partitions, max page | pages | 21 [21, 21] | 21 [21, 21] | 1.000 | no |
| resident | 64 B | partitions, max page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| resident | 64 B | partitions, max page | archive reads | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | partitions, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 64 B | rows, max page | shard's cpu, ns a row | 1985.3 [1980.0, 1992.7] | 1974.4 [1962.1, 1983.1] | 0.995 | no |
| archived | 64 B | rows, max page | seconds | 2.0961 [2.0879, 2.1043] | 2.0923 [2.0833, 2.0977] | 0.998 | no |
| archived | 64 B | rows, max page | loop steps, ns a row | 8.9 [8.9, 9.0] | 8.9 [8.8, 8.9] | 0.993 | no |
| archived | 64 B | rows, max page | merges and readers, ns a row | 773.8 [773.2, 778.7] | 770.3 [765.0, 782.5] | 0.995 | no |
| archived | 64 B | rows, max page | tasks, ns a row | 104.7 [103.5, 106.4] | 103.6 [102.6, 104.9] | 0.990 | no |
| archived | 64 B | rows, max page | pages | 20 [20, 20] | 20 [20, 20] | 1.000 | no |
| archived | 64 B | rows, max page | MB answered | 24.71 [24.71, 24.71] | 24.71 [24.71, 24.71] | 1.000 | no |
| archived | 64 B | rows, max page | archive reads | 16455 [16455, 16455] | 16455 [16455, 16455] | 1.000 | no |
| archived | 64 B | rows, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 64 B | partitions, default page | shard's cpu, ns a row | 2267.2 [2259.2, 2291.0] | 2176.9 [2172.4, 2183.6] | 0.960 | yes |
| archived | 64 B | partitions, default page | seconds | 2.2063 [2.2051, 2.2174] | 2.2052 [2.1933, 2.2103] | 1.000 | no |
| archived | 64 B | partitions, default page | loop steps, ns a row | 11.3 [11.1, 11.5] | 11.2 [11.2, 11.4] | 0.991 | no |
| archived | 64 B | partitions, default page | merges and readers, ns a row | 808.8 [805.1, 821.4] | 810.5 [802.5, 815.8] | 1.002 | no |
| archived | 64 B | partitions, default page | tasks, ns a row | 41.6 [41.2, 42.5] | 41.2 [40.7, 41.6] | 0.991 | no |
| archived | 64 B | partitions, default page | pages | 200 [200, 200] | 200 [200, 200] | 1.000 | no |
| archived | 64 B | partitions, default page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| archived | 64 B | partitions, default page | archive reads | 17070 [17070, 17070] | 17070 [17070, 17070] | 1.000 | no |
| archived | 64 B | partitions, default page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 64 B | partitions, max page | shard's cpu, ns a row | 2152.2 [2138.1, 2177.9] | 2027.9 [2026.9, 2036.6] | 0.942 | yes |
| archived | 64 B | partitions, max page | seconds | 2.0997 [2.0974, 2.1059] | 2.0938 [2.0915, 2.1040] | 0.997 | no |
| archived | 64 B | partitions, max page | loop steps, ns a row | 8.9 [8.8, 8.9] | 8.8 [8.8, 8.9] | 0.996 | no |
| archived | 64 B | partitions, max page | merges and readers, ns a row | 782.4 [776.4, 791.3] | 783.3 [779.8, 788.7] | 1.001 | no |
| archived | 64 B | partitions, max page | tasks, ns a row | 40.3 [36.7, 43.9] | 35.0 [34.0, 37.3] | 0.866 | no |
| archived | 64 B | partitions, max page | pages | 20 [20, 20] | 20 [20, 20] | 1.000 | no |
| archived | 64 B | partitions, max page | MB answered | 35.18 [35.18, 35.18] | 35.18 [35.18, 35.18] | 1.000 | no |
| archived | 64 B | partitions, max page | archive reads | 16455 [16455, 16455] | 16455 [16455, 16455] | 1.000 | no |
| archived | 64 B | partitions, max page | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
