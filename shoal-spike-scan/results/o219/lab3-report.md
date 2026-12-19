side side A: 9abdad55 docs(scans): O219 a whole run a whole budget, the fork's 5a8e0a6, and the third cell's predictions; node 4e7181b2c7156695; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 9abdad55 docs(scans): O219 a whole run a whole budget, the fork's 5a8e0a6, and the third cell's predictions; node 4e7181b2c7156695; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 726.000 [656.000, 780.000] | 827.000 [738.000, 872.000] | 1.139 | no |
| AnonHugePages loaded MiB hyperion | 646.000 [638.000, 648.000] | 684.000 [672.000, 700.000] | 1.059 | yes |
| AnonHugePages loaded MiB titan | 644.000 [634.000, 650.000] | 686.000 [682.000, 728.000] | 1.065 | yes |
| AnonHugePages ready MiB europa | 285.000 [278.000, 296.000] | 292.000 [288.000, 296.000] | 1.025 | no |
| AnonHugePages ready MiB hyperion | 278.000 [268.000, 280.000] | 273.000 [268.000, 276.000] | 0.982 | no |
| AnonHugePages ready MiB titan | 289.000 [284.000, 302.000] | 283.000 [282.000, 290.000] | 0.979 | no |
| AnonHugePages rest MiB europa | 814.000 [742.000, 862.000] | 889.000 [824.000, 948.000] | 1.092 | no |
| AnonHugePages rest MiB hyperion | 742.000 [734.000, 742.000] | 778.000 [768.000, 796.000] | 1.049 | yes |
| AnonHugePages rest MiB titan | 739.000 [730.000, 744.000] | 780.000 [778.000, 824.000] | 1.055 | yes |
| RssAnon loaded MiB europa | 1842.322 [1719.305, 1882.543] | 1921.066 [1808.566, 2018.500] | 1.043 | no |
| RssAnon loaded MiB hyperion | 1562.041 [1556.680, 1567.305] | 1633.145 [1597.043, 1634.762] | 1.046 | yes |
| RssAnon loaded MiB titan | 1557.697 [1551.871, 1582.375] | 1651.799 [1641.984, 1682.023] | 1.060 | yes |
| RssAnon ready MiB europa | 306.139 [303.285, 311.184] | 310.137 [309.160, 311.699] | 1.013 | no |
| RssAnon ready MiB hyperion | 301.609 [295.680, 301.809] | 296.336 [293.289, 302.488] | 0.983 | no |
| RssAnon ready MiB titan | 310.123 [306.898, 316.668] | 306.961 [302.383, 311.043] | 0.990 | no |
| RssAnon rest MiB europa | 1842.547 [1719.695, 1883.004] | 1921.133 [1808.816, 1971.070] | 1.043 | no |
| RssAnon rest MiB hyperion | 1564.373 [1559.789, 1569.898] | 1635.029 [1600.234, 1637.469] | 1.045 | yes |
| RssAnon rest MiB titan | 1561.318 [1554.270, 1585.055] | 1654.984 [1644.656, 1683.066] | 1.060 | yes |
| RssFile loaded MiB europa | 23.896 [23.852, 23.980] | 23.754 [23.625, 23.895] | 0.994 | no |
| RssFile loaded MiB hyperion | 25.844 [25.238, 26.453] | 25.906 [25.418, 26.543] | 1.002 | no |
| RssFile loaded MiB titan | 25.783 [25.328, 27.531] | 25.939 [25.352, 26.535] | 1.006 | no |
| RssFile ready MiB europa | 23.303 [23.227, 23.355] | 23.285 [23.062, 23.332] | 0.999 | no |
| RssFile ready MiB hyperion | 25.367 [24.926, 25.918] | 25.385 [25.133, 26.031] | 1.001 | no |
| RssFile ready MiB titan | 25.354 [24.898, 27.531] | 25.510 [25.039, 25.828] | 1.006 | no |
| RssFile rest MiB europa | 23.896 [23.852, 23.980] | 23.754 [23.625, 23.895] | 0.994 | no |
| RssFile rest MiB hyperion | 25.844 [25.238, 26.453] | 25.900 [24.742, 26.543] | 1.002 | no |
| RssFile rest MiB titan | 25.748 [24.102, 27.531] | 25.924 [25.320, 26.535] | 1.007 | no |
| VmRSS loaded MiB europa | 1866.238 [1743.223, 1906.418] | 1944.953 [1832.191, 2042.129] | 1.042 | no |
| VmRSS loaded MiB hyperion | 1588.475 [1581.953, 1592.543] | 1659.131 [1623.426, 1660.180] | 1.044 | yes |
| VmRSS loaded MiB titan | 1584.064 [1577.395, 1608.543] | 1677.758 [1668.480, 1707.375] | 1.059 | yes |
| VmRSS ready MiB europa | 329.441 [326.641, 334.410] | 333.422 [332.223, 335.031] | 1.012 | no |
| VmRSS ready MiB hyperion | 326.553 [321.598, 327.582] | 321.920 [318.422, 328.121] | 0.986 | no |
| VmRSS ready MiB titan | 336.408 [332.566, 341.566] | 332.395 [328.207, 336.238] | 0.988 | no |
| VmRSS rest MiB europa | 1866.463 [1743.613, 1906.879] | 1945.020 [1832.441, 1994.699] | 1.042 | no |
| VmRSS rest MiB hyperion | 1590.807 [1585.062, 1595.137] | 1660.672 [1626.617, 1662.887] | 1.044 | yes |
| VmRSS rest MiB titan | 1586.592 [1580.684, 1611.223] | 1680.912 [1671.152, 1708.418] | 1.059 | yes |
| compacting segments mean europa | 0.017 [0.004, 0.026] | 0.011 [0.004, 0.015] | 0.625 | no |
| compacting segments mean hyperion | 0.055 [0.051, 0.059] | 0.057 [0.034, 0.085] | 1.038 | no |
| compacting segments mean titan | 0.051 [0.047, 0.055] | 0.053 [0.051, 0.068] | 1.042 | no |
| compacting segments most europa | 2.000 [1.000, 2.000] | 2.000 [1.000, 2.000] | 1.000 | no |
| compacting segments most hyperion | 2.000 [2.000, 4.000] | 2.500 [2.000, 5.000] | 1.250 | no |
| compacting segments most titan | 2.000 [2.000, 2.000] | 2.000 [2.000, 3.000] | 1.000 | no |
| insert100 MiB written/s europa | 25.220 [25.164, 25.545] | 25.544 [24.912, 25.665] | 1.013 | no |
| insert100 MiB written/s hyperion | 8.449 [8.405, 8.687] | 8.461 [8.330, 8.497] | 1.001 | no |
| insert100 MiB written/s titan | 8.472 [8.443, 8.593] | 8.381 [8.345, 8.477] | 0.989 | no |
| insert100 evicted_at_floor europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_at_floor hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_at_floor titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_budget europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_budget hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_budget titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_resident europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_resident hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_resident titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 floor_checks europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 floor_checks hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 floor_checks titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 insert p50_ms | 17.439 [17.295, 17.583] | 17.319 [17.103, 17.455] | 0.993 | no |
| insert100 insert p999_ms | 39.759 [39.391, 41.567] | 39.567 [39.007, 40.447] | 0.995 | no |
| insert100 insert p99_ms | 32.543 [32.319, 33.215] | 32.183 [31.967, 32.751] | 0.989 | no |
| insert100 insert per_sec | 1768.017 [1749.158, 1779.492] | 1779.758 [1761.242, 1799.117] | 1.007 | no |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 2087.896 [1969.137, 2098.020] | 2144.447 [2136.965, 2163.828] | 1.027 | yes |
| peak resident MiB hyperion | 1744.305 [1732.676, 1811.242] | 1902.488 [1865.379, 1912.895] | 1.091 | yes |
| peak resident MiB titan | 1767.529 [1759.059, 1802.422] | 1888.422 [1874.309, 1907.172] | 1.068 | yes |
| rw50 MiB written/s europa | 27.387 [27.155, 27.600] | 27.586 [27.304, 27.777] | 1.007 | no |
| rw50 MiB written/s hyperion | 8.359 [8.265, 8.447] | 8.308 [8.208, 8.383] | 0.994 | no |
| rw50 MiB written/s titan | 8.253 [8.193, 8.273] | 8.236 [8.215, 8.273] | 0.998 | no |
| rw50 evicted_at_floor europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_at_floor hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_at_floor titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_resident europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_resident hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_resident titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 floor_checks europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 floor_checks hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 floor_checks titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 insert p50_ms | 17.303 [17.167, 17.455] | 17.215 [17.119, 17.311] | 0.995 | no |
| rw50 insert p999_ms | 39.007 [38.367, 40.959] | 38.911 [38.655, 39.615] | 0.998 | no |
| rw50 insert p99_ms | 32.119 [31.775, 32.639] | 31.887 [31.695, 32.543] | 0.993 | no |
| rw50 insert per_sec | 1757.400 [1739.283, 1776.158] | 1764.650 [1757.717, 1770.975] | 1.004 | no |
| rw50 read p50_ms | 0.235 [0.235, 0.238] | 0.235 [0.234, 0.237] | 1.000 | no |
| rw50 read p999_ms | 1.315 [1.250, 1.395] | 1.300 [1.249, 1.390] | 0.989 | no |
| rw50 read p99_ms | 0.788 [0.734, 0.795] | 0.766 [0.754, 0.812] | 0.972 | no |
| rw50 read per_sec | 1758.471 [1740.750, 1776.300] | 1764.954 [1757.992, 1772.250] | 1.004 | no |
| wal appends a sync europa | 0.585 [0.581, 0.593] | 0.584 [0.580, 0.597] | 0.998 | no |
| wal appends a sync hyperion | 4.985 [4.957, 5.013] | 4.994 [4.901, 5.068] | 1.002 | no |
| wal appends a sync titan | 4.980 [4.960, 4.984] | 5.030 [4.964, 5.037] | 1.010 | no |
| wal ms a batch written and synced europa | 0.139 [0.137, 0.142] | 0.137 [0.136, 0.142] | 0.986 | no |
| wal ms a batch written and synced hyperion | 12.116 [11.940, 12.201] | 12.133 [11.976, 12.190] | 1.001 | no |
| wal ms a batch written and synced titan | 12.045 [11.987, 12.099] | 12.029 [11.985, 12.071] | 0.999 | no |
| wal segments mean europa | 22.390 [22.213, 22.411] | 22.428 [22.360, 22.483] | 1.002 | no |
| wal segments mean hyperion | 21.765 [21.602, 21.771] | 21.794 [21.699, 21.818] | 1.001 | no |
| wal segments mean titan | 21.780 [21.619, 21.797] | 21.818 [21.708, 21.843] | 1.002 | no |
| wal segments most europa | 36.000 [36.000, 36.000] | 36.000 [36.000, 36.000] | 1.000 | no |
| wal segments most hyperion | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal segments most titan | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal syncs/s europa | 3083.890 [3057.869, 3133.852] | 3118.814 [3045.915, 3138.817] | 1.011 | no |
| wal syncs/s hyperion | 352.965 [349.972, 355.966] | 352.966 [349.971, 355.969] | 1.000 | no |
| wal syncs/s titan | 353.971 [352.962, 355.969] | 355.966 [353.968, 356.966] | 1.006 | no |