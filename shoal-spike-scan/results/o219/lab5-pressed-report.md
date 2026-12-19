side side A: dbdf32d3 perf(scans): O219 owed purges paid in steps before evicting, and the fifth cell's predictions; node d5cf87ef79cc7b13; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: dbdf32d3 perf(scans): O219 owed purges paid in steps before evicting, and the fifth cell's predictions; node d5cf87ef79cc7b13; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 1035.000 [1018.000, 1104.000] | 961.000 [852.000, 1104.000] | 0.929 | no |
| AnonHugePages loaded MiB hyperion | 407.000 [388.000, 422.000] | 409.000 [390.000, 440.000] | 1.005 | no |
| AnonHugePages loaded MiB titan | 425.000 [390.000, 476.000] | 518.000 [462.000, 546.000] | 1.219 | no |
| AnonHugePages ready MiB europa | 279.000 [274.000, 294.000] | 281.000 [276.000, 284.000] | 1.007 | no |
| AnonHugePages ready MiB hyperion | 271.000 [268.000, 282.000] | 272.000 [266.000, 280.000] | 1.004 | no |
| AnonHugePages ready MiB titan | 289.000 [272.000, 300.000] | 290.000 [264.000, 296.000] | 1.003 | no |
| AnonHugePages rest MiB europa | 1121.000 [1100.000, 1184.000] | 1056.000 [948.000, 1184.000] | 0.942 | no |
| AnonHugePages rest MiB hyperion | 503.000 [484.000, 518.000] | 489.000 [484.000, 516.000] | 0.972 | no |
| AnonHugePages rest MiB titan | 521.000 [486.000, 570.000] | 613.000 [558.000, 642.000] | 1.177 | no |
| RssAnon loaded MiB europa | 2382.475 [2328.094, 2461.762] | 2228.250 [2173.242, 2316.457] | 0.935 | yes |
| RssAnon loaded MiB hyperion | 1290.648 [1269.023, 1311.363] | 1317.070 [1303.859, 1321.098] | 1.020 | no |
| RssAnon loaded MiB titan | 1336.006 [1290.133, 1381.883] | 1469.705 [1393.914, 1535.598] | 1.100 | yes |
| RssAnon ready MiB europa | 305.184 [302.332, 310.254] | 304.760 [302.633, 306.586] | 0.999 | no |
| RssAnon ready MiB hyperion | 296.047 [294.859, 301.301] | 297.992 [292.746, 306.773] | 1.007 | no |
| RssAnon ready MiB titan | 308.809 [300.789, 315.293] | 313.857 [292.395, 316.305] | 1.016 | no |
| RssAnon rest MiB europa | 2364.287 [2318.742, 2461.879] | 2228.494 [2173.977, 2316.316] | 0.943 | yes |
| RssAnon rest MiB hyperion | 1301.361 [1279.516, 1317.445] | 1314.035 [1309.668, 1323.980] | 1.010 | no |
| RssAnon rest MiB titan | 1337.746 [1297.672, 1383.840] | 1470.299 [1394.805, 1536.617] | 1.099 | yes |
| RssFile loaded MiB europa | 23.850 [23.719, 24.133] | 23.854 [23.586, 24.121] | 1.000 | no |
| RssFile loaded MiB hyperion | 26.389 [25.406, 26.441] | 25.898 [25.293, 26.590] | 0.981 | no |
| RssFile loaded MiB titan | 26.430 [26.406, 26.707] | 25.326 [24.938, 26.590] | 0.958 | no |
| RssFile ready MiB europa | 23.225 [23.094, 23.383] | 23.229 [22.961, 23.371] | 1.000 | no |
| RssFile ready MiB hyperion | 25.727 [25.188, 25.887] | 25.441 [25.051, 25.805] | 0.989 | no |
| RssFile ready MiB titan | 25.848 [25.656, 26.066] | 25.035 [24.984, 25.922] | 0.969 | no |
| RssFile rest MiB europa | 23.850 [23.719, 24.133] | 23.854 [23.586, 24.121] | 1.000 | no |
| RssFile rest MiB hyperion | 26.389 [25.406, 26.441] | 25.898 [25.293, 26.590] | 0.981 | no |
| RssFile rest MiB titan | 26.430 [26.406, 26.707] | 25.326 [24.938, 26.590] | 0.958 | no |
| VmRSS loaded MiB europa | 2406.400 [2352.020, 2485.535] | 2252.205 [2197.160, 2340.043] | 0.936 | yes |
| VmRSS loaded MiB hyperion | 1316.545 [1295.414, 1337.805] | 1342.934 [1330.449, 1346.461] | 1.020 | no |
| VmRSS loaded MiB titan | 1362.418 [1316.840, 1408.324] | 1494.854 [1419.207, 1562.188] | 1.097 | yes |
| VmRSS ready MiB europa | 328.408 [325.715, 333.348] | 328.027 [325.926, 329.547] | 0.999 | no |
| VmRSS ready MiB hyperion | 321.521 [320.551, 327.188] | 323.375 [317.914, 332.578] | 1.006 | no |
| VmRSS ready MiB titan | 334.656 [326.855, 340.949] | 339.311 [317.418, 341.352] | 1.014 | no |
| VmRSS rest MiB europa | 2388.213 [2342.668, 2485.652] | 2252.449 [2197.895, 2339.902] | 0.943 | yes |
| VmRSS rest MiB hyperion | 1327.258 [1305.906, 1343.887] | 1340.375 [1335.375, 1349.273] | 1.010 | no |
| VmRSS rest MiB titan | 1364.309 [1324.078, 1410.281] | 1495.447 [1420.098, 1563.207] | 1.096 | yes |
| compacting segments mean europa | 0.018 [0.015, 0.019] | 0.017 [0.013, 0.021] | 0.941 | no |
| compacting segments mean hyperion | 0.057 [0.051, 0.068] | 0.057 [0.055, 0.089] | 1.000 | no |
| compacting segments mean titan | 0.051 [0.042, 0.064] | 0.047 [0.038, 0.072] | 0.917 | no |
| compacting segments most europa | 2.000 [2.000, 3.000] | 2.000 [2.000, 2.000] | 1.000 | no |
| compacting segments most hyperion | 2.500 [2.000, 3.000] | 2.500 [2.000, 4.000] | 1.000 | no |
| compacting segments most titan | 2.000 [2.000, 3.000] | 2.000 [2.000, 3.000] | 1.000 | no |
| insert100 MiB written/s europa | 24.508 [24.474, 24.954] | 24.701 [23.598, 25.023] | 1.008 | no |
| insert100 MiB written/s hyperion | 8.073 [8.036, 8.184] | 8.077 [7.843, 8.179] | 1.001 | no |
| insert100 MiB written/s titan | 8.155 [8.053, 8.178] | 8.133 [8.074, 8.211] | 0.997 | no |
| insert100 evicted_at_floor europa | 478496.500 [431880.000, 516327.000] | 469287.000 [461932.000, 489373.000] | 0.981 | no |
| insert100 evicted_at_floor hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_at_floor titan | 0.000 [0.000, 0.000] | 11612.000 [0.000, 130866.000] | - | no |
| insert100 evicted_by_budget europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_budget hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_budget titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_resident europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_resident hyperion | 458886.000 [388533.000, 476064.000] | 478588.000 [456724.000, 547691.000] | 1.043 | no |
| insert100 evicted_by_resident titan | 405446.000 [366127.000, 440647.000] | 449601.500 [375693.000, 517952.000] | 1.109 | no |
| insert100 floor_checks europa | 5259.500 [5249.000, 5261.000] | 5194.500 [5181.000, 5202.000] | 0.988 | yes |
| insert100 floor_checks hyperion | 0.000 [0.000, 7.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 floor_checks titan | 0.500 [0.000, 20.000] | 368.000 [0.000, 470.000] | 736.000 | no |
| insert100 insert p50_ms | 18.671 [18.591, 18.799] | 18.439 [18.127, 19.039] | 0.988 | no |
| insert100 insert p999_ms | 44.063 [43.519, 48.639] | 43.663 [41.695, 47.647] | 0.991 | no |
| insert100 insert p99_ms | 35.119 [34.783, 35.519] | 35.039 [33.951, 36.895] | 0.998 | no |
| insert100 insert per_sec | 1642.825 [1634.025, 1648.442] | 1661.946 [1613.700, 1694.042] | 1.012 | no |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 2352.090 [2336.625, 2432.848] | 2294.287 [2180.809, 2342.293] | 0.975 | no |
| peak resident MiB hyperion | 1359.832 [1349.336, 1388.145] | 1360.492 [1358.531, 1380.258] | 1.000 | no |
| peak resident MiB titan | 1363.408 [1344.879, 1388.152] | 1446.525 [1346.203, 1583.711] | 1.061 | no |
| rw50 MiB written/s europa | 27.215 [27.093, 27.467] | 27.179 [27.104, 27.245] | 0.999 | no |
| rw50 MiB written/s hyperion | 8.153 [8.066, 8.324] | 8.242 [8.131, 8.461] | 1.011 | no |
| rw50 MiB written/s titan | 8.254 [8.123, 8.282] | 8.203 [8.157, 8.303] | 0.994 | no |
| rw50 evicted_at_floor europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_at_floor hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_at_floor titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_resident europa | 475904.000 [446821.000, 486101.000] | 505518.500 [446928.000, 533110.000] | 1.062 | no |
| rw50 evicted_by_resident hyperion | 440058.000 [325209.000, 500847.000] | 438510.500 [408388.000, 496806.000] | 0.996 | no |
| rw50 evicted_by_resident titan | 321626.500 [321409.000, 325164.000] | 328125.000 [273183.000, 342971.000] | 1.020 | no |
| rw50 floor_checks europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 floor_checks hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 floor_checks titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 insert p50_ms | 17.439 [17.247, 17.727] | 17.591 [17.311, 17.615] | 1.009 | no |
| rw50 insert p999_ms | 40.351 [38.719, 42.943] | 40.495 [39.231, 43.391] | 1.004 | no |
| rw50 insert p99_ms | 32.703 [31.759, 33.855] | 33.015 [32.047, 33.823] | 1.010 | no |
| rw50 insert per_sec | 1710.254 [1677.317, 1739.517] | 1695.508 [1683.308, 1726.475] | 0.991 | no |
| rw50 read p50_ms | 0.258 [0.255, 0.262] | 0.258 [0.256, 0.261] | 1.000 | no |
| rw50 read p999_ms | 8.895 [7.223, 9.543] | 8.695 [8.471, 9.191] | 0.978 | no |
| rw50 read p99_ms | 4.531 [3.725, 5.047] | 4.475 [4.239, 4.903] | 0.988 | no |
| rw50 read per_sec | 1712.179 [1678.767, 1740.417] | 1696.662 [1684.583, 1727.892] | 0.991 | no |
| wal appends a sync europa | 0.580 [0.573, 0.581] | 0.581 [0.576, 0.582] | 1.002 | no |
| wal appends a sync hyperion | 4.916 [4.906, 4.953] | 4.892 [4.856, 4.987] | 0.995 | no |
| wal appends a sync titan | 4.858 [4.800, 4.939] | 4.921 [4.888, 4.979] | 1.013 | no |
| wal ms a batch written and synced europa | 0.145 [0.141, 0.146] | 0.145 [0.143, 0.145] | 1.001 | no |
| wal ms a batch written and synced hyperion | 12.185 [12.072, 12.298] | 12.136 [12.063, 12.163] | 0.996 | no |
| wal ms a batch written and synced titan | 12.037 [11.976, 12.172] | 12.160 [12.102, 12.215] | 1.010 | no |
| wal segments mean europa | 22.059 [22.021, 22.098] | 22.050 [21.819, 22.166] | 1.000 | no |
| wal segments mean hyperion | 21.485 [21.453, 21.494] | 21.445 [21.242, 21.576] | 0.998 | no |
| wal segments mean titan | 21.498 [21.462, 21.515] | 21.468 [21.284, 21.589] | 0.999 | no |
| wal segments most europa | 36.000 [36.000, 36.000] | 36.000 [36.000, 36.000] | 1.000 | no |
| wal segments most hyperion | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal segments most titan | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal syncs/s europa | 3057.835 [3031.870, 3087.897] | 3065.895 [3045.800, 3110.860] | 1.003 | no |
| wal syncs/s hyperion | 350.967 [349.960, 353.975] | 351.964 [349.973, 351.968] | 1.003 | no |
| wal syncs/s titan | 355.963 [351.955, 355.971] | 350.971 [349.971, 351.973] | 0.986 | no |
