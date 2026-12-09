side side A: c0f9742c perf(deploy): O194 every node's allocator collects its heap at mimalloc's ceiling; node 7fd8bd41cf0102d8; env [MIMALLOC_GENERIC_COLLECT=10000]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]
side side B: c0f9742c perf(deploy): O194 every node's allocator collects its heap at mimalloc's ceiling; node 7fd8bd41cf0102d8; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 1068.000 [1016.000, 1130.000] | 1072.000 [922.000, 1110.000] | 1.004 | no |
| AnonHugePages loaded MiB hyperion | 431.000 [404.000, 456.000] | 461.000 [420.000, 508.000] | 1.070 | no |
| AnonHugePages loaded MiB titan | 408.000 [394.000, 452.000] | 447.000 [394.000, 470.000] | 1.096 | no |
| AnonHugePages ready MiB europa | 288.000 [288.000, 294.000] | 294.000 [292.000, 298.000] | 1.021 | no |
| AnonHugePages ready MiB hyperion | 264.000 [252.000, 270.000] | 258.000 [250.000, 264.000] | 0.977 | no |
| AnonHugePages ready MiB titan | 266.000 [258.000, 290.000] | 277.000 [262.000, 290.000] | 1.041 | no |
| AnonHugePages rest MiB europa | 1152.000 [1092.000, 1200.000] | 1143.000 [1000.000, 1188.000] | 0.992 | no |
| AnonHugePages rest MiB hyperion | 527.000 [500.000, 552.000] | 557.000 [516.000, 602.000] | 1.057 | no |
| AnonHugePages rest MiB titan | 503.000 [490.000, 528.000] | 520.000 [482.000, 566.000] | 1.034 | no |
| RssAnon loaded MiB europa | 2344.033 [2289.660, 2440.094] | 2362.631 [2233.426, 2433.043] | 1.008 | no |
| RssAnon loaded MiB hyperion | 1363.631 [1269.598, 1411.852] | 1385.834 [1301.938, 1416.484] | 1.016 | no |
| RssAnon loaded MiB titan | 1280.184 [1270.492, 1310.156] | 1298.760 [1293.152, 1328.535] | 1.015 | no |
| RssAnon ready MiB europa | 313.068 [310.621, 313.941] | 313.387 [313.246, 316.199] | 1.001 | no |
| RssAnon ready MiB hyperion | 296.625 [291.164, 302.969] | 293.084 [287.152, 296.535] | 0.988 | no |
| RssAnon ready MiB titan | 295.264 [288.750, 307.645] | 303.426 [292.965, 307.391] | 1.028 | no |
| RssAnon rest MiB europa | 2329.752 [2275.855, 2418.484] | 2342.891 [2215.941, 2408.945] | 1.006 | no |
| RssAnon rest MiB hyperion | 1365.285 [1277.148, 1410.258] | 1387.791 [1309.504, 1417.918] | 1.016 | no |
| RssAnon rest MiB titan | 1286.207 [1277.152, 1313.625] | 1303.561 [1297.695, 1307.625] | 1.013 | no |
| RssFile loaded MiB europa | 29.740 [29.469, 30.035] | 29.836 [29.469, 30.051] | 1.003 | no |
| RssFile loaded MiB hyperion | 35.057 [34.391, 38.469] | 35.574 [34.254, 35.684] | 1.015 | no |
| RssFile loaded MiB titan | 35.506 [34.457, 35.668] | 35.395 [34.480, 35.504] | 0.997 | no |
| RssFile ready MiB europa | 28.428 [28.219, 28.660] | 28.467 [28.219, 28.727] | 1.001 | no |
| RssFile ready MiB hyperion | 34.041 [33.320, 38.219] | 34.684 [33.328, 34.789] | 1.019 | no |
| RssFile ready MiB titan | 34.674 [33.371, 34.773] | 34.713 [33.488, 34.867] | 1.001 | no |
| RssFile rest MiB europa | 29.740 [29.469, 30.035] | 29.836 [29.469, 30.051] | 1.003 | no |
| RssFile rest MiB hyperion | 35.057 [34.391, 38.469] | 35.574 [34.254, 35.684] | 1.015 | no |
| RssFile rest MiB titan | 35.506 [34.457, 35.668] | 35.395 [34.480, 35.504] | 0.997 | no |
| VmRSS loaded MiB europa | 2373.959 [2319.324, 2469.562] | 2392.391 [2263.465, 2462.676] | 1.008 | no |
| VmRSS loaded MiB hyperion | 1398.656 [1308.066, 1446.305] | 1420.729 [1337.621, 1452.098] | 1.016 | no |
| VmRSS loaded MiB titan | 1315.807 [1304.949, 1345.590] | 1333.680 [1328.656, 1363.965] | 1.014 | no |
| VmRSS ready MiB europa | 341.619 [339.035, 342.160] | 341.764 [341.645, 344.926] | 1.000 | no |
| VmRSS ready MiB hyperion | 330.635 [329.383, 336.352] | 327.836 [321.805, 329.863] | 0.992 | no |
| VmRSS ready MiB titan | 330.033 [322.121, 342.227] | 338.205 [326.453, 342.125] | 1.025 | no |
| VmRSS rest MiB europa | 2359.678 [2305.520, 2447.953] | 2372.650 [2245.980, 2438.578] | 1.005 | no |
| VmRSS rest MiB hyperion | 1400.311 [1315.617, 1444.711] | 1422.686 [1345.188, 1453.531] | 1.016 | no |
| VmRSS rest MiB titan | 1321.225 [1312.820, 1349.059] | 1338.516 [1333.199, 1342.984] | 1.013 | no |
| compacting segments mean europa | 0.019 [0.011, 0.022] | 0.016 [0.011, 0.020] | 0.883 | no |
| compacting segments mean hyperion | 0.063 [0.052, 0.083] | 0.061 [0.048, 0.083] | 0.966 | no |
| compacting segments mean titan | 0.065 [0.052, 0.083] | 0.057 [0.048, 0.087] | 0.869 | no |
| compacting segments most europa | 2.000 [2.000, 2.000] | 2.000 [1.000, 3.000] | 1.000 | no |
| compacting segments most hyperion | 2.000 [2.000, 5.000] | 2.000 [2.000, 4.000] | 1.000 | no |
| compacting segments most titan | 2.500 [2.000, 4.000] | 3.000 [2.000, 4.000] | 1.200 | no |
| insert100 MiB written/s europa | 25.140 [24.630, 25.537] | 24.948 [24.698, 25.166] | 0.992 | no |
| insert100 MiB written/s hyperion | 8.246 [8.146, 8.450] | 8.193 [8.126, 8.350] | 0.994 | no |
| insert100 MiB written/s titan | 8.363 [8.271, 8.391] | 8.359 [8.204, 8.608] | 1.000 | no |
| insert100 evicted_at_floor europa | 470425.500 [440906.000, 494868.000] | 450338.500 [439079.000, 476748.000] | 0.957 | no |
| insert100 evicted_at_floor hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_at_floor titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_budget europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_budget hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_budget titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_resident europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_resident hyperion | 479227.000 [439974.000, 519940.000] | 477529.500 [457510.000, 497975.000] | 0.996 | no |
| insert100 evicted_by_resident titan | 461354.500 [401019.000, 474384.000] | 470154.000 [422169.000, 508816.000] | 1.019 | no |
| insert100 floor_checks europa | 5250.500 [5249.000, 5260.000] | 5250.000 [5249.000, 5251.000] | 1.000 | no |
| insert100 floor_checks hyperion | 0.000 [0.000, 12.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 floor_checks titan | 6.000 [0.000, 9.000] | 0.000 [0.000, 18.000] | 0.000 | no |
| insert100 insert p50_ms | 18.351 [18.287, 18.543] | 18.439 [18.335, 18.575] | 1.005 | no |
| insert100 insert p999_ms | 41.727 [41.535, 42.431] | 42.175 [41.247, 43.199] | 1.011 | no |
| insert100 insert p99_ms | 33.663 [33.407, 33.887] | 34.015 [33.567, 34.271] | 1.010 | no |
| insert100 insert per_sec | 1674.512 [1664.042, 1679.267] | 1667.579 [1659.692, 1677.142] | 0.996 | no |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 2410.908 [2394.117, 2430.145] | 2361.174 [2136.352, 2419.547] | 0.979 | no |
| peak resident MiB hyperion | 1357.543 [1352.539, 1361.492] | 1356.750 [1349.871, 1364.059] | 0.999 | no |
| peak resident MiB titan | 1365.408 [1349.254, 1370.840] | 1357.375 [1350.508, 1362.473] | 0.994 | no |
| rw50 MiB written/s europa | 27.170 [27.122, 27.317] | 27.046 [26.928, 27.302] | 0.995 | no |
| rw50 MiB written/s hyperion | 8.370 [8.241, 8.418] | 8.336 [8.141, 8.434] | 0.996 | no |
| rw50 MiB written/s titan | 8.273 [8.200, 8.368] | 8.292 [8.265, 8.327] | 1.002 | no |
| rw50 evicted_at_floor europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_at_floor hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_at_floor titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_resident europa | 469771.000 [439062.000, 494460.000] | 489021.500 [454329.000, 535044.000] | 1.041 | no |
| rw50 evicted_by_resident hyperion | 437946.500 [387069.000, 451276.000] | 445007.000 [415177.000, 477271.000] | 1.016 | no |
| rw50 evicted_by_resident titan | 341307.000 [321275.000, 436299.000] | 320480.000 [288305.000, 345845.000] | 0.939 | no |
| rw50 floor_checks europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 floor_checks hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 floor_checks titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 insert p50_ms | 17.343 [17.199, 17.471] | 17.399 [17.247, 17.519] | 1.003 | no |
| rw50 insert p999_ms | 40.271 [39.519, 40.639] | 39.791 [38.911, 41.535] | 0.988 | no |
| rw50 insert p99_ms | 32.039 [31.967, 32.143] | 32.103 [32.063, 32.959] | 1.002 | no |
| rw50 insert per_sec | 1724.521 [1718.367, 1741.750] | 1720.233 [1698.583, 1736.183] | 0.998 | no |
| rw50 read p50_ms | 0.257 [0.253, 0.259] | 0.257 [0.255, 0.262] | 1.002 | no |
| rw50 read p999_ms | 8.351 [8.215, 9.015] | 8.907 [8.447, 9.559] | 1.067 | no |
| rw50 read p99_ms | 3.904 [3.677, 3.923] | 3.936 [3.771, 4.907] | 1.008 | no |
| rw50 read per_sec | 1725.954 [1719.733, 1742.975] | 1722.025 [1700.508, 1737.858] | 0.998 | no |
| wal appends a sync europa | 0.574 [0.564, 0.580] | 0.574 [0.567, 0.582] | 1.001 | no |
| wal appends a sync hyperion | 4.875 [4.864, 4.917] | 4.888 [4.809, 4.893] | 1.003 | no |
| wal appends a sync titan | 4.852 [4.826, 4.884] | 4.854 [4.827, 4.889] | 1.000 | no |
| wal ms a batch written and synced europa | 0.146 [0.141, 0.148] | 0.146 [0.141, 0.148] | 1.003 | no |
| wal ms a batch written and synced hyperion | 12.145 [12.064, 12.233] | 12.163 [12.137, 12.237] | 1.002 | no |
| wal ms a batch written and synced titan | 12.110 [12.096, 12.136] | 12.139 [12.087, 12.141] | 1.002 | no |
| wal segments mean europa | 22.373 [22.209, 22.449] | 22.368 [22.269, 22.424] | 1.000 | no |
| wal segments mean hyperion | 21.844 [21.691, 21.887] | 21.822 [21.774, 21.861] | 0.999 | no |
| wal segments mean titan | 21.874 [21.726, 21.900] | 21.843 [21.791, 21.883] | 0.999 | no |
| wal segments most europa | 36.000 [36.000, 36.000] | 36.000 [36.000, 36.000] | 1.000 | no |
| wal segments most hyperion | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal segments most titan | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal syncs/s europa | 3081.761 [3069.874, 3115.845] | 3069.347 [3034.880, 3115.874] | 0.996 | no |
| wal syncs/s hyperion | 351.965 [349.968, 353.966] | 351.964 [349.971, 351.968] | 1.000 | no |
| wal syncs/s titan | 351.968 [351.966, 353.962] | 351.968 [351.963, 353.968] | 1.000 | no |
