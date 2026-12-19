side side A: 63329833 docs(scans): O219 priced per call and per unit, in process, and the second cell's predictions; node 8930c0b09855bbf1; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 63329833 docs(scans): O219 priced per call and per unit, in process, and the second cell's predictions; node 8930c0b09855bbf1; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 976.000 [894.000, 1022.000] | 864.000 [820.000, 948.000] | 0.885 | no |
| AnonHugePages loaded MiB hyperion | 413.000 [394.000, 456.000] | 447.000 [404.000, 486.000] | 1.082 | no |
| AnonHugePages loaded MiB titan | 451.000 [418.000, 478.000] | 480.000 [410.000, 524.000] | 1.064 | no |
| AnonHugePages ready MiB europa | 285.000 [278.000, 294.000] | 274.000 [268.000, 290.000] | 0.961 | no |
| AnonHugePages ready MiB hyperion | 272.000 [266.000, 274.000] | 270.000 [264.000, 290.000] | 0.993 | no |
| AnonHugePages ready MiB titan | 282.000 [278.000, 290.000] | 295.000 [292.000, 300.000] | 1.046 | yes |
| AnonHugePages rest MiB europa | 1070.000 [990.000, 1102.000] | 951.000 [916.000, 1044.000] | 0.889 | no |
| AnonHugePages rest MiB hyperion | 509.000 [490.000, 552.000] | 541.000 [500.000, 582.000] | 1.063 | no |
| AnonHugePages rest MiB titan | 547.000 [514.000, 572.000] | 576.000 [504.000, 620.000] | 1.053 | no |
| RssAnon loaded MiB europa | 2383.641 [2253.633, 2454.777] | 2281.590 [2230.168, 2372.594] | 0.957 | no |
| RssAnon loaded MiB hyperion | 1299.250 [1282.387, 1303.688] | 1329.041 [1321.914, 1616.887] | 1.023 | yes |
| RssAnon loaded MiB titan | 1359.281 [1310.195, 1412.820] | 1477.340 [1322.516, 1531.590] | 1.087 | no |
| RssAnon ready MiB europa | 306.627 [303.051, 311.336] | 303.102 [300.309, 307.582] | 0.989 | no |
| RssAnon ready MiB hyperion | 296.166 [291.883, 301.133] | 296.850 [293.742, 310.406] | 1.002 | no |
| RssAnon ready MiB titan | 308.689 [300.656, 311.359] | 315.398 [313.758, 316.672] | 1.022 | yes |
| RssAnon rest MiB europa | 2383.828 [2255.477, 2455.062] | 2281.238 [2231.086, 2372.914] | 0.957 | no |
| RssAnon rest MiB hyperion | 1306.158 [1292.484, 1314.684] | 1333.578 [1326.477, 1618.816] | 1.021 | yes |
| RssAnon rest MiB titan | 1363.545 [1318.117, 1413.891] | 1478.912 [1323.773, 1532.668] | 1.085 | no |
| RssFile loaded MiB europa | 20.793 [20.531, 24.152] | 22.699 [20.828, 23.934] | 1.092 | no |
| RssFile loaded MiB hyperion | 25.781 [25.352, 26.523] | 25.477 [25.418, 26.348] | 0.988 | no |
| RssFile loaded MiB titan | 25.383 [25.344, 26.207] | 25.941 [25.215, 26.582] | 1.022 | no |
| RssFile ready MiB europa | 23.174 [22.996, 23.402] | 23.102 [23.078, 23.363] | 0.997 | no |
| RssFile ready MiB hyperion | 25.416 [24.914, 25.836] | 25.186 [25.043, 25.910] | 0.991 | no |
| RssFile ready MiB titan | 25.082 [24.969, 25.699] | 25.568 [24.957, 26.035] | 1.019 | no |
| RssFile rest MiB europa | 20.859 [20.730, 24.152] | 22.750 [20.863, 23.934] | 1.091 | no |
| RssFile rest MiB hyperion | 25.781 [25.352, 26.523] | 25.477 [25.418, 26.348] | 0.988 | no |
| RssFile rest MiB titan | 25.383 [25.344, 26.207] | 25.941 [25.215, 26.582] | 1.022 | no |
| VmRSS loaded MiB europa | 2404.264 [2277.785, 2475.648] | 2304.436 [2253.809, 2393.422] | 0.958 | no |
| VmRSS loaded MiB hyperion | 1325.023 [1308.910, 1329.055] | 1354.482 [1348.262, 1642.375] | 1.022 | yes |
| VmRSS loaded MiB titan | 1384.625 [1335.617, 1439.027] | 1503.281 [1347.730, 1558.172] | 1.086 | no |
| VmRSS ready MiB europa | 329.664 [326.320, 334.738] | 326.203 [323.387, 330.945] | 0.990 | no |
| VmRSS ready MiB hyperion | 321.498 [316.965, 326.969] | 322.035 [318.785, 336.316] | 1.002 | no |
| VmRSS ready MiB titan | 334.105 [325.688, 336.328] | 340.895 [339.777, 341.789] | 1.020 | yes |
| VmRSS rest MiB europa | 2404.596 [2279.629, 2475.977] | 2304.135 [2254.727, 2393.777] | 0.958 | no |
| VmRSS rest MiB hyperion | 1331.932 [1319.008, 1340.051] | 1359.020 [1352.824, 1644.305] | 1.020 | yes |
| VmRSS rest MiB titan | 1388.889 [1343.539, 1440.098] | 1504.854 [1348.988, 1559.250] | 1.083 | no |
| compacting segments mean europa | 0.015 [0.009, 0.015] | 0.012 [0.011, 0.021] | 0.786 | no |
| compacting segments mean hyperion | 0.064 [0.038, 0.094] | 0.055 [0.047, 0.076] | 0.867 | no |
| compacting segments mean titan | 0.059 [0.051, 0.081] | 0.053 [0.038, 0.085] | 0.893 | no |
| compacting segments most europa | 2.000 [2.000, 3.000] | 2.000 [1.000, 2.000] | 1.000 | no |
| compacting segments most hyperion | 2.500 [2.000, 5.000] | 2.500 [2.000, 5.000] | 1.000 | no |
| compacting segments most titan | 2.000 [2.000, 3.000] | 3.000 [2.000, 4.000] | 1.500 | no |
| insert100 MiB written/s europa | 24.173 [23.422, 24.913] | 24.908 [24.188, 25.033] | 1.030 | no |
| insert100 MiB written/s hyperion | 8.193 [8.177, 8.216] | 8.215 [8.133, 8.314] | 1.003 | no |
| insert100 MiB written/s titan | 8.050 [7.814, 8.189] | 8.190 [8.117, 8.298] | 1.017 | no |
| insert100 evicted_at_floor europa | 457431.000 [438249.000, 481463.000] | 427450.500 [414872.000, 433993.000] | 0.934 | yes |
| insert100 evicted_at_floor hyperion | 0.000 [0.000, 0.000] | 21278.000 [14191.000, 242747.000] | - | yes |
| insert100 evicted_at_floor titan | 0.000 [0.000, 147295.000] | 14190.000 [0.000, 86438.000] | - | no |
| insert100 evicted_by_budget europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_budget hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_budget titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_resident europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_resident hyperion | 420270.000 [391486.000, 465553.000] | 507448.000 [306554.000, 546267.000] | 1.207 | no |
| insert100 evicted_by_resident titan | 407036.500 [332070.000, 447397.000] | 522131.000 [443362.000, 536696.000] | 1.283 | no |
| insert100 floor_checks europa | 5246.000 [5245.000, 5248.000] | 5247.500 [5246.000, 5249.000] | 1.000 | no |
| insert100 floor_checks hyperion | 0.000 [0.000, 0.000] | 1442.000 [1213.000, 3965.000] | - | yes |
| insert100 floor_checks titan | 84.500 [0.000, 1358.000] | 1553.500 [471.000, 3097.000] | 18.385 | no |
| insert100 insert p50_ms | 19.231 [17.951, 20.255] | 18.703 [18.399, 19.215] | 0.973 | no |
| insert100 insert p999_ms | 45.807 [44.575, 51.135] | 43.167 [42.207, 49.215] | 0.942 | no |
| insert100 insert p99_ms | 36.543 [34.975, 40.063] | 35.055 [34.239, 38.591] | 0.959 | no |
| insert100 insert per_sec | 1612.379 [1535.800, 1706.258] | 1642.621 [1586.783, 1664.917] | 1.019 | no |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 2343.223 [2113.996, 2427.934] | 2250.795 [2163.027, 2391.332] | 0.961 | no |
| peak resident MiB hyperion | 1350.037 [1347.391, 1371.172] | 1405.238 [1400.480, 1597.543] | 1.041 | yes |
| peak resident MiB titan | 1411.738 [1348.520, 1567.859] | 1423.367 [1385.629, 1480.000] | 1.008 | no |
| rw50 MiB written/s europa | 27.109 [26.477, 27.147] | 27.128 [26.923, 27.342] | 1.001 | no |
| rw50 MiB written/s hyperion | 8.215 [8.152, 8.243] | 8.190 [8.137, 8.286] | 0.997 | no |
| rw50 MiB written/s titan | 8.225 [8.118, 8.272] | 8.219 [8.125, 8.247] | 0.999 | no |
| rw50 evicted_at_floor europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_at_floor hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_at_floor titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_resident europa | 476756.500 [467645.000, 529973.000] | 565159.000 [473190.000, 613503.000] | 1.185 | no |
| rw50 evicted_by_resident hyperion | 443815.000 [418861.000, 510759.000] | 470396.000 [364229.000, 479021.000] | 1.060 | no |
| rw50 evicted_by_resident titan | 309458.000 [297385.000, 325050.000] | 375509.500 [321422.000, 385755.000] | 1.213 | no |
| rw50 floor_checks europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 floor_checks hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 17.000] | - | no |
| rw50 floor_checks titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 insert p50_ms | 17.583 [17.535, 17.695] | 17.527 [17.439, 17.599] | 0.997 | no |
| rw50 insert p999_ms | 41.775 [41.215, 42.911] | 41.183 [41.119, 42.559] | 0.986 | no |
| rw50 insert p99_ms | 33.423 [32.895, 34.335] | 33.183 [32.767, 33.695] | 0.993 | no |
| rw50 insert per_sec | 1690.287 [1684.725, 1696.417] | 1696.704 [1688.867, 1706.008] | 1.004 | no |
| rw50 read p50_ms | 0.257 [0.253, 0.257] | 0.259 [0.257, 0.261] | 1.010 | no |
| rw50 read p999_ms | 9.495 [8.855, 9.647] | 9.019 [8.687, 9.207] | 0.950 | no |
| rw50 read p99_ms | 4.863 [4.611, 4.991] | 4.677 [4.499, 4.915] | 0.962 | no |
| rw50 read per_sec | 1690.875 [1685.867, 1698.350] | 1698.221 [1690.200, 1707.250] | 1.004 | no |
| wal appends a sync europa | 0.576 [0.574, 0.594] | 0.579 [0.576, 0.585] | 1.005 | no |
| wal appends a sync hyperion | 4.919 [4.903, 5.020] | 4.924 [4.857, 5.014] | 1.001 | no |
| wal appends a sync titan | 4.903 [4.897, 5.035] | 4.907 [4.823, 4.970] | 1.001 | no |
| wal ms a batch written and synced europa | 0.144 [0.141, 0.148] | 0.144 [0.141, 0.146] | 1.003 | no |
| wal ms a batch written and synced hyperion | 12.247 [12.208, 12.323] | 12.191 [12.084, 12.206] | 0.995 | yes |
| wal ms a batch written and synced titan | 12.050 [11.681, 12.258] | 12.124 [12.069, 12.203] | 1.006 | no |
| wal segments mean europa | 21.935 [21.698, 22.064] | 22.022 [21.923, 22.096] | 1.004 | no |
| wal segments mean hyperion | 21.357 [21.246, 21.492] | 21.468 [21.335, 21.517] | 1.005 | no |
| wal segments mean titan | 21.370 [21.267, 21.517] | 21.487 [21.364, 21.559] | 1.006 | no |
| wal segments most europa | 36.000 [36.000, 36.000] | 36.000 [36.000, 36.000] | 1.000 | no |
| wal segments most hyperion | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal segments most titan | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal syncs/s europa | 3072.837 [3005.836, 3077.863] | 3045.855 [3037.923, 3069.830] | 0.991 | no |
| wal syncs/s hyperion | 349.965 [347.970, 349.971] | 350.967 [349.968, 351.967] | 1.003 | no |
| wal syncs/s titan | 354.464 [349.965, 361.953] | 353.966 [349.969, 355.957] | 0.999 | no |