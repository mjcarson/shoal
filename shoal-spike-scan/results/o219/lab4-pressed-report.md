side side A: 0b79ade5 perf(scans): O219 owed purges returned before evicting, and the fourth cell's predictions; node 0d150129037f6e14; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 0b79ade5 perf(scans): O219 owed purges returned before evicting, and the fourth cell's predictions; node 0d150129037f6e14; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 1030.000 [840.000, 1086.000] | 955.000 [860.000, 1016.000] | 0.927 | no |
| AnonHugePages loaded MiB hyperion | 422.000 [396.000, 444.000] | 454.000 [392.000, 470.000] | 1.076 | no |
| AnonHugePages loaded MiB titan | 467.000 [430.000, 532.000] | 442.000 [418.000, 460.000] | 0.946 | no |
| AnonHugePages ready MiB europa | 281.000 [280.000, 298.000] | 281.000 [280.000, 296.000] | 1.000 | no |
| AnonHugePages ready MiB hyperion | 284.000 [272.000, 284.000] | 273.000 [268.000, 290.000] | 0.961 | no |
| AnonHugePages ready MiB titan | 288.000 [282.000, 300.000] | 292.000 [284.000, 296.000] | 1.014 | no |
| AnonHugePages rest MiB europa | 1119.000 [930.000, 1180.000] | 1050.000 [956.000, 1112.000] | 0.938 | no |
| AnonHugePages rest MiB hyperion | 518.000 [492.000, 540.000] | 539.000 [488.000, 558.000] | 1.041 | no |
| AnonHugePages rest MiB titan | 563.000 [526.000, 626.000] | 536.000 [510.000, 556.000] | 0.952 | no |
| RssAnon loaded MiB europa | 2332.242 [2203.277, 2400.684] | 2272.186 [2208.461, 2312.527] | 0.974 | no |
| RssAnon loaded MiB hyperion | 1287.723 [1252.402, 1350.340] | 1323.066 [1314.168, 1323.555] | 1.027 | no |
| RssAnon loaded MiB titan | 1426.174 [1315.844, 1457.410] | 1346.264 [1322.859, 1376.363] | 0.944 | no |
| RssAnon ready MiB europa | 305.881 [305.172, 314.000] | 305.383 [304.914, 314.312] | 0.998 | no |
| RssAnon ready MiB hyperion | 303.029 [301.195, 305.555] | 300.629 [297.375, 310.449] | 0.992 | no |
| RssAnon ready MiB titan | 312.672 [310.070, 316.504] | 313.504 [308.930, 315.773] | 1.003 | no |
| RssAnon rest MiB europa | 2328.168 [2197.625, 2400.801] | 2271.740 [2208.734, 2312.672] | 0.976 | no |
| RssAnon rest MiB hyperion | 1296.516 [1261.914, 1354.574] | 1317.721 [1307.844, 1322.844] | 1.016 | no |
| RssAnon rest MiB titan | 1427.115 [1318.723, 1458.371] | 1345.805 [1317.996, 1377.148] | 0.943 | no |
| RssFile loaded MiB europa | 24.020 [23.891, 24.035] | 24.047 [23.953, 24.176] | 1.001 | no |
| RssFile loaded MiB hyperion | 26.562 [25.355, 26.625] | 25.361 [25.246, 26.652] | 0.955 | no |
| RssFile loaded MiB titan | 25.998 [25.363, 27.258] | 25.432 [25.266, 26.586] | 0.978 | no |
| RssFile ready MiB europa | 23.332 [23.203, 23.348] | 23.299 [23.266, 23.359] | 0.999 | no |
| RssFile ready MiB hyperion | 25.791 [24.984, 25.914] | 25.064 [24.992, 26.090] | 0.972 | no |
| RssFile ready MiB titan | 25.482 [25.066, 26.762] | 25.152 [24.906, 25.898] | 0.987 | no |
| RssFile rest MiB europa | 24.020 [23.891, 24.035] | 24.047 [23.953, 24.176] | 1.001 | no |
| RssFile rest MiB hyperion | 26.562 [25.355, 26.625] | 25.361 [25.246, 26.652] | 0.955 | no |
| RssFile rest MiB titan | 25.998 [25.363, 27.258] | 25.432 [25.266, 26.586] | 0.978 | no |
| VmRSS loaded MiB europa | 2356.197 [2227.297, 2424.719] | 2296.232 [2232.637, 2336.480] | 0.975 | no |
| VmRSS loaded MiB hyperion | 1313.676 [1279.027, 1376.914] | 1348.365 [1340.820, 1348.926] | 1.026 | no |
| VmRSS loaded MiB titan | 1451.562 [1343.102, 1483.992] | 1371.568 [1348.379, 1402.949] | 0.945 | no |
| VmRSS ready MiB europa | 329.213 [328.375, 337.348] | 328.713 [328.180, 337.609] | 0.998 | no |
| VmRSS ready MiB hyperion | 328.479 [326.902, 331.430] | 326.201 [322.367, 335.523] | 0.993 | no |
| VmRSS ready MiB titan | 338.619 [335.137, 342.336] | 338.965 [333.836, 341.055] | 1.001 | no |
| VmRSS rest MiB europa | 2352.123 [2221.645, 2424.836] | 2295.787 [2232.910, 2336.625] | 0.976 | no |
| VmRSS rest MiB hyperion | 1322.469 [1288.539, 1381.148] | 1343.723 [1333.090, 1348.215] | 1.016 | no |
| VmRSS rest MiB titan | 1452.504 [1345.980, 1484.953] | 1371.109 [1343.516, 1403.734] | 0.944 | no |
| compacting segments mean europa | 0.017 [0.004, 0.019] | 0.013 [0.011, 0.015] | 0.750 | no |
| compacting segments mean hyperion | 0.055 [0.047, 0.064] | 0.057 [0.055, 0.068] | 1.038 | no |
| compacting segments mean titan | 0.066 [0.051, 0.072] | 0.044 [0.038, 0.051] | 0.677 | no |
| compacting segments most europa | 1.500 [1.000, 3.000] | 2.000 [2.000, 3.000] | 1.333 | no |
| compacting segments most hyperion | 3.000 [2.000, 4.000] | 2.000 [2.000, 3.000] | 0.667 | no |
| compacting segments most titan | 2.000 [2.000, 3.000] | 2.000 [2.000, 2.000] | 1.000 | no |
| insert100 MiB written/s europa | 24.567 [24.450, 25.047] | 24.724 [23.800, 24.901] | 1.006 | no |
| insert100 MiB written/s hyperion | 8.130 [7.930, 8.147] | 8.046 [8.007, 8.149] | 0.990 | no |
| insert100 MiB written/s titan | 8.205 [7.951, 8.317] | 8.145 [8.085, 8.238] | 0.993 | no |
| insert100 evicted_at_floor europa | 462809.000 [411392.000, 503432.000] | 479389.000 [472092.000, 488383.000] | 1.036 | no |
| insert100 evicted_at_floor hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_at_floor titan | 0.000 [0.000, 136889.000] | 0.000 [0.000, 127727.000] | - | no |
| insert100 evicted_by_budget europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_budget hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_budget titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_resident europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_resident hyperion | 442718.500 [424579.000, 468716.000] | 531784.000 [467729.000, 537007.000] | 1.201 | no |
| insert100 evicted_by_resident titan | 405767.000 [369912.000, 443353.000] | 466373.500 [333032.000, 489746.000] | 1.149 | no |
| insert100 floor_checks europa | 5259.500 [5245.000, 5260.000] | 5259.000 [5259.000, 5259.000] | 1.000 | no |
| insert100 floor_checks hyperion | 0.000 [0.000, 5.000] | 0.000 [0.000, 69.000] | - | no |
| insert100 floor_checks titan | 314.500 [279.000, 1297.000] | 0.000 [0.000, 458.000] | 0.000 | no |
| insert100 insert p50_ms | 19.063 [18.927, 19.503] | 18.911 [18.863, 19.807] | 0.992 | no |
| insert100 insert p999_ms | 47.087 [45.599, 48.543] | 45.087 [44.383, 48.095] | 0.958 | no |
| insert100 insert p99_ms | 36.591 [36.063, 37.855] | 35.807 [35.455, 38.111] | 0.979 | no |
| insert100 insert per_sec | 1610.646 [1586.900, 1623.108] | 1623.904 [1569.008, 1628.308] | 1.008 | no |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 2296.088 [2132.016, 2340.434] | 2297.744 [2189.699, 2374.074] | 1.001 | no |
| peak resident MiB hyperion | 1361.098 [1348.520, 1392.801] | 1369.160 [1364.465, 1405.852] | 1.006 | no |
| peak resident MiB titan | 1434.393 [1430.770, 1591.867] | 1362.082 [1347.984, 1490.539] | 0.950 | no |
| rw50 MiB written/s europa | 27.210 [26.777, 27.491] | 27.322 [26.968, 27.419] | 1.004 | no |
| rw50 MiB written/s hyperion | 8.211 [8.181, 8.328] | 8.231 [8.191, 8.315] | 1.002 | no |
| rw50 MiB written/s titan | 8.257 [8.194, 8.329] | 8.349 [8.272, 8.406] | 1.011 | no |
| rw50 evicted_at_floor europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_at_floor hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_at_floor titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_resident europa | 484963.500 [465847.000, 495792.000] | 493291.000 [470763.000, 533523.000] | 1.017 | no |
| rw50 evicted_by_resident hyperion | 434952.500 [385296.000, 496099.000] | 391827.000 [346736.000, 500345.000] | 0.901 | no |
| rw50 evicted_by_resident titan | 297256.500 [249168.000, 321562.000] | 326782.500 [321524.000, 357686.000] | 1.099 | no |
| rw50 floor_checks europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 floor_checks hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 floor_checks titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 insert p50_ms | 17.415 [17.391, 17.439] | 17.503 [17.343, 17.535] | 1.005 | no |
| rw50 insert p999_ms | 40.319 [39.551, 40.767] | 40.255 [40.159, 40.543] | 0.998 | no |
| rw50 insert p99_ms | 32.391 [32.175, 32.607] | 32.543 [32.287, 32.703] | 1.005 | no |
| rw50 insert per_sec | 1716.408 [1714.083, 1718.808] | 1710.363 [1702.325, 1722.183] | 0.996 | no |
| rw50 read p50_ms | 0.257 [0.255, 0.259] | 0.258 [0.253, 0.263] | 1.002 | no |
| rw50 read p999_ms | 8.635 [8.319, 8.839] | 9.091 [8.319, 9.231] | 1.053 | no |
| rw50 read p99_ms | 4.217 [3.959, 4.471] | 4.297 [3.929, 4.723] | 1.019 | no |
| rw50 read per_sec | 1717.658 [1715.233, 1721.092] | 1712.558 [1702.875, 1723.058] | 0.997 | no |
| wal appends a sync europa | 0.578 [0.572, 0.581] | 0.576 [0.573, 0.579] | 0.997 | no |
| wal appends a sync hyperion | 4.864 [4.793, 4.969] | 4.865 [4.805, 4.935] | 1.000 | no |
| wal appends a sync titan | 4.932 [4.912, 5.011] | 4.897 [4.869, 4.948] | 0.993 | no |
| wal ms a batch written and synced europa | 0.145 [0.142, 0.146] | 0.143 [0.142, 0.145] | 0.990 | no |
| wal ms a batch written and synced hyperion | 12.090 [11.927, 12.164] | 12.086 [12.004, 12.187] | 1.000 | no |
| wal ms a batch written and synced titan | 12.170 [12.103, 12.206] | 12.128 [12.100, 12.237] | 0.997 | no |
| wal segments mean europa | 22.061 [21.883, 22.122] | 21.955 [21.906, 21.998] | 0.995 | no |
| wal segments mean hyperion | 21.484 [21.364, 21.538] | 21.403 [21.377, 21.453] | 0.996 | no |
| wal segments mean titan | 21.510 [21.381, 21.576] | 21.417 [21.394, 21.462] | 0.996 | no |
| wal segments most europa | 36.000 [36.000, 36.000] | 36.000 [36.000, 36.000] | 1.000 | no |
| wal segments most hyperion | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal segments most titan | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal syncs/s europa | 3072.825 [3041.788, 3093.893] | 3093.814 [3073.815, 3097.870] | 1.007 | no |
| wal syncs/s hyperion | 353.967 [351.966, 357.956] | 353.961 [349.972, 354.966] | 1.000 | no |
| wal syncs/s titan | 350.969 [349.963, 351.973] | 351.969 [349.967, 353.967] | 1.003 | no |
