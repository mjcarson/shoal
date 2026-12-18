side side A: 7a3c3559 docs(scans): O219's lab predictions and its traced cell, before any round; node e07d18087c4f4313; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 7a3c3559 docs(scans): O219's lab predictions and its traced cell, before any round; node e07d18087c4f4313; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 1050.000 [922.000, 1112.000] | 788.000 [646.000, 856.000] | 0.750 | yes |
| AnonHugePages loaded MiB hyperion | 438.000 [418.000, 452.000] | 411.000 [396.000, 418.000] | 0.938 | no |
| AnonHugePages loaded MiB titan | 483.000 [422.000, 502.000] | 436.000 [422.000, 510.000] | 0.903 | no |
| AnonHugePages ready MiB europa | 288.000 [274.000, 298.000] | 281.000 [278.000, 300.000] | 0.976 | no |
| AnonHugePages ready MiB hyperion | 283.000 [278.000, 286.000] | 274.000 [268.000, 292.000] | 0.968 | no |
| AnonHugePages ready MiB titan | 287.000 [276.000, 294.000] | 292.000 [276.000, 296.000] | 1.017 | no |
| AnonHugePages rest MiB europa | 1131.000 [1018.000, 1208.000] | 870.000 [742.000, 952.000] | 0.769 | yes |
| AnonHugePages rest MiB hyperion | 534.000 [514.000, 546.000] | 507.000 [490.000, 514.000] | 0.949 | no |
| AnonHugePages rest MiB titan | 579.000 [518.000, 598.000] | 532.000 [518.000, 606.000] | 0.919 | no |
| RssAnon loaded MiB europa | 2356.688 [2206.559, 2415.176] | 2464.084 [2327.168, 2490.992] | 1.046 | no |
| RssAnon loaded MiB hyperion | 1311.430 [1293.391, 1359.598] | 1323.680 [1322.656, 1325.965] | 1.009 | no |
| RssAnon loaded MiB titan | 1401.848 [1371.703, 1452.406] | 1345.066 [1334.441, 1513.977] | 0.959 | no |
| RssAnon ready MiB europa | 308.090 [302.238, 313.848] | 304.141 [303.180, 310.980] | 0.987 | no |
| RssAnon ready MiB hyperion | 304.943 [303.617, 312.656] | 300.221 [295.137, 310.934] | 0.985 | no |
| RssAnon ready MiB titan | 309.396 [304.602, 311.797] | 312.254 [299.344, 317.523] | 1.009 | no |
| RssAnon rest MiB europa | 2348.553 [2206.887, 2415.402] | 2461.354 [2326.945, 2468.129] | 1.048 | no |
| RssAnon rest MiB hyperion | 1315.891 [1300.359, 1364.875] | 1328.113 [1325.777, 1331.477] | 1.009 | no |
| RssAnon rest MiB titan | 1404.178 [1372.355, 1455.098] | 1346.646 [1336.551, 1515.645] | 0.959 | no |
| RssFile loaded MiB europa | 23.855 [23.746, 23.969] | 23.979 [23.910, 24.031] | 1.005 | no |
| RssFile loaded MiB hyperion | 25.375 [25.238, 26.652] | 26.465 [25.301, 26.523] | 1.043 | no |
| RssFile loaded MiB titan | 25.354 [25.012, 26.562] | 25.418 [25.328, 25.449] | 1.003 | no |
| RssFile ready MiB europa | 23.262 [23.121, 23.281] | 23.250 [23.113, 23.285] | 0.999 | no |
| RssFile ready MiB hyperion | 25.016 [24.879, 26.215] | 25.715 [24.926, 25.797] | 1.028 | no |
| RssFile ready MiB titan | 25.082 [24.840, 25.836] | 25.131 [25.102, 25.160] | 1.002 | no |
| RssFile rest MiB europa | 23.855 [23.746, 23.969] | 23.979 [23.910, 24.031] | 1.005 | no |
| RssFile rest MiB hyperion | 25.375 [25.238, 26.652] | 26.465 [25.301, 26.523] | 1.043 | no |
| RssFile rest MiB titan | 25.354 [25.012, 26.562] | 25.418 [25.328, 25.449] | 1.003 | no |
| VmRSS loaded MiB europa | 2380.434 [2230.527, 2439.141] | 2488.033 [2351.199, 2514.961] | 1.045 | no |
| VmRSS loaded MiB hyperion | 1336.766 [1320.043, 1384.914] | 1349.562 [1349.180, 1352.430] | 1.010 | no |
| VmRSS loaded MiB titan | 1427.201 [1398.266, 1477.418] | 1370.455 [1359.883, 1539.371] | 0.960 | no |
| VmRSS ready MiB europa | 331.289 [325.484, 337.129] | 327.424 [326.398, 334.094] | 0.988 | no |
| VmRSS ready MiB hyperion | 330.521 [328.496, 337.746] | 325.582 [320.789, 336.711] | 0.985 | no |
| VmRSS ready MiB titan | 334.289 [329.820, 337.633] | 337.385 [324.496, 342.633] | 1.009 | no |
| VmRSS rest MiB europa | 2372.299 [2230.855, 2439.367] | 2485.332 [2350.977, 2492.039] | 1.048 | no |
| VmRSS rest MiB hyperion | 1341.227 [1327.012, 1390.191] | 1354.607 [1352.242, 1356.777] | 1.010 | no |
| VmRSS rest MiB titan | 1429.531 [1398.918, 1480.109] | 1372.035 [1361.992, 1541.039] | 0.960 | no |
| compacting segments mean europa | 0.016 [0.013, 0.017] | 0.015 [0.013, 0.021] | 0.933 | no |
| compacting segments mean hyperion | 0.057 [0.047, 0.081] | 0.051 [0.051, 0.072] | 0.889 | no |
| compacting segments mean titan | 0.055 [0.047, 0.068] | 0.055 [0.047, 0.077] | 1.000 | no |
| compacting segments most europa | 2.000 [2.000, 3.000] | 1.500 [1.000, 3.000] | 0.750 | no |
| compacting segments most hyperion | 2.500 [2.000, 5.000] | 2.000 [2.000, 2.000] | 0.800 | no |
| compacting segments most titan | 2.000 [2.000, 2.000] | 2.000 [2.000, 4.000] | 1.000 | no |
| insert100 MiB written/s europa | 24.595 [23.871, 24.927] | 24.584 [24.348, 24.894] | 1.000 | no |
| insert100 MiB written/s hyperion | 8.070 [7.994, 8.090] | 8.103 [8.075, 8.283] | 1.004 | no |
| insert100 MiB written/s titan | 8.066 [7.639, 8.275] | 8.101 [8.004, 8.281] | 1.004 | no |
| insert100 evicted_at_floor europa | 444326.000 [427758.000, 458867.000] | 455314.000 [444550.000, 468317.000] | 1.025 | no |
| insert100 evicted_at_floor hyperion | 0.000 [0.000, 0.000] | 14205.500 [0.000, 28339.000] | - | no |
| insert100 evicted_at_floor titan | 0.000 [0.000, 133963.000] | 7087.000 [0.000, 14179.000] | - | no |
| insert100 evicted_by_budget europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_budget hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_budget titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_resident europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 evicted_by_resident hyperion | 414551.000 [388018.000, 457606.000] | 533578.500 [490959.000, 556850.000] | 1.287 | yes |
| insert100 evicted_by_resident titan | 365887.000 [358449.000, 429704.000] | 530826.000 [520150.000, 548808.000] | 1.451 | yes |
| insert100 floor_checks europa | 5247.000 [5245.000, 5247.000] | 5246.500 [5245.000, 5249.000] | 1.000 | no |
| insert100 floor_checks hyperion | 0.000 [0.000, 0.000] | 1246.000 [636.000, 1674.000] | - | yes |
| insert100 floor_checks titan | 167.000 [0.000, 1199.000] | 935.500 [837.000, 1106.000] | 5.602 | no |
| insert100 insert p50_ms | 19.255 [18.223, 19.951] | 19.183 [18.463, 19.455] | 0.996 | no |
| insert100 insert p999_ms | 46.319 [44.991, 47.775] | 45.231 [42.399, 53.535] | 0.977 | no |
| insert100 insert p99_ms | 36.191 [34.847, 37.567] | 36.367 [34.335, 37.407] | 1.005 | no |
| insert100 insert per_sec | 1607.733 [1568.317, 1685.458] | 1608.850 [1587.133, 1662.150] | 1.001 | no |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 2335.859 [2128.211, 2445.555] | 2310.709 [2170.348, 2376.539] | 0.989 | no |
| peak resident MiB hyperion | 1355.061 [1348.121, 1360.988] | 1423.670 [1402.820, 1445.602] | 1.051 | yes |
| peak resident MiB titan | 1388.887 [1342.023, 1516.617] | 1420.982 [1406.902, 1427.074] | 1.023 | no |
| rw50 MiB written/s europa | 27.329 [26.924, 27.631] | 27.221 [27.039, 27.406] | 0.996 | no |
| rw50 MiB written/s hyperion | 8.127 [8.102, 8.178] | 8.147 [8.137, 8.190] | 1.002 | no |
| rw50 MiB written/s titan | 8.145 [8.098, 8.241] | 8.103 [8.064, 8.191] | 0.995 | no |
| rw50 evicted_at_floor europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_at_floor hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_at_floor titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_budget titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 evicted_by_resident europa | 464327.000 [435732.000, 513519.000] | 546540.000 [474177.000, 592909.000] | 1.177 | no |
| rw50 evicted_by_resident hyperion | 456342.000 [429169.000, 493395.000] | 436091.000 [394010.000, 471662.000] | 0.956 | no |
| rw50 evicted_by_resident titan | 321569.500 [297217.000, 324945.000] | 361793.500 [323006.000, 367919.000] | 1.125 | no |
| rw50 floor_checks europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 floor_checks hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 13.000] | - | no |
| rw50 floor_checks titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 insert p50_ms | 17.519 [17.359, 17.663] | 17.615 [17.487, 17.759] | 1.005 | no |
| rw50 insert p999_ms | 40.479 [39.967, 42.687] | 41.007 [40.511, 42.207] | 1.013 | no |
| rw50 insert p99_ms | 32.543 [32.287, 33.535] | 33.039 [32.703, 33.407] | 1.015 | no |
| rw50 insert per_sec | 1702.883 [1677.025, 1721.683] | 1688.704 [1673.950, 1695.200] | 0.992 | no |
| rw50 read p50_ms | 0.257 [0.255, 0.260] | 0.262 [0.260, 0.265] | 1.021 | no |
| rw50 read p999_ms | 9.067 [8.671, 9.991] | 9.551 [9.039, 10.119] | 1.053 | no |
| rw50 read p99_ms | 4.569 [4.195, 5.179] | 4.867 [4.659, 5.019] | 1.065 | no |
| rw50 read per_sec | 1704.179 [1678.417, 1722.333] | 1690.292 [1676.017, 1696.292] | 0.992 | no |
| wal appends a sync europa | 0.575 [0.570, 0.579] | 0.578 [0.567, 0.580] | 1.004 | no |
| wal appends a sync hyperion | 4.860 [4.812, 4.964] | 4.915 [4.879, 4.952] | 1.011 | no |
| wal appends a sync titan | 4.974 [4.951, 5.009] | 4.959 [4.936, 4.980] | 0.997 | no |
| wal ms a batch written and synced europa | 0.142 [0.138, 0.143] | 0.143 [0.141, 0.144] | 1.005 | no |
| wal ms a batch written and synced hyperion | 12.131 [12.056, 12.222] | 12.215 [12.153, 12.281] | 1.007 | no |
| wal ms a batch written and synced titan | 12.166 [11.908, 12.206] | 12.101 [12.045, 12.174] | 0.995 | no |
| wal segments mean europa | 22.051 [21.957, 22.094] | 22.047 [21.981, 22.117] | 1.000 | no |
| wal segments mean hyperion | 21.478 [21.352, 21.500] | 21.469 [21.436, 21.513] | 1.000 | no |
| wal segments mean titan | 21.495 [21.360, 21.517] | 21.495 [21.445, 21.542] | 1.000 | no |
| wal segments most europa | 36.000 [36.000, 36.000] | 36.000 [36.000, 36.000] | 1.000 | no |
| wal segments most hyperion | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal segments most titan | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal syncs/s europa | 3102.865 [3069.872, 3163.636] | 3068.884 [3035.896, 3079.878] | 0.989 | no |
| wal syncs/s hyperion | 352.466 [349.969, 353.968] | 349.968 [349.965, 351.968] | 0.993 | no |
| wal syncs/s titan | 350.967 [349.970, 357.968] | 352.968 [350.969, 353.970] | 1.006 | no |
