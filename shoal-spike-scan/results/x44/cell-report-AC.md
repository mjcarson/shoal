side side A: fb4db4d6 feat(bench): F170, a table arm offered at a rate; node c50524bd4a6b05ba; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]
side side B: fb4db4d6 feat(bench): F170, a table arm offered at a rate; node c50524bd4a6b05ba; env []; wal [buffered]; segment [default]; iowq [default]; poll [4]; waldev [with the archives]
side side C: fb4db4d6 feat(bench): F170, a table arm offered at a rate; node c50524bd4a6b05ba; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [null]

| figure | A median [range] | C median [range] | C/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 1204.000 [1040.000, 1248.000] | 1295.000 [1202.000, 1342.000] | 1.076 | no |
| AnonHugePages loaded MiB hyperion | 1002.000 [942.000, 1026.000] | 1161.000 [1100.000, 1182.000] | 1.159 | yes |
| AnonHugePages loaded MiB titan | 1004.000 [934.000, 1054.000] | 1196.000 [1088.000, 1222.000] | 1.191 | yes |
| AnonHugePages ready MiB europa | 270.000 [258.000, 274.000] | 285.000 [284.000, 286.000] | 1.056 | yes |
| AnonHugePages ready MiB hyperion | 265.000 [248.000, 274.000] | 285.000 [274.000, 290.000] | 1.075 | no |
| AnonHugePages ready MiB titan | 263.000 [254.000, 276.000] | 284.000 [278.000, 292.000] | 1.080 | yes |
| AnonHugePages rest MiB europa | 1285.000 [1122.000, 1332.000] | 1373.000 [1290.000, 1424.000] | 1.068 | no |
| AnonHugePages rest MiB hyperion | 1086.000 [1028.000, 1106.000] | 1250.000 [1184.000, 1270.000] | 1.151 | yes |
| AnonHugePages rest MiB titan | 1094.000 [1030.000, 1142.000] | 1287.000 [1178.000, 1304.000] | 1.176 | yes |
| RssAnon loaded MiB europa | 2044.529 [1958.066, 2092.504] | 2045.094 [2025.281, 2133.777] | 1.000 | no |
| RssAnon loaded MiB hyperion | 1920.986 [1902.621, 1922.984] | 1925.604 [1924.656, 1943.754] | 1.002 | yes |
| RssAnon loaded MiB titan | 1923.957 [1872.613, 1961.645] | 1961.770 [1910.492, 1977.246] | 1.020 | no |
| RssAnon ready MiB europa | 308.773 [306.383, 310.859] | 311.525 [310.105, 312.121] | 1.009 | no |
| RssAnon ready MiB hyperion | 294.117 [286.883, 298.902] | 300.328 [293.457, 304.766] | 1.021 | no |
| RssAnon ready MiB titan | 289.422 [283.133, 296.223] | 298.977 [294.699, 304.234] | 1.033 | no |
| RssAnon rest MiB europa | 2045.082 [1959.039, 2092.422] | 2046.131 [2025.824, 2133.457] | 1.001 | no |
| RssAnon rest MiB hyperion | 1920.221 [1902.988, 1922.605] | 1926.377 [1925.363, 1942.895] | 1.003 | yes |
| RssAnon rest MiB titan | 1923.377 [1873.438, 1959.879] | 1960.957 [1910.309, 1975.605] | 1.020 | no |
| RssFile loaded MiB europa | 29.025 [28.914, 29.082] | 29.104 [29.039, 29.164] | 1.003 | no |
| RssFile loaded MiB hyperion | 33.693 [33.652, 33.855] | 33.844 [33.352, 33.965] | 1.004 | no |
| RssFile loaded MiB titan | 33.770 [33.625, 33.844] | 33.746 [33.395, 33.781] | 0.999 | no |
| RssFile ready MiB europa | 28.025 [27.727, 28.145] | 28.244 [28.195, 28.352] | 1.008 | yes |
| RssFile ready MiB hyperion | 33.195 [32.945, 33.316] | 33.092 [32.727, 33.121] | 0.997 | no |
| RssFile ready MiB titan | 33.225 [32.902, 33.457] | 33.137 [32.703, 33.344] | 0.997 | no |
| RssFile rest MiB europa | 29.025 [28.914, 29.082] | 29.104 [29.039, 29.164] | 1.003 | no |
| RssFile rest MiB hyperion | 33.693 [33.652, 33.855] | 33.844 [33.352, 33.965] | 1.004 | no |
| RssFile rest MiB titan | 33.770 [33.625, 33.844] | 33.746 [33.395, 33.781] | 0.999 | no |
| VmRSS loaded MiB europa | 2073.527 [1987.105, 2121.516] | 2074.244 [2054.352, 2162.816] | 1.000 | no |
| VmRSS loaded MiB hyperion | 1954.643 [1936.477, 1956.711] | 1959.510 [1958.496, 1977.105] | 1.002 | yes |
| VmRSS loaded MiB titan | 1957.691 [1906.352, 1995.445] | 1995.549 [1943.887, 2010.961] | 1.019 | no |
| VmRSS ready MiB europa | 336.803 [334.109, 338.996] | 339.723 [338.457, 340.410] | 1.009 | no |
| VmRSS ready MiB hyperion | 327.420 [319.984, 331.848] | 333.225 [326.574, 337.887] | 1.018 | no |
| VmRSS ready MiB titan | 322.449 [316.590, 329.520] | 331.857 [328.043, 337.449] | 1.029 | no |
| VmRSS rest MiB europa | 2074.080 [1988.078, 2121.434] | 2075.281 [2054.895, 2162.496] | 1.001 | no |
| VmRSS rest MiB hyperion | 1953.877 [1936.844, 1956.332] | 1960.283 [1959.203, 1976.246] | 1.003 | yes |
| VmRSS rest MiB titan | 1957.199 [1907.176, 1993.504] | 1994.736 [1943.703, 2009.320] | 1.019 | no |
| compacting segments mean europa | 0.004 [0.002, 0.009] | 0.007 [0.004, 0.011] | 1.508 | no |
| compacting segments mean hyperion | 0.030 [0.026, 0.039] | 0.026 [0.022, 0.026] | 0.857 | no |
| compacting segments mean titan | 0.028 [0.022, 0.043] | 0.022 [0.009, 0.035] | 0.774 | no |
| compacting segments most europa | 1.000 [1.000, 1.000] | 1.000 [1.000, 1.000] | 1.000 | no |
| compacting segments most hyperion | 2.500 [1.000, 3.000] | 2.000 [2.000, 2.000] | 0.800 | no |
| compacting segments most titan | 2.000 [1.000, 2.000] | 2.000 [1.000, 2.000] | 1.000 | no |
| insert100 MiB written/s europa | 29.477 [28.934, 29.639] | 30.558 [30.352, 30.627] | 1.037 | yes |
| insert100 MiB written/s hyperion | 9.085 [8.533, 9.834] | 36.091 [35.954, 36.770] | 3.972 | yes |
| insert100 MiB written/s titan | 9.864 [9.826, 9.966] | 36.045 [35.795, 36.214] | 3.654 | yes |
| insert100 NVMe flushes/s europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 NVMe flushes/s hyperion | 488.192 [341.887, 697.263] | 0.315 [0.286, 0.319] | 0.001 | yes |
| insert100 NVMe flushes/s titan | 698.083 [695.908, 701.715] | 0.513 [0.480, 0.576] | 0.001 | yes |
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
| insert100 insert p50_ms | 9.819 [8.903, 10.487] | 1.712 [1.609, 1.746] | 0.174 | yes |
| insert100 insert p999_ms | 39.807 [35.711, 40.031] | 24.895 [20.863, 26.143] | 0.625 | yes |
| insert100 insert p99_ms | 20.191 [17.071, 21.823] | 3.102 [3.001, 3.149] | 0.154 | yes |
| insert100 insert per_sec | 2500.162 [2500.150, 2500.175] | 2500.033 [2500.000, 2500.042] | 1.000 | yes |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 2102.834 [2087.180, 2123.172] | 2158.975 [2128.383, 2192.297] | 1.027 | yes |
| peak resident MiB hyperion | 2066.580 [2025.582, 2072.906] | 2044.742 [2021.191, 2065.023] | 0.989 | no |
| peak resident MiB titan | 2045.469 [1986.297, 2108.066] | 2066.604 [2004.387, 2097.438] | 1.010 | no |
| rw50 MiB written/s europa | 32.995 [32.266, 33.411] | 34.529 [34.412, 34.672] | 1.047 | yes |
| rw50 MiB written/s hyperion | 10.604 [10.023, 11.237] | 39.771 [39.632, 40.517] | 3.751 | yes |
| rw50 MiB written/s titan | 11.313 [11.019, 11.524] | 39.802 [39.355, 39.878] | 3.518 | yes |
| rw50 NVMe flushes/s europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 NVMe flushes/s hyperion | 519.550 [340.980, 694.940] | 0.294 [0.286, 0.313] | 0.001 | yes |
| rw50 NVMe flushes/s titan | 695.794 [694.154, 701.950] | 0.473 [0.454, 0.496] | 0.001 | yes |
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
| rw50 insert p50_ms | 9.667 [8.855, 10.511] | 1.457 [1.444, 1.464] | 0.151 | yes |
| rw50 insert p999_ms | 34.783 [34.239, 40.127] | 24.431 [20.639, 25.167] | 0.702 | yes |
| rw50 insert p99_ms | 19.671 [17.007, 21.887] | 3.069 [3.039, 3.119] | 0.156 | yes |
| rw50 insert per_sec | 2900.208 [2900.167, 2900.283] | 2899.996 [2899.983, 2900.008] | 1.000 | yes |
| rw50 read p50_ms | 0.902 [0.888, 0.916] | 0.810 [0.800, 0.816] | 0.899 | yes |
| rw50 read p999_ms | 14.335 [13.527, 16.287] | 15.835 [15.071, 16.815] | 1.105 | no |
| rw50 read p99_ms | 2.109 [2.101, 2.131] | 2.122 [2.111, 2.131] | 1.006 | no |
| rw50 read per_sec | 2900.012 [2899.992, 2900.017] | 2900.000 [2899.983, 2900.025] | 1.000 | no |
| wal appends a sync europa | 0.556 [0.550, 0.570] | 0.526 [0.526, 0.531] | 0.946 | yes |
| wal appends a sync hyperion | 5.221 [3.833, 6.576] | 0.624 [0.610, 0.625] | 0.120 | yes |
| wal appends a sync titan | 3.761 [3.756, 3.776] | 0.625 [0.622, 0.631] | 0.166 | yes |
| wal ms a batch written and synced europa | 0.130 [0.129, 0.135] | 0.128 [0.128, 0.133] | 0.985 | no |
| wal ms a batch written and synced hyperion | 8.018 [5.054, 12.168] | 0.232 [0.217, 0.238] | 0.029 | yes |
| wal ms a batch written and synced titan | 5.033 [5.021, 5.066] | 0.235 [0.232, 0.241] | 0.047 | yes |
| wal segments mean europa | 22.900 [22.895, 22.943] | 22.979 [22.954, 23.000] | 1.003 | yes |
| wal segments mean hyperion | 22.380 [22.351, 22.450] | 22.490 [22.465, 22.504] | 1.005 | yes |
| wal segments mean titan | 22.389 [22.357, 22.448] | 22.454 [22.447, 22.496] | 1.003 | no |
| wal segments most europa | 42.000 [42.000, 42.000] | 42.000 [42.000, 42.000] | 1.000 | no |
| wal segments most hyperion | 40.000 [40.000, 40.000] | 40.000 [40.000, 40.000] | 1.000 | no |
| wal segments most titan | 40.000 [40.000, 40.000] | 40.000 [40.000, 40.000] | 1.000 | no |
| wal syncs/s europa | 4649.813 [4596.763, 4666.815] | 4808.253 [4763.854, 4819.746] | 1.034 | yes |
| wal syncs/s hyperion | 541.444 [351.960, 703.927] | 4256.014 [4225.579, 4315.511] | 7.860 | yes |
| wal syncs/s titan | 705.912 [701.921, 705.925] | 4237.951 [4215.444, 4244.525] | 6.004 | yes |
