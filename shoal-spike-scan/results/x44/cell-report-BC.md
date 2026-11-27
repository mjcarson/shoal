side side A: fb4db4d6 feat(bench): F170, a table arm offered at a rate; node c50524bd4a6b05ba; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]
side side B: fb4db4d6 feat(bench): F170, a table arm offered at a rate; node c50524bd4a6b05ba; env []; wal [buffered]; segment [default]; iowq [default]; poll [4]; waldev [with the archives]
side side C: fb4db4d6 feat(bench): F170, a table arm offered at a rate; node c50524bd4a6b05ba; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [null]

| figure | B median [range] | C median [range] | C/B | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 1231.000 [1180.000, 1284.000] | 1295.000 [1202.000, 1342.000] | 1.052 | no |
| AnonHugePages loaded MiB hyperion | 944.000 [868.000, 1032.000] | 1161.000 [1100.000, 1182.000] | 1.230 | yes |
| AnonHugePages loaded MiB titan | 995.000 [958.000, 1044.000] | 1196.000 [1088.000, 1222.000] | 1.202 | yes |
| AnonHugePages ready MiB europa | 276.000 [272.000, 278.000] | 285.000 [284.000, 286.000] | 1.033 | yes |
| AnonHugePages ready MiB hyperion | 266.000 [252.000, 268.000] | 285.000 [274.000, 290.000] | 1.071 | yes |
| AnonHugePages ready MiB titan | 266.000 [260.000, 272.000] | 284.000 [278.000, 292.000] | 1.068 | yes |
| AnonHugePages rest MiB europa | 1322.000 [1268.000, 1358.000] | 1373.000 [1290.000, 1424.000] | 1.039 | no |
| AnonHugePages rest MiB hyperion | 1030.000 [954.000, 1118.000] | 1250.000 [1184.000, 1270.000] | 1.214 | yes |
| AnonHugePages rest MiB titan | 1083.000 [1044.000, 1128.000] | 1287.000 [1178.000, 1304.000] | 1.188 | yes |
| RssAnon loaded MiB europa | 2061.055 [2032.508, 2120.234] | 2045.094 [2025.281, 2133.777] | 0.992 | no |
| RssAnon loaded MiB hyperion | 1895.418 [1827.875, 1940.023] | 1925.604 [1924.656, 1943.754] | 1.016 | no |
| RssAnon loaded MiB titan | 1952.943 [1930.484, 1962.918] | 1961.770 [1910.492, 1977.246] | 1.005 | no |
| RssAnon ready MiB europa | 310.139 [308.699, 312.043] | 311.525 [310.105, 312.121] | 1.004 | no |
| RssAnon ready MiB hyperion | 295.105 [286.293, 296.742] | 300.328 [293.457, 304.766] | 1.018 | no |
| RssAnon ready MiB titan | 291.529 [287.742, 295.410] | 298.977 [294.699, 304.234] | 1.026 | no |
| RssAnon rest MiB europa | 2061.010 [2035.602, 2120.082] | 2046.131 [2025.824, 2133.457] | 0.993 | no |
| RssAnon rest MiB hyperion | 1895.168 [1827.297, 1935.531] | 1926.377 [1925.363, 1942.895] | 1.016 | no |
| RssAnon rest MiB titan | 1952.027 [1927.094, 1961.758] | 1960.957 [1910.309, 1975.605] | 1.005 | no |
| RssFile loaded MiB europa | 29.027 [28.934, 29.102] | 29.104 [29.039, 29.164] | 1.003 | no |
| RssFile loaded MiB hyperion | 33.924 [33.727, 34.945] | 33.844 [33.352, 33.965] | 0.998 | no |
| RssFile loaded MiB titan | 33.834 [33.766, 34.082] | 33.746 [33.395, 33.781] | 0.997 | no |
| RssFile ready MiB europa | 27.891 [27.809, 28.125] | 28.244 [28.195, 28.352] | 1.013 | yes |
| RssFile ready MiB hyperion | 33.289 [33.184, 34.512] | 33.092 [32.727, 33.121] | 0.994 | yes |
| RssFile ready MiB titan | 33.158 [33.059, 33.234] | 33.137 [32.703, 33.344] | 0.999 | no |
| RssFile rest MiB europa | 29.027 [28.934, 29.102] | 29.104 [29.039, 29.164] | 1.003 | no |
| RssFile rest MiB hyperion | 33.924 [33.727, 34.945] | 33.844 [33.352, 33.965] | 0.998 | no |
| RssFile rest MiB titan | 33.834 [33.766, 34.082] | 33.746 [33.395, 33.781] | 0.997 | no |
| VmRSS loaded MiB europa | 2090.105 [2061.441, 2149.289] | 2074.244 [2054.352, 2162.816] | 0.992 | no |
| VmRSS loaded MiB hyperion | 1929.217 [1861.852, 1974.969] | 1959.510 [1958.496, 1977.105] | 1.016 | no |
| VmRSS loaded MiB titan | 1986.715 [1964.375, 1997.000] | 1995.549 [1943.887, 2010.961] | 1.004 | no |
| VmRSS ready MiB europa | 338.029 [336.824, 339.852] | 339.723 [338.457, 340.410] | 1.005 | no |
| VmRSS ready MiB hyperion | 328.342 [320.805, 330.031] | 333.225 [326.574, 337.887] | 1.015 | no |
| VmRSS ready MiB titan | 324.703 [320.801, 328.613] | 331.857 [328.043, 337.449] | 1.022 | no |
| VmRSS rest MiB europa | 2090.061 [2064.535, 2149.137] | 2075.281 [2054.895, 2162.496] | 0.993 | no |
| VmRSS rest MiB hyperion | 1928.967 [1861.273, 1970.477] | 1960.283 [1959.203, 1976.246] | 1.016 | no |
| VmRSS rest MiB titan | 1985.799 [1960.984, 1995.840] | 1994.736 [1943.703, 2009.320] | 1.005 | no |
| compacting segments mean europa | 0.008 [0.004, 0.013] | 0.007 [0.004, 0.011] | 0.862 | no |
| compacting segments mean hyperion | 0.026 [0.026, 0.030] | 0.026 [0.022, 0.026] | 1.000 | no |
| compacting segments mean titan | 0.026 [0.013, 0.035] | 0.022 [0.009, 0.035] | 0.836 | no |
| compacting segments most europa | 1.000 [1.000, 1.000] | 1.000 [1.000, 1.000] | 1.000 | no |
| compacting segments most hyperion | 2.000 [1.000, 3.000] | 2.000 [2.000, 2.000] | 1.000 | no |
| compacting segments most titan | 1.500 [1.000, 2.000] | 2.000 [1.000, 2.000] | 1.333 | no |
| insert100 MiB written/s europa | 29.458 [29.312, 29.722] | 30.558 [30.352, 30.627] | 1.037 | yes |
| insert100 MiB written/s hyperion | 9.257 [8.526, 9.930] | 36.091 [35.954, 36.770] | 3.899 | yes |
| insert100 MiB written/s titan | 9.658 [9.600, 9.706] | 36.045 [35.795, 36.214] | 3.732 | yes |
| insert100 NVMe flushes/s europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 NVMe flushes/s hyperion | 518.946 [339.213, 698.077] | 0.315 [0.286, 0.319] | 0.001 | yes |
| insert100 NVMe flushes/s titan | 700.535 [699.460, 702.629] | 0.513 [0.480, 0.576] | 0.001 | yes |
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
| insert100 insert p50_ms | 9.627 [8.759, 10.463] | 1.712 [1.609, 1.746] | 0.178 | yes |
| insert100 insert p999_ms | 39.951 [37.695, 41.951] | 24.895 [20.863, 26.143] | 0.623 | yes |
| insert100 insert p99_ms | 19.255 [16.767, 21.775] | 3.102 [3.001, 3.149] | 0.161 | yes |
| insert100 insert per_sec | 2500.175 [2500.167, 2500.208] | 2500.033 [2500.000, 2500.042] | 1.000 | yes |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 2140.498 [2128.734, 2199.910] | 2158.975 [2128.383, 2192.297] | 1.009 | no |
| peak resident MiB hyperion | 2023.373 [1999.070, 2073.227] | 2044.742 [2021.191, 2065.023] | 1.011 | no |
| peak resident MiB titan | 2060.910 [2041.121, 2095.977] | 2066.604 [2004.387, 2097.438] | 1.003 | no |
| rw50 MiB written/s europa | 33.156 [32.926, 33.358] | 34.529 [34.412, 34.672] | 1.041 | yes |
| rw50 MiB written/s hyperion | 10.613 [9.903, 11.282] | 39.771 [39.632, 40.517] | 3.747 | yes |
| rw50 MiB written/s titan | 11.181 [11.102, 11.366] | 39.802 [39.355, 39.878] | 3.560 | yes |
| rw50 NVMe flushes/s europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 NVMe flushes/s hyperion | 518.696 [341.656, 694.930] | 0.294 [0.286, 0.313] | 0.001 | yes |
| rw50 NVMe flushes/s titan | 699.383 [693.137, 702.032] | 0.473 [0.454, 0.496] | 0.001 | yes |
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
| rw50 insert p50_ms | 9.691 [8.815, 10.551] | 1.457 [1.444, 1.464] | 0.150 | yes |
| rw50 insert p999_ms | 39.199 [32.239, 40.959] | 24.431 [20.639, 25.167] | 0.623 | yes |
| rw50 insert p99_ms | 19.455 [16.783, 21.823] | 3.069 [3.039, 3.119] | 0.158 | yes |
| rw50 insert per_sec | 2900.204 [2900.158, 2900.233] | 2899.996 [2899.983, 2900.008] | 1.000 | yes |
| rw50 read p50_ms | 0.894 [0.878, 0.913] | 0.810 [0.800, 0.816] | 0.907 | yes |
| rw50 read p999_ms | 14.335 [13.391, 14.887] | 15.835 [15.071, 16.815] | 1.105 | yes |
| rw50 read p99_ms | 2.113 [2.085, 2.141] | 2.122 [2.111, 2.131] | 1.004 | no |
| rw50 read per_sec | 2900.012 [2899.992, 2900.042] | 2900.000 [2899.983, 2900.025] | 1.000 | no |
| wal appends a sync europa | 0.553 [0.548, 0.558] | 0.526 [0.526, 0.531] | 0.951 | yes |
| wal appends a sync hyperion | 5.221 [3.746, 6.726] | 0.624 [0.610, 0.625] | 0.120 | yes |
| wal appends a sync titan | 3.726 [3.706, 3.785] | 0.625 [0.622, 0.631] | 0.168 | yes |
| wal ms a batch written and synced europa | 0.128 [0.128, 0.129] | 0.128 [0.128, 0.133] | 1.000 | no |
| wal ms a batch written and synced hyperion | 8.623 [5.064, 12.269] | 0.232 [0.217, 0.238] | 0.027 | yes |
| wal ms a batch written and synced titan | 5.028 [4.997, 5.044] | 0.235 [0.232, 0.241] | 0.047 | yes |
| wal segments mean europa | 22.910 [22.895, 22.945] | 22.979 [22.954, 23.000] | 1.003 | yes |
| wal segments mean hyperion | 22.407 [22.343, 22.452] | 22.490 [22.465, 22.504] | 1.004 | yes |
| wal segments mean titan | 22.440 [22.348, 22.454] | 22.454 [22.447, 22.496] | 1.001 | no |
| wal segments most europa | 42.000 [42.000, 42.000] | 42.000 [42.000, 42.000] | 1.000 | no |
| wal segments most hyperion | 40.000 [40.000, 40.000] | 40.000 [40.000, 40.000] | 1.000 | no |
| wal segments most titan | 40.000 [40.000, 40.000] | 40.000 [40.000, 40.000] | 1.000 | no |
| wal syncs/s europa | 4659.804 [4645.784, 4678.821] | 4808.253 [4763.854, 4819.746] | 1.032 | yes |
| wal syncs/s hyperion | 526.454 [349.965, 701.938] | 4256.014 [4225.579, 4315.511] | 8.084 | yes |
| wal syncs/s titan | 705.925 [703.938, 709.917] | 4237.951 [4215.444, 4244.525] | 6.003 | yes |
