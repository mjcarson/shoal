side side A: fb4db4d6 feat(bench): F170, a table arm offered at a rate; node c50524bd4a6b05ba; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]
side side B: fb4db4d6 feat(bench): F170, a table arm offered at a rate; node c50524bd4a6b05ba; env []; wal [buffered]; segment [default]; iowq [default]; poll [4]; waldev [with the archives]
side side C: fb4db4d6 feat(bench): F170, a table arm offered at a rate; node c50524bd4a6b05ba; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [null]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 1204.000 [1040.000, 1248.000] | 1231.000 [1180.000, 1284.000] | 1.022 | no |
| AnonHugePages loaded MiB hyperion | 1002.000 [942.000, 1026.000] | 944.000 [868.000, 1032.000] | 0.942 | no |
| AnonHugePages loaded MiB titan | 1004.000 [934.000, 1054.000] | 995.000 [958.000, 1044.000] | 0.991 | no |
| AnonHugePages ready MiB europa | 270.000 [258.000, 274.000] | 276.000 [272.000, 278.000] | 1.022 | no |
| AnonHugePages ready MiB hyperion | 265.000 [248.000, 274.000] | 266.000 [252.000, 268.000] | 1.004 | no |
| AnonHugePages ready MiB titan | 263.000 [254.000, 276.000] | 266.000 [260.000, 272.000] | 1.011 | no |
| AnonHugePages rest MiB europa | 1285.000 [1122.000, 1332.000] | 1322.000 [1268.000, 1358.000] | 1.029 | no |
| AnonHugePages rest MiB hyperion | 1086.000 [1028.000, 1106.000] | 1030.000 [954.000, 1118.000] | 0.948 | no |
| AnonHugePages rest MiB titan | 1094.000 [1030.000, 1142.000] | 1083.000 [1044.000, 1128.000] | 0.990 | no |
| RssAnon loaded MiB europa | 2044.529 [1958.066, 2092.504] | 2061.055 [2032.508, 2120.234] | 1.008 | no |
| RssAnon loaded MiB hyperion | 1920.986 [1902.621, 1922.984] | 1895.418 [1827.875, 1940.023] | 0.987 | no |
| RssAnon loaded MiB titan | 1923.957 [1872.613, 1961.645] | 1952.943 [1930.484, 1962.918] | 1.015 | no |
| RssAnon ready MiB europa | 308.773 [306.383, 310.859] | 310.139 [308.699, 312.043] | 1.004 | no |
| RssAnon ready MiB hyperion | 294.117 [286.883, 298.902] | 295.105 [286.293, 296.742] | 1.003 | no |
| RssAnon ready MiB titan | 289.422 [283.133, 296.223] | 291.529 [287.742, 295.410] | 1.007 | no |
| RssAnon rest MiB europa | 2045.082 [1959.039, 2092.422] | 2061.010 [2035.602, 2120.082] | 1.008 | no |
| RssAnon rest MiB hyperion | 1920.221 [1902.988, 1922.605] | 1895.168 [1827.297, 1935.531] | 0.987 | no |
| RssAnon rest MiB titan | 1923.377 [1873.438, 1959.879] | 1952.027 [1927.094, 1961.758] | 1.015 | no |
| RssFile loaded MiB europa | 29.025 [28.914, 29.082] | 29.027 [28.934, 29.102] | 1.000 | no |
| RssFile loaded MiB hyperion | 33.693 [33.652, 33.855] | 33.924 [33.727, 34.945] | 1.007 | no |
| RssFile loaded MiB titan | 33.770 [33.625, 33.844] | 33.834 [33.766, 34.082] | 1.002 | no |
| RssFile ready MiB europa | 28.025 [27.727, 28.145] | 27.891 [27.809, 28.125] | 0.995 | no |
| RssFile ready MiB hyperion | 33.195 [32.945, 33.316] | 33.289 [33.184, 34.512] | 1.003 | no |
| RssFile ready MiB titan | 33.225 [32.902, 33.457] | 33.158 [33.059, 33.234] | 0.998 | no |
| RssFile rest MiB europa | 29.025 [28.914, 29.082] | 29.027 [28.934, 29.102] | 1.000 | no |
| RssFile rest MiB hyperion | 33.693 [33.652, 33.855] | 33.924 [33.727, 34.945] | 1.007 | no |
| RssFile rest MiB titan | 33.770 [33.625, 33.844] | 33.834 [33.766, 34.082] | 1.002 | no |
| VmRSS loaded MiB europa | 2073.527 [1987.105, 2121.516] | 2090.105 [2061.441, 2149.289] | 1.008 | no |
| VmRSS loaded MiB hyperion | 1954.643 [1936.477, 1956.711] | 1929.217 [1861.852, 1974.969] | 0.987 | no |
| VmRSS loaded MiB titan | 1957.691 [1906.352, 1995.445] | 1986.715 [1964.375, 1997.000] | 1.015 | no |
| VmRSS ready MiB europa | 336.803 [334.109, 338.996] | 338.029 [336.824, 339.852] | 1.004 | no |
| VmRSS ready MiB hyperion | 327.420 [319.984, 331.848] | 328.342 [320.805, 330.031] | 1.003 | no |
| VmRSS ready MiB titan | 322.449 [316.590, 329.520] | 324.703 [320.801, 328.613] | 1.007 | no |
| VmRSS rest MiB europa | 2074.080 [1988.078, 2121.434] | 2090.061 [2064.535, 2149.137] | 1.008 | no |
| VmRSS rest MiB hyperion | 1953.877 [1936.844, 1956.332] | 1928.967 [1861.273, 1970.477] | 0.987 | no |
| VmRSS rest MiB titan | 1957.199 [1907.176, 1993.504] | 1985.799 [1960.984, 1995.840] | 1.015 | no |
| compacting segments mean europa | 0.004 [0.002, 0.009] | 0.008 [0.004, 0.013] | 1.750 | no |
| compacting segments mean hyperion | 0.030 [0.026, 0.039] | 0.026 [0.026, 0.030] | 0.857 | no |
| compacting segments mean titan | 0.028 [0.022, 0.043] | 0.026 [0.013, 0.035] | 0.925 | no |
| compacting segments most europa | 1.000 [1.000, 1.000] | 1.000 [1.000, 1.000] | 1.000 | no |
| compacting segments most hyperion | 2.500 [1.000, 3.000] | 2.000 [1.000, 3.000] | 0.800 | no |
| compacting segments most titan | 2.000 [1.000, 2.000] | 1.500 [1.000, 2.000] | 0.750 | no |
| insert100 MiB written/s europa | 29.477 [28.934, 29.639] | 29.458 [29.312, 29.722] | 0.999 | no |
| insert100 MiB written/s hyperion | 9.085 [8.533, 9.834] | 9.257 [8.526, 9.930] | 1.019 | no |
| insert100 MiB written/s titan | 9.864 [9.826, 9.966] | 9.658 [9.600, 9.706] | 0.979 | yes |
| insert100 NVMe flushes/s europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 NVMe flushes/s hyperion | 488.192 [341.887, 697.263] | 518.946 [339.213, 698.077] | 1.063 | no |
| insert100 NVMe flushes/s titan | 698.083 [695.908, 701.715] | 700.535 [699.460, 702.629] | 1.004 | no |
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
| insert100 insert p50_ms | 9.819 [8.903, 10.487] | 9.627 [8.759, 10.463] | 0.980 | no |
| insert100 insert p999_ms | 39.807 [35.711, 40.031] | 39.951 [37.695, 41.951] | 1.004 | no |
| insert100 insert p99_ms | 20.191 [17.071, 21.823] | 19.255 [16.767, 21.775] | 0.954 | no |
| insert100 insert per_sec | 2500.162 [2500.150, 2500.175] | 2500.175 [2500.167, 2500.208] | 1.000 | no |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 2102.834 [2087.180, 2123.172] | 2140.498 [2128.734, 2199.910] | 1.018 | yes |
| peak resident MiB hyperion | 2066.580 [2025.582, 2072.906] | 2023.373 [1999.070, 2073.227] | 0.979 | no |
| peak resident MiB titan | 2045.469 [1986.297, 2108.066] | 2060.910 [2041.121, 2095.977] | 1.008 | no |
| rw50 MiB written/s europa | 32.995 [32.266, 33.411] | 33.156 [32.926, 33.358] | 1.005 | no |
| rw50 MiB written/s hyperion | 10.604 [10.023, 11.237] | 10.613 [9.903, 11.282] | 1.001 | no |
| rw50 MiB written/s titan | 11.313 [11.019, 11.524] | 11.181 [11.102, 11.366] | 0.988 | no |
| rw50 NVMe flushes/s europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| rw50 NVMe flushes/s hyperion | 519.550 [340.980, 694.940] | 518.696 [341.656, 694.930] | 0.998 | no |
| rw50 NVMe flushes/s titan | 695.794 [694.154, 701.950] | 699.383 [693.137, 702.032] | 1.005 | no |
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
| rw50 insert p50_ms | 9.667 [8.855, 10.511] | 9.691 [8.815, 10.551] | 1.002 | no |
| rw50 insert p999_ms | 34.783 [34.239, 40.127] | 39.199 [32.239, 40.959] | 1.127 | no |
| rw50 insert p99_ms | 19.671 [17.007, 21.887] | 19.455 [16.783, 21.823] | 0.989 | no |
| rw50 insert per_sec | 2900.208 [2900.167, 2900.283] | 2900.204 [2900.158, 2900.233] | 1.000 | no |
| rw50 read p50_ms | 0.902 [0.888, 0.916] | 0.894 [0.878, 0.913] | 0.991 | no |
| rw50 read p999_ms | 14.335 [13.527, 16.287] | 14.335 [13.391, 14.887] | 1.000 | no |
| rw50 read p99_ms | 2.109 [2.101, 2.131] | 2.113 [2.085, 2.141] | 1.002 | no |
| rw50 read per_sec | 2900.012 [2899.992, 2900.017] | 2900.012 [2899.992, 2900.042] | 1.000 | no |
| wal appends a sync europa | 0.556 [0.550, 0.570] | 0.553 [0.548, 0.558] | 0.995 | no |
| wal appends a sync hyperion | 5.221 [3.833, 6.576] | 5.221 [3.746, 6.726] | 1.000 | no |
| wal appends a sync titan | 3.761 [3.756, 3.776] | 3.726 [3.706, 3.785] | 0.990 | no |
| wal ms a batch written and synced europa | 0.130 [0.129, 0.135] | 0.128 [0.128, 0.129] | 0.985 | no |
| wal ms a batch written and synced hyperion | 8.018 [5.054, 12.168] | 8.623 [5.064, 12.269] | 1.076 | no |
| wal ms a batch written and synced titan | 5.033 [5.021, 5.066] | 5.028 [4.997, 5.044] | 0.999 | no |
| wal segments mean europa | 22.900 [22.895, 22.943] | 22.910 [22.895, 22.945] | 1.000 | no |
| wal segments mean hyperion | 22.380 [22.351, 22.450] | 22.407 [22.343, 22.452] | 1.001 | no |
| wal segments mean titan | 22.389 [22.357, 22.448] | 22.440 [22.348, 22.454] | 1.002 | no |
| wal segments most europa | 42.000 [42.000, 42.000] | 42.000 [42.000, 42.000] | 1.000 | no |
| wal segments most hyperion | 40.000 [40.000, 40.000] | 40.000 [40.000, 40.000] | 1.000 | no |
| wal segments most titan | 40.000 [40.000, 40.000] | 40.000 [40.000, 40.000] | 1.000 | no |
| wal syncs/s europa | 4649.813 [4596.763, 4666.815] | 4659.804 [4645.784, 4678.821] | 1.002 | no |
| wal syncs/s hyperion | 541.444 [351.960, 703.927] | 526.454 [349.965, 701.938] | 0.972 | no |
| wal syncs/s titan | 705.912 [701.921, 705.925] | 705.925 [703.938, 709.917] | 1.000 | no |
