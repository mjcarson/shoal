side side A: 63329833 docs(scans): O219 priced per call and per unit, in process, and the second cell's predictions; node 8930c0b09855bbf1; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 63329833 docs(scans): O219 priced per call and per unit, in process, and the second cell's predictions; node 8930c0b09855bbf1; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 763.000 [730.000, 804.000] | 822.000 [748.000, 920.000] | 1.077 | no |
| AnonHugePages loaded MiB hyperion | 645.000 [594.000, 646.000] | 725.000 [716.000, 734.000] | 1.124 | yes |
| AnonHugePages loaded MiB titan | 647.000 [646.000, 648.000] | 733.000 [698.000, 766.000] | 1.133 | yes |
| AnonHugePages ready MiB europa | 282.000 [276.000, 294.000] | 278.000 [274.000, 282.000] | 0.986 | no |
| AnonHugePages ready MiB hyperion | 274.000 [270.000, 278.000] | 278.000 [270.000, 284.000] | 1.015 | no |
| AnonHugePages ready MiB titan | 286.000 [282.000, 288.000] | 289.000 [286.000, 296.000] | 1.010 | no |
| AnonHugePages rest MiB europa | 849.000 [812.000, 892.000] | 904.000 [832.000, 980.000] | 1.065 | no |
| AnonHugePages rest MiB hyperion | 740.000 [690.000, 742.000] | 821.000 [812.000, 830.000] | 1.109 | yes |
| AnonHugePages rest MiB titan | 743.000 [742.000, 744.000] | 829.000 [794.000, 862.000] | 1.116 | yes |
| RssAnon loaded MiB europa | 1837.588 [1778.934, 1846.363] | 1886.170 [1871.168, 1987.738] | 1.026 | yes |
| RssAnon loaded MiB hyperion | 1558.643 [1546.676, 1582.914] | 1774.395 [1753.391, 1788.125] | 1.138 | yes |
| RssAnon loaded MiB titan | 1557.586 [1545.797, 1572.535] | 1766.730 [1739.109, 1777.500] | 1.134 | yes |
| RssAnon ready MiB europa | 305.508 [303.195, 312.027] | 302.725 [302.227, 304.570] | 0.991 | no |
| RssAnon ready MiB hyperion | 298.818 [295.672, 303.227] | 301.289 [299.348, 305.285] | 1.008 | no |
| RssAnon ready MiB titan | 310.098 [307.156, 311.293] | 312.281 [303.969, 316.453] | 1.007 | no |
| RssAnon rest MiB europa | 1837.641 [1779.207, 1846.488] | 1883.240 [1871.184, 1966.055] | 1.025 | yes |
| RssAnon rest MiB hyperion | 1561.037 [1548.754, 1585.734] | 1777.400 [1756.223, 1790.492] | 1.139 | yes |
| RssAnon rest MiB titan | 1561.701 [1552.270, 1575.258] | 1768.660 [1741.676, 1780.832] | 1.133 | yes |
| RssFile loaded MiB europa | 23.898 [23.812, 24.023] | 23.984 [23.824, 24.133] | 1.004 | no |
| RssFile loaded MiB hyperion | 25.381 [24.242, 25.414] | 25.396 [25.316, 25.418] | 1.001 | no |
| RssFile loaded MiB titan | 25.920 [25.410, 26.457] | 25.422 [25.367, 26.074] | 0.981 | no |
| RssFile ready MiB europa | 23.242 [23.125, 23.398] | 23.363 [23.191, 23.445] | 1.005 | no |
| RssFile ready MiB hyperion | 25.086 [24.988, 25.840] | 25.209 [25.020, 25.230] | 1.005 | no |
| RssFile ready MiB titan | 25.586 [25.203, 25.969] | 25.135 [25.070, 25.574] | 0.982 | no |
| RssFile rest MiB europa | 23.898 [23.812, 24.023] | 23.984 [23.824, 24.133] | 1.004 | no |
| RssFile rest MiB hyperion | 25.381 [24.242, 25.414] | 25.396 [25.316, 25.418] | 1.001 | no |
| RssFile rest MiB titan | 25.877 [24.809, 26.457] | 25.391 [25.055, 26.074] | 0.981 | no |
| VmRSS loaded MiB europa | 1861.449 [1802.820, 1870.387] | 1910.154 [1894.992, 2011.871] | 1.026 | yes |
| VmRSS loaded MiB hyperion | 1583.471 [1572.027, 1608.324] | 1799.803 [1778.785, 1813.441] | 1.137 | yes |
| VmRSS loaded MiB titan | 1583.463 [1572.254, 1598.031] | 1792.475 [1764.539, 1802.867] | 1.132 | yes |
| VmRSS ready MiB europa | 328.682 [326.457, 335.426] | 326.109 [325.629, 327.762] | 0.992 | no |
| VmRSS ready MiB hyperion | 323.836 [320.797, 329.066] | 326.414 [324.559, 330.492] | 1.008 | no |
| VmRSS ready MiB titan | 335.674 [332.379, 337.262] | 337.381 [329.109, 342.027] | 1.005 | no |
| VmRSS rest MiB europa | 1861.502 [1803.094, 1870.512] | 1907.225 [1895.008, 1990.188] | 1.025 | yes |
| VmRSS rest MiB hyperion | 1585.865 [1574.105, 1611.145] | 1802.809 [1781.617, 1815.809] | 1.137 | yes |
| VmRSS rest MiB titan | 1587.578 [1578.727, 1600.066] | 1794.404 [1766.730, 1806.199] | 1.130 | yes |
| compacting segments mean europa | 0.012 [0.006, 0.017] | 0.012 [0.009, 0.021] | 0.999 | no |
| compacting segments mean hyperion | 0.057 [0.047, 0.081] | 0.051 [0.038, 0.060] | 0.889 | no |
| compacting segments mean titan | 0.057 [0.051, 0.085] | 0.064 [0.059, 0.072] | 1.116 | no |
| compacting segments most europa | 2.000 [1.000, 3.000] | 2.000 [2.000, 3.000] | 1.000 | no |
| compacting segments most hyperion | 2.500 [2.000, 4.000] | 2.000 [2.000, 2.000] | 0.800 | no |
| compacting segments most titan | 2.500 [2.000, 4.000] | 2.000 [2.000, 3.000] | 0.800 | no |
| insert100 MiB written/s europa | 25.313 [25.152, 25.398] | 25.813 [25.328, 25.983] | 1.020 | no |
| insert100 MiB written/s hyperion | 8.486 [8.336, 8.605] | 8.449 [8.411, 8.495] | 0.996 | no |
| insert100 MiB written/s titan | 8.429 [8.378, 8.467] | 8.485 [8.460, 8.491] | 1.007 | no |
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
| insert100 insert p50_ms | 17.383 [17.359, 17.567] | 17.503 [17.231, 17.615] | 1.007 | no |
| insert100 insert p999_ms | 41.103 [40.671, 41.503] | 40.831 [39.135, 41.631] | 0.993 | no |
| insert100 insert p99_ms | 32.847 [32.575, 33.215] | 32.439 [32.095, 33.343] | 0.988 | no |
| insert100 insert per_sec | 1763.763 [1748.517, 1772.017] | 1758.250 [1746.400, 1791.792] | 0.997 | no |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 2050.207 [2030.562, 2078.543] | 2157.762 [2137.172, 2163.922] | 1.052 | yes |
| peak resident MiB hyperion | 1778.273 [1739.895, 1807.039] | 1899.564 [1887.609, 1931.434] | 1.068 | yes |
| peak resident MiB titan | 1750.861 [1724.465, 1780.773] | 1899.807 [1884.844, 1920.762] | 1.085 | yes |
| rw50 MiB written/s europa | 27.332 [27.032, 27.820] | 27.686 [27.477, 27.935] | 1.013 | no |
| rw50 MiB written/s hyperion | 8.292 [8.189, 8.445] | 8.248 [8.240, 8.322] | 0.995 | no |
| rw50 MiB written/s titan | 8.199 [8.184, 8.256] | 8.250 [8.212, 8.283] | 1.006 | no |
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
| rw50 insert p50_ms | 17.199 [17.183, 17.343] | 17.215 [17.087, 17.359] | 1.001 | no |
| rw50 insert p999_ms | 39.439 [39.103, 39.647] | 38.575 [38.559, 39.551] | 0.978 | no |
| rw50 insert p99_ms | 32.087 [31.759, 32.255] | 31.631 [31.119, 32.207] | 0.986 | no |
| rw50 insert per_sec | 1762.488 [1748.300, 1765.175] | 1765.975 [1751.900, 1781.308] | 1.002 | no |
| rw50 read p50_ms | 0.235 [0.235, 0.236] | 0.236 [0.234, 0.237] | 1.002 | no |
| rw50 read p999_ms | 1.333 [1.274, 1.340] | 1.295 [1.268, 1.349] | 0.971 | no |
| rw50 read p99_ms | 0.752 [0.739, 0.788] | 0.773 [0.746, 0.803] | 1.029 | no |
| rw50 read per_sec | 1763.296 [1749.167, 1766.250] | 1766.408 [1753.175, 1781.817] | 1.002 | no |
| wal appends a sync europa | 0.587 [0.577, 0.593] | 0.578 [0.574, 0.585] | 0.984 | no |
| wal appends a sync hyperion | 5.030 [5.009, 5.040] | 4.997 [4.979, 5.018] | 0.994 | no |
| wal appends a sync titan | 5.014 [4.979, 5.039] | 5.039 [5.018, 5.055] | 1.005 | no |
| wal ms a batch written and synced europa | 0.136 [0.133, 0.140] | 0.134 [0.132, 0.136] | 0.981 | no |
| wal ms a batch written and synced hyperion | 12.103 [12.060, 12.152] | 12.095 [12.001, 12.139] | 0.999 | no |
| wal ms a batch written and synced titan | 12.025 [11.968, 12.072] | 12.092 [12.047, 12.147] | 1.006 | no |
| wal segments mean europa | 22.362 [22.279, 22.403] | 22.407 [22.360, 22.467] | 1.002 | no |
| wal segments mean hyperion | 21.725 [21.648, 21.762] | 21.769 [21.719, 21.804] | 1.002 | no |
| wal segments mean titan | 21.748 [21.674, 21.800] | 21.803 [21.749, 21.843] | 1.003 | no |
| wal segments most europa | 36.000 [36.000, 36.000] | 36.000 [36.000, 36.000] | 1.000 | no |
| wal segments most hyperion | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal segments most titan | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal syncs/s europa | 3092.812 [3067.955, 3143.806] | 3155.814 [3105.898, 3189.850] | 1.020 | no |
| wal syncs/s hyperion | 352.970 [351.969, 353.972] | 353.467 [351.964, 355.966] | 1.001 | no |
| wal syncs/s titan | 354.969 [353.960, 355.969] | 353.965 [351.963, 353.970] | 0.997 | no |