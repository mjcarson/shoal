side side A: 7a3c3559 docs(scans): O219's lab predictions and its traced cell, before any round; node e07d18087c4f4313; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 7a3c3559 docs(scans): O219's lab predictions and its traced cell, before any round; node e07d18087c4f4313; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 758.000 [732.000, 808.000] | 765.000 [746.000, 808.000] | 1.009 | no |
| AnonHugePages loaded MiB hyperion | 643.000 [630.000, 650.000] | 719.000 [698.000, 740.000] | 1.118 | yes |
| AnonHugePages loaded MiB titan | 639.000 [628.000, 666.000] | 721.000 [700.000, 734.000] | 1.128 | yes |
| AnonHugePages ready MiB europa | 280.000 [274.000, 284.000] | 277.000 [272.000, 294.000] | 0.989 | no |
| AnonHugePages ready MiB hyperion | 270.000 [264.000, 274.000] | 280.000 [276.000, 288.000] | 1.037 | yes |
| AnonHugePages ready MiB titan | 286.000 [282.000, 294.000] | 284.000 [282.000, 296.000] | 0.993 | no |
| AnonHugePages rest MiB europa | 845.000 [810.000, 884.000] | 851.000 [832.000, 886.000] | 1.007 | no |
| AnonHugePages rest MiB hyperion | 739.000 [726.000, 744.000] | 814.000 [794.000, 834.000] | 1.101 | yes |
| AnonHugePages rest MiB titan | 734.000 [724.000, 762.000] | 816.000 [794.000, 830.000] | 1.112 | yes |
| RssAnon loaded MiB europa | 1840.045 [1764.461, 1890.973] | 1894.707 [1856.926, 1959.969] | 1.030 | no |
| RssAnon loaded MiB hyperion | 1566.367 [1547.352, 1595.012] | 1747.807 [1732.777, 1770.043] | 1.116 | yes |
| RssAnon loaded MiB titan | 1561.871 [1559.199, 1571.145] | 1747.344 [1731.785, 1765.332] | 1.119 | yes |
| RssAnon ready MiB europa | 304.402 [302.949, 304.828] | 304.064 [299.332, 312.246] | 0.999 | no |
| RssAnon ready MiB hyperion | 295.242 [289.297, 297.836] | 304.623 [298.762, 308.293] | 1.032 | yes |
| RssAnon ready MiB titan | 312.596 [303.371, 314.707] | 312.020 [309.793, 315.102] | 0.998 | no |
| RssAnon rest MiB europa | 1840.174 [1764.676, 1891.160] | 1892.277 [1856.301, 1954.285] | 1.028 | no |
| RssAnon rest MiB hyperion | 1569.951 [1549.797, 1598.047] | 1750.109 [1734.938, 1774.172] | 1.115 | yes |
| RssAnon rest MiB titan | 1565.520 [1561.652, 1573.348] | 1749.811 [1735.785, 1767.148] | 1.118 | yes |
| RssFile loaded MiB europa | 23.936 [23.859, 24.031] | 23.924 [23.625, 24.148] | 1.000 | no |
| RssFile loaded MiB hyperion | 25.371 [24.395, 26.641] | 25.406 [25.309, 26.387] | 1.001 | no |
| RssFile loaded MiB titan | 25.379 [25.309, 26.555] | 25.402 [25.324, 26.375] | 1.001 | no |
| RssFile ready MiB europa | 23.273 [23.172, 23.355] | 23.328 [23.125, 23.340] | 1.002 | no |
| RssFile ready MiB hyperion | 25.037 [24.840, 26.262] | 25.076 [24.879, 25.777] | 1.002 | no |
| RssFile ready MiB titan | 25.088 [24.879, 25.883] | 25.113 [24.895, 25.574] | 1.001 | no |
| RssFile rest MiB europa | 23.936 [23.859, 24.031] | 23.924 [23.625, 24.148] | 1.000 | no |
| RssFile rest MiB hyperion | 25.371 [24.395, 26.641] | 25.406 [25.309, 26.387] | 1.001 | no |
| RssFile rest MiB titan | 25.379 [25.309, 26.555] | 25.402 [25.324, 26.375] | 1.001 | no |
| VmRSS loaded MiB europa | 1863.965 [1788.492, 1914.863] | 1918.430 [1880.953, 1984.117] | 1.029 | no |
| VmRSS loaded MiB hyperion | 1592.355 [1572.758, 1619.406] | 1773.723 [1758.145, 1795.352] | 1.114 | yes |
| VmRSS loaded MiB titan | 1587.867 [1584.520, 1596.453] | 1773.193 [1757.152, 1790.770] | 1.117 | yes |
| VmRSS ready MiB europa | 327.689 [326.277, 328.000] | 327.393 [322.672, 335.371] | 0.999 | no |
| VmRSS ready MiB hyperion | 320.143 [314.410, 324.098] | 330.010 [323.918, 333.172] | 1.031 | no |
| VmRSS ready MiB titan | 337.684 [328.250, 340.590] | 337.381 [334.688, 340.180] | 0.999 | no |
| VmRSS rest MiB europa | 1864.094 [1788.707, 1915.051] | 1916.000 [1880.328, 1978.434] | 1.028 | no |
| VmRSS rest MiB hyperion | 1595.939 [1575.203, 1622.441] | 1776.025 [1760.305, 1799.480] | 1.113 | yes |
| VmRSS rest MiB titan | 1591.516 [1586.973, 1598.656] | 1775.660 [1761.152, 1792.586] | 1.116 | yes |
| compacting segments mean europa | 0.007 [0.002, 0.019] | 0.016 [0.009, 0.019] | 2.145 | no |
| compacting segments mean hyperion | 0.049 [0.034, 0.055] | 0.055 [0.038, 0.059] | 1.133 | no |
| compacting segments mean titan | 0.042 [0.038, 0.051] | 0.047 [0.038, 0.051] | 1.097 | no |
| compacting segments most europa | 1.500 [1.000, 2.000] | 2.000 [1.000, 2.000] | 1.333 | no |
| compacting segments most hyperion | 2.000 [2.000, 3.000] | 2.000 [2.000, 3.000] | 1.000 | no |
| compacting segments most titan | 2.000 [2.000, 2.000] | 2.000 [2.000, 2.000] | 1.000 | no |
| insert100 MiB written/s europa | 25.453 [25.257, 25.774] | 25.674 [25.520, 25.782] | 1.009 | no |
| insert100 MiB written/s hyperion | 8.425 [8.300, 8.506] | 8.397 [8.330, 8.494] | 0.997 | no |
| insert100 MiB written/s titan | 8.431 [8.333, 8.603] | 8.368 [8.304, 8.665] | 0.993 | no |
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
| insert100 insert p50_ms | 17.535 [17.375, 17.615] | 17.439 [17.279, 17.759] | 0.995 | no |
| insert100 insert p999_ms | 40.751 [40.127, 41.887] | 41.887 [40.959, 45.055] | 1.028 | no |
| insert100 insert p99_ms | 32.991 [32.463, 33.535] | 33.119 [32.687, 33.471] | 1.004 | no |
| insert100 insert per_sec | 1751.775 [1738.433, 1774.067] | 1755.792 [1724.883, 1778.508] | 1.002 | no |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 2053.691 [2043.785, 2069.305] | 2151.178 [2098.738, 2159.109] | 1.047 | yes |
| peak resident MiB hyperion | 1787.043 [1741.656, 1830.566] | 1911.262 [1885.984, 1917.418] | 1.070 | yes |
| peak resident MiB titan | 1785.627 [1767.656, 1806.184] | 1880.371 [1862.266, 1908.277] | 1.053 | yes |
| rw50 MiB written/s europa | 27.518 [27.502, 27.526] | 27.579 [27.497, 27.643] | 1.002 | no |
| rw50 MiB written/s hyperion | 8.169 [8.140, 8.251] | 8.197 [8.182, 8.267] | 1.004 | no |
| rw50 MiB written/s titan | 8.285 [8.154, 8.353] | 8.301 [8.174, 8.415] | 1.002 | no |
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
| rw50 insert p50_ms | 17.399 [17.279, 17.519] | 17.335 [17.199, 17.375] | 0.996 | no |
| rw50 insert p999_ms | 39.935 [39.295, 42.367] | 39.215 [39.039, 40.095] | 0.982 | no |
| rw50 insert p99_ms | 32.415 [32.159, 32.863] | 32.023 [31.935, 32.095] | 0.988 | yes |
| rw50 insert per_sec | 1744.125 [1727.142, 1757.883] | 1751.217 [1746.333, 1761.458] | 1.004 | no |
| rw50 read p50_ms | 0.235 [0.234, 0.236] | 0.234 [0.233, 0.237] | 0.998 | no |
| rw50 read p999_ms | 1.292 [1.233, 1.327] | 1.357 [1.242, 1.397] | 1.050 | no |
| rw50 read p99_ms | 0.754 [0.744, 0.788] | 0.790 [0.738, 0.822] | 1.047 | no |
| rw50 read per_sec | 1745.642 [1728.150, 1758.508] | 1752.525 [1747.442, 1762.325] | 1.004 | no |
| wal appends a sync europa | 0.584 [0.581, 0.589] | 0.581 [0.577, 0.590] | 0.995 | no |
| wal appends a sync hyperion | 5.020 [4.925, 5.033] | 5.011 [4.968, 5.038] | 0.998 | no |
| wal appends a sync titan | 5.045 [5.004, 5.074] | 5.020 [4.989, 5.076] | 0.995 | no |
| wal ms a batch written and synced europa | 0.137 [0.135, 0.139] | 0.136 [0.134, 0.138] | 0.997 | no |
| wal ms a batch written and synced hyperion | 12.049 [11.968, 12.087] | 12.101 [12.072, 12.113] | 1.004 | no |
| wal ms a batch written and synced titan | 12.095 [12.060, 12.179] | 12.072 [12.003, 12.138] | 0.998 | no |
| wal segments mean europa | 22.305 [22.269, 22.487] | 22.278 [22.213, 22.409] | 0.999 | no |
| wal segments mean hyperion | 21.701 [21.638, 21.814] | 21.660 [21.640, 21.780] | 0.998 | no |
| wal segments mean titan | 21.716 [21.655, 21.839] | 21.688 [21.644, 21.784] | 0.999 | no |
| wal segments most europa | 36.000 [36.000, 36.000] | 36.000 [36.000, 36.000] | 1.000 | no |
| wal segments most hyperion | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal segments most titan | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal syncs/s europa | 3098.861 [3081.903, 3117.856] | 3109.880 [3081.899, 3139.848] | 1.004 | no |
| wal syncs/s hyperion | 354.467 [353.960, 355.972] | 353.965 [353.956, 353.970] | 0.999 | no |
| wal syncs/s titan | 352.968 [349.976, 355.966] | 353.970 [349.968, 355.968] | 1.003 | no |
