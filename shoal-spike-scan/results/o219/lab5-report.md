side side A: dbdf32d3 perf(scans): O219 owed purges paid in steps before evicting, and the fifth cell's predictions; node d5cf87ef79cc7b13; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: dbdf32d3 perf(scans): O219 owed purges paid in steps before evicting, and the fifth cell's predictions; node d5cf87ef79cc7b13; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 769.000 [750.000, 816.000] | 786.000 [702.000, 812.000] | 1.022 | no |
| AnonHugePages loaded MiB hyperion | 643.000 [624.000, 650.000] | 675.000 [658.000, 718.000] | 1.050 | yes |
| AnonHugePages loaded MiB titan | 642.000 [622.000, 648.000] | 692.000 [670.000, 720.000] | 1.078 | yes |
| AnonHugePages ready MiB europa | 289.000 [282.000, 296.000] | 280.000 [276.000, 282.000] | 0.969 | no |
| AnonHugePages ready MiB hyperion | 274.000 [268.000, 284.000] | 278.000 [272.000, 284.000] | 1.015 | no |
| AnonHugePages ready MiB titan | 285.000 [276.000, 292.000] | 283.000 [280.000, 294.000] | 0.993 | no |
| AnonHugePages rest MiB europa | 848.000 [834.000, 886.000] | 835.000 [782.000, 884.000] | 0.985 | no |
| AnonHugePages rest MiB hyperion | 737.000 [720.000, 746.000] | 769.000 [750.000, 814.000] | 1.043 | yes |
| AnonHugePages rest MiB titan | 738.000 [716.000, 740.000] | 787.000 [764.000, 814.000] | 1.066 | yes |
| RssAnon loaded MiB europa | 1848.158 [1791.297, 1910.891] | 1886.787 [1851.152, 1917.094] | 1.021 | no |
| RssAnon loaded MiB hyperion | 1556.475 [1547.719, 1559.656] | 1642.936 [1623.152, 1680.410] | 1.056 | yes |
| RssAnon loaded MiB titan | 1564.691 [1543.391, 1590.449] | 1650.588 [1638.504, 1666.934] | 1.055 | yes |
| RssAnon ready MiB europa | 308.510 [305.895, 311.785] | 304.318 [303.355, 304.516] | 0.986 | yes |
| RssAnon ready MiB hyperion | 298.484 [296.082, 299.766] | 301.090 [296.156, 304.523] | 1.009 | no |
| RssAnon ready MiB titan | 305.949 [295.113, 312.145] | 310.605 [308.629, 313.922] | 1.015 | no |
| RssAnon rest MiB europa | 1848.408 [1791.426, 1911.078] | 1861.135 [1845.289, 1898.523] | 1.007 | no |
| RssAnon rest MiB hyperion | 1558.859 [1550.660, 1562.543] | 1646.363 [1625.168, 1682.664] | 1.056 | yes |
| RssAnon rest MiB titan | 1566.174 [1545.074, 1592.949] | 1654.301 [1640.477, 1671.191] | 1.056 | yes |
| RssFile loaded MiB europa | 23.713 [23.488, 23.844] | 23.746 [23.492, 24.055] | 1.001 | no |
| RssFile loaded MiB hyperion | 25.236 [25.148, 25.504] | 26.426 [26.176, 26.551] | 1.047 | yes |
| RssFile loaded MiB titan | 26.400 [25.273, 26.535] | 25.438 [25.324, 26.359] | 0.964 | no |
| RssFile ready MiB europa | 23.209 [22.926, 23.352] | 23.184 [22.930, 23.367] | 0.999 | no |
| RssFile ready MiB hyperion | 25.064 [24.801, 25.336] | 25.906 [25.824, 26.074] | 1.034 | yes |
| RssFile ready MiB titan | 25.697 [25.148, 25.871] | 25.186 [25.023, 25.797] | 0.980 | no |
| RssFile rest MiB europa | 23.713 [23.488, 23.844] | 23.746 [23.492, 24.055] | 1.001 | no |
| RssFile rest MiB hyperion | 25.236 [25.148, 25.504] | 26.426 [26.176, 26.551] | 1.047 | yes |
| RssFile rest MiB titan | 26.400 [25.273, 26.535] | 25.438 [25.324, 26.359] | 0.964 | no |
| VmRSS loaded MiB europa | 1871.766 [1815.141, 1934.590] | 1910.738 [1874.645, 1940.738] | 1.021 | no |
| VmRSS loaded MiB hyperion | 1581.711 [1572.867, 1585.160] | 1669.299 [1649.555, 1706.859] | 1.055 | yes |
| VmRSS loaded MiB titan | 1591.096 [1568.664, 1616.977] | 1676.025 [1664.863, 1692.258] | 1.053 | yes |
| VmRSS ready MiB europa | 331.754 [329.176, 334.711] | 327.383 [326.723, 327.684] | 0.987 | yes |
| VmRSS ready MiB hyperion | 323.584 [320.883, 325.031] | 326.996 [322.230, 330.348] | 1.011 | no |
| VmRSS ready MiB titan | 331.459 [320.645, 338.008] | 335.672 [333.891, 339.719] | 1.013 | no |
| VmRSS rest MiB europa | 1872.016 [1815.270, 1934.777] | 1884.984 [1868.781, 1922.371] | 1.007 | no |
| VmRSS rest MiB hyperion | 1584.232 [1575.809, 1587.773] | 1672.727 [1651.570, 1709.113] | 1.056 | yes |
| VmRSS rest MiB titan | 1592.578 [1570.348, 1619.477] | 1679.738 [1666.836, 1696.516] | 1.055 | yes |
| compacting segments mean europa | 0.015 [0.013, 0.026] | 0.013 [0.009, 0.017] | 0.856 | no |
| compacting segments mean hyperion | 0.055 [0.038, 0.081] | 0.057 [0.055, 0.068] | 1.038 | no |
| compacting segments mean titan | 0.047 [0.047, 0.085] | 0.049 [0.047, 0.081] | 1.043 | no |
| compacting segments most europa | 1.500 [1.000, 2.000] | 1.500 [1.000, 2.000] | 1.000 | no |
| compacting segments most hyperion | 2.000 [2.000, 4.000] | 2.500 [2.000, 4.000] | 1.250 | no |
| compacting segments most titan | 2.000 [2.000, 2.000] | 2.500 [2.000, 5.000] | 1.250 | no |
| insert100 MiB written/s europa | 25.635 [24.902, 25.745] | 25.389 [25.257, 25.612] | 0.990 | no |
| insert100 MiB written/s hyperion | 8.560 [8.451, 8.695] | 8.561 [8.456, 8.794] | 1.000 | no |
| insert100 MiB written/s titan | 8.480 [8.437, 8.565] | 8.451 [8.376, 8.566] | 0.997 | no |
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
| insert100 insert p50_ms | 17.543 [17.407, 17.647] | 17.423 [17.343, 17.599] | 0.993 | no |
| insert100 insert p999_ms | 42.095 [39.455, 43.551] | 40.271 [39.103, 40.639] | 0.957 | no |
| insert100 insert p99_ms | 33.183 [32.383, 33.631] | 32.607 [32.527, 33.215] | 0.983 | no |
| insert100 insert per_sec | 1754.438 [1739.783, 1767.975] | 1766.838 [1750.692, 1778.450] | 1.007 | no |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 2072.010 [2038.738, 2118.762] | 2153.773 [2139.238, 2158.422] | 1.039 | yes |
| peak resident MiB hyperion | 1753.623 [1728.219, 1784.688] | 1906.283 [1887.000, 1936.484] | 1.087 | yes |
| peak resident MiB titan | 1773.059 [1726.949, 1782.766] | 1886.449 [1867.766, 1918.719] | 1.064 | yes |
| rw50 MiB written/s europa | 27.326 [27.215, 27.451] | 27.569 [27.465, 27.654] | 1.009 | yes |
| rw50 MiB written/s hyperion | 8.279 [8.214, 8.544] | 8.307 [8.227, 8.335] | 1.003 | no |
| rw50 MiB written/s titan | 8.313 [8.262, 8.417] | 8.234 [8.227, 8.291] | 0.991 | no |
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
| rw50 insert p50_ms | 17.439 [17.183, 17.551] | 17.255 [17.199, 17.343] | 0.989 | no |
| rw50 insert p999_ms | 39.087 [38.463, 39.903] | 38.959 [38.847, 39.359] | 0.997 | no |
| rw50 insert p99_ms | 32.007 [31.887, 32.495] | 31.911 [31.871, 32.079] | 0.997 | no |
| rw50 insert per_sec | 1746.062 [1731.875, 1772.608] | 1764.987 [1752.867, 1766.250] | 1.011 | no |
| rw50 read p50_ms | 0.234 [0.232, 0.236] | 0.234 [0.231, 0.235] | 1.000 | no |
| rw50 read p999_ms | 1.319 [1.186, 1.337] | 1.247 [1.230, 1.290] | 0.946 | no |
| rw50 read p99_ms | 0.758 [0.733, 0.786] | 0.725 [0.704, 0.739] | 0.957 | no |
| rw50 read per_sec | 1747.892 [1733.625, 1774.208] | 1765.921 [1754.300, 1766.933] | 1.010 | no |
| wal appends a sync europa | 0.576 [0.575, 0.596] | 0.585 [0.581, 0.588] | 1.016 | no |
| wal appends a sync hyperion | 4.981 [4.968, 5.003] | 5.005 [4.953, 5.045] | 1.005 | no |
| wal appends a sync titan | 4.965 [4.949, 5.003] | 4.981 [4.886, 5.044] | 1.003 | no |
| wal ms a batch written and synced europa | 0.135 [0.134, 0.142] | 0.138 [0.137, 0.141] | 1.021 | no |
| wal ms a batch written and synced hyperion | 12.188 [12.075, 12.279] | 12.123 [12.030, 12.200] | 0.995 | no |
| wal ms a batch written and synced titan | 12.124 [11.992, 12.194] | 12.068 [12.025, 12.105] | 0.995 | no |
| wal segments mean europa | 22.190 [22.115, 22.381] | 22.386 [22.266, 22.472] | 1.009 | no |
| wal segments mean hyperion | 21.589 [21.562, 21.733] | 21.754 [21.597, 21.797] | 1.008 | no |
| wal segments mean titan | 21.611 [21.585, 21.750] | 21.769 [21.631, 21.822] | 1.007 | no |
| wal segments most europa | 36.000 [36.000, 36.000] | 36.000 [36.000, 36.000] | 1.000 | no |
| wal segments most hyperion | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal segments most titan | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal syncs/s europa | 3125.429 [3059.898, 3131.899] | 3108.855 [3081.904, 3127.839] | 0.995 | no |
| wal syncs/s hyperion | 350.963 [347.971, 353.964] | 352.965 [349.971, 354.965] | 1.006 | no |
| wal syncs/s titan | 352.962 [350.971, 357.966] | 354.964 [353.966, 355.967] | 1.006 | no |
