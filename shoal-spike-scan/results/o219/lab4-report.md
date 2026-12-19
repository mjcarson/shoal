side side A: 0b79ade5 perf(scans): O219 owed purges returned before evicting, and the fourth cell's predictions; node 0d150129037f6e14; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 0b79ade5 perf(scans): O219 owed purges returned before evicting, and the fourth cell's predictions; node 0d150129037f6e14; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 750.000 [714.000, 780.000] | 859.000 [748.000, 874.000] | 1.145 | no |
| AnonHugePages loaded MiB hyperion | 639.000 [626.000, 644.000] | 667.000 [660.000, 722.000] | 1.044 | yes |
| AnonHugePages loaded MiB titan | 632.000 [630.000, 634.000] | 671.000 [654.000, 676.000] | 1.062 | yes |
| AnonHugePages ready MiB europa | 292.000 [274.000, 300.000] | 283.000 [278.000, 298.000] | 0.969 | no |
| AnonHugePages ready MiB hyperion | 267.000 [264.000, 276.000] | 277.000 [272.000, 282.000] | 1.037 | no |
| AnonHugePages ready MiB titan | 279.000 [276.000, 288.000] | 293.000 [282.000, 294.000] | 1.050 | no |
| AnonHugePages rest MiB europa | 817.000 [794.000, 842.000] | 932.000 [824.000, 960.000] | 1.141 | no |
| AnonHugePages rest MiB hyperion | 734.000 [720.000, 738.000] | 760.000 [754.000, 816.000] | 1.035 | yes |
| AnonHugePages rest MiB titan | 728.000 [726.000, 730.000] | 763.000 [750.000, 772.000] | 1.048 | yes |
| RssAnon loaded MiB europa | 1794.662 [1782.043, 1816.438] | 1883.344 [1761.570, 1976.469] | 1.049 | no |
| RssAnon loaded MiB hyperion | 1567.742 [1561.680, 1581.711] | 1603.244 [1582.539, 1612.891] | 1.023 | yes |
| RssAnon loaded MiB titan | 1558.680 [1545.141, 1570.719] | 1618.160 [1598.391, 1632.148] | 1.038 | yes |
| RssAnon ready MiB europa | 309.686 [304.258, 314.188] | 306.775 [305.309, 312.301] | 0.991 | no |
| RssAnon ready MiB hyperion | 296.031 [294.562, 301.586] | 300.500 [298.848, 305.500] | 1.015 | no |
| RssAnon ready MiB titan | 306.252 [303.164, 311.996] | 313.932 [312.414, 314.992] | 1.025 | yes |
| RssAnon rest MiB europa | 1789.924 [1782.023, 1799.895] | 1874.004 [1761.691, 1965.523] | 1.047 | no |
| RssAnon rest MiB hyperion | 1570.189 [1564.078, 1584.191] | 1604.676 [1586.789, 1614.984] | 1.022 | yes |
| RssAnon rest MiB titan | 1561.250 [1548.969, 1574.188] | 1620.426 [1600.703, 1634.402] | 1.038 | yes |
| RssFile loaded MiB europa | 23.922 [23.434, 24.156] | 23.887 [23.449, 24.156] | 0.999 | no |
| RssFile loaded MiB hyperion | 25.385 [25.309, 25.480] | 26.604 [26.418, 26.699] | 1.048 | yes |
| RssFile loaded MiB titan | 25.850 [25.250, 26.582] | 25.943 [24.789, 26.551] | 1.004 | no |
| RssFile ready MiB europa | 23.201 [23.059, 23.410] | 23.168 [22.949, 23.281] | 0.999 | no |
| RssFile ready MiB hyperion | 25.102 [24.910, 25.242] | 25.953 [25.906, 26.188] | 1.034 | yes |
| RssFile ready MiB titan | 25.451 [25.008, 26.074] | 25.564 [25.039, 25.965] | 1.004 | no |
| RssFile rest MiB europa | 23.922 [23.434, 24.156] | 23.887 [23.449, 24.156] | 0.999 | no |
| RssFile rest MiB hyperion | 25.385 [25.309, 25.480] | 26.516 [25.930, 26.699] | 1.045 | yes |
| RssFile rest MiB titan | 25.850 [25.250, 26.582] | 25.631 [24.789, 26.551] | 0.992 | no |
| VmRSS loaded MiB europa | 1818.584 [1805.477, 1840.594] | 1907.021 [1785.727, 2000.336] | 1.049 | no |
| VmRSS loaded MiB hyperion | 1593.137 [1587.020, 1607.141] | 1629.760 [1609.133, 1639.590] | 1.023 | yes |
| VmRSS loaded MiB titan | 1584.000 [1571.723, 1597.027] | 1644.104 [1623.180, 1658.699] | 1.038 | yes |
| VmRSS ready MiB europa | 332.887 [327.668, 337.246] | 329.828 [328.488, 335.582] | 0.991 | no |
| VmRSS ready MiB hyperion | 321.133 [319.473, 326.828] | 326.488 [324.887, 331.484] | 1.017 | no |
| VmRSS ready MiB titan | 331.703 [328.172, 338.070] | 339.211 [338.379, 340.602] | 1.023 | yes |
| VmRSS rest MiB europa | 1813.988 [1805.457, 1823.766] | 1897.682 [1785.848, 1989.391] | 1.046 | no |
| VmRSS rest MiB hyperion | 1595.584 [1589.418, 1609.621] | 1631.191 [1612.719, 1641.684] | 1.022 | yes |
| VmRSS rest MiB titan | 1586.570 [1575.551, 1600.496] | 1646.057 [1625.492, 1660.953] | 1.037 | yes |
| compacting segments mean europa | 0.010 [0.002, 0.015] | 0.015 [0.004, 0.021] | 1.556 | no |
| compacting segments mean hyperion | 0.057 [0.047, 0.076] | 0.057 [0.047, 0.102] | 0.998 | no |
| compacting segments mean titan | 0.064 [0.047, 0.072] | 0.047 [0.038, 0.059] | 0.733 | no |
| compacting segments most europa | 1.500 [1.000, 3.000] | 2.000 [1.000, 3.000] | 1.333 | no |
| compacting segments most hyperion | 3.000 [2.000, 4.000] | 2.000 [2.000, 5.000] | 0.667 | no |
| compacting segments most titan | 2.500 [2.000, 4.000] | 2.500 [2.000, 3.000] | 1.000 | no |
| insert100 MiB written/s europa | 25.498 [25.101, 26.221] | 25.190 [24.102, 25.465] | 0.988 | no |
| insert100 MiB written/s hyperion | 8.472 [8.432, 8.527] | 8.440 [8.356, 8.502] | 0.996 | no |
| insert100 MiB written/s titan | 8.433 [8.405, 8.513] | 8.424 [8.404, 8.576] | 0.999 | no |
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
| insert100 insert p50_ms | 17.335 [17.311, 17.471] | 17.335 [17.183, 17.519] | 1.000 | no |
| insert100 insert p999_ms | 39.519 [39.135, 42.463] | 40.383 [39.775, 41.471] | 1.022 | no |
| insert100 insert p99_ms | 32.287 [31.999, 33.087] | 32.727 [32.511, 33.215] | 1.014 | no |
| insert100 insert per_sec | 1774.246 [1769.275, 1782.250] | 1775.904 [1751.283, 1802.375] | 1.001 | no |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 2077.086 [2021.625, 2086.816] | 2142.781 [2116.910, 2156.633] | 1.032 | yes |
| peak resident MiB hyperion | 1776.307 [1750.789, 1850.562] | 1904.312 [1887.785, 1941.258] | 1.072 | yes |
| peak resident MiB titan | 1770.508 [1742.516, 1802.012] | 1884.717 [1866.117, 1912.773] | 1.065 | yes |
| rw50 MiB written/s europa | 27.427 [27.231, 27.707] | 27.174 [27.027, 27.399] | 0.991 | no |
| rw50 MiB written/s hyperion | 8.241 [8.201, 8.403] | 8.268 [8.257, 8.383] | 1.003 | no |
| rw50 MiB written/s titan | 8.255 [8.135, 8.319] | 8.187 [8.174, 8.405] | 0.992 | no |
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
| rw50 insert p50_ms | 17.255 [17.119, 17.343] | 17.271 [17.167, 17.327] | 1.001 | no |
| rw50 insert p999_ms | 39.167 [38.751, 39.295] | 39.199 [39.071, 39.391] | 1.001 | no |
| rw50 insert p99_ms | 32.079 [31.263, 32.175] | 32.055 [31.871, 32.351] | 0.999 | no |
| rw50 insert per_sec | 1759.213 [1754.175, 1777.833] | 1759.500 [1752.108, 1770.425] | 1.000 | no |
| rw50 read p50_ms | 0.235 [0.233, 0.236] | 0.233 [0.232, 0.237] | 0.989 | no |
| rw50 read p999_ms | 1.306 [1.250, 1.357] | 1.341 [1.271, 1.388] | 1.027 | no |
| rw50 read p99_ms | 0.774 [0.729, 0.800] | 0.786 [0.744, 0.815] | 1.015 | no |
| rw50 read per_sec | 1760.092 [1754.733, 1778.125] | 1760.071 [1753.150, 1772.200] | 1.000 | no |
| wal appends a sync europa | 0.587 [0.573, 0.591] | 0.590 [0.585, 0.594] | 1.004 | no |
| wal appends a sync hyperion | 5.010 [4.971, 5.034] | 4.958 [4.916, 4.995] | 0.990 | no |
| wal appends a sync titan | 4.992 [4.963, 5.050] | 4.996 [4.893, 5.086] | 1.001 | no |
| wal ms a batch written and synced europa | 0.139 [0.132, 0.140] | 0.140 [0.138, 0.141] | 1.007 | no |
| wal ms a batch written and synced hyperion | 12.048 [12.046, 12.104] | 12.035 [11.986, 12.184] | 0.999 | no |
| wal ms a batch written and synced titan | 12.047 [12.040, 12.066] | 12.083 [12.000, 12.098] | 1.003 | no |
| wal segments mean europa | 22.337 [22.285, 22.357] | 22.262 [22.219, 22.336] | 0.997 | no |
| wal segments mean hyperion | 21.710 [21.682, 21.740] | 21.669 [21.564, 21.737] | 0.998 | no |
| wal segments mean titan | 21.701 [21.695, 21.712] | 21.691 [21.581, 21.750] | 1.000 | no |
| wal segments most europa | 36.000 [36.000, 36.000] | 36.000 [36.000, 36.000] | 1.000 | no |
| wal segments most hyperion | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal segments most titan | 35.000 [35.000, 35.000] | 35.000 [35.000, 35.000] | 1.000 | no |
| wal syncs/s europa | 3094.377 [3077.624, 3192.878] | 3101.402 [3055.883, 3125.833] | 1.002 | no |
| wal syncs/s hyperion | 355.443 [353.963, 355.958] | 354.963 [351.965, 355.968] | 0.999 | no |
| wal syncs/s titan | 353.970 [353.967, 354.969] | 352.970 [351.967, 355.958] | 0.997 | no |
