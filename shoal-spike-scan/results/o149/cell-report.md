side side A: f2f10ae0 lab(wal): O149's A/B tooling, each side's WAL segment, a node killed in a cell arm, a restart timed; node 60ce724a1e7d143a; env []; wal [buffered]; segment [10MiB]
side side B: f2f10ae0 lab(wal): O149's A/B tooling, each side's WAL segment, a node killed in a cell arm, a restart timed; node 60ce724a1e7d143a; env []; wal [buffered]; segment [40MiB]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 1191.000 [770.000, 1240.000] | 1275.000 [1054.000, 1336.000] | 1.071 | no |
| AnonHugePages loaded MiB hyperion | 1335.000 [1254.000, 1358.000] | 1155.000 [1150.000, 1250.000] | 0.865 | yes |
| AnonHugePages loaded MiB titan | 1078.000 [1060.000, 1096.000] | 1160.000 [1140.000, 1186.000] | 1.076 | yes |
| AnonHugePages ready MiB europa | 249.000 [244.000, 254.000] | 250.000 [240.000, 252.000] | 1.004 | no |
| AnonHugePages ready MiB hyperion | 230.000 [228.000, 242.000] | 234.000 [226.000, 244.000] | 1.017 | no |
| AnonHugePages ready MiB titan | 228.000 [222.000, 232.000] | 234.000 [222.000, 240.000] | 1.026 | no |
| AnonHugePages rest MiB europa | 1231.000 [814.000, 1306.000] | 1275.000 [1052.000, 1392.000] | 1.036 | no |
| AnonHugePages rest MiB hyperion | 1333.000 [1254.000, 1358.000] | 1155.000 [1152.000, 1250.000] | 0.866 | yes |
| AnonHugePages rest MiB titan | 1159.000 [1148.000, 1174.000] | 1243.000 [1230.000, 1274.000] | 1.072 | yes |
| RssAnon loaded MiB europa | 1835.201 [1819.320, 1838.941] | 2000.322 [1936.559, 2087.418] | 1.090 | yes |
| RssAnon loaded MiB hyperion | 1935.857 [1899.180, 1984.777] | 2014.881 [1997.316, 2053.238] | 1.041 | yes |
| RssAnon loaded MiB titan | 1745.896 [1724.641, 1750.172] | 1869.215 [1858.957, 1890.641] | 1.071 | yes |
| RssAnon ready MiB europa | 262.078 [261.457, 265.281] | 261.787 [260.402, 261.984] | 0.999 | no |
| RssAnon ready MiB hyperion | 253.996 [249.973, 255.395] | 254.053 [251.195, 255.648] | 1.000 | no |
| RssAnon ready MiB titan | 252.227 [249.840, 253.797] | 253.072 [250.785, 255.332] | 1.003 | no |
| RssAnon rest MiB europa | 1835.287 [1819.625, 1837.871] | 1999.480 [1936.797, 2077.492] | 1.089 | yes |
| RssAnon rest MiB hyperion | 1934.297 [1898.684, 1985.172] | 2014.266 [1997.160, 2052.871] | 1.041 | yes |
| RssAnon rest MiB titan | 1745.676 [1706.316, 1749.520] | 1868.918 [1856.809, 1890.180] | 1.071 | yes |
| RssFile loaded MiB europa | 27.230 [22.234, 27.316] | 26.016 [25.902, 26.375] | 0.955 | no |
| RssFile loaded MiB hyperion | 31.201 [31.184, 31.230] | 31.637 [31.168, 32.031] | 1.014 | no |
| RssFile loaded MiB titan | 31.471 [30.957, 31.746] | 31.092 [31.023, 31.844] | 0.988 | no |
| RssFile ready MiB europa | 26.602 [26.465, 26.645] | 26.527 [26.344, 26.688] | 0.997 | no |
| RssFile ready MiB hyperion | 30.729 [30.172, 31.332] | 31.307 [30.605, 31.492] | 1.019 | no |
| RssFile ready MiB titan | 30.873 [30.195, 31.293] | 30.510 [30.289, 31.328] | 0.988 | no |
| RssFile rest MiB europa | 27.230 [22.234, 27.316] | 26.016 [25.902, 26.375] | 0.955 | no |
| RssFile rest MiB hyperion | 31.201 [31.184, 31.230] | 31.637 [31.168, 32.031] | 1.014 | no |
| RssFile rest MiB titan | 31.471 [30.957, 31.746] | 31.092 [31.023, 31.844] | 0.988 | no |
| VmRSS loaded MiB europa | 1859.977 [1846.535, 1866.188] | 2026.461 [1962.492, 2113.516] | 1.090 | yes |
| VmRSS loaded MiB hyperion | 1967.057 [1930.410, 2015.965] | 2046.441 [2029.348, 2084.559] | 1.040 | yes |
| VmRSS loaded MiB titan | 1777.221 [1756.387, 1781.422] | 1900.256 [1890.082, 1922.484] | 1.069 | yes |
| VmRSS ready MiB europa | 288.684 [288.094, 291.746] | 288.334 [286.746, 288.633] | 0.999 | no |
| VmRSS ready MiB hyperion | 284.180 [281.234, 286.727] | 285.500 [282.406, 286.254] | 1.005 | no |
| VmRSS ready MiB titan | 283.100 [281.133, 283.992] | 283.467 [281.305, 286.660] | 1.001 | no |
| VmRSS rest MiB europa | 1860.062 [1846.840, 1865.117] | 2025.619 [1962.730, 2103.590] | 1.089 | yes |
| VmRSS rest MiB hyperion | 1965.496 [1929.914, 2016.359] | 2045.826 [2029.191, 2084.191] | 1.041 | yes |
| VmRSS rest MiB titan | 1777.146 [1738.062, 1780.477] | 1899.959 [1887.934, 1922.023] | 1.069 | yes |
| compacting segments mean europa | 0.010 [0.009, 0.011] | 0.007 [0.005, 0.007] | 0.688 | yes |
| compacting segments mean hyperion | 0.028 [0.025, 0.042] | 0.028 [0.017, 0.032] | 0.999 | no |
| compacting segments mean titan | 0.052 [0.039, 0.071] | 0.032 [0.027, 0.034] | 0.619 | yes |
| compacting segments most europa | 1.000 [1.000, 1.000] | 1.000 [1.000, 1.000] | 1.000 | no |
| compacting segments most hyperion | 1.000 [1.000, 2.000] | 1.500 [1.000, 2.000] | 1.500 | no |
| compacting segments most titan | 2.000 [1.000, 2.000] | 2.500 [2.000, 3.000] | 1.250 | no |
| insert100 MiB written/s europa | 26.172 [25.843, 26.540] | 26.382 [25.654, 26.722] | 1.008 | no |
| insert100 MiB written/s hyperion | 9.500 [9.486, 9.534] | 8.444 [8.389, 8.495] | 0.889 | yes |
| insert100 MiB written/s titan | 9.419 [9.347, 9.566] | 8.412 [8.380, 8.526] | 0.893 | yes |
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
| insert100 insert p50_ms | 17.543 [17.519, 17.551] | 17.215 [17.199, 17.263] | 0.981 | yes |
| insert100 insert p999_ms | 39.551 [39.167, 39.839] | 41.391 [40.415, 42.559] | 1.047 | yes |
| insert100 insert p99_ms | 32.319 [32.143, 32.511] | 31.815 [31.775, 31.887] | 0.984 | yes |
| insert100 insert per_sec | 1765.837 [1763.175, 1769.950] | 1796.554 [1790.067, 1800.408] | 1.017 | yes |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 1564.406 [1542.488, 1577.477] | 1915.359 [1833.883, 1971.078] | 1.224 | yes |
| peak resident MiB hyperion | 1504.312 [1485.590, 1520.398] | 1691.844 [1677.008, 1719.379] | 1.125 | yes |
| peak resident MiB titan | 1521.898 [1499.895, 1539.277] | 1717.938 [1696.281, 1745.395] | 1.129 | yes |
| restart peak resident MiB europa | 1879.758 [1847.895, 1888.855] | 2039.086 [1972.965, 2152.383] | 1.085 | yes |
| restart peak resident MiB hyperion | 1711.576 [1650.012, 1718.781] | 1871.848 [1855.777, 1877.477] | 1.094 | yes |
| restart peak resident MiB titan | 1775.400 [1770.652, 1790.309] | 1903.633 [1885.773, 1922.461] | 1.072 | yes |
| restart rw50 insert errors | 61.000 [43.000, 73.000] | 53.500 [50.000, 58.000] | 0.877 | no |
| restart rw50 insert p50_ms | 17.079 [17.007, 17.455] | 17.295 [17.231, 17.535] | 1.013 | no |
| restart rw50 insert p999_ms | 65.823 [65.503, 66.495] | 53.375 [46.911, 60.383] | 0.811 | yes |
| restart rw50 insert p99_ms | 41.919 [41.279, 42.303] | 34.543 [33.407, 36.031] | 0.824 | yes |
| restart rw50 insert per_sec | 1757.194 [1686.750, 1765.529] | 1733.194 [1681.354, 1742.833] | 0.986 | no |
| restart rw50 insert retried | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| restart rw50 read errors | 9.500 [4.000, 12.000] | 8.000 [4.000, 10.000] | 0.842 | no |
| restart rw50 read p50_ms | 0.237 [0.235, 0.237] | 0.235 [0.234, 0.237] | 0.992 | no |
| restart rw50 read p999_ms | 8.847 [8.735, 8.935] | 9.399 [8.463, 11.159] | 1.062 | no |
| restart rw50 read p99_ms | 3.613 [3.519, 3.717] | 3.594 [3.519, 3.825] | 0.995 | no |
| restart rw50 read per_sec | 1756.235 [1685.408, 1764.517] | 1732.573 [1680.508, 1742.092] | 0.987 | no |
| restart rw50 read retried | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| restart to caught up s | 4.985 [3.979, 6.875] | 4.958 [4.278, 5.275] | 0.995 | no |
| restart to every member seeing it up s | 3.126 [1.258, 4.085] | 2.134 [1.425, 2.379] | 0.683 | no |
| rw50 MiB written/s europa | 26.796 [26.669, 26.897] | 26.066 [25.596, 26.820] | 0.973 | no |
| rw50 MiB written/s hyperion | 9.010 [8.969, 9.037] | 8.176 [8.170, 8.230] | 0.908 | yes |
| rw50 MiB written/s titan | 9.026 [8.970, 9.137] | 8.185 [8.159, 8.271] | 0.907 | yes |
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
| rw50 insert p50_ms | 17.351 [17.311, 17.487] | 16.999 [16.815, 17.103] | 0.980 | yes |
| rw50 insert p999_ms | 39.711 [38.911, 39.807] | 40.223 [39.583, 40.319] | 1.013 | no |
| rw50 insert p99_ms | 32.135 [31.951, 32.495] | 31.599 [31.391, 31.711] | 0.983 | yes |
| rw50 insert per_sec | 1757.754 [1742.942, 1766.625] | 1789.525 [1779.867, 1809.242] | 1.018 | yes |
| rw50 read p50_ms | 0.225 [0.224, 0.227] | 0.227 [0.226, 0.228] | 1.009 | no |
| rw50 read p999_ms | 2.264 [2.065, 2.405] | 1.600 [1.440, 1.754] | 0.707 | yes |
| rw50 read p99_ms | 0.758 [0.723, 0.805] | 0.754 [0.741, 0.845] | 0.994 | no |
| rw50 read per_sec | 1759.046 [1744.000, 1767.775] | 1790.204 [1780.867, 1810.292] | 1.018 | yes |
| wal segments mean europa | 120.417 [120.143, 120.769] | 33.183 [32.979, 33.260] | 0.276 | yes |
| wal segments mean hyperion | 119.471 [119.183, 119.800] | 32.714 [32.556, 32.820] | 0.274 | yes |
| wal segments mean titan | 119.634 [119.251, 120.007] | 32.725 [32.568, 32.837] | 0.274 | yes |
| wal segments most europa | 212.500 [210.000, 215.000] | 54.500 [54.000, 57.000] | 0.256 | yes |
| wal segments most hyperion | 211.000 [210.000, 212.000] | 55.000 [55.000, 55.000] | 0.261 | yes |
| wal segments most titan | 211.000 [210.000, 212.000] | 55.000 [55.000, 55.000] | 0.261 | yes |
