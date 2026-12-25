# X43's leg 4: cell rounds, side A against side C

<!-- written by python3 -I shoal-spike-scan/results/cell-ab-report.py ../shoal-benchmarks/shoal-spike-scan/results/x43/whole/cell --pair A,C -->

side side A: b1b871d6 docs(scans): O234 applied: a string lookup passes over a row of a length none of its values has; node af35b95d441bb258; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 42a9858f spike(x43): a Bulk member's share of its own link; node 97241559cfc61e85; env [SHOAL_SPIKE_GATE=5000,16]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side C: b1b871d6 docs(scans): O234 applied: a string lookup passes over a row of a length none of its values has; node af35b95d441bb258; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [ceiling: 64GiB; trickle: 64GiB; device_time: 1s]

| figure | A median [range] | C median [range] | C/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 1026.000 [1010.000, 1048.000] | 1019.000 [976.000, 1148.000] | 0.993 | no |
| AnonHugePages loaded MiB hyperion | 745.000 [732.000, 756.000] | 766.000 [704.000, 774.000] | 1.028 | no |
| AnonHugePages loaded MiB titan | 724.000 [704.000, 840.000] | 748.000 [678.000, 766.000] | 1.033 | no |
| AnonHugePages ready MiB europa | 307.000 [306.000, 308.000] | 306.000 [306.000, 308.000] | 0.997 | no |
| AnonHugePages ready MiB hyperion | 279.000 [278.000, 286.000] | 285.000 [278.000, 290.000] | 1.022 | no |
| AnonHugePages ready MiB titan | 282.000 [272.000, 288.000] | 285.000 [276.000, 288.000] | 1.011 | no |
| AnonHugePages rest MiB europa | 1113.000 [1100.000, 1136.000] | 1101.000 [1062.000, 1232.000] | 0.989 | no |
| AnonHugePages rest MiB hyperion | 837.000 [824.000, 850.000] | 860.000 [798.000, 866.000] | 1.027 | no |
| AnonHugePages rest MiB titan | 818.000 [800.000, 932.000] | 843.000 [774.000, 862.000] | 1.031 | no |
| RssAnon loaded MiB europa | 2049.895 [2038.188, 2060.355] | 2081.779 [2037.648, 2121.500] | 1.016 | no |
| RssAnon loaded MiB hyperion | 1935.225 [1916.680, 1984.184] | 1936.832 [1893.352, 1991.480] | 1.001 | no |
| RssAnon loaded MiB titan | 1943.002 [1929.297, 1961.191] | 1938.652 [1904.543, 1955.805] | 0.998 | no |
| RssAnon ready MiB europa | 317.129 [316.762, 317.262] | 317.160 [317.047, 317.391] | 1.000 | no |
| RssAnon ready MiB hyperion | 305.156 [299.781, 308.668] | 309.049 [303.016, 311.379] | 1.013 | no |
| RssAnon ready MiB titan | 303.852 [295.461, 307.203] | 307.775 [303.930, 311.203] | 1.013 | no |
| RssAnon rest MiB europa | 2050.025 [2038.199, 2060.543] | 2073.816 [2035.160, 2121.566] | 1.012 | no |
| RssAnon rest MiB hyperion | 1936.131 [1917.652, 1984.883] | 1937.701 [1894.852, 1992.449] | 1.001 | no |
| RssAnon rest MiB titan | 1943.744 [1930.473, 1961.895] | 1940.045 [1906.121, 1956.480] | 0.998 | no |
| RssFile loaded MiB europa | 23.822 [23.789, 24.078] | 23.879 [23.660, 24.141] | 1.002 | no |
| RssFile loaded MiB hyperion | 25.865 [25.809, 26.266] | 25.807 [25.566, 26.527] | 0.998 | no |
| RssFile loaded MiB titan | 26.072 [25.773, 26.461] | 25.631 [25.539, 25.770] | 0.983 | yes |
| RssFile ready MiB europa | 23.039 [22.855, 23.578] | 23.223 [22.848, 23.641] | 1.008 | no |
| RssFile ready MiB hyperion | 25.645 [25.562, 25.742] | 25.496 [25.207, 26.066] | 0.994 | no |
| RssFile ready MiB titan | 25.656 [25.422, 25.777] | 25.320 [25.180, 25.520] | 0.987 | no |
| RssFile rest MiB europa | 23.822 [23.789, 24.078] | 23.879 [23.660, 24.141] | 1.002 | no |
| RssFile rest MiB hyperion | 25.865 [25.809, 26.266] | 25.807 [25.566, 26.527] | 0.998 | no |
| RssFile rest MiB titan | 26.072 [25.773, 26.461] | 25.631 [25.539, 25.770] | 0.983 | yes |
| VmRSS loaded MiB europa | 2073.859 [2061.977, 2084.148] | 2105.652 [2061.320, 2145.641] | 1.015 | no |
| VmRSS loaded MiB hyperion | 1961.035 [1942.598, 2010.449] | 1963.059 [1919.039, 2017.047] | 1.001 | no |
| VmRSS loaded MiB titan | 1969.383 [1955.141, 1986.965] | 1964.252 [1930.312, 1981.406] | 0.997 | no |
| VmRSS ready MiB europa | 340.088 [339.926, 340.691] | 340.375 [339.965, 340.977] | 1.001 | no |
| VmRSS ready MiB hyperion | 330.861 [325.344, 334.289] | 334.545 [328.223, 337.445] | 1.011 | no |
| VmRSS ready MiB titan | 329.387 [321.125, 332.980] | 333.125 [329.219, 336.555] | 1.011 | no |
| VmRSS rest MiB europa | 2073.990 [2061.988, 2084.336] | 2097.689 [2058.832, 2145.707] | 1.011 | no |
| VmRSS rest MiB hyperion | 1961.941 [1943.570, 2011.148] | 1963.928 [1920.539, 2018.016] | 1.001 | no |
| VmRSS rest MiB titan | 1970.125 [1956.316, 1987.668] | 1965.645 [1931.891, 1982.082] | 0.998 | no |
| compacting segments mean europa | 0.016 [0.013, 0.020] | 0.017 [0.015, 0.020] | 1.068 | no |
| compacting segments mean hyperion | 0.065 [0.052, 0.074] | 0.061 [0.057, 0.095] | 0.935 | no |
| compacting segments mean titan | 0.061 [0.052, 0.078] | 0.061 [0.052, 0.100] | 1.000 | no |
| compacting segments most europa | 1.000 [1.000, 2.000] | 2.000 [1.000, 3.000] | 2.000 | no |
| compacting segments most hyperion | 2.000 [2.000, 2.000] | 2.000 [2.000, 4.000] | 1.000 | no |
| compacting segments most titan | 2.000 [2.000, 2.000] | 2.000 [2.000, 4.000] | 1.000 | no |
| insert100 MiB written/s europa | 29.077 [28.627, 29.298] | 28.957 [28.683, 29.196] | 0.996 | no |
| insert100 MiB written/s hyperion | 8.578 [8.545, 8.629] | 8.678 [8.583, 8.783] | 1.012 | no |
| insert100 MiB written/s titan | 8.529 [8.381, 8.558] | 8.479 [8.449, 8.633] | 0.994 | no |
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
| insert100 insert p50_ms | 19.935 [19.887, 20.335] | 20.135 [19.807, 20.415] | 1.010 | no |
| insert100 insert p999_ms | 52.575 [47.615, 70.655] | 56.303 [52.703, 64.063] | 1.071 | no |
| insert100 insert p99_ms | 38.863 [37.087, 40.703] | 39.791 [38.879, 40.863] | 1.024 | no |
| insert100 insert per_sec | 2500.375 [2500.342, 2500.442] | 2500.413 [2500.317, 2500.458] | 1.000 | no |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 2317.430 [2305.227, 2332.480] | 2321.309 [2317.684, 2333.367] | 1.002 | no |
| peak resident MiB hyperion | 2095.428 [2063.898, 2102.453] | 2075.174 [2048.445, 2091.539] | 0.990 | no |
| peak resident MiB titan | 2071.002 [2048.773, 2088.688] | 2063.346 [2054.277, 2078.168] | 0.996 | no |
| rw50 MiB written/s europa | 32.460 [31.771, 32.639] | 32.303 [31.969, 32.784] | 0.995 | no |
| rw50 MiB written/s hyperion | 9.954 [9.898, 10.033] | 10.041 [9.952, 10.205] | 1.009 | no |
| rw50 MiB written/s titan | 9.883 [9.856, 9.963] | 9.913 [9.838, 9.968] | 1.003 | no |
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
| rw50 insert p50_ms | 19.519 [19.391, 19.807] | 19.519 [19.471, 19.679] | 1.000 | no |
| rw50 insert p999_ms | 49.679 [47.295, 51.551] | 50.751 [46.559, 54.463] | 1.022 | no |
| rw50 insert p99_ms | 36.159 [35.551, 36.767] | 36.527 [35.935, 37.055] | 1.010 | no |
| rw50 insert per_sec | 2900.417 [2900.400, 2900.442] | 2900.433 [2900.400, 2900.483] | 1.000 | no |
| rw50 read p50_ms | 0.938 [0.921, 0.946] | 0.938 [0.934, 0.940] | 0.999 | no |
| rw50 read p999_ms | 2.698 [2.687, 2.815] | 2.725 [2.689, 2.755] | 1.010 | no |
| rw50 read p99_ms | 2.147 [2.131, 2.163] | 2.144 [2.129, 2.149] | 0.999 | no |
| rw50 read per_sec | 2900.021 [2900.017, 2900.033] | 2900.017 [2900.008, 2900.042] | 1.000 | no |
| wal appends a sync europa | 0.575 [0.568, 0.581] | 0.577 [0.577, 0.580] | 1.005 | no |
| wal appends a sync hyperion | 6.731 [6.672, 6.777] | 6.777 [6.774, 6.817] | 1.007 | no |
| wal appends a sync titan | 6.664 [6.568, 6.759] | 6.644 [6.609, 6.727] | 0.997 | no |
| wal ms a batch written and synced europa | 0.127 [0.125, 0.130] | 0.128 [0.128, 0.129] | 1.005 | no |
| wal ms a batch written and synced hyperion | 12.268 [12.241, 12.331] | 12.323 [12.270, 12.360] | 1.004 | no |
| wal ms a batch written and synced titan | 12.091 [12.079, 12.174] | 12.160 [12.060, 12.198] | 1.006 | no |
| wal segments mean europa | 24.045 [24.009, 24.072] | 24.062 [24.046, 24.068] | 1.001 | no |
| wal segments mean hyperion | 23.426 [23.377, 23.426] | 23.428 [23.422, 23.433] | 1.000 | no |
| wal segments mean titan | 23.450 [23.403, 23.457] | 23.454 [23.448, 23.476] | 1.000 | no |
| wal segments most europa | 42.000 [42.000, 42.000] | 42.000 [42.000, 42.000] | 1.000 | no |
| wal segments most hyperion | 40.000 [40.000, 40.000] | 40.000 [40.000, 40.000] | 1.000 | no |
| wal segments most titan | 40.000 [40.000, 40.000] | 40.000 [40.000, 40.000] | 1.000 | no |
| wal syncs/s europa | 4617.694 [4600.818, 4658.784] | 4616.787 [4602.837, 4631.856] | 1.000 | no |
| wal syncs/s hyperion | 349.965 [347.964, 349.966] | 347.972 [347.963, 349.968] | 0.994 | no |
| wal syncs/s titan | 352.965 [351.960, 353.964] | 351.966 [351.962, 353.967] | 0.997 | no |