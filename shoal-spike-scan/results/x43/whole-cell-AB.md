# X43's leg 4: cell rounds, side A against side B

<!-- written by python3 -I shoal-spike-scan/results/cell-ab-report.py ../shoal-benchmarks/shoal-spike-scan/results/x43/whole/cell --pair A,B -->

side side A: b1b871d6 docs(scans): O234 applied: a string lookup passes over a row of a length none of its values has; node af35b95d441bb258; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 42a9858f spike(x43): a Bulk member's share of its own link; node 97241559cfc61e85; env [SHOAL_SPIKE_GATE=5000,16]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side C: b1b871d6 docs(scans): O234 applied: a string lookup passes over a row of a length none of its values has; node af35b95d441bb258; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [ceiling: 64GiB; trickle: 64GiB; device_time: 1s]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 1026.000 [1010.000, 1048.000] | 1052.000 [986.000, 1086.000] | 1.025 | no |
| AnonHugePages loaded MiB hyperion | 745.000 [732.000, 756.000] | 721.000 [700.000, 756.000] | 0.968 | no |
| AnonHugePages loaded MiB titan | 724.000 [704.000, 840.000] | 739.000 [708.000, 786.000] | 1.021 | no |
| AnonHugePages ready MiB europa | 307.000 [306.000, 308.000] | 305.000 [304.000, 308.000] | 0.993 | no |
| AnonHugePages ready MiB hyperion | 279.000 [278.000, 286.000] | 274.000 [272.000, 294.000] | 0.982 | no |
| AnonHugePages ready MiB titan | 282.000 [272.000, 288.000] | 289.000 [288.000, 294.000] | 1.025 | no |
| AnonHugePages rest MiB europa | 1113.000 [1100.000, 1136.000] | 1131.000 [1076.000, 1178.000] | 1.016 | no |
| AnonHugePages rest MiB hyperion | 837.000 [824.000, 850.000] | 816.000 [794.000, 848.000] | 0.975 | no |
| AnonHugePages rest MiB titan | 818.000 [800.000, 932.000] | 833.000 [798.000, 880.000] | 1.018 | no |
| RssAnon loaded MiB europa | 2049.895 [2038.188, 2060.355] | 2055.291 [2046.117, 2093.375] | 1.003 | no |
| RssAnon loaded MiB hyperion | 1935.225 [1916.680, 1984.184] | 1920.676 [1904.074, 1950.328] | 0.992 | no |
| RssAnon loaded MiB titan | 1943.002 [1929.297, 1961.191] | 1941.066 [1909.047, 1948.629] | 0.999 | no |
| RssAnon ready MiB europa | 317.129 [316.762, 317.262] | 316.355 [315.695, 317.016] | 0.998 | no |
| RssAnon ready MiB hyperion | 305.156 [299.781, 308.668] | 301.166 [299.371, 311.574] | 0.987 | no |
| RssAnon ready MiB titan | 303.852 [295.461, 307.203] | 313.061 [303.863, 315.258] | 1.030 | no |
| RssAnon rest MiB europa | 2050.025 [2038.199, 2060.543] | 2054.197 [2046.375, 2093.453] | 1.002 | no |
| RssAnon rest MiB hyperion | 1936.131 [1917.652, 1984.883] | 1917.170 [1901.188, 1951.168] | 0.990 | no |
| RssAnon rest MiB titan | 1943.744 [1930.473, 1961.895] | 1941.721 [1910.469, 1949.145] | 0.999 | no |
| RssFile loaded MiB europa | 23.822 [23.789, 24.078] | 23.932 [23.820, 24.051] | 1.005 | no |
| RssFile loaded MiB hyperion | 25.865 [25.809, 26.266] | 26.363 [26.324, 26.613] | 1.019 | yes |
| RssFile loaded MiB titan | 26.072 [25.773, 26.461] | 26.043 [25.773, 26.383] | 0.999 | no |
| RssFile ready MiB europa | 23.039 [22.855, 23.578] | 23.307 [22.883, 23.551] | 1.012 | no |
| RssFile ready MiB hyperion | 25.645 [25.562, 25.742] | 25.725 [25.691, 25.926] | 1.003 | no |
| RssFile ready MiB titan | 25.656 [25.422, 25.777] | 25.834 [25.414, 25.863] | 1.007 | no |
| RssFile rest MiB europa | 23.822 [23.789, 24.078] | 23.932 [23.820, 24.051] | 1.005 | no |
| RssFile rest MiB hyperion | 25.865 [25.809, 26.266] | 26.363 [26.324, 26.613] | 1.019 | yes |
| RssFile rest MiB titan | 26.072 [25.773, 26.461] | 26.043 [25.773, 26.383] | 0.999 | no |
| VmRSS loaded MiB europa | 2073.859 [2061.977, 2084.148] | 2079.227 [2070.121, 2117.234] | 1.003 | no |
| VmRSS loaded MiB hyperion | 1961.035 [1942.598, 2010.449] | 1947.039 [1930.398, 1976.941] | 0.993 | no |
| VmRSS loaded MiB titan | 1969.383 [1955.141, 1986.965] | 1967.283 [1934.820, 1974.664] | 0.999 | no |
| VmRSS ready MiB europa | 340.088 [339.926, 340.691] | 339.789 [338.992, 339.898] | 0.999 | yes |
| VmRSS ready MiB hyperion | 330.861 [325.344, 334.289] | 326.877 [325.090, 337.500] | 0.988 | no |
| VmRSS ready MiB titan | 329.387 [321.125, 332.980] | 338.902 [329.711, 340.672] | 1.029 | no |
| VmRSS rest MiB europa | 2073.990 [2061.988, 2084.336] | 2078.133 [2070.379, 2117.312] | 1.002 | no |
| VmRSS rest MiB hyperion | 1961.941 [1943.570, 2011.148] | 1943.514 [1927.551, 1977.781] | 0.991 | no |
| VmRSS rest MiB titan | 1970.125 [1956.316, 1987.668] | 1967.938 [1936.242, 1975.180] | 0.999 | no |
| compacting segments mean europa | 0.016 [0.013, 0.020] | 0.020 [0.013, 0.026] | 1.201 | no |
| compacting segments mean hyperion | 0.065 [0.052, 0.074] | 0.072 [0.052, 0.078] | 1.102 | no |
| compacting segments mean titan | 0.061 [0.052, 0.078] | 0.063 [0.043, 0.095] | 1.033 | no |
| compacting segments most europa | 1.000 [1.000, 2.000] | 1.500 [1.000, 2.000] | 1.500 | no |
| compacting segments most hyperion | 2.000 [2.000, 2.000] | 3.000 [2.000, 3.000] | 1.500 | no |
| compacting segments most titan | 2.000 [2.000, 2.000] | 2.000 [2.000, 4.000] | 1.000 | no |
| insert100 MiB written/s europa | 29.077 [28.627, 29.298] | 28.878 [28.717, 29.209] | 0.993 | no |
| insert100 MiB written/s hyperion | 8.578 [8.545, 8.629] | 8.568 [8.492, 8.635] | 0.999 | no |
| insert100 MiB written/s titan | 8.529 [8.381, 8.558] | 8.589 [8.383, 8.613] | 1.007 | no |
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
| insert100 insert p50_ms | 19.935 [19.887, 20.335] | 20.247 [20.047, 20.335] | 1.016 | no |
| insert100 insert p999_ms | 52.575 [47.615, 70.655] | 54.559 [51.007, 64.351] | 1.038 | no |
| insert100 insert p99_ms | 38.863 [37.087, 40.703] | 39.231 [38.655, 41.503] | 1.009 | no |
| insert100 insert per_sec | 2500.375 [2500.342, 2500.442] | 2500.350 [2500.325, 2500.383] | 1.000 | no |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 2317.430 [2305.227, 2332.480] | 2313.465 [2308.137, 2331.391] | 0.998 | no |
| peak resident MiB hyperion | 2095.428 [2063.898, 2102.453] | 2052.311 [2021.473, 2097.730] | 0.979 | no |
| peak resident MiB titan | 2071.002 [2048.773, 2088.688] | 2071.166 [2048.414, 2075.824] | 1.000 | no |
| rw50 MiB written/s europa | 32.460 [31.771, 32.639] | 32.372 [32.075, 32.712] | 0.997 | no |
| rw50 MiB written/s hyperion | 9.954 [9.898, 10.033] | 9.936 [9.922, 9.951] | 0.998 | no |
| rw50 MiB written/s titan | 9.883 [9.856, 9.963] | 9.839 [9.803, 9.974] | 0.995 | no |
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
| rw50 insert p50_ms | 19.519 [19.391, 19.807] | 19.479 [19.295, 19.663] | 0.998 | no |
| rw50 insert p999_ms | 49.679 [47.295, 51.551] | 51.519 [48.575, 52.223] | 1.037 | no |
| rw50 insert p99_ms | 36.159 [35.551, 36.767] | 36.575 [35.583, 37.407] | 1.012 | no |
| rw50 insert per_sec | 2900.417 [2900.400, 2900.442] | 2900.433 [2900.400, 2900.450] | 1.000 | no |
| rw50 read p50_ms | 0.938 [0.921, 0.946] | 0.936 [0.931, 0.944] | 0.998 | no |
| rw50 read p999_ms | 2.698 [2.687, 2.815] | 2.750 [2.693, 2.807] | 1.019 | no |
| rw50 read p99_ms | 2.147 [2.131, 2.163] | 2.138 [2.131, 2.163] | 0.996 | no |
| rw50 read per_sec | 2900.021 [2900.017, 2900.033] | 2900.029 [2900.017, 2900.042] | 1.000 | no |
| wal appends a sync europa | 0.575 [0.568, 0.581] | 0.578 [0.571, 0.580] | 1.007 | no |
| wal appends a sync hyperion | 6.731 [6.672, 6.777] | 6.767 [6.709, 6.829] | 1.005 | no |
| wal appends a sync titan | 6.664 [6.568, 6.759] | 6.645 [6.617, 6.799] | 0.997 | no |
| wal ms a batch written and synced europa | 0.127 [0.125, 0.130] | 0.130 [0.127, 0.131] | 1.020 | no |
| wal ms a batch written and synced hyperion | 12.268 [12.241, 12.331] | 12.260 [12.081, 12.346] | 0.999 | no |
| wal ms a batch written and synced titan | 12.091 [12.079, 12.174] | 12.142 [12.102, 12.181] | 1.004 | no |
| wal segments mean europa | 24.045 [24.009, 24.072] | 24.051 [24.048, 24.070] | 1.000 | no |
| wal segments mean hyperion | 23.426 [23.377, 23.426] | 23.430 [23.422, 23.487] | 1.000 | no |
| wal segments mean titan | 23.450 [23.403, 23.457] | 23.439 [23.390, 23.455] | 1.000 | no |
| wal segments most europa | 42.000 [42.000, 42.000] | 42.000 [42.000, 42.000] | 1.000 | no |
| wal segments most hyperion | 40.000 [40.000, 40.000] | 40.000 [40.000, 40.000] | 1.000 | no |
| wal segments most titan | 40.000 [40.000, 40.000] | 40.000 [40.000, 40.000] | 1.000 | no |
| wal syncs/s europa | 4617.694 [4600.818, 4658.784] | 4604.736 [4577.860, 4649.842] | 0.997 | no |
| wal syncs/s hyperion | 349.965 [347.964, 349.966] | 348.970 [346.965, 353.963] | 0.997 | no |
| wal syncs/s titan | 352.965 [351.960, 353.964] | 351.469 [350.966, 352.978] | 0.996 | no |