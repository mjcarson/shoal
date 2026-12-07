side side A: 5f71ec1f test(scans): O192's harness, every poll of every compaction job timed by its phases; node 25fe6cb1c667b539; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]
side side B: 238e5801 perf(scans): O192 a segment's merge gives its shard up between items; node 5ba6ec7f420c6f0d; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 1383.000 [1346.000, 1442.000] | 810.000 [720.000, 852.000] | 0.586 | yes |
| AnonHugePages loaded MiB hyperion | 1182.000 [1094.000, 1258.000] | 605.000 [568.000, 636.000] | 0.512 | yes |
| AnonHugePages loaded MiB titan | 1180.000 [1142.000, 1216.000] | 680.000 [574.000, 706.000] | 0.576 | yes |
| AnonHugePages ready MiB europa | 286.000 [268.000, 294.000] | 282.000 [276.000, 292.000] | 0.986 | no |
| AnonHugePages ready MiB hyperion | 255.000 [250.000, 262.000] | 260.000 [256.000, 266.000] | 1.020 | no |
| AnonHugePages ready MiB titan | 273.000 [262.000, 282.000] | 268.000 [268.000, 278.000] | 0.982 | no |
| AnonHugePages rest MiB europa | 1384.000 [1350.000, 1432.000] | 808.000 [724.000, 850.000] | 0.584 | yes |
| AnonHugePages rest MiB hyperion | 1206.000 [1112.000, 1290.000] | 626.000 [600.000, 664.000] | 0.519 | yes |
| AnonHugePages rest MiB titan | 1203.000 [1170.000, 1238.000] | 710.000 [598.000, 732.000] | 0.590 | yes |
| RssAnon loaded MiB europa | 2145.084 [2113.328, 2155.668] | 1974.713 [1967.562, 2003.855] | 0.921 | yes |
| RssAnon loaded MiB hyperion | 2086.334 [2052.934, 2099.062] | 1906.543 [1891.152, 1971.090] | 0.914 | yes |
| RssAnon loaded MiB titan | 2097.691 [2088.129, 2136.520] | 1927.180 [1910.602, 1966.258] | 0.919 | yes |
| RssAnon ready MiB europa | 310.703 [310.383, 313.914] | 312.098 [308.770, 313.824] | 1.004 | no |
| RssAnon ready MiB hyperion | 294.227 [288.684, 295.836] | 294.518 [292.406, 296.137] | 1.001 | no |
| RssAnon ready MiB titan | 300.803 [295.980, 304.238] | 299.197 [296.434, 302.215] | 0.995 | no |
| RssAnon rest MiB europa | 2138.363 [2112.027, 2154.500] | 1973.627 [1966.711, 1994.117] | 0.923 | yes |
| RssAnon rest MiB hyperion | 2085.434 [2052.414, 2099.188] | 1905.812 [1887.109, 1969.113] | 0.914 | yes |
| RssAnon rest MiB titan | 2093.631 [2088.168, 2133.285] | 1920.133 [1910.035, 1965.949] | 0.917 | yes |
| RssFile loaded MiB europa | 29.773 [29.598, 29.961] | 29.742 [29.496, 29.910] | 0.999 | no |
| RssFile loaded MiB hyperion | 34.535 [34.477, 34.586] | 34.846 [34.715, 34.898] | 1.009 | yes |
| RssFile loaded MiB titan | 34.645 [34.445, 34.680] | 34.988 [34.688, 35.156] | 1.010 | yes |
| RssFile ready MiB europa | 28.836 [28.348, 28.961] | 28.555 [28.184, 28.723] | 0.990 | no |
| RssFile ready MiB hyperion | 33.740 [33.668, 33.773] | 34.039 [33.883, 34.141] | 1.009 | yes |
| RssFile ready MiB titan | 34.018 [33.695, 34.051] | 34.082 [33.938, 34.273] | 1.002 | no |
| RssFile rest MiB europa | 29.773 [29.598, 29.961] | 29.742 [29.496, 29.910] | 0.999 | no |
| RssFile rest MiB hyperion | 34.535 [34.477, 34.586] | 34.846 [34.715, 34.898] | 1.009 | yes |
| RssFile rest MiB titan | 34.645 [34.445, 34.680] | 34.988 [34.688, 35.156] | 1.010 | yes |
| VmRSS loaded MiB europa | 2175.018 [2142.926, 2185.309] | 2004.455 [1997.059, 2033.766] | 0.922 | yes |
| VmRSS loaded MiB hyperion | 2120.855 [2087.520, 2133.566] | 1941.318 [1926.008, 2005.988] | 0.915 | yes |
| VmRSS loaded MiB titan | 2132.254 [2122.793, 2171.145] | 1962.102 [1945.574, 2001.262] | 0.920 | yes |
| VmRSS ready MiB europa | 339.492 [338.879, 342.820] | 340.551 [337.430, 342.273] | 1.003 | no |
| VmRSS ready MiB hyperion | 327.947 [322.410, 329.590] | 328.496 [326.410, 330.277] | 1.002 | no |
| VmRSS ready MiB titan | 334.846 [329.980, 337.934] | 333.184 [330.707, 336.344] | 0.995 | no |
| VmRSS rest MiB europa | 2168.297 [2141.625, 2184.141] | 2003.369 [1996.207, 2024.027] | 0.924 | yes |
| VmRSS rest MiB hyperion | 2119.955 [2087.000, 2133.691] | 1940.588 [1921.965, 2004.012] | 0.915 | yes |
| VmRSS rest MiB titan | 2128.193 [2122.832, 2167.910] | 1955.055 [1945.008, 2000.953] | 0.919 | yes |
| compacting segments mean europa | 0.015 [0.009, 0.021] | 0.013 [0.009, 0.034] | 0.856 | no |
| compacting segments mean hyperion | 0.042 [0.034, 0.042] | 0.064 [0.051, 0.076] | 1.500 | yes |
| compacting segments mean titan | 0.056 [0.034, 0.068] | 0.093 [0.008, 0.094] | 1.678 | no |
| compacting segments most europa | 1.000 [1.000, 2.000] | 1.000 [1.000, 4.000] | 1.000 | no |
| compacting segments most hyperion | 2.000 [1.000, 2.000] | 2.000 [2.000, 3.000] | 1.000 | no |
| compacting segments most titan | 1.500 [1.000, 2.000] | 3.500 [1.000, 5.000] | 2.333 | no |
| insert100 MiB written/s europa | 39.954 [39.850, 40.504] | 40.188 [39.784, 40.563] | 1.006 | no |
| insert100 MiB written/s hyperion | 12.983 [12.939, 13.045] | 13.000 [12.927, 13.050] | 1.001 | no |
| insert100 MiB written/s titan | 13.015 [12.898, 13.186] | 13.227 [12.902, 13.353] | 1.016 | no |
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
| insert100 insert p50_ms | 8.563 [8.551, 8.663] | 8.591 [8.575, 8.631] | 1.003 | no |
| insert100 insert p999_ms | 31.639 [30.911, 32.575] | 21.143 [20.943, 21.295] | 0.668 | yes |
| insert100 insert p99_ms | 17.191 [17.119, 17.375] | 16.951 [16.847, 17.103] | 0.986 | yes |
| insert100 insert per_sec | 3655.225 [3616.075, 3668.925] | 3660.825 [3649.383, 3670.892] | 1.002 | no |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 2177.426 [2157.570, 2201.918] | 2008.285 [1998.043, 2041.367] | 0.922 | yes |
| peak resident MiB hyperion | 2119.578 [2104.590, 2139.957] | 1998.418 [1987.168, 2026.062] | 0.943 | yes |
| peak resident MiB titan | 2159.516 [2148.328, 2210.691] | 2005.736 [1979.008, 2029.539] | 0.929 | yes |
| wal appends a sync europa | 0.613 [0.608, 0.618] | 0.612 [0.607, 0.619] | 0.998 | no |
| wal appends a sync hyperion | 5.254 [5.238, 5.282] | 5.265 [5.201, 5.299] | 1.002 | no |
| wal appends a sync titan | 5.246 [5.223, 5.253] | 5.242 [5.227, 5.256] | 0.999 | no |
| wal ms a batch written and synced europa | 0.134 [0.132, 0.135] | 0.134 [0.133, 0.137] | 1.000 | no |
| wal ms a batch written and synced hyperion | 5.354 [5.344, 5.370] | 5.375 [5.331, 5.418] | 1.004 | no |
| wal ms a batch written and synced titan | 5.352 [5.317, 5.394] | 5.360 [5.334, 5.386] | 1.001 | no |
| wal segments mean europa | 17.139 [17.106, 17.175] | 17.183 [17.145, 17.213] | 1.003 | no |
| wal segments mean hyperion | 16.564 [16.483, 16.602] | 16.589 [16.475, 16.627] | 1.002 | no |
| wal segments mean titan | 16.528 [16.479, 16.556] | 16.600 [16.483, 16.669] | 1.004 | no |
| wal segments most europa | 30.000 [30.000, 30.000] | 30.000 [30.000, 30.000] | 1.000 | no |
| wal segments most hyperion | 30.000 [30.000, 30.000] | 30.000 [30.000, 30.000] | 1.000 | no |
| wal segments most titan | 30.000 [30.000, 30.000] | 30.000 [30.000, 30.000] | 1.000 | no |
| wal syncs/s europa | 5965.179 [5958.810, 6052.799] | 5998.217 [5906.608, 6046.628] | 1.006 | no |
| wal syncs/s hyperion | 674.438 [673.925, 675.931] | 673.440 [669.926, 677.925] | 0.999 | no |
| wal syncs/s titan | 674.928 [669.936, 679.913] | 673.434 [671.929, 674.928] | 0.998 | no |
