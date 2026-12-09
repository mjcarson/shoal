side side A: c0f9742c perf(deploy): O194 every node's allocator collects its heap at mimalloc's ceiling; node 7fd8bd41cf0102d8; env [MIMALLOC_GENERIC_COLLECT=10000]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]
side side B: c0f9742c perf(deploy): O194 every node's allocator collects its heap at mimalloc's ceiling; node 7fd8bd41cf0102d8; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 741.000 [730.000, 764.000] | 682.000 [668.000, 702.000] | 0.920 | yes |
| AnonHugePages loaded MiB hyperion | 629.000 [618.000, 662.000] | 630.000 [610.000, 654.000] | 1.002 | no |
| AnonHugePages loaded MiB titan | 655.000 [654.000, 680.000] | 638.000 [630.000, 664.000] | 0.974 | no |
| AnonHugePages ready MiB europa | 288.000 [280.000, 294.000] | 293.000 [292.000, 294.000] | 1.017 | no |
| AnonHugePages ready MiB hyperion | 265.000 [250.000, 270.000] | 263.000 [256.000, 278.000] | 0.992 | no |
| AnonHugePages ready MiB titan | 280.000 [266.000, 288.000] | 279.000 [274.000, 280.000] | 0.996 | no |
| AnonHugePages rest MiB europa | 827.000 [816.000, 846.000] | 772.000 [758.000, 794.000] | 0.933 | yes |
| AnonHugePages rest MiB hyperion | 719.000 [704.000, 750.000] | 725.000 [706.000, 746.000] | 1.008 | no |
| AnonHugePages rest MiB titan | 742.000 [742.000, 764.000] | 733.000 [726.000, 758.000] | 0.988 | no |
| RssAnon loaded MiB europa | 1774.531 [1741.430, 2134.359] | 1806.543 [1725.930, 1891.676] | 1.018 | no |
| RssAnon loaded MiB hyperion | 1643.465 [1615.402, 2065.648] | 1700.760 [1569.906, 1843.074] | 1.035 | no |
| RssAnon loaded MiB titan | 1635.766 [1603.453, 2039.316] | 1705.318 [1584.988, 1881.465] | 1.043 | no |
| RssAnon ready MiB europa | 311.787 [308.094, 314.402] | 312.824 [311.465, 316.207] | 1.003 | no |
| RssAnon ready MiB hyperion | 296.406 [290.879, 299.891] | 296.568 [290.391, 302.930] | 1.001 | no |
| RssAnon ready MiB titan | 304.102 [300.512, 305.570] | 303.131 [301.246, 304.691] | 0.997 | no |
| RssAnon rest MiB europa | 1773.342 [1740.223, 2133.062] | 1806.518 [1725.996, 1891.680] | 1.019 | no |
| RssAnon rest MiB hyperion | 1647.844 [1617.824, 2067.547] | 1706.539 [1575.223, 1844.578] | 1.036 | no |
| RssAnon rest MiB titan | 1637.943 [1604.758, 2036.848] | 1710.992 [1590.047, 1884.113] | 1.045 | no |
| RssFile loaded MiB europa | 29.826 [29.758, 29.859] | 29.789 [29.695, 30.027] | 0.999 | no |
| RssFile loaded MiB hyperion | 34.998 [32.508, 35.562] | 35.582 [34.367, 35.707] | 1.017 | no |
| RssFile loaded MiB titan | 34.379 [32.992, 35.434] | 35.037 [34.316, 35.746] | 1.019 | no |
| RssFile ready MiB europa | 28.490 [28.445, 28.594] | 28.602 [28.570, 28.965] | 1.004 | no |
| RssFile ready MiB hyperion | 34.076 [33.305, 34.742] | 34.695 [33.500, 34.770] | 1.018 | no |
| RssFile ready MiB titan | 33.480 [33.242, 34.582] | 34.137 [33.238, 34.852] | 1.020 | no |
| RssFile rest MiB europa | 29.826 [29.758, 29.859] | 29.789 [29.695, 30.027] | 0.999 | no |
| RssFile rest MiB hyperion | 34.998 [32.320, 35.562] | 35.582 [34.367, 35.707] | 1.017 | no |
| RssFile rest MiB titan | 34.379 [32.992, 35.434] | 35.037 [34.316, 35.746] | 1.019 | no |
| VmRSS loaded MiB europa | 1804.332 [1771.238, 2164.219] | 1836.332 [1755.957, 1921.371] | 1.018 | no |
| VmRSS loaded MiB hyperion | 1678.471 [1650.949, 2098.156] | 1736.342 [1605.613, 1877.441] | 1.034 | no |
| VmRSS loaded MiB titan | 1670.617 [1637.941, 2072.309] | 1740.986 [1619.305, 1915.949] | 1.042 | no |
| VmRSS ready MiB europa | 340.307 [336.578, 342.898] | 341.592 [340.035, 344.840] | 1.004 | no |
| VmRSS ready MiB hyperion | 330.482 [324.184, 334.633] | 331.264 [325.160, 336.430] | 1.002 | no |
| VmRSS ready MiB titan | 337.455 [334.148, 340.012] | 336.859 [335.301, 339.543] | 0.998 | no |
| VmRSS rest MiB europa | 1803.143 [1770.031, 2162.922] | 1836.307 [1756.023, 1921.375] | 1.018 | no |
| VmRSS rest MiB hyperion | 1682.850 [1653.371, 2099.867] | 1742.121 [1610.930, 1878.945] | 1.035 | no |
| VmRSS rest MiB titan | 1672.795 [1639.246, 2069.840] | 1746.660 [1624.363, 1918.598] | 1.044 | no |
| compacting segments mean europa | 0.017 [0.013, 0.024] | 0.015 [0.007, 0.024] | 0.878 | no |
| compacting segments mean hyperion | 0.078 [0.052, 0.091] | 0.054 [0.035, 0.091] | 0.694 | no |
| compacting segments mean titan | 0.063 [0.052, 0.091] | 0.065 [0.057, 0.087] | 1.037 | no |
| compacting segments most europa | 2.000 [1.000, 2.000] | 1.000 [1.000, 2.000] | 0.500 | no |
| compacting segments most hyperion | 3.000 [3.000, 4.000] | 2.000 [2.000, 2.000] | 0.667 | yes |
| compacting segments most titan | 2.000 [2.000, 3.000] | 2.000 [2.000, 3.000] | 1.000 | no |
| insert100 MiB written/s europa | 25.679 [25.356, 34.681] | 26.274 [25.334, 30.217] | 1.023 | no |
| insert100 MiB written/s hyperion | 8.737 [8.445, 10.993] | 8.868 [8.562, 10.135] | 1.015 | no |
| insert100 MiB written/s titan | 8.815 [8.436, 11.333] | 8.780 [8.452, 10.759] | 0.996 | no |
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
| insert100 insert p50_ms | 16.871 [9.655, 17.295] | 16.731 [13.599, 17.391] | 0.992 | no |
| insert100 insert p999_ms | 39.119 [32.431, 40.063] | 39.487 [36.191, 39.775] | 1.009 | no |
| insert100 insert p99_ms | 31.623 [25.007, 32.415] | 31.967 [28.559, 32.527] | 1.011 | no |
| insert100 insert per_sec | 1833.646 [1782.700, 2943.008] | 1834.879 [1774.908, 2272.508] | 1.001 | no |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 2021.291 [1980.703, 2311.785] | 2048.723 [1992.281, 2229.223] | 1.014 | no |
| peak resident MiB hyperion | 1845.941 [1825.594, 2192.938] | 1900.131 [1823.355, 2092.887] | 1.029 | no |
| peak resident MiB titan | 1835.723 [1806.316, 2203.766] | 1915.229 [1855.477, 2047.539] | 1.043 | no |
| rw50 MiB written/s europa | 27.788 [27.660, 38.456] | 28.463 [27.428, 33.422] | 1.024 | no |
| rw50 MiB written/s hyperion | 8.464 [8.317, 12.347] | 8.743 [8.331, 10.360] | 1.033 | no |
| rw50 MiB written/s titan | 8.450 [8.349, 12.449] | 8.866 [8.337, 10.956] | 1.049 | no |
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
| rw50 insert p50_ms | 16.455 [8.951, 17.199] | 15.811 [10.799, 16.895] | 0.961 | no |
| rw50 insert p999_ms | 37.199 [28.991, 38.463] | 37.183 [32.127, 38.079] | 1.000 | no |
| rw50 insert p99_ms | 30.727 [21.439, 31.919] | 30.175 [25.535, 31.423] | 0.982 | no |
| rw50 insert per_sec | 1844.004 [1769.617, 3207.567] | 1906.883 [1800.258, 2669.675] | 1.034 | no |
| rw50 read p50_ms | 0.238 [0.220, 0.239] | 0.238 [0.224, 0.239] | 1.002 | no |
| rw50 read p999_ms | 1.513 [1.406, 1.881] | 1.471 [1.372, 1.670] | 0.973 | no |
| rw50 read p99_ms | 0.855 [0.809, 0.915] | 0.845 [0.784, 0.910] | 0.988 | no |
| rw50 read per_sec | 1844.517 [1769.725, 3207.317] | 1908.504 [1800.917, 2666.600] | 1.035 | no |
| wal appends a sync europa | 0.590 [0.585, 0.597] | 0.602 [0.590, 0.612] | 1.019 | no |
| wal appends a sync hyperion | 5.110 [5.008, 5.248] | 5.144 [4.998, 5.382] | 1.007 | no |
| wal appends a sync titan | 4.938 [4.927, 5.144] | 4.886 [4.840, 4.940] | 0.990 | no |
| wal ms a batch written and synced europa | 0.139 [0.133, 0.141] | 0.141 [0.139, 0.143] | 1.014 | no |
| wal ms a batch written and synced hyperion | 12.087 [5.589, 12.170] | 11.902 [10.726, 12.167] | 0.985 | no |
| wal ms a batch written and synced titan | 11.314 [5.416, 11.937] | 11.011 [5.455, 11.915] | 0.973 | no |
| wal segments mean europa | 22.846 [22.797, 28.474] | 23.499 [22.854, 26.430] | 1.029 | no |
| wal segments mean hyperion | 22.213 [22.173, 27.948] | 22.872 [22.230, 26.065] | 1.030 | no |
| wal segments mean titan | 22.235 [22.208, 28.035] | 22.898 [22.278, 26.126] | 1.030 | no |
| wal segments most europa | 36.000 [36.000, 48.000] | 39.000 [36.000, 42.000] | 1.083 | no |
| wal segments most hyperion | 35.500 [35.000, 50.000] | 37.500 [35.000, 45.000] | 1.056 | no |
| wal segments most titan | 35.500 [35.000, 50.000] | 37.500 [35.000, 45.000] | 1.056 | no |
| wal syncs/s europa | 3165.327 [3101.885, 5955.680] | 3248.786 [3079.808, 4989.786] | 1.026 | no |
| wal syncs/s hyperion | 353.969 [351.965, 653.928] | 357.966 [351.967, 390.959] | 1.011 | no |
| wal syncs/s titan | 373.963 [357.962, 667.934] | 384.466 [357.965, 665.935] | 1.028 | no |
