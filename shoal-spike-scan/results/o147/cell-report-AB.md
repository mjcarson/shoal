side side A: 35b4eb4d lab(io-workers): a quick pass runs one side-round of every side AB_ORDER names; node 68b11e13f6991176; env []; wal [buffered]; segment [default]; iowq [own]
side side B: 35b4eb4d lab(io-workers): a quick pass runs one side-round of every side AB_ORDER names; node 68b11e13f6991176; env []; wal [buffered]; segment [default]; iowq [control]
side side C: 35b4eb4d lab(io-workers): a quick pass runs one side-round of every side AB_ORDER names; node 68b11e13f6991176; env []; wal [buffered]; segment [default]; iowq [spare]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 910.000 [896.000, 966.000] | 964.000 [866.000, 990.000] | 1.059 | no |
| AnonHugePages loaded MiB hyperion | 710.000 [678.000, 734.000] | 707.000 [698.000, 710.000] | 0.996 | no |
| AnonHugePages loaded MiB titan | 718.000 [686.000, 754.000] | 708.000 [668.000, 722.000] | 0.986 | no |
| AnonHugePages ready MiB europa | 242.000 [234.000, 250.000] | 250.000 [230.000, 252.000] | 1.033 | no |
| AnonHugePages ready MiB hyperion | 223.000 [222.000, 238.000] | 235.000 [230.000, 240.000] | 1.054 | no |
| AnonHugePages ready MiB titan | 228.000 [222.000, 230.000] | 233.000 [224.000, 240.000] | 1.022 | no |
| AnonHugePages rest MiB europa | 992.000 [978.000, 1048.000] | 1050.000 [948.000, 1076.000] | 1.058 | no |
| AnonHugePages rest MiB hyperion | 803.000 [774.000, 824.000] | 801.000 [784.000, 804.000] | 0.998 | no |
| AnonHugePages rest MiB titan | 812.000 [778.000, 850.000] | 799.000 [756.000, 816.000] | 0.984 | no |
| RssAnon loaded MiB europa | 1675.836 [1674.930, 1722.641] | 1631.943 [1551.418, 1673.105] | 0.974 | yes |
| RssAnon loaded MiB hyperion | 1557.906 [1552.664, 1580.223] | 1490.006 [1461.766, 1505.992] | 0.956 | yes |
| RssAnon loaded MiB titan | 1585.637 [1561.094, 1638.258] | 1480.898 [1470.652, 1498.453] | 0.934 | yes |
| RssAnon ready MiB europa | 260.758 [259.582, 261.305] | 261.076 [260.992, 261.785] | 1.001 | no |
| RssAnon ready MiB hyperion | 252.223 [251.105, 253.152] | 255.475 [252.621, 257.746] | 1.013 | no |
| RssAnon ready MiB titan | 251.455 [246.348, 252.516] | 254.709 [253.797, 256.418] | 1.013 | yes |
| RssAnon rest MiB europa | 1675.607 [1674.426, 1720.914] | 1629.883 [1550.914, 1673.148] | 0.973 | yes |
| RssAnon rest MiB hyperion | 1555.326 [1543.738, 1579.527] | 1489.471 [1462.586, 1506.387] | 0.958 | yes |
| RssAnon rest MiB titan | 1585.000 [1560.664, 1637.832] | 1479.982 [1471.129, 1497.945] | 0.934 | yes |
| RssFile loaded MiB europa | 24.594 [24.254, 24.781] | 27.346 [27.250, 27.531] | 1.112 | yes |
| RssFile loaded MiB hyperion | 31.506 [31.195, 31.637] | 31.484 [31.418, 31.902] | 0.999 | no |
| RssFile loaded MiB titan | 31.486 [31.258, 31.883] | 31.580 [31.516, 31.734] | 1.003 | no |
| RssFile ready MiB europa | 26.611 [26.359, 26.672] | 26.846 [26.562, 26.969] | 1.009 | no |
| RssFile ready MiB hyperion | 30.936 [30.805, 31.137] | 31.266 [31.105, 31.402] | 1.011 | no |
| RssFile ready MiB titan | 31.119 [30.930, 31.250] | 31.328 [30.977, 31.363] | 1.007 | no |
| RssFile rest MiB europa | 24.594 [24.254, 24.781] | 27.346 [27.250, 27.531] | 1.112 | yes |
| RssFile rest MiB hyperion | 31.506 [31.195, 31.637] | 31.484 [31.418, 31.902] | 0.999 | no |
| RssFile rest MiB titan | 31.486 [31.258, 31.883] | 31.580 [31.516, 31.734] | 1.003 | no |
| VmRSS loaded MiB europa | 1700.188 [1699.711, 1747.379] | 1659.334 [1578.738, 1700.477] | 0.976 | no |
| VmRSS loaded MiB hyperion | 1589.463 [1583.859, 1611.758] | 1521.666 [1493.270, 1537.457] | 0.957 | yes |
| VmRSS loaded MiB titan | 1617.006 [1592.977, 1669.750] | 1512.572 [1502.168, 1530.000] | 0.935 | yes |
| VmRSS ready MiB europa | 287.268 [286.254, 287.867] | 287.965 [287.875, 288.348] | 1.002 | yes |
| VmRSS ready MiB hyperion | 283.285 [281.910, 284.035] | 286.740 [283.727, 289.148] | 1.012 | no |
| VmRSS ready MiB titan | 282.535 [277.598, 283.523] | 286.070 [284.773, 287.715] | 1.013 | yes |
| VmRSS rest MiB europa | 1699.959 [1699.207, 1745.652] | 1657.273 [1578.234, 1700.520] | 0.975 | no |
| VmRSS rest MiB hyperion | 1586.662 [1575.375, 1611.062] | 1521.131 [1494.090, 1537.852] | 0.959 | yes |
| VmRSS rest MiB titan | 1616.369 [1592.547, 1669.324] | 1511.656 [1502.645, 1529.492] | 0.935 | yes |
| compacting segments mean europa | 0.007 [0.002, 0.009] | 0.001 [0.000, 0.007] | 0.167 | no |
| compacting segments mean hyperion | 0.024 [0.017, 0.030] | 0.026 [0.013, 0.030] | 1.091 | no |
| compacting segments mean titan | 0.028 [0.022, 0.043] | 0.030 [0.026, 0.035] | 1.079 | no |
| compacting segments most europa | 1.000 [1.000, 1.000] | 0.500 [0.000, 2.000] | 0.500 | no |
| compacting segments most hyperion | 2.000 [1.000, 2.000] | 1.500 [1.000, 3.000] | 0.750 | no |
| compacting segments most titan | 2.000 [2.000, 2.000] | 2.000 [1.000, 3.000] | 1.000 | no |
| insert100 MiB written/s europa | 26.364 [26.098, 26.545] | 22.787 [22.669, 23.032] | 0.864 | yes |
| insert100 MiB written/s hyperion | 8.448 [8.409, 8.551] | 6.495 [6.417, 6.529] | 0.769 | yes |
| insert100 MiB written/s titan | 8.439 [8.422, 8.480] | 6.463 [6.404, 6.569] | 0.766 | yes |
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
| insert100 insert p50_ms | 17.279 [17.039, 17.359] | 22.663 [22.479, 22.943] | 1.312 | yes |
| insert100 insert p999_ms | 40.735 [39.871, 41.983] | 58.623 [58.431, 59.583] | 1.439 | yes |
| insert100 insert p99_ms | 31.927 [31.263, 32.079] | 46.671 [45.951, 47.455] | 1.462 | yes |
| insert100 insert per_sec | 1788.150 [1781.400, 1817.425] | 1366.679 [1352.908, 1373.658] | 0.764 | yes |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 1894.711 [1868.340, 1960.926] | 1723.551 [1690.273, 1782.777] | 0.910 | yes |
| peak resident MiB hyperion | 1705.270 [1655.055, 1793.809] | 1590.365 [1574.059, 1601.145] | 0.933 | yes |
| peak resident MiB titan | 1725.650 [1673.641, 1747.848] | 1595.033 [1586.637, 1612.656] | 0.924 | yes |
| rw50 MiB written/s europa | 26.099 [25.705, 26.768] | 22.811 [22.721, 23.083] | 0.874 | yes |
| rw50 MiB written/s hyperion | 8.197 [8.130, 8.339] | 7.309 [7.244, 7.428] | 0.892 | yes |
| rw50 MiB written/s titan | 8.202 [8.122, 8.290] | 7.351 [7.222, 7.391] | 0.896 | yes |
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
| rw50 insert p50_ms | 16.983 [16.815, 17.039] | 22.847 [22.719, 23.199] | 1.345 | yes |
| rw50 insert p999_ms | 40.719 [40.479, 41.151] | 59.359 [58.367, 60.095] | 1.458 | yes |
| rw50 insert p99_ms | 31.639 [30.879, 31.903] | 47.215 [46.463, 47.839] | 1.492 | yes |
| rw50 insert per_sec | 1793.717 [1785.600, 1813.075] | 1344.829 [1324.200, 1352.542] | 0.750 | yes |
| rw50 read p50_ms | 0.227 [0.224, 0.228] | 0.226 [0.224, 0.230] | 0.996 | no |
| rw50 read p999_ms | 1.429 [1.368, 1.751] | 1.764 [1.530, 2.135] | 1.235 | no |
| rw50 read p99_ms | 0.734 [0.684, 0.764] | 0.715 [0.684, 0.773] | 0.973 | no |
| rw50 read per_sec | 1794.550 [1785.867, 1813.717] | 1345.792 [1324.875, 1352.592] | 0.750 | yes |
| wal appends a sync europa | 0.586 [0.580, 0.593] | 0.557 [0.554, 0.563] | 0.949 | yes |
| wal appends a sync hyperion | 4.996 [4.934, 5.071] | 5.034 [4.993, 5.053] | 1.008 | no |
| wal appends a sync titan | 4.987 [4.977, 5.014] | 5.064 [5.029, 5.070] | 1.016 | yes |
| wal ms a batch written and synced europa | 0.139 [0.133, 0.142] | 0.115 [0.113, 0.117] | 0.823 | yes |
| wal ms a batch written and synced hyperion | 12.024 [11.951, 12.118] | 16.450 [16.188, 16.520] | 1.368 | yes |
| wal ms a batch written and synced titan | 11.949 [11.929, 12.024] | 16.467 [16.356, 16.485] | 1.378 | yes |
| wal segments mean europa | 21.946 [21.748, 22.007] | 19.638 [19.588, 19.675] | 0.895 | yes |
| wal segments mean hyperion | 21.476 [21.299, 21.506] | 19.043 [19.004, 19.087] | 0.887 | yes |
| wal segments mean titan | 21.496 [21.325, 21.519] | 19.041 [19.026, 19.130] | 0.886 | yes |
| wal segments most europa | 36.000 [36.000, 36.000] | 30.000 [30.000, 30.000] | 0.833 | yes |
| wal segments most hyperion | 35.000 [35.000, 35.000] | 30.000 [30.000, 30.000] | 0.857 | yes |
| wal segments most titan | 35.000 [35.000, 35.000] | 30.000 [30.000, 30.000] | 0.857 | yes |
| wal syncs/s europa | 3123.300 [3090.796, 3209.814] | 2507.868 [2474.918, 2546.889] | 0.803 | yes |
| wal syncs/s hyperion | 354.969 [351.972, 357.969] | 269.973 [267.977, 273.969] | 0.761 | yes |
| wal syncs/s titan | 357.962 [355.965, 357.971] | 270.479 [269.967, 271.968] | 0.756 | yes |
