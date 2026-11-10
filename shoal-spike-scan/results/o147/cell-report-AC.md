side side A: 35b4eb4d lab(io-workers): a quick pass runs one side-round of every side AB_ORDER names; node 68b11e13f6991176; env []; wal [buffered]; segment [default]; iowq [own]
side side B: 35b4eb4d lab(io-workers): a quick pass runs one side-round of every side AB_ORDER names; node 68b11e13f6991176; env []; wal [buffered]; segment [default]; iowq [control]
side side C: 35b4eb4d lab(io-workers): a quick pass runs one side-round of every side AB_ORDER names; node 68b11e13f6991176; env []; wal [buffered]; segment [default]; iowq [spare]

| figure | A median [range] | C median [range] | C/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 910.000 [896.000, 966.000] | 925.000 [880.000, 956.000] | 1.016 | no |
| AnonHugePages loaded MiB hyperion | 710.000 [678.000, 734.000] | 699.000 [652.000, 710.000] | 0.985 | no |
| AnonHugePages loaded MiB titan | 718.000 [686.000, 754.000] | 684.000 [638.000, 708.000] | 0.953 | no |
| AnonHugePages ready MiB europa | 242.000 [234.000, 250.000] | 236.000 [232.000, 246.000] | 0.975 | no |
| AnonHugePages ready MiB hyperion | 223.000 [222.000, 238.000] | 224.000 [220.000, 232.000] | 1.004 | no |
| AnonHugePages ready MiB titan | 228.000 [222.000, 230.000] | 219.000 [214.000, 224.000] | 0.961 | no |
| AnonHugePages rest MiB europa | 992.000 [978.000, 1048.000] | 1009.000 [956.000, 1032.000] | 1.017 | no |
| AnonHugePages rest MiB hyperion | 803.000 [774.000, 824.000] | 792.000 [740.000, 806.000] | 0.986 | no |
| AnonHugePages rest MiB titan | 812.000 [778.000, 850.000] | 777.000 [732.000, 804.000] | 0.957 | no |
| RssAnon loaded MiB europa | 1675.836 [1674.930, 1722.641] | 1597.570 [1540.457, 1633.172] | 0.953 | yes |
| RssAnon loaded MiB hyperion | 1557.906 [1552.664, 1580.223] | 1474.412 [1446.664, 1509.184] | 0.946 | yes |
| RssAnon loaded MiB titan | 1585.637 [1561.094, 1638.258] | 1448.074 [1418.805, 1461.035] | 0.913 | yes |
| RssAnon ready MiB europa | 260.758 [259.582, 261.305] | 260.324 [259.559, 261.148] | 0.998 | no |
| RssAnon ready MiB hyperion | 252.223 [251.105, 253.152] | 250.965 [248.406, 251.758] | 0.995 | no |
| RssAnon ready MiB titan | 251.455 [246.348, 252.516] | 248.625 [245.699, 252.660] | 0.989 | no |
| RssAnon rest MiB europa | 1675.607 [1674.426, 1720.914] | 1597.393 [1540.277, 1633.453] | 0.953 | yes |
| RssAnon rest MiB hyperion | 1555.326 [1543.738, 1579.527] | 1474.793 [1446.605, 1508.746] | 0.948 | yes |
| RssAnon rest MiB titan | 1585.000 [1560.664, 1637.832] | 1447.441 [1418.242, 1460.973] | 0.913 | yes |
| RssFile loaded MiB europa | 24.594 [24.254, 24.781] | 27.229 [27.109, 27.383] | 1.107 | yes |
| RssFile loaded MiB hyperion | 31.506 [31.195, 31.637] | 31.627 [31.500, 31.879] | 1.004 | no |
| RssFile loaded MiB titan | 31.486 [31.258, 31.883] | 31.609 [31.535, 31.812] | 1.004 | no |
| RssFile ready MiB europa | 26.611 [26.359, 26.672] | 26.570 [26.426, 26.758] | 0.998 | no |
| RssFile ready MiB hyperion | 30.936 [30.805, 31.137] | 31.248 [30.957, 31.359] | 1.010 | no |
| RssFile ready MiB titan | 31.119 [30.930, 31.250] | 31.316 [31.160, 31.398] | 1.006 | no |
| RssFile rest MiB europa | 24.594 [24.254, 24.781] | 27.229 [27.109, 27.383] | 1.107 | yes |
| RssFile rest MiB hyperion | 31.506 [31.195, 31.637] | 31.627 [31.500, 31.879] | 1.004 | no |
| RssFile rest MiB titan | 31.486 [31.258, 31.883] | 31.609 [31.535, 31.812] | 1.004 | no |
| VmRSS loaded MiB europa | 1700.188 [1699.711, 1747.379] | 1624.902 [1567.566, 1660.348] | 0.956 | yes |
| VmRSS loaded MiB hyperion | 1589.463 [1583.859, 1611.758] | 1506.143 [1478.336, 1540.684] | 0.948 | yes |
| VmRSS loaded MiB titan | 1617.006 [1592.977, 1669.750] | 1479.666 [1450.375, 1492.848] | 0.915 | yes |
| VmRSS ready MiB europa | 287.268 [286.254, 287.867] | 287.031 [285.984, 287.633] | 0.999 | no |
| VmRSS ready MiB hyperion | 283.285 [281.910, 284.035] | 282.098 [279.766, 282.945] | 0.996 | no |
| VmRSS ready MiB titan | 282.535 [277.598, 283.523] | 279.980 [276.859, 283.980] | 0.991 | no |
| VmRSS rest MiB europa | 1699.959 [1699.207, 1745.652] | 1624.725 [1567.387, 1660.629] | 0.956 | yes |
| VmRSS rest MiB hyperion | 1586.662 [1575.375, 1611.062] | 1506.523 [1478.277, 1540.246] | 0.949 | yes |
| VmRSS rest MiB titan | 1616.369 [1592.547, 1669.324] | 1479.033 [1449.812, 1492.785] | 0.915 | yes |
| compacting segments mean europa | 0.007 [0.002, 0.009] | 0.001 [0.000, 0.007] | 0.167 | no |
| compacting segments mean hyperion | 0.024 [0.017, 0.030] | 0.035 [0.022, 0.039] | 1.455 | no |
| compacting segments mean titan | 0.028 [0.022, 0.043] | 0.019 [0.017, 0.039] | 0.692 | no |
| compacting segments most europa | 1.000 [1.000, 1.000] | 0.500 [0.000, 2.000] | 0.500 | no |
| compacting segments most hyperion | 2.000 [1.000, 2.000] | 1.500 [1.000, 2.000] | 0.750 | no |
| compacting segments most titan | 2.000 [2.000, 2.000] | 1.500 [1.000, 2.000] | 0.750 | no |
| insert100 MiB written/s europa | 26.364 [26.098, 26.545] | 22.545 [22.187, 22.878] | 0.855 | yes |
| insert100 MiB written/s hyperion | 8.448 [8.409, 8.551] | 6.438 [6.404, 6.546] | 0.762 | yes |
| insert100 MiB written/s titan | 8.439 [8.422, 8.480] | 6.437 [6.432, 6.544] | 0.763 | yes |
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
| insert100 insert p50_ms | 17.279 [17.039, 17.359] | 22.935 [22.575, 23.055] | 1.327 | yes |
| insert100 insert p999_ms | 40.735 [39.871, 41.983] | 60.303 [58.719, 61.343] | 1.480 | yes |
| insert100 insert p99_ms | 31.927 [31.263, 32.079] | 47.583 [47.071, 48.095] | 1.490 | yes |
| insert100 insert per_sec | 1788.150 [1781.400, 1817.425] | 1342.825 [1338.850, 1361.767] | 0.751 | yes |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 1894.711 [1868.340, 1960.926] | 1712.350 [1684.449, 1740.457] | 0.904 | yes |
| peak resident MiB hyperion | 1705.270 [1655.055, 1793.809] | 1577.023 [1567.945, 1615.012] | 0.925 | yes |
| peak resident MiB titan | 1725.650 [1673.641, 1747.848] | 1548.064 [1544.270, 1623.465] | 0.897 | yes |
| rw50 MiB written/s europa | 26.099 [25.705, 26.768] | 22.662 [22.486, 22.810] | 0.868 | yes |
| rw50 MiB written/s hyperion | 8.197 [8.130, 8.339] | 7.286 [7.238, 7.347] | 0.889 | yes |
| rw50 MiB written/s titan | 8.202 [8.122, 8.290] | 7.342 [7.224, 7.478] | 0.895 | yes |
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
| rw50 insert p50_ms | 16.983 [16.815, 17.039] | 23.007 [22.703, 23.311] | 1.355 | yes |
| rw50 insert p999_ms | 40.719 [40.479, 41.151] | 59.919 [58.847, 61.695] | 1.472 | yes |
| rw50 insert p99_ms | 31.639 [30.879, 31.903] | 48.047 [47.039, 48.799] | 1.519 | yes |
| rw50 insert per_sec | 1793.717 [1785.600, 1813.075] | 1324.592 [1306.058, 1342.842] | 0.738 | yes |
| rw50 read p50_ms | 0.227 [0.224, 0.228] | 0.225 [0.224, 0.225] | 0.993 | no |
| rw50 read p999_ms | 1.429 [1.368, 1.751] | 1.760 [1.535, 1.966] | 1.232 | no |
| rw50 read p99_ms | 0.734 [0.684, 0.764] | 0.686 [0.659, 0.713] | 0.934 | no |
| rw50 read per_sec | 1794.550 [1785.867, 1813.717] | 1325.083 [1306.442, 1343.417] | 0.738 | yes |
| wal appends a sync europa | 0.586 [0.580, 0.593] | 0.560 [0.555, 0.565] | 0.956 | yes |
| wal appends a sync hyperion | 4.996 [4.934, 5.071] | 5.033 [5.008, 5.052] | 1.008 | no |
| wal appends a sync titan | 4.987 [4.977, 5.014] | 5.029 [4.985, 5.048] | 1.008 | no |
| wal ms a batch written and synced europa | 0.139 [0.133, 0.142] | 0.125 [0.123, 0.127] | 0.897 | yes |
| wal ms a batch written and synced hyperion | 12.024 [11.951, 12.118] | 16.738 [16.659, 16.806] | 1.392 | yes |
| wal ms a batch written and synced titan | 11.949 [11.929, 12.024] | 16.618 [16.377, 16.867] | 1.391 | yes |
| wal segments mean europa | 21.946 [21.748, 22.007] | 19.578 [19.553, 19.652] | 0.892 | yes |
| wal segments mean hyperion | 21.476 [21.299, 21.506] | 18.987 [18.948, 19.104] | 0.884 | yes |
| wal segments mean titan | 21.496 [21.325, 21.519] | 19.004 [18.970, 19.117] | 0.884 | yes |
| wal segments most europa | 36.000 [36.000, 36.000] | 30.000 [30.000, 30.000] | 0.833 | yes |
| wal segments most hyperion | 35.000 [35.000, 35.000] | 30.000 [30.000, 30.000] | 0.857 | yes |
| wal segments most titan | 35.000 [35.000, 35.000] | 30.000 [30.000, 30.000] | 0.857 | yes |
| wal syncs/s europa | 3123.300 [3090.796, 3209.814] | 2453.862 [2444.859, 2503.856] | 0.786 | yes |
| wal syncs/s hyperion | 354.969 [351.972, 357.969] | 265.971 [263.979, 265.981] | 0.749 | yes |
| wal syncs/s titan | 357.962 [355.965, 357.971] | 267.974 [263.972, 269.979] | 0.749 | yes |
