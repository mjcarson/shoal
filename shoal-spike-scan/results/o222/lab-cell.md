# O222's before and after: the cell's figures

Printed by `python3 -I shoal-spike-scan/results/cell-ab-report.py ../shoal-benchmarks/shoal-spike-scan/results/o222/lab/cell` (2026-12-21); quoted by [the record](report.md).

side side A: f3eb9350 feat(loop-profile): a hand-off's steps counted by what they did and their faults, the slow ones logged whole (O222); node 47a02d6e08042950; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 6bc2a096 perf(handoff): O222: a hand-off's frame lists come from room its shard's thread keeps; node e324ccd62c566d8e; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 819.000 [736.000, 832.000] | 802.000 [768.000, 890.000] | 0.979 | no |
| AnonHugePages loaded MiB hyperion | 667.000 [652.000, 700.000] | 665.000 [634.000, 686.000] | 0.997 | no |
| AnonHugePages loaded MiB titan | 648.000 [648.000, 686.000] | 663.000 [626.000, 674.000] | 1.023 | no |
| AnonHugePages ready MiB europa | 284.000 [280.000, 292.000] | 285.000 [280.000, 302.000] | 1.004 | no |
| AnonHugePages ready MiB hyperion | 288.000 [278.000, 294.000] | 273.000 [268.000, 286.000] | 0.948 | no |
| AnonHugePages ready MiB titan | 291.000 [286.000, 296.000] | 294.000 [284.000, 300.000] | 1.010 | no |
| AnonHugePages rest MiB europa | 898.000 [820.000, 922.000] | 878.000 [788.000, 978.000] | 0.978 | no |
| AnonHugePages rest MiB hyperion | 757.000 [748.000, 794.000] | 761.000 [728.000, 782.000] | 1.005 | no |
| AnonHugePages rest MiB titan | 739.000 [734.000, 782.000] | 755.000 [716.000, 768.000] | 1.022 | no |
| RssAnon loaded MiB europa | 1629.361 [1589.766, 1648.668] | 1643.387 [1597.660, 1693.016] | 1.009 | no |
| RssAnon loaded MiB hyperion | 1420.867 [1409.426, 1443.453] | 1438.223 [1421.648, 1447.551] | 1.012 | no |
| RssAnon loaded MiB titan | 1421.717 [1418.793, 1428.367] | 1437.963 [1424.270, 1452.828] | 1.011 | no |
| RssAnon ready MiB europa | 307.607 [304.766, 309.590] | 308.209 [305.320, 313.766] | 1.002 | no |
| RssAnon ready MiB hyperion | 309.078 [302.020, 311.980] | 304.723 [296.293, 307.770] | 0.986 | no |
| RssAnon ready MiB titan | 312.846 [311.930, 313.277] | 314.492 [309.992, 316.867] | 1.005 | no |
| RssAnon rest MiB europa | 1628.504 [1587.703, 1647.121] | 1641.545 [1595.270, 1690.551] | 1.008 | no |
| RssAnon rest MiB hyperion | 1419.771 [1408.480, 1443.812] | 1437.893 [1421.594, 1447.176] | 1.013 | no |
| RssAnon rest MiB titan | 1420.492 [1415.430, 1429.027] | 1437.717 [1423.215, 1450.352] | 1.012 | no |
| RssFile loaded MiB europa | 23.705 [21.879, 23.906] | 24.176 [22.219, 24.238] | 1.020 | no |
| RssFile loaded MiB hyperion | 25.959 [25.422, 26.582] | 26.590 [25.477, 26.789] | 1.024 | no |
| RssFile loaded MiB titan | 25.373 [25.262, 26.602] | 25.439 [25.344, 25.535] | 1.003 | no |
| RssFile ready MiB europa | 23.205 [23.020, 23.527] | 23.518 [23.430, 23.676] | 1.013 | no |
| RssFile ready MiB hyperion | 25.584 [25.156, 26.078] | 26.094 [25.164, 26.156] | 1.020 | no |
| RssFile ready MiB titan | 25.115 [24.949, 25.977] | 25.189 [25.055, 25.340] | 1.003 | no |
| RssFile rest MiB europa | 23.705 [21.879, 23.906] | 24.176 [22.219, 24.238] | 1.020 | no |
| RssFile rest MiB hyperion | 25.959 [25.422, 26.582] | 26.590 [25.477, 26.789] | 1.024 | no |
| RssFile rest MiB titan | 25.373 [25.262, 26.602] | 25.439 [25.344, 25.535] | 1.003 | no |
| VmRSS loaded MiB europa | 1652.150 [1613.672, 1672.379] | 1666.615 [1621.895, 1717.133] | 1.009 | no |
| VmRSS loaded MiB hyperion | 1446.873 [1435.914, 1468.875] | 1464.904 [1447.125, 1474.156] | 1.012 | no |
| VmRSS loaded MiB titan | 1447.760 [1444.055, 1453.629] | 1463.332 [1449.754, 1478.363] | 1.011 | no |
| VmRSS ready MiB europa | 330.717 [327.977, 333.117] | 331.820 [328.809, 337.195] | 1.003 | no |
| VmRSS ready MiB hyperion | 334.695 [327.969, 337.199] | 330.383 [322.438, 333.812] | 0.987 | no |
| VmRSS ready MiB titan | 338.209 [336.879, 338.758] | 339.662 [335.086, 342.207] | 1.004 | no |
| VmRSS rest MiB europa | 1651.293 [1611.609, 1670.832] | 1664.773 [1619.504, 1714.668] | 1.008 | no |
| VmRSS rest MiB hyperion | 1445.777 [1434.969, 1469.234] | 1464.574 [1447.070, 1473.781] | 1.013 | no |
| VmRSS rest MiB titan | 1445.865 [1442.031, 1454.289] | 1463.086 [1448.699, 1475.887] | 1.012 | no |
| compacting segments mean europa | 0.006 [0.004, 0.011] | 0.004 [0.002, 0.006] | 0.667 | no |
| compacting segments mean hyperion | 0.019 [0.009, 0.038] | 0.021 [0.009, 0.026] | 1.111 | no |
| compacting segments mean titan | 0.015 [0.009, 0.017] | 0.013 [0.009, 0.021] | 0.857 | no |
| compacting segments most europa | 1.000 [1.000, 2.000] | 1.000 [1.000, 1.000] | 1.000 | no |
| compacting segments most hyperion | 1.500 [1.000, 3.000] | 1.500 [1.000, 2.000] | 1.000 | no |
| compacting segments most titan | 2.000 [1.000, 2.000] | 2.000 [1.000, 2.000] | 1.000 | no |
| peak resident MiB europa | 1738.627 [1705.203, 1754.086] | 1745.891 [1684.676, 1784.605] | 1.004 | no |
| peak resident MiB hyperion | 1482.676 [1461.645, 1495.176] | 1503.834 [1482.363, 1511.348] | 1.014 | no |
| peak resident MiB titan | 1485.094 [1480.328, 1496.352] | 1502.434 [1467.613, 1531.113] | 1.012 | no |
| read100 MiB written/s europa | 0.002 [0.001, 0.002] | 0.004 [0.004, 0.005] | 2.731 | yes |
| read100 MiB written/s hyperion | 0.001 [0.001, 0.001] | 0.001 [0.001, 0.001] | 1.004 | no |
| read100 MiB written/s titan | 0.001 [0.001, 0.001] | 0.001 [0.001, 0.001] | 0.982 | yes |
| read100 evicted_at_floor europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| read100 evicted_at_floor hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| read100 evicted_at_floor titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| read100 evicted_by_budget europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| read100 evicted_by_budget hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| read100 evicted_by_budget titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| read100 evicted_by_resident europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| read100 evicted_by_resident hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| read100 evicted_by_resident titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| read100 floor_checks europa | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| read100 floor_checks hyperion | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| read100 floor_checks titan | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| read100 insert p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| read100 insert p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| read100 insert p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| read100 insert per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| read100 read p50_ms | 0.114 [0.095, 0.128] | 0.106 [0.098, 0.130] | 0.926 | no |
| read100 read p999_ms | 0.657 [0.592, 0.719] | 0.607 [0.526, 0.642] | 0.924 | no |
| read100 read p99_ms | 0.479 [0.415, 0.545] | 0.426 [0.361, 0.457] | 0.889 | no |
| read100 read per_sec | 203664.908 [197486.983, 211853.625] | 210930.454 [199633.567, 214941.867] | 1.036 | no |
| rw50 MiB written/s europa | 27.639 [27.337, 27.857] | 27.450 [27.311, 27.747] | 0.993 | no |
| rw50 MiB written/s hyperion | 8.311 [8.247, 8.478] | 8.270 [8.220, 8.382] | 0.995 | no |
| rw50 MiB written/s titan | 8.265 [8.224, 8.346] | 8.221 [8.110, 8.330] | 0.995 | no |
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
| rw50 insert p50_ms | 17.247 [17.071, 17.503] | 17.215 [17.135, 17.263] | 0.998 | no |
| rw50 insert p999_ms | 38.943 [38.367, 39.295] | 38.687 [38.271, 38.847] | 0.993 | no |
| rw50 insert p99_ms | 31.959 [31.439, 32.095] | 31.999 [31.519, 32.031] | 1.001 | no |
| rw50 insert per_sec | 1763.533 [1739.600, 1784.533] | 1761.529 [1756.867, 1780.783] | 0.999 | no |
| rw50 read p50_ms | 0.236 [0.235, 0.237] | 0.235 [0.235, 0.236] | 0.996 | no |
| rw50 read p999_ms | 1.403 [1.357, 1.422] | 1.353 [1.293, 1.390] | 0.965 | no |
| rw50 read p99_ms | 0.792 [0.761, 0.829] | 0.769 [0.763, 0.784] | 0.971 | no |
| rw50 read per_sec | 1764.062 [1741.358, 1785.975] | 1762.117 [1757.475, 1781.508] | 0.999 | no |
| wal appends a sync europa | 0.575 [0.572, 0.576] | 0.579 [0.577, 0.583] | 1.007 | yes |
| wal appends a sync hyperion | 4.943 [4.924, 5.037] | 4.957 [4.937, 4.994] | 1.003 | no |
| wal appends a sync titan | 4.942 [4.925, 5.021] | 4.954 [4.928, 5.003] | 1.002 | no |
| wal ms a batch written and synced europa | 0.136 [0.135, 0.139] | 0.138 [0.137, 0.139] | 1.012 | no |
| wal ms a batch written and synced hyperion | 12.159 [11.998, 12.212] | 12.069 [11.993, 12.154] | 0.993 | no |
| wal ms a batch written and synced titan | 12.013 [11.931, 12.112] | 11.977 [11.954, 11.997] | 0.997 | no |
| wal segments mean europa | 18.955 [18.841, 18.976] | 18.933 [18.918, 18.959] | 0.999 | no |
| wal segments mean hyperion | 16.769 [16.722, 16.779] | 16.763 [16.752, 16.769] | 1.000 | no |
| wal segments mean titan | 16.771 [16.731, 16.778] | 16.774 [16.756, 16.774] | 1.000 | no |
| wal segments most europa | 24.000 [24.000, 24.000] | 24.000 [24.000, 24.000] | 1.000 | no |
| wal segments most hyperion | 20.000 [20.000, 20.000] | 20.000 [20.000, 20.000] | 1.000 | no |
| wal segments most titan | 20.000 [20.000, 20.000] | 20.000 [20.000, 20.000] | 1.000 | no |
| wal syncs/s europa | 3146.856 [3133.824, 3183.798] | 3128.886 [3099.922, 3149.824] | 0.994 | no |
| wal syncs/s hyperion | 352.467 [349.970, 357.965] | 352.969 [351.969, 354.969] | 1.001 | no |
| wal syncs/s titan | 355.469 [353.960, 356.945] | 355.974 [355.970, 356.968] | 1.001 | no |