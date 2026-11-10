side side A: 35b4eb4d lab(io-workers): a quick pass runs one side-round of every side AB_ORDER names; node 68b11e13f6991176; env []; wal [buffered]; segment [default]; iowq [own]
side side B: 35b4eb4d lab(io-workers): a quick pass runs one side-round of every side AB_ORDER names; node 68b11e13f6991176; env []; wal [buffered]; segment [default]; iowq [control]
side side C: 35b4eb4d lab(io-workers): a quick pass runs one side-round of every side AB_ORDER names; node 68b11e13f6991176; env []; wal [buffered]; segment [default]; iowq [spare]

| figure | B median [range] | C median [range] | C/B | disjoint |
| --- | --- | --- | --- | --- |
| AnonHugePages loaded MiB europa | 964.000 [866.000, 990.000] | 925.000 [880.000, 956.000] | 0.960 | no |
| AnonHugePages loaded MiB hyperion | 707.000 [698.000, 710.000] | 699.000 [652.000, 710.000] | 0.989 | no |
| AnonHugePages loaded MiB titan | 708.000 [668.000, 722.000] | 684.000 [638.000, 708.000] | 0.966 | no |
| AnonHugePages ready MiB europa | 250.000 [230.000, 252.000] | 236.000 [232.000, 246.000] | 0.944 | no |
| AnonHugePages ready MiB hyperion | 235.000 [230.000, 240.000] | 224.000 [220.000, 232.000] | 0.953 | no |
| AnonHugePages ready MiB titan | 233.000 [224.000, 240.000] | 219.000 [214.000, 224.000] | 0.940 | no |
| AnonHugePages rest MiB europa | 1050.000 [948.000, 1076.000] | 1009.000 [956.000, 1032.000] | 0.961 | no |
| AnonHugePages rest MiB hyperion | 801.000 [784.000, 804.000] | 792.000 [740.000, 806.000] | 0.989 | no |
| AnonHugePages rest MiB titan | 799.000 [756.000, 816.000] | 777.000 [732.000, 804.000] | 0.972 | no |
| RssAnon loaded MiB europa | 1631.943 [1551.418, 1673.105] | 1597.570 [1540.457, 1633.172] | 0.979 | no |
| RssAnon loaded MiB hyperion | 1490.006 [1461.766, 1505.992] | 1474.412 [1446.664, 1509.184] | 0.990 | no |
| RssAnon loaded MiB titan | 1480.898 [1470.652, 1498.453] | 1448.074 [1418.805, 1461.035] | 0.978 | yes |
| RssAnon ready MiB europa | 261.076 [260.992, 261.785] | 260.324 [259.559, 261.148] | 0.997 | no |
| RssAnon ready MiB hyperion | 255.475 [252.621, 257.746] | 250.965 [248.406, 251.758] | 0.982 | yes |
| RssAnon ready MiB titan | 254.709 [253.797, 256.418] | 248.625 [245.699, 252.660] | 0.976 | yes |
| RssAnon rest MiB europa | 1629.883 [1550.914, 1673.148] | 1597.393 [1540.277, 1633.453] | 0.980 | no |
| RssAnon rest MiB hyperion | 1489.471 [1462.586, 1506.387] | 1474.793 [1446.605, 1508.746] | 0.990 | no |
| RssAnon rest MiB titan | 1479.982 [1471.129, 1497.945] | 1447.441 [1418.242, 1460.973] | 0.978 | yes |
| RssFile loaded MiB europa | 27.346 [27.250, 27.531] | 27.229 [27.109, 27.383] | 0.996 | no |
| RssFile loaded MiB hyperion | 31.484 [31.418, 31.902] | 31.627 [31.500, 31.879] | 1.005 | no |
| RssFile loaded MiB titan | 31.580 [31.516, 31.734] | 31.609 [31.535, 31.812] | 1.001 | no |
| RssFile ready MiB europa | 26.846 [26.562, 26.969] | 26.570 [26.426, 26.758] | 0.990 | no |
| RssFile ready MiB hyperion | 31.266 [31.105, 31.402] | 31.248 [30.957, 31.359] | 0.999 | no |
| RssFile ready MiB titan | 31.328 [30.977, 31.363] | 31.316 [31.160, 31.398] | 1.000 | no |
| RssFile rest MiB europa | 27.346 [27.250, 27.531] | 27.229 [27.109, 27.383] | 0.996 | no |
| RssFile rest MiB hyperion | 31.484 [31.418, 31.902] | 31.627 [31.500, 31.879] | 1.005 | no |
| RssFile rest MiB titan | 31.580 [31.516, 31.734] | 31.609 [31.535, 31.812] | 1.001 | no |
| VmRSS loaded MiB europa | 1659.334 [1578.738, 1700.477] | 1624.902 [1567.566, 1660.348] | 0.979 | no |
| VmRSS loaded MiB hyperion | 1521.666 [1493.270, 1537.457] | 1506.143 [1478.336, 1540.684] | 0.990 | no |
| VmRSS loaded MiB titan | 1512.572 [1502.168, 1530.000] | 1479.666 [1450.375, 1492.848] | 0.978 | yes |
| VmRSS ready MiB europa | 287.965 [287.875, 288.348] | 287.031 [285.984, 287.633] | 0.997 | yes |
| VmRSS ready MiB hyperion | 286.740 [283.727, 289.148] | 282.098 [279.766, 282.945] | 0.984 | yes |
| VmRSS ready MiB titan | 286.070 [284.773, 287.715] | 279.980 [276.859, 283.980] | 0.979 | yes |
| VmRSS rest MiB europa | 1657.273 [1578.234, 1700.520] | 1624.725 [1567.387, 1660.629] | 0.980 | no |
| VmRSS rest MiB hyperion | 1521.131 [1494.090, 1537.852] | 1506.523 [1478.277, 1540.246] | 0.990 | no |
| VmRSS rest MiB titan | 1511.656 [1502.645, 1529.492] | 1479.033 [1449.812, 1492.785] | 0.978 | yes |
| compacting segments mean europa | 0.001 [0.000, 0.007] | 0.001 [0.000, 0.007] | 1.000 | no |
| compacting segments mean hyperion | 0.026 [0.013, 0.030] | 0.035 [0.022, 0.039] | 1.333 | no |
| compacting segments mean titan | 0.030 [0.026, 0.035] | 0.019 [0.017, 0.039] | 0.642 | no |
| compacting segments most europa | 0.500 [0.000, 2.000] | 0.500 [0.000, 2.000] | 1.000 | no |
| compacting segments most hyperion | 1.500 [1.000, 3.000] | 1.500 [1.000, 2.000] | 1.000 | no |
| compacting segments most titan | 2.000 [1.000, 3.000] | 1.500 [1.000, 2.000] | 0.750 | no |
| insert100 MiB written/s europa | 22.787 [22.669, 23.032] | 22.545 [22.187, 22.878] | 0.989 | no |
| insert100 MiB written/s hyperion | 6.495 [6.417, 6.529] | 6.438 [6.404, 6.546] | 0.991 | no |
| insert100 MiB written/s titan | 6.463 [6.404, 6.569] | 6.437 [6.432, 6.544] | 0.996 | no |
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
| insert100 insert p50_ms | 22.663 [22.479, 22.943] | 22.935 [22.575, 23.055] | 1.012 | no |
| insert100 insert p999_ms | 58.623 [58.431, 59.583] | 60.303 [58.719, 61.343] | 1.029 | no |
| insert100 insert p99_ms | 46.671 [45.951, 47.455] | 47.583 [47.071, 48.095] | 1.020 | no |
| insert100 insert per_sec | 1366.679 [1352.908, 1373.658] | 1342.825 [1338.850, 1361.767] | 0.983 | no |
| insert100 read p50_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p999_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read p99_ms | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| insert100 read per_sec | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | - | no |
| peak resident MiB europa | 1723.551 [1690.273, 1782.777] | 1712.350 [1684.449, 1740.457] | 0.994 | no |
| peak resident MiB hyperion | 1590.365 [1574.059, 1601.145] | 1577.023 [1567.945, 1615.012] | 0.992 | no |
| peak resident MiB titan | 1595.033 [1586.637, 1612.656] | 1548.064 [1544.270, 1623.465] | 0.971 | no |
| rw50 MiB written/s europa | 22.811 [22.721, 23.083] | 22.662 [22.486, 22.810] | 0.993 | no |
| rw50 MiB written/s hyperion | 7.309 [7.244, 7.428] | 7.286 [7.238, 7.347] | 0.997 | no |
| rw50 MiB written/s titan | 7.351 [7.222, 7.391] | 7.342 [7.224, 7.478] | 0.999 | no |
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
| rw50 insert p50_ms | 22.847 [22.719, 23.199] | 23.007 [22.703, 23.311] | 1.007 | no |
| rw50 insert p999_ms | 59.359 [58.367, 60.095] | 59.919 [58.847, 61.695] | 1.009 | no |
| rw50 insert p99_ms | 47.215 [46.463, 47.839] | 48.047 [47.039, 48.799] | 1.018 | no |
| rw50 insert per_sec | 1344.829 [1324.200, 1352.542] | 1324.592 [1306.058, 1342.842] | 0.985 | no |
| rw50 read p50_ms | 0.226 [0.224, 0.230] | 0.225 [0.224, 0.225] | 0.998 | no |
| rw50 read p999_ms | 1.764 [1.530, 2.135] | 1.760 [1.535, 1.966] | 0.998 | no |
| rw50 read p99_ms | 0.715 [0.684, 0.773] | 0.686 [0.659, 0.713] | 0.959 | no |
| rw50 read per_sec | 1345.792 [1324.875, 1352.592] | 1325.083 [1306.442, 1343.417] | 0.985 | no |
| wal appends a sync europa | 0.557 [0.554, 0.563] | 0.560 [0.555, 0.565] | 1.007 | no |
| wal appends a sync hyperion | 5.034 [4.993, 5.053] | 5.033 [5.008, 5.052] | 1.000 | no |
| wal appends a sync titan | 5.064 [5.029, 5.070] | 5.029 [4.985, 5.048] | 0.993 | no |
| wal ms a batch written and synced europa | 0.115 [0.113, 0.117] | 0.125 [0.123, 0.127] | 1.090 | yes |
| wal ms a batch written and synced hyperion | 16.450 [16.188, 16.520] | 16.738 [16.659, 16.806] | 1.017 | yes |
| wal ms a batch written and synced titan | 16.467 [16.356, 16.485] | 16.618 [16.377, 16.867] | 1.009 | no |
| wal segments mean europa | 19.638 [19.588, 19.675] | 19.578 [19.553, 19.652] | 0.997 | no |
| wal segments mean hyperion | 19.043 [19.004, 19.087] | 18.987 [18.948, 19.104] | 0.997 | no |
| wal segments mean titan | 19.041 [19.026, 19.130] | 19.004 [18.970, 19.117] | 0.998 | no |
| wal segments most europa | 30.000 [30.000, 30.000] | 30.000 [30.000, 30.000] | 1.000 | no |
| wal segments most hyperion | 30.000 [30.000, 30.000] | 30.000 [30.000, 30.000] | 1.000 | no |
| wal segments most titan | 30.000 [30.000, 30.000] | 30.000 [30.000, 30.000] | 1.000 | no |
| wal syncs/s europa | 2507.868 [2474.918, 2546.889] | 2453.862 [2444.859, 2503.856] | 0.978 | no |
| wal syncs/s hyperion | 269.973 [267.977, 273.969] | 265.971 [263.979, 265.981] | 0.985 | yes |
| wal syncs/s titan | 270.479 [269.967, 271.968] | 267.974 [263.972, 269.979] | 0.991 | no |
