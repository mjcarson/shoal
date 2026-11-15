| Scan | Streams a shard | Ahead | Rounds | Scan, s | MiB/s of bodies | Asked ahead | Given up | Asked again |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Resident | 1 | off | 4 | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 0 | 0 | 0 |
| Resident | 1 | on | 4 | 33.2 [32.8, 33.3] | 29.9 [29.8, 30.2] | 989 | 0 | 0 |
| Resident | 2 | off | 4 | 33.3 [33.2, 33.3] | 29.8 [29.8, 29.9] | 0 | 0 | 0 |
| Resident | 2 | on | 4 | 33.2 [33.2, 33.2] | 29.9 [29.9, 29.9] | 985 | 0 | 0 |
| Archived | 1 | off | 4 | 63.2 [63.0, 63.4] | 15.7 [15.7, 15.8] | 0 | 0 | 0 |
| Archived | 1 | on | 4 | 63.2 [62.8, 63.2] | 15.7 [15.7, 15.8] | 989 | 0 | 0 |
| Archived | 2 | off | 4 | 62.6 [60.9, 63.4] | 15.9 [15.7, 16.3] | 0 | 0 | 0 |
| Archived | 2 | on | 4 | 62.3 [60.7, 63.0] | 15.9 [15.7, 16.3] | 985 | 0 | 0 |

- Resident, two streams a shard, ahead against not: 0.997 times the time, the ranges overlapping
- Resident, one stream a shard, ahead against not: 0.997 times the time, the ranges disjoint
- Resident, one stream ahead against two without: 0.998 times the time, the ranges overlapping
- Archived, two streams a shard, ahead against not: 0.994 times the time, the ranges overlapping
- Archived, one stream a shard, ahead against not: 0.999 times the time, the ranges overlapping
- Archived, one stream ahead against two without: 1.009 times the time, the ranges overlapping

| The cell beside a resident scan | Rounds | Scan, s | Read p99, µs | Insert p99, µs | Read p99 second by second, µs | Insert p99 second by second, µs | Ops/s |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Two streams, as today | 4 | 33.2 [33.2, 33.3] | 1055.0 [978.0, 1140.0] | 41023.0 [39775.0, 42719.0] | 974.0 [963.0, 999.0] | 38623.0 [37823.0, 39903.0] | 1363.6 [1346.6, 1370.6] |
| Two streams, ahead | 4 | 33.2 [33.2, 33.2] | 1128.5 [1029.0, 1421.0] | 40479.0 [39007.0, 42687.0] | 1028.5 [999.0, 1317.0] | 37151.0 [35615.0, 38655.0] | 1404.4 [1367.8, 1440.5] |
| One stream, ahead | 4 | 33.3 [33.2, 33.3] | 1173.5 [1036.0, 1329.0] | 40303.0 [39679.0, 41503.0] | 1033.0 [1009.0, 1273.0] | 38879.0 [38559.0, 39391.0] | 1362.4 [1358.5, 1375.7] |

- The cell's read p99 over the window beside two streams ahead: 1.070 times today's, no worse by a disjoint range
- The cell's insert p99 over the window beside two streams ahead: 0.987 times today's, no worse by a disjoint range
- The cell's read p99 second by second beside two streams ahead: 1.056 times today's, no worse by a disjoint range
- The cell's insert p99 second by second beside two streams ahead: 0.962 times today's, no worse by a disjoint range
- The cell's read p99 over the window beside one stream ahead: 1.112 times today's, no worse by a disjoint range
- The cell's insert p99 over the window beside one stream ahead: 0.982 times today's, no worse by a disjoint range
- The cell's read p99 second by second beside one stream ahead: 1.061 times today's, worse by a disjoint range
- The cell's insert p99 second by second beside one stream ahead: 1.007 times today's, no worse by a disjoint range
