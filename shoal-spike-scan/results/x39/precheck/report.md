| Scan | Streams a shard | Rounds | Scan, s | Rows/s | MiB/s of bodies | Pages | Asked again |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Resident | 1 | 6 | 33.3 [33.3, 33.3] | 29,996 | 29.8 [29.8, 29.8] | 1,003 | 0 |
| Resident | 2 | 6 | 33.2 [33.1, 33.3] | 30,147 | 29.9 [29.8, 29.9] | 1,004 | 0 |
| Archived | 1 | 6 | 62.6 [62.0, 63.0] | 15,972 | 15.9 [15.7, 16.0] | 1,003 | 0 |
| Archived | 2 | 6 | 62.7 [61.7, 65.4] | 15,957 | 15.8 [15.2, 16.1] | 1,004 | 0 |

- Resident: one stream a shard takes 1.005 times two's time, the ranges disjoint
- Archived: one stream a shard takes 0.999 times two's time, the ranges overlapping
