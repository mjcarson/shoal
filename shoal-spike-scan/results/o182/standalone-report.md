| Scan alone | Streams a shard | Rounds | Scan, s | Rows/s | MiB/s of bodies | Streams | Pages | Asked again |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Resident | 1 | 6 | 33.3 [33.3, 33.4] | 30,011 | 29.8 [29.7, 29.8] | 5 | 1,003 | 0 |
| Resident | 2 | 6 | 33.3 [33.2, 33.4] | 30,012 | 29.8 [29.8, 29.9] | 10 | 1,004 | 0 |
| Archived | 1 | 6 | 63.5 [62.8, 64.1] | 15,742 | 15.6 [15.5, 15.8] | 5 | 1,003 | 0 |
| Archived | 2 | 6 | 63.3 [62.5, 64.5] | 15,796 | 15.7 [15.4, 15.9] | 10 | 1,004 | 0 |

| The cell | Rounds | Scan, s | Streams | Read p99, µs | Insert p99, µs | Read p99 second by second, µs | Insert p99 second by second, µs | Ops/s | Failed |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Alone, the control | 6 | - | - | 455.5 [450.0, 462.0] | 39375.0 [35711.0, 41535.0] | 441.0 [436.0, 446.0] | 37023.0 [33791.0, 37919.0] | 1443.2 [1414.5, 1535.4] | 0 |
| Beside two streams a shard | 6 | 33.3 [33.3, 33.3] | 10 | 878.0 [740.0, 1062.0] | 39567.0 [36351.0, 42591.0] | 749.5 [693.0, 830.0] | 37919.0 [35359.0, 39519.0] | 1456.6 [1394.5, 1498.8] | 0 |
| Beside one stream a shard | 6 | 33.3 [33.1, 33.3] | 5 | 1071.5 [833.0, 1300.0] | 39263.0 [34239.0, 40479.0] | 832.5 [725.0, 945.0] | 36559.0 [32959.0, 38655.0] | 1421.7 [1396.7, 2061.0] | 0 |

## The rule

- Resident scan alone: one stream a shard takes 1.0000 times two's time by the medians, the ranges overlapping: **holds** (at most 1.01, or overlapping)
- Archived scan alone: one stream a shard takes 1.0034 times two's time by the medians, the ranges overlapping: **holds** (at most 1.01, or overlapping)
- The cell's read p99 over the scan's window beside one stream a shard: 1.220 times two's, the ranges overlapping: **holds**
- The cell's insert p99 over the scan's window beside one stream a shard: 0.992 times two's, the ranges overlapping: **holds**
- The cell's read p99 second by second beside one stream a shard: 1.111 times two's, the ranges overlapping: **holds**
- The cell's insert p99 second by second beside one stream a shard: 0.964 times two's, the ranges overlapping: **holds**

**By the rule O182 is taken.**

## Round by round

| Round | First | Read p99, one stream, µs | Two, µs | One/two | Second by second, one, µs | Two, µs | One/two | Insert p99, one, µs | Two, µs | Ops/s, one | Two | The cell alone's read p99, µs |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | two | 1,157 | 858 | 1.35 | 739 | 748 | 0.99 | 34,239 | 36,351 | 2,061 | 1,491 | 458 |
| 2 | one | 1,300 | 841 | 1.55 | 945 | 718 | 1.32 | 38,687 | 40,895 | 1,429 | 1,396 | 450 |
| 3 | two | 833 | 898 | 0.93 | 725 | 777 | 0.93 | 39,839 | 39,039 | 1,414 | 1,499 | 462 |
| 4 | one | 1,196 | 740 | 1.62 | 889 | 693 | 1.28 | 40,287 | 40,095 | 1,397 | 1,429 | 454 |
| 5 | two | 918 | 1,062 | 0.86 | 852 | 830 | 1.03 | 36,895 | 42,591 | 1,533 | 1,395 | 451 |
| 6 | one | 986 | 968 | 1.02 | 813 | 751 | 1.08 | 40,479 | 37,695 | 1,400 | 1,484 | 457 |
