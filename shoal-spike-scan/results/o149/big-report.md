### Every big round

| Round | Side | cell inserts/s | cell read p99 ms | cell insert p99 ms | cell alone inserts/s | cell alone read p99 ms | cell alone insert p99 ms | Big alone partitions/s | Big alone MiB/s | Zen1 partitions a device read, Big alone | node cpu ms a 1,000 partitions, Big alone | Zen1 long captures a 10,000 | Zen1 view-held captures a 10,000 | restart returned s | restart to every member up s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 1663 | 3.353 | 33.95 | 1692 | 3.695 | 32.7 | 2.577e+04 | 25.56 | 9.821 | 183.5 | 0 | 0 | 11.37 | 12.2 |
| 2 | B | 1703 | 3.229 | 32.66 | 1706 | 3.611 | 32.7 | 6.579e+04 | 65.25 | 37.53 | 72.85 | 0 | 0 | 14.91 | 15.7 |
| 3 | B | 1704 | 3.245 | 32.7 | 1693 | 3.595 | 33.09 | 8.365e+04 | 82.97 | 37.4 | 57.75 | 0.86 | 0 | 8.107 | 8.967 |
| 4 | A | 1651 | 3.415 | 34.43 | 1678 | 4.023 | 33.44 | 2.901e+04 | 28.77 | 9.827 | 166.6 | 0 | 0 | 10.37 | 11.84 |
| 5 | A | 1658 | 3.411 | 34.08 | 1680 | 3.991 | 33.02 | 4.042e+04 | 40.09 | 9.844 | 122.6 | 0 | 0 | 12.91 | 13.7 |
| 6 | B | 1685 | 3.299 | 33.89 | 1693 | 3.603 | 34.05 | 7.125e+04 | 70.67 | 37.74 | 68.74 | 0 | 0 | 12.12 | 12.97 |
| 7 | B | 1705 | 3.253 | 32.48 | 1700 | 3.677 | 33.15 | 6.793e+04 | 67.38 | 37.38 | 70.85 | 0 | 0 | 12.28 | 13.06 |
| 8 | A | 1655 | 3.373 | 34.05 | 1651 | 4.259 | 34.02 | 2.995e+04 | 29.71 | 9.832 | 160.1 | 0 | 0 | 8.424 | 11.31 |

### Side A against side B

| Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| cell inserts/s | 1657 [1651, 1663] | 1703 [1685, 1705] | 1.028 | yes |
| cell read p99 ms | 3.392 [3.353, 3.415] | 3.249 [3.229, 3.299] | 0.958 | yes |
| cell insert p99 ms | 34.06 [33.95, 34.43] | 32.68 [32.48, 33.89] | 0.959 | yes |
| cell alone inserts/s | 1679 [1651, 1692] | 1696 [1693, 1706] | 1.010 | yes |
| cell alone read p99 ms | 4.007 [3.695, 4.259] | 3.607 [3.595, 3.677] | 0.900 | yes |
| cell alone insert p99 ms | 33.23 [32.7, 34.02] | 33.12 [32.7, 34.05] | 0.997 | no |
| Big alone partitions/s | 2.948e+04 [2.577e+04, 4.042e+04] | 6.959e+04 [6.579e+04, 8.365e+04] | 2.361 | yes |
| Big alone MiB/s | 29.24 [25.56, 40.09] | 69.02 [65.25, 82.97] | 2.361 | yes |
| Zen1 partitions a device read, Big alone | 9.83 [9.821, 9.844] | 37.46 [37.38, 37.74] | 3.811 | yes |
| node cpu ms a 1,000 partitions, Big alone | 163.3 [122.6, 183.5] | 69.79 [57.75, 72.85] | 0.427 | yes |
| Zen1 long captures a 10,000 | 0 [0, 0] | 0 [0, 0.86] | - | no |
| Zen1 view-held captures a 10,000 | 0 [0, 0] | 0 [0, 0] | - | no |
| restart returned s | 10.87 [8.424, 12.91] | 12.2 [8.107, 14.91] | 1.123 | no |
| restart to every member up s | 12.02 [11.31, 13.7] | 13.02 [8.967, 15.7] | 1.083 | no |
