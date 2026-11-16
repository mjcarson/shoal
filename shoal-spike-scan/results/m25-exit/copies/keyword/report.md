### Every keyword round

| Round | Side | scan partitions/s | cell read p99 ms | cell inserts/s | cell insert p99 ms | whole scan beside the cell s | europa share of pages, beside the cell | hyperion share of pages, beside the cell | titan share of pages, beside the cell | pages a leader's copy answered, beside the cell | tablets taken from another lane, beside the cell | paced insert p99 ms, median second before | paced insert p99 ms, median second during | encode steps a resident partition | encode wall us a resident partition | scan steps past 100 us | node cpu ms a 1,000 partitions |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 2.576e+04 | 4.231 | 1667 | 35.1 | 35.3 | 0.6318 | 0.1862 | 0.1819 | 0.2206 | 0 | 28.32 | 30.02 | 0.6838 | 11.21 | 2 | 688.5 |
| 2 | B | 2.378e+04 | 4.695 | 1616 | 35.55 | 38.1 | 0.6422 | 0.1609 | 0.1968 | 0.8994 | 0 | 30.26 | 30.53 | 0.8415 | 17.32 | 2 | 702.7 |
| 3 | B | 2.262e+04 | 5.255 | 1617 | 36.29 | 40.9 | 0.6471 | 0.1807 | 0.1723 | 0.7269 | 0 | 29.46 | 29.54 | 0.748 | 13.52 | 3 | 708.9 |
| 4 | A | 2.108e+04 | 5.471 | 1574 | 36.99 | 43.8 | 0.5801 | 0.2121 | 0.2079 | 0.1713 | 0 | 29.81 | 31.27 | 0.7006 | 12.54 | 6 | 738.1 |
| 5 | A | 1.893e+04 | 5.315 | 1618 | 38.27 | 48 | 0.6166 | 0.1826 | 0.2008 | 0.2037 | 0 | 29.48 | 30 | 0.7538 | 14.54 | 3 | 726.9 |
| 6 | B | 2.157e+04 | 4.943 | 1620 | 35.07 | 42 | 0.6279 | 0.1968 | 0.1753 | 0.8621 | 0 | 28.77 | 29.93 | 0.7806 | 15.19 | 2 | 711.1 |
| 7 | B | 3.433e+04 | 4.627 | 1668 | 33.02 | 26.1 | 0.6638 | 0.1522 | 0.1841 | 0.8536 | 0 | 29.82 | 29.01 | 0.7612 | 14.09 | 9 | 678.3 |
| 8 | A | 2.319e+04 | 4.959 | 1631 | 36.13 | 39.4 | 0.6273 | 0.1977 | 0.175 | 0.2048 | 0 | 27.5 | 30.03 | 0.7205 | 13.5 | 5 | 722.6 |

### Side A against side B

| Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| scan partitions/s | 2.213e+04 [1.893e+04, 2.576e+04] | 2.32e+04 [2.157e+04, 3.433e+04] | 1.048 | no |
| cell read p99 ms | 5.137 [4.231, 5.471] | 4.819 [4.627, 5.255] | 0.938 | no |
| cell inserts/s | 1624 [1574, 1667] | 1619 [1616, 1668] | 0.997 | no |
| cell insert p99 ms | 36.56 [35.1, 38.27] | 35.31 [33.02, 36.29] | 0.966 | no |
| whole scan beside the cell s | 41.6 [35.3, 48] | 39.5 [26.1, 42] | 0.950 | no |
| europa share of pages, beside the cell | 0.6219 [0.5801, 0.6318] | 0.6447 [0.6279, 0.6638] | 1.037 | no |
| hyperion share of pages, beside the cell | 0.192 [0.1826, 0.2121] | 0.1708 [0.1522, 0.1968] | 0.890 | no |
| titan share of pages, beside the cell | 0.1914 [0.175, 0.2079] | 0.1797 [0.1723, 0.1968] | 0.939 | no |
| pages a leader's copy answered, beside the cell | 0.2042 [0.1713, 0.2206] | 0.8578 [0.7269, 0.8994] | 4.200 | yes |
| tablets taken from another lane, beside the cell | 0 [0, 0] | 0 [0, 0] | - | no |
| paced insert p99 ms, median second before | 28.9 [27.5, 29.81] | 29.64 [28.77, 30.26] | 1.026 | no |
| paced insert p99 ms, median second during | 30.02 [30, 31.27] | 29.73 [29.01, 30.53] | 0.990 | no |
| encode steps a resident partition | 0.7105 [0.6838, 0.7538] | 0.7709 [0.748, 0.8415] | 1.085 | no |
| encode wall us a resident partition | 13.02 [11.21, 14.54] | 14.64 [13.52, 17.32] | 1.125 | no |
| scan steps past 100 us | 4 [2, 6] | 2.5 [2, 9] | 0.625 | no |
| node cpu ms a 1,000 partitions | 724.7 [688.5, 738.1] | 705.8 [678.3, 711.1] | 0.974 | no |
