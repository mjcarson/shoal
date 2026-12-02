### Every big round

| Round | Side | cell inserts/s | cell read p99 ms | cell insert p99 ms | whole scan beside the cell s | europa share of pages, beside the cell | hyperion share of pages, beside the cell | titan share of pages, beside the cell | pages a leader's copy answered, beside the cell | tablets taken from another lane, beside the cell | paced insert p99 ms, median second before | paced insert p99 ms, median second during | Zen1 map bytes a partition, beside the cell | Zen1 map bytes a data byte, beside the cell | Zen1 map bytes a read, beside the cell | Zen1 map pages cached a page read, beside the cell | cell alone inserts/s | cell alone read p99 ms | cell alone insert p99 ms | Big alone partitions/s | Big alone MiB/s | europa share of pages, Big alone | hyperion share of pages, Big alone | titan share of pages, Big alone | pages a leader's copy answered, Big alone | tablets taken from another lane, Big alone | Zen1 map bytes a partition, Big alone | Zen1 map bytes a data byte, Big alone | Zen1 map bytes a read, Big alone | Zen1 map pages cached a page read, Big alone | Big alone partitions/s over its arm | Zen1 partitions/s, Big alone | node cpu ms a 1,000 partitions over its arm, Big alone | Zen1 partitions a device read, Big alone | node cpu ms a 1,000 partitions, Big alone | Zen1 long captures a 10,000 | Zen1 view-held captures a 10,000 | Zen1 steps past 100 us by the wall alone a 10,000, Big alone | steps past 100 us by the wall alone, Big alone | Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | steps past 100 us by the wall alone, cell beside Big | restart returned s | restart to every member up s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 1696 | 3.267 | 32.46 | 46.1 | 0.7175 | 0.1419 | 0.1406 | 0.2746 | 0 | 30.38 | 29.71 | 56.44 | 0.05698 | 3.086e+04 | 0.2629 | 1710 | 3.773 | 33.18 | 1.071e+05 | - | 0.5875 | 0.2075 | 0.205 | 0.1897 | 0 | 55.33 | 0.05585 | 2.99e+04 | 0.2691 | 1.108e+05 | 4.436e+04 | 16.67 | 33.26 | 45.96 | 0 | 0 | 0 | 0 | 0 | 0 | 14.42 | 15.21 |
| 2 | B | 1686 | 3.077 | 33.18 | 9.9 | 0.7824 | 0.1062 | 0.1114 | 0.3604 | 0 | 28.03 | 29.17 | 57.64 | - | 3.171e+04 | 0.2635 | 1691 | 4.299 | 33.05 | 8.406e+05 | - | 0.7326 | 0.1347 | 0.1327 | 0.3068 | 0 | 57.94 | - | 3.167e+04 | 0.2581 | 8.389e+05 | 2.268e+05 | 2.55 | 504.7 | 6.787 | 0 | 0 | 0 | 0 | 0 | 0 | 10.02 | 10.82 |
| 3 | B | 1694 | 3.183 | 32.4 | 11.6 | 0.7759 | 0.1127 | 0.1114 | 0.3014 | 0 | 28.38 | 28.16 | 57.87 | - | 3.163e+04 | 0.2595 | 1679 | 4.371 | 33.6 | 8.326e+05 | - | 0.7313 | 0.1353 | 0.1334 | 0.2681 | 0 | 58.1 | - | 3.162e+04 | 0.2551 | 8.361e+05 | 2.253e+05 | 2.58 | 507.1 | 6.91 | 0 | 0 | 0 | 0 | 0 | 0 | 14.77 | 16.53 |
| 4 | A | 1699 | 3.429 | 32.34 | 47.2 | 0.7113 | 0.1444 | 0.1444 | 0.332 | 0 | 28.49 | 28.77 | 57.63 | 0.05819 | 3.156e+04 | 0.2627 | 1690 | 3.859 | 34.08 | 1.085e+05 | - | 0.5938 | 0.2028 | 0.2034 | 0.2627 | 0 | 54.59 | 0.05511 | 2.997e+04 | 0.2808 | 1.101e+05 | 4.457e+04 | 16.81 | 33.23 | 45.51 | 0 | 0 | 0 | 0 | 7.143 | 1 | 10.82 | 11.63 |
| 5 | A | 1709 | 3.255 | 32.7 | 46.9 | 0.7081 | 0.1453 | 0.1466 | 0.3063 | 0 | 29.02 | 29.09 | 56.64 | 0.05717 | 3.103e+04 | 0.2677 | 1691 | 4.295 | 33.98 | 1.081e+05 | - | 0.5866 | 0.2067 | 0.2067 | 0.217 | 0 | 54.44 | 0.05494 | 2.976e+04 | 0.277 | 1.103e+05 | 4.492e+04 | 16.79 | 33.39 | 45.68 | 0 | 0 | 0 | 0 | 0 | 0 | 12.47 | 13.63 |
| 6 | B | 1707 | 3.071 | 31.97 | 9.6 | 0.7749 | 0.1126 | 0.1126 | 0.2487 | 0 | 28.12 | 28.49 | 60.15 | - | 3.197e+04 | 0.2378 | 1692 | 4.375 | 33.89 | 8.452e+05 | - | 0.7325 | 0.1323 | 0.1351 | 0.2203 | 0 | 57.99 | - | 3.181e+04 | 0.2594 | 8.411e+05 | 2.271e+05 | 2.57 | 502.7 | 6.819 | 0 | 0 | 0 | 0 | 0 | 0 | 8.046 | 9.151 |
| 7 | B | 1698 | 3.123 | 32.64 | 9.2 | 0.7827 | 0.1113 | 0.106 | 0.3102 | 0 | 28.36 | 28.82 | 59.17 | - | 3.068e+04 | 0.231 | 1643 | 4.919 | 34.66 | 8.14e+05 | - | 0.7241 | 0.1373 | 0.1386 | 0.2671 | 0 | 57.91 | - | 3.155e+04 | 0.2563 | 8.238e+05 | 2.244e+05 | 2.632 | 500.3 | 7.103 | 0 | 0 | 0.1754 | 2 | 0 | 0 | 13.05 | 13.9 |
| 8 | A | 1680 | 3.373 | 33.6 | 49.1 | 0.7148 | 0.1419 | 0.1432 | 0.2865 | 0 | 28.72 | 30.05 | 59.26 | 0.05983 | 3.195e+04 | 0.251 | 1625 | 4.963 | 35.1 | 1.08e+05 | - | 0.5915 | 0.2043 | 0.2043 | 0.1909 | 0 | 54.98 | 0.0555 | 2.979e+04 | 0.2751 | 1.099e+05 | 4.441e+04 | 17 | 33.24 | 46.13 | 0.8842 | 0 | 0 | 0 | 0 | 0 | 7.692 | 8.627 |

### Side A against side B

| Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| cell inserts/s | 1697 [1680, 1709] | 1696 [1686, 1707] | 0.999 | no |
| cell read p99 ms | 3.32 [3.255, 3.429] | 3.1 [3.071, 3.183] | 0.934 | yes |
| cell insert p99 ms | 32.58 [32.34, 33.6] | 32.52 [31.97, 33.18] | 0.998 | no |
| whole scan beside the cell s | 47.05 [46.1, 49.1] | 9.75 [9.2, 11.6] | 0.207 | yes |
| europa share of pages, beside the cell | 0.7131 [0.7081, 0.7175] | 0.7792 [0.7749, 0.7827] | 1.093 | yes |
| hyperion share of pages, beside the cell | 0.1431 [0.1419, 0.1453] | 0.1119 [0.1062, 0.1127] | 0.782 | yes |
| titan share of pages, beside the cell | 0.1438 [0.1406, 0.1466] | 0.1114 [0.106, 0.1126] | 0.775 | yes |
| pages a leader's copy answered, beside the cell | 0.2964 [0.2746, 0.332] | 0.3058 [0.2487, 0.3604] | 1.032 | no |
| tablets taken from another lane, beside the cell | 0 [0, 0] | 0 [0, 0] | - | no |
| paced insert p99 ms, median second before | 28.87 [28.49, 30.38] | 28.24 [28.03, 28.38] | 0.978 | yes |
| paced insert p99 ms, median second during | 29.4 [28.77, 30.05] | 28.66 [28.16, 29.17] | 0.975 | no |
| Zen1 map bytes a partition, beside the cell | 57.14 [56.44, 59.26] | 58.52 [57.64, 60.15] | 1.024 | no |
| Zen1 map bytes a read, beside the cell | 3.129e+04 [3.086e+04, 3.195e+04] | 3.167e+04 [3.068e+04, 3.197e+04] | 1.012 | no |
| Zen1 map pages cached a page read, beside the cell | 0.2628 [0.251, 0.2677] | 0.2487 [0.231, 0.2635] | 0.946 | no |
| cell alone inserts/s | 1690 [1625, 1710] | 1685 [1643, 1692] | 0.997 | no |
| cell alone read p99 ms | 4.077 [3.773, 4.963] | 4.373 [4.299, 4.919] | 1.073 | no |
| cell alone insert p99 ms | 34.03 [33.18, 35.1] | 33.74 [33.05, 34.66] | 0.992 | no |
| Big alone partitions/s | 1.08e+05 [1.071e+05, 1.085e+05] | 8.366e+05 [8.14e+05, 8.452e+05] | 7.744 | yes |
| europa share of pages, Big alone | 0.5895 [0.5866, 0.5938] | 0.7319 [0.7241, 0.7326] | 1.242 | yes |
| hyperion share of pages, Big alone | 0.2055 [0.2028, 0.2075] | 0.135 [0.1323, 0.1373] | 0.657 | yes |
| titan share of pages, Big alone | 0.2046 [0.2034, 0.2067] | 0.1343 [0.1327, 0.1386] | 0.656 | yes |
| pages a leader's copy answered, Big alone | 0.204 [0.1897, 0.2627] | 0.2676 [0.2203, 0.3068] | 1.312 | no |
| tablets taken from another lane, Big alone | 0 [0, 0] | 0 [0, 0] | - | no |
| Zen1 map bytes a partition, Big alone | 54.79 [54.44, 55.33] | 57.97 [57.91, 58.1] | 1.058 | yes |
| Zen1 map bytes a read, Big alone | 2.984e+04 [2.976e+04, 2.997e+04] | 3.165e+04 [3.155e+04, 3.181e+04] | 1.060 | yes |
| Zen1 map pages cached a page read, Big alone | 0.2761 [0.2691, 0.2808] | 0.2572 [0.2551, 0.2594] | 0.932 | yes |
| Big alone partitions/s over its arm | 1.102e+05 [1.099e+05, 1.108e+05] | 8.375e+05 [8.238e+05, 8.411e+05] | 7.599 | yes |
| Zen1 partitions/s, Big alone | 4.449e+04 [4.436e+04, 4.492e+04] | 2.26e+05 [2.244e+05, 2.271e+05] | 5.081 | yes |
| node cpu ms a 1,000 partitions over its arm, Big alone | 16.8 [16.67, 17] | 2.575 [2.55, 2.632] | 0.153 | yes |
| Zen1 partitions a device read, Big alone | 33.25 [33.23, 33.39] | 503.7 [500.3, 507.1] | 15.148 | yes |
| node cpu ms a 1,000 partitions, Big alone | 45.82 [45.51, 46.13] | 6.864 [6.787, 7.103] | 0.150 | yes |
| Zen1 long captures a 10,000 | 0 [0, 0.8842] | 0 [0, 0] | - | no |
| Zen1 view-held captures a 10,000 | 0 [0, 0] | 0 [0, 0] | - | no |
| Zen1 steps past 100 us by the wall alone a 10,000, Big alone | 0 [0, 0] | 0 [0, 0.1754] | - | no |
| steps past 100 us by the wall alone, Big alone | 0 [0, 0] | 0 [0, 2] | - | no |
| Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | 0 [0, 7.143] | 0 [0, 0] | - | no |
| steps past 100 us by the wall alone, cell beside Big | 0 [0, 1] | 0 [0, 0] | - | no |
| restart returned s | 11.65 [7.692, 14.42] | 11.54 [8.046, 14.77] | 0.991 | no |
| restart to every member up s | 12.63 [8.627, 15.21] | 12.36 [9.151, 16.53] | 0.978 | no |
