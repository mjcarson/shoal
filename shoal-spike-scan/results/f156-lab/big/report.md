### Every big round

| Round | Side | cell inserts/s | cell read p99 ms | cell insert p99 ms | whole scan beside the cell s | europa share of pages, beside the cell | hyperion share of pages, beside the cell | titan share of pages, beside the cell | pages a leader's copy answered, beside the cell | tablets taken from another lane, beside the cell | paced insert p99 ms, median second before | paced insert p99 ms, median second during | cell alone inserts/s | cell alone read p99 ms | cell alone insert p99 ms | Big alone partitions/s | Big alone MiB/s | europa share of pages, Big alone | hyperion share of pages, Big alone | titan share of pages, Big alone | pages a leader's copy answered, Big alone | tablets taken from another lane, Big alone | Zen1 partitions a device read, Big alone | node cpu ms a 1,000 partitions, Big alone | Zen1 long captures a 10,000 | Zen1 view-held captures a 10,000 | Zen1 steps past 100 us by the wall alone a 10,000, Big alone | steps past 100 us by the wall alone, Big alone | Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | steps past 100 us by the wall alone, cell beside Big | restart returned s | restart to every member up s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 1701 | 3.279 | 32.45 | 82.1 | 0.6114 | 0.193 | 0.1956 | 0.1851 | 0 | 29.42 | 28.99 | 1711 | 3.697 | 33.05 | 6.156e+04 | 60.64 | 0.4328 | 0.2856 | 0.2816 | 0.09736 | 0 | 23.48 | 92.06 | 7.781 | 2.334 | 2.373 | 9 | 3.7 | 3 | 10.01 | 10.83 |
| 2 | B | 1697 | 3.511 | 33.31 | 72.4 | 0.6005 | 0.2023 | 0.1972 | 0.1791 | 0 | 27.7 | 28.43 | 1683 | 4.287 | 33.82 | 9.361e+04 | - | 0.5511 | 0.2241 | 0.2248 | 0.119 | 0 | 33.08 | 58.65 | 0 | 0 | 0 | 0 | 3.479 | 2 | 11.94 | 12.87 |
| 3 | B | 1692 | 3.533 | 32.96 | 72.2 | 0.5969 | 0.1977 | 0.2054 | 0.1849 | 0 | 29.01 | 29.58 | 1682 | 4.671 | 33.98 | 9.439e+04 | - | 0.5487 | 0.2253 | 0.226 | 0.1431 | 0 | 33.44 | 58.14 | 0 | 0 | 0 | 0 | 1.592 | 1 | 11.16 | 12.11 |
| 4 | A | 1610 | 4.575 | 36 | 103.4 | 0.6274 | 0.1832 | 0.1894 | 0.2119 | 0 | 28.51 | 30.65 | 1645 | 4.995 | 35.52 | 6.137e+04 | 60.45 | 0.4308 | 0.2866 | 0.2825 | 0.1013 | 0 | 23.48 | 92.42 | 5.427 | 0.7753 | 2.361 | 9 | 6.532 | 5 | 9.369 | 10.34 |
| 5 | A | 1610 | 4.551 | 35.62 | 106.9 | 0.6254 | 0.1832 | 0.1914 | 0.2204 | 0 | 29.08 | 30.35 | 1597 | 5.183 | 35.9 | 6.13e+04 | 60.38 | 0.4309 | 0.2824 | 0.2867 | 0.1172 | 0 | 23.52 | 92.32 | 10.78 | 0.7698 | 2.44 | 9 | 5.36 | 4 | 11.27 | 12.17 |
| 6 | B | 1720 | 3.235 | 32.24 | 63.4 | 0.6052 | 0.1974 | 0.1974 | 0.1857 | 0 | 29.58 | 28.4 | 1676 | 4.747 | 34.75 | 9.435e+04 | - | 0.547 | 0.2244 | 0.2286 | 0.1388 | 0 | 33.59 | 58.08 | 0 | 0 | 0.2743 | 1 | 0 | 0 | 7.026 | 8.067 |
| 7 | B | 1647 | 3.799 | 34.66 | 71.9 | 0.6018 | 0.2048 | 0.1934 | 0.1568 | 0 | 29.48 | 30 | 1651 | 4.715 | 35.45 | 9.391e+04 | - | 0.5583 | 0.2268 | 0.2149 | 0.1047 | 0 | 33.44 | 57.96 | 0 | 0 | 0 | 0 | 3.189 | 2 | 9.584 | 10.52 |
| 8 | A | 1670 | 3.725 | 34.11 | 93.1 | 0.6205 | 0.1934 | 0.1861 | 0.1448 | 0 | 30.02 | 29.94 | 1608 | 5.175 | 35.97 | 6.154e+04 | 60.62 | 0.4303 | 0.2846 | 0.2851 | 0.08392 | 0 | 23.39 | 91.73 | 7.823 | 0.7823 | 1.856 | 7 | 8.862 | 7 | 7.601 | 8.599 |

### Side A against side B

| Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| cell inserts/s | 1640 [1610, 1701] | 1695 [1647, 1720] | 1.033 | no |
| cell read p99 ms | 4.138 [3.279, 4.575] | 3.522 [3.235, 3.799] | 0.851 | no |
| cell insert p99 ms | 34.86 [32.45, 36] | 33.14 [32.24, 34.66] | 0.950 | no |
| whole scan beside the cell s | 98.25 [82.1, 106.9] | 72.05 [63.4, 72.4] | 0.733 | yes |
| europa share of pages, beside the cell | 0.6229 [0.6114, 0.6274] | 0.6011 [0.5969, 0.6052] | 0.965 | yes |
| hyperion share of pages, beside the cell | 0.1881 [0.1832, 0.1934] | 0.2 [0.1974, 0.2048] | 1.063 | yes |
| titan share of pages, beside the cell | 0.1904 [0.1861, 0.1956] | 0.1973 [0.1934, 0.2054] | 1.036 | no |
| pages a leader's copy answered, beside the cell | 0.1985 [0.1448, 0.2204] | 0.182 [0.1568, 0.1857] | 0.917 | no |
| tablets taken from another lane, beside the cell | 0 [0, 0] | 0 [0, 0] | - | no |
| paced insert p99 ms, median second before | 29.25 [28.51, 30.02] | 29.24 [27.7, 29.58] | 1.000 | no |
| paced insert p99 ms, median second during | 30.14 [28.99, 30.65] | 29.01 [28.4, 30] | 0.962 | no |
| cell alone inserts/s | 1626 [1597, 1711] | 1679 [1651, 1683] | 1.033 | no |
| cell alone read p99 ms | 5.085 [3.697, 5.183] | 4.693 [4.287, 4.747] | 0.923 | no |
| cell alone insert p99 ms | 35.71 [33.05, 35.97] | 34.37 [33.82, 35.45] | 0.962 | no |
| Big alone partitions/s | 6.146e+04 [6.13e+04, 6.156e+04] | 9.413e+04 [9.361e+04, 9.439e+04] | 1.532 | yes |
| europa share of pages, Big alone | 0.4309 [0.4303, 0.4328] | 0.5499 [0.547, 0.5583] | 1.276 | yes |
| hyperion share of pages, Big alone | 0.2851 [0.2824, 0.2866] | 0.2249 [0.2241, 0.2268] | 0.789 | yes |
| titan share of pages, Big alone | 0.2838 [0.2816, 0.2867] | 0.2254 [0.2149, 0.2286] | 0.794 | yes |
| pages a leader's copy answered, Big alone | 0.09933 [0.08392, 0.1172] | 0.1289 [0.1047, 0.1431] | 1.298 | no |
| tablets taken from another lane, Big alone | 0 [0, 0] | 0 [0, 0] | - | no |
| Zen1 partitions a device read, Big alone | 23.48 [23.39, 23.52] | 33.44 [33.08, 33.59] | 1.424 | yes |
| node cpu ms a 1,000 partitions, Big alone | 92.19 [91.73, 92.42] | 58.11 [57.96, 58.65] | 0.630 | yes |
| Zen1 long captures a 10,000 | 7.802 [5.427, 10.78] | 0 [0, 0] | 0.000 | yes |
| Zen1 view-held captures a 10,000 | 0.7788 [0.7698, 2.334] | 0 [0, 0] | 0.000 | yes |
| Zen1 steps past 100 us by the wall alone a 10,000, Big alone | 2.367 [1.856, 2.44] | 0 [0, 0.2743] | 0.000 | yes |
| steps past 100 us by the wall alone, Big alone | 9 [7, 9] | 0 [0, 1] | 0.000 | yes |
| Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | 5.946 [3.7, 8.862] | 2.391 [0, 3.479] | 0.402 | yes |
| steps past 100 us by the wall alone, cell beside Big | 4.5 [3, 7] | 1.5 [0, 2] | 0.333 | yes |
| restart returned s | 9.691 [7.601, 11.27] | 10.37 [7.026, 11.94] | 1.071 | no |
| restart to every member up s | 10.59 [8.599, 12.17] | 11.31 [8.067, 12.87] | 1.069 | no |
