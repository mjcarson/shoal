### Every big round

| Round | Side | cell inserts/s | cell read p99 ms | cell insert p99 ms | cell alone inserts/s | cell alone read p99 ms | cell alone insert p99 ms | Big alone partitions/s | Big alone MiB/s | Zen1 partitions a device read, Big alone | node cpu ms a 1,000 partitions, Big alone | Zen1 long captures a 10,000 | Zen1 view-held captures a 10,000 | Zen1 steps past 100 us by the wall alone a 10,000, Big alone | steps past 100 us by the wall alone, Big alone | Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | steps past 100 us by the wall alone, cell beside Big | restart returned s | restart to every member up s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 1732 | 3.149 | 32.21 | 1732 | 3.545 | 32.67 | 6.709e+04 | 66.54 | 37.58 | 71.36 | 0 | 0 | 0.9801 | 4 | 3.704 | 4 | 12.14 | 12.96 |
| 2 | B | 1355 | 6.247 | 45.7 | 1364 | 6.027 | 44.77 | 7.167e+04 | 71.08 | 37.62 | 66.61 | 0 | 0 | 0.2313 | 1 | 0 | 0 | 10.45 | 11.28 |
| 3 | C | 1385 | 6.083 | 44.8 | 1341 | 6.155 | 45.98 | 6.685e+04 | 66.31 | 37.42 | 70.2 | 0 | 0 | 0.5291 | 2 | 0 | 0 | 12.51 | 13.29 |
| 4 | C | 1376 | 6.099 | 45.38 | 1358 | 6.215 | 45.09 | 8.688e+04 | 86.17 | 37.61 | 56.59 | 0 | 0 | 0.4635 | 2 | 0 | 0 | 12.2 | 13.03 |
| 5 | B | 1384 | 6.087 | 44.9 | 1349 | 6.075 | 45.44 | 6.54e+04 | 64.86 | 37.41 | 73.62 | 0 | 0 | 0.4779 | 2 | 0.8514 | 1 | 12.32 | 13.12 |
| 6 | A | 1703 | 3.221 | 32.64 | 1708 | 3.591 | 32.77 | 6.301e+04 | 62.5 | 37.6 | 74.85 | 0 | 0 | 2.105 | 8 | 3.49 | 4 | 12.03 | 12.81 |
| 7 | A | 1693 | 3.271 | 33.12 | 1701 | 3.659 | 33.09 | 7.605e+04 | 75.43 | 37.12 | 64.59 | 0 | 0 | 0.5648 | 2 | 2.226 | 2 | 11.86 | 12.68 |
| 8 | B | 1321 | 6.651 | 47.77 | 1316 | 6.339 | 46.81 | 6.568e+04 | 65.15 | 37.62 | 70.42 | 0 | 0 | 0.5048 | 2 | 0.9183 | 1 | 14.42 | 15.19 |
| 9 | C | 1335 | 6.323 | 46.91 | 1349 | 6.315 | 45.66 | 8.275e+04 | 82.07 | 37.55 | 59.37 | 0 | 0 | 0.6915 | 3 | 0.9613 | 1 | 8.797 | 9.736 |
| 10 | C | 1400 | 6.019 | 44.13 | 1367 | 6.079 | 44.96 | 7.86e+04 | 77.95 | 37.56 | 60.53 | 0 | 0 | 0.2373 | 1 | 0.9556 | 1 | 11.56 | 12.39 |
| 11 | B | 1358 | 6.267 | 45.44 | 1328 | 6.271 | 45.95 | 6.814e+04 | 67.58 | 37.37 | 69.93 | 0 | 0 | 1.185 | 5 | 1.786 | 2 | 8.158 | 9.16 |
| 12 | A | 1692 | 3.329 | 32.8 | 1707 | 3.701 | 32.32 | 6.473e+04 | 64.21 | 37.43 | 71.15 | 0 | 0 | 0.5349 | 2 | 3.529 | 4 | 12.04 | 12.82 |

### Side B against side C

| Figure | B, median [range] | C, median [range] | C/B | Disjoint |
| --- | --- | --- | --- | --- |
| cell inserts/s | 1357 [1321, 1384] | 1381 [1335, 1400] | 1.018 | no |
| cell read p99 ms | 6.257 [6.087, 6.651] | 6.091 [6.019, 6.323] | 0.973 | no |
| cell insert p99 ms | 45.57 [44.9, 47.77] | 45.09 [44.13, 46.91] | 0.989 | no |
| cell alone inserts/s | 1338 [1316, 1364] | 1353 [1341, 1367] | 1.011 | no |
| cell alone read p99 ms | 6.173 [6.027, 6.339] | 6.185 [6.079, 6.315] | 1.002 | no |
| cell alone insert p99 ms | 45.7 [44.77, 46.81] | 45.38 [44.96, 45.98] | 0.993 | no |
| Big alone partitions/s | 6.691e+04 [6.54e+04, 7.167e+04] | 8.067e+04 [6.685e+04, 8.688e+04] | 1.206 | no |
| Big alone MiB/s | 66.36 [64.86, 71.08] | 80.01 [66.31, 86.17] | 1.206 | no |
| Zen1 partitions a device read, Big alone | 37.52 [37.37, 37.62] | 37.55 [37.42, 37.61] | 1.001 | no |
| node cpu ms a 1,000 partitions, Big alone | 70.18 [66.61, 73.62] | 59.95 [56.59, 70.2] | 0.854 | no |
| Zen1 long captures a 10,000 | 0 [0, 0] | 0 [0, 0] | - | no |
| Zen1 view-held captures a 10,000 | 0 [0, 0] | 0 [0, 0] | - | no |
| Zen1 steps past 100 us by the wall alone a 10,000, Big alone | 0.4913 [0.2313, 1.185] | 0.4963 [0.2373, 0.6915] | 1.010 | no |
| steps past 100 us by the wall alone, Big alone | 2 [1, 5] | 2 [1, 3] | 1.000 | no |
| Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | 0.8848 [0, 1.786] | 0.4778 [0, 0.9613] | 0.540 | no |
| steps past 100 us by the wall alone, cell beside Big | 1 [0, 2] | 0.5 [0, 1] | 0.500 | no |
| restart returned s | 11.39 [8.158, 14.42] | 11.88 [8.797, 12.51] | 1.044 | no |
| restart to every member up s | 12.2 [9.16, 15.19] | 12.71 [9.736, 13.29] | 1.042 | no |
