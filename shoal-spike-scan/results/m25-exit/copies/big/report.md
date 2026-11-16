### Every big round

| Round | Side | cell inserts/s | cell read p99 ms | cell insert p99 ms | whole scan beside the cell s | europa share of pages, beside the cell | hyperion share of pages, beside the cell | titan share of pages, beside the cell | pages a leader's copy answered, beside the cell | tablets taken from another lane, beside the cell | paced insert p99 ms, median second before | paced insert p99 ms, median second during | cell alone inserts/s | cell alone read p99 ms | cell alone insert p99 ms | Big alone partitions/s | Big alone MiB/s | europa share of pages, Big alone | hyperion share of pages, Big alone | titan share of pages, Big alone | pages a leader's copy answered, Big alone | tablets taken from another lane, Big alone | Zen1 partitions a device read, Big alone | node cpu ms a 1,000 partitions, Big alone | Zen1 long captures a 10,000 | Zen1 view-held captures a 10,000 | Zen1 steps past 100 us by the wall alone a 10,000, Big alone | steps past 100 us by the wall alone, Big alone | Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | steps past 100 us by the wall alone, cell beside Big | restart returned s | restart to every member up s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 1681 | 3.437 | 33.7 | 105.8 | 0.5178 | 0.2439 | 0.2383 | 0.09914 | 0 | 27.85 | 28.72 | 1690 | 3.987 | 33.25 | 5.244e+04 | 51.65 | 0.3492 | 0.3293 | 0.3214 | 0.01737 | 0 | 23.43 | 102.6 | 6.237 | 0.7797 | 2.281 | 8 | 10.69 | 10 | 11.07 | 11.87 |
| 2 | B | 1699 | 3.393 | 33.02 | 102.7 | 0.5474 | 0.2331 | 0.2195 | 0.9301 | 0 | 29.38 | 29.25 | 1629 | 4.779 | 34.94 | 6.085e+04 | 59.94 | 0.4533 | 0.2821 | 0.2646 | 0.9736 | 0 | 23.34 | 86.66 | 7.352 | 0.8169 | 1.147 | 4 | 2.198 | 2 | 14.3 | 15.58 |
| 3 | B | 1697 | 3.457 | 33.25 | 104.3 | 0.5288 | 0.2416 | 0.2297 | 0.8642 | 0 | 31.16 | 29.52 | 1650 | 4.911 | 34.75 | 5.761e+04 | 56.74 | 0.421 | 0.2978 | 0.2812 | 0.937 | 0 | 23.23 | 91.56 | 8.857 | 0.8052 | 3.106 | 11 | 12.73 | 12 | 11.81 | 12.65 |
| 4 | A | 1626 | 4.159 | 35.3 | 123.8 | 0.5277 | 0.2385 | 0.2338 | 0.155 | 0 | 29.93 | 30.73 | 1604 | 5.071 | 36 | 5.582e+04 | 54.98 | 0.3738 | 0.3134 | 0.3128 | 0.0438 | 0 | 23.4 | 95.37 | 11.68 | 1.558 | 2.481 | 9 | 4.305 | 4 | 9.343 | 10.76 |
| 5 | A | 1686 | 3.319 | 32.96 | 106.8 | 0.5031 | 0.2481 | 0.2488 | 0.1075 | 0 | 29.91 | 28.37 | 1695 | 3.727 | 33.38 | 5.407e+04 | 53.26 | 0.3486 | 0.3257 | 0.3257 | 0.03306 | 0 | 23.35 | 99.36 | 14.65 | 4.627 | 2.954 | 11 | 7.566 | 7 | 13.06 | 13.87 |
| 6 | B | 1684 | 3.537 | 33.25 | 102.2 | 0.5815 | 0.1967 | 0.2219 | 0.9242 | 0 | 28.73 | 29.18 | 1611 | 4.975 | 35.07 | 6.185e+04 | 60.92 | 0.4815 | 0.2485 | 0.27 | 0.8984 | 0 | 23.03 | 84.77 | 8.536 | 0 | 0.61 | 2 | 9.745 | 8 | 14.89 | 15.69 |
| 7 | B | 1681 | 3.493 | 33.25 | 108.6 | 0.5478 | 0.1993 | 0.2529 | 0.9392 | 0 | 30.08 | 29.02 | 1647 | 4.799 | 34.37 | 6.23e+04 | 61.36 | 0.4583 | 0.2638 | 0.2779 | 0.95 | 0 | 23.39 | 84.56 | 9.882 | 3.294 | 2.35 | 8 | 4.528 | 4 | 9.421 | 10.2 |
| 8 | A | 1692 | 3.455 | 33.25 | 109.8 | 0.5058 | 0.2461 | 0.2481 | 0.09957 | 0 | 29.63 | 29.75 | 1612 | 5.535 | 35.65 | 5.318e+04 | 52.38 | 0.3468 | 0.3257 | 0.3275 | 0.02584 | 0 | 23.42 | 100.7 | 9.341 | 0.7784 | 1.099 | 4 | 9.1 | 9 | 10.98 | 11.8 |

### Side A against side B

| Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| cell inserts/s | 1684 [1626, 1692] | 1691 [1681, 1699] | 1.004 | no |
| cell read p99 ms | 3.446 [3.319, 4.159] | 3.475 [3.393, 3.537] | 1.008 | no |
| cell insert p99 ms | 33.47 [32.96, 35.3] | 33.25 [33.02, 33.25] | 0.993 | no |
| whole scan beside the cell s | 108.3 [105.8, 123.8] | 103.5 [102.2, 108.6] | 0.956 | no |
| europa share of pages, beside the cell | 0.5118 [0.5031, 0.5277] | 0.5476 [0.5288, 0.5815] | 1.070 | yes |
| hyperion share of pages, beside the cell | 0.245 [0.2385, 0.2481] | 0.2162 [0.1967, 0.2416] | 0.883 | no |
| titan share of pages, beside the cell | 0.2432 [0.2338, 0.2488] | 0.2258 [0.2195, 0.2529] | 0.928 | no |
| pages a leader's copy answered, beside the cell | 0.1035 [0.09914, 0.155] | 0.9272 [0.8642, 0.9392] | 8.955 | yes |
| tablets taken from another lane, beside the cell | 0 [0, 0] | 0 [0, 0] | - | no |
| paced insert p99 ms, median second before | 29.77 [27.85, 29.93] | 29.73 [28.73, 31.16] | 0.999 | no |
| paced insert p99 ms, median second during | 29.23 [28.37, 30.73] | 29.21 [29.02, 29.52] | 0.999 | no |
| cell alone inserts/s | 1651 [1604, 1695] | 1638 [1611, 1650] | 0.992 | no |
| cell alone read p99 ms | 4.529 [3.727, 5.535] | 4.855 [4.779, 4.975] | 1.072 | no |
| cell alone insert p99 ms | 34.51 [33.25, 36] | 34.85 [34.37, 35.07] | 1.010 | no |
| Big alone partitions/s | 5.363e+04 [5.244e+04, 5.582e+04] | 6.135e+04 [5.761e+04, 6.23e+04] | 1.144 | yes |
| Big alone MiB/s | 52.82 [51.65, 54.98] | 60.43 [56.74, 61.36] | 1.144 | yes |
| europa share of pages, Big alone | 0.3489 [0.3468, 0.3738] | 0.4558 [0.421, 0.4815] | 1.306 | yes |
| hyperion share of pages, Big alone | 0.3257 [0.3134, 0.3293] | 0.2729 [0.2485, 0.2978] | 0.838 | yes |
| titan share of pages, Big alone | 0.3236 [0.3128, 0.3275] | 0.2739 [0.2646, 0.2812] | 0.847 | yes |
| pages a leader's copy answered, Big alone | 0.02945 [0.01737, 0.0438] | 0.9435 [0.8984, 0.9736] | 32.037 | yes |
| tablets taken from another lane, Big alone | 0 [0, 0] | 0 [0, 0] | - | no |
| Zen1 partitions a device read, Big alone | 23.41 [23.35, 23.43] | 23.29 [23.03, 23.39] | 0.995 | no |
| node cpu ms a 1,000 partitions, Big alone | 100 [95.37, 102.6] | 85.72 [84.56, 91.56] | 0.857 | yes |
| Zen1 long captures a 10,000 | 10.51 [6.237, 14.65] | 8.696 [7.352, 9.882] | 0.827 | no |
| Zen1 view-held captures a 10,000 | 1.169 [0.7784, 4.627] | 0.811 [0, 3.294] | 0.694 | no |
| Zen1 steps past 100 us by the wall alone a 10,000, Big alone | 2.381 [1.099, 2.954] | 1.749 [0.61, 3.106] | 0.734 | no |
| steps past 100 us by the wall alone, Big alone | 8.5 [4, 11] | 6 [2, 11] | 0.706 | no |
| Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | 8.333 [4.305, 10.69] | 7.137 [2.198, 12.73] | 0.856 | no |
| steps past 100 us by the wall alone, cell beside Big | 8 [4, 10] | 6 [2, 12] | 0.750 | no |
| restart returned s | 11.03 [9.343, 13.06] | 13.05 [9.421, 14.89] | 1.184 | no |
| restart to every member up s | 11.84 [10.76, 13.87] | 14.12 [10.2, 15.69] | 1.193 | no |
