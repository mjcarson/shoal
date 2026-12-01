### Every big round

| Round | Side | cell inserts/s | cell read p99 ms | cell insert p99 ms | whole scan beside the cell s | europa share of pages, beside the cell | hyperion share of pages, beside the cell | titan share of pages, beside the cell | pages a leader's copy answered, beside the cell | tablets taken from another lane, beside the cell | paced insert p99 ms, median second before | paced insert p99 ms, median second during | Zen1 map bytes a partition, beside the cell | Zen1 map bytes a data byte, beside the cell | Zen1 map bytes a read, beside the cell | Zen1 map pages cached a page read, beside the cell | cell alone inserts/s | cell alone read p99 ms | cell alone insert p99 ms | Big alone partitions/s | Big alone MiB/s | europa share of pages, Big alone | hyperion share of pages, Big alone | titan share of pages, Big alone | pages a leader's copy answered, Big alone | tablets taken from another lane, Big alone | Zen1 map bytes a partition, Big alone | Zen1 map bytes a data byte, Big alone | Zen1 map bytes a read, Big alone | Zen1 map pages cached a page read, Big alone | Big alone partitions/s over its arm | Zen1 partitions/s, Big alone | node cpu ms a 1,000 partitions over its arm, Big alone | Zen1 partitions a device read, Big alone | node cpu ms a 1,000 partitions, Big alone | Zen1 long captures a 10,000 | Zen1 view-held captures a 10,000 | Zen1 steps past 100 us by the wall alone a 10,000, Big alone | steps past 100 us by the wall alone, Big alone | Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | steps past 100 us by the wall alone, cell beside Big | restart returned s | restart to every member up s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 2696 | 2.703 | 25.1 | 84.4 | 0.5706 | 0.2317 | 0.1977 | 0.1418 | 0 | 22.35 | 20.7 | 70.36 | 0.06766 | 3e+04 | 0.2752 | 2948 | 3.483 | 21.36 | 6.198e+04 | 61.05 | 0.4312 | 0.282 | 0.2868 | 0.09008 | 0 | 71.26 | 0.06852 | 3.144e+04 | 0.2869 | 7.399e+04 | 3.514e+04 | 29.6 | 23.31 | 94.21 | 0 | 0 | 0.2913 | 1 | 2.529 | 2 | 9.658 | 10.44 |
| 2 | B | 1828 | 3.133 | 31.39 | 56.3 | 0.7301 | 0.1411 | 0.1288 | 0.2798 | 0 | 26.62 | 28.27 | 74.58 | 0.07171 | 3.146e+04 | 0.2583 | 1929 | 3.725 | 29.66 | 9.251e+04 | 91.12 | 0.6184 | 0.1882 | 0.1934 | 0.2085 | 0 | 71.44 | 0.06869 | 3.029e+04 | 0.271 | 9.333e+04 | 3.558e+04 | 20.51 | 23.32 | 55.19 | 2.29 | 0.7634 | 0.2967 | 1 | 4.039 | 2 | 13.45 | 14.17 |
| 3 | B | 1720 | 3.237 | 31.93 | 56.1 | 0.7306 | 0.1382 | 0.1312 | 0.2362 | 0 | 29.85 | 28.25 | 75.31 | 0.07241 | 3.199e+04 | 0.2624 | 1779 | 3.703 | 31.87 | 9.263e+04 | 91.24 | 0.6125 | 0.1946 | 0.1929 | 0.1767 | 0 | 72.08 | 0.06931 | 3.102e+04 | 0.2741 | 9.336e+04 | 3.58e+04 | 20.8 | 23.37 | 55.9 | 0 | 0 | 1.317 | 5 | 1.851 | 1 | 11.48 | 12.26 |
| 4 | A | 1737 | 3.209 | 32.29 | 83.7 | 0.598 | 0.2007 | 0.2013 | 0.163 | 0 | 28.38 | 28.11 | 72.4 | 0.06962 | 3.099e+04 | 0.2709 | 1717 | 3.553 | 33.09 | 6.173e+04 | 60.81 | 0.4227 | 0.286 | 0.2914 | 0.09023 | 0 | 71.58 | 0.06883 | 3.138e+04 | 0.2823 | 7.442e+04 | 3.537e+04 | 29.82 | 23.35 | 95.87 | 0 | 0 | 0.5448 | 2 | 3.754 | 3 | 9.66 | 10.53 |
| 5 | A | 1710 | 3.297 | 32.49 | 87.7 | 0.6049 | 0.2009 | 0.1943 | 0.1847 | 0 | 27.89 | 28.07 | 71.77 | 0.06901 | 3.019e+04 | 0.2612 | 1701 | 3.701 | 33.63 | 6.181e+04 | 60.88 | 0.4182 | 0.2889 | 0.2929 | 0.1017 | 0 | 70.59 | 0.06788 | 3.115e+04 | 0.2874 | 7.45e+04 | 3.567e+04 | 29.77 | 23.29 | 95.69 | 1.522 | 0 | 0 | 0 | 2.595 | 2 | 12.02 | 12.83 |
| 6 | B | 1710 | 3.281 | 32.83 | 55.9 | 0.7326 | 0.1349 | 0.1325 | 0.3055 | 0 | 30.16 | 28.27 | 75.02 | 0.07213 | 3.2e+04 | 0.2576 | 1706 | 3.633 | 33.82 | 9.398e+04 | 92.57 | 0.6213 | 0.1896 | 0.1891 | 0.2076 | 0 | 70.78 | 0.06806 | 3.006e+04 | 0.2748 | 9.3e+04 | 3.584e+04 | 20.79 | 23.4 | 54.86 | 0.7568 | 0.7568 | 0.5529 | 2 | 3.84 | 2 | 9.516 | 10.25 |
| 7 | B | 1705 | 3.323 | 32.59 | 57.3 | 0.736 | 0.132 | 0.132 | 0.2018 | 0 | 28.32 | 29.02 | 75.37 | 0.07247 | 3.189e+04 | 0.2565 | 1696 | 3.665 | 34.05 | 9.37e+04 | 92.29 | 0.6183 | 0.1907 | 0.191 | 0.1282 | 0 | 71.06 | 0.06833 | 3.025e+04 | 0.2748 | 9.3e+04 | 3.58e+04 | 20.86 | 23.27 | 55.2 | 0 | 0 | 1.094 | 4 | 3.797 | 2 | 8.338 | 10.27 |
| 8 | A | 1706 | 3.257 | 32.66 | 86.1 | 0.6015 | 0.2032 | 0.1953 | 0.1623 | 0 | 30.78 | 29.15 | 73.33 | 0.07051 | 3.059e+04 | 0.2573 | 1684 | 3.859 | 33.89 | 6.175e+04 | 60.83 | 0.43 | 0.2889 | 0.2811 | 0.08879 | 0 | 71.71 | 0.06895 | 3.124e+04 | 0.2792 | 7.388e+04 | 3.52e+04 | 30 | 23.29 | 95.69 | 1.522 | 0 | 0.5868 | 2 | 1.404 | 1 | 11.05 | 11.83 |

### Side A against side B

| Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| cell inserts/s | 1724 [1706, 2696] | 1715 [1705, 1828] | 0.995 | no |
| cell read p99 ms | 3.233 [2.703, 3.297] | 3.259 [3.133, 3.323] | 1.008 | no |
| cell insert p99 ms | 32.39 [25.1, 32.66] | 32.26 [31.39, 32.83] | 0.996 | no |
| whole scan beside the cell s | 85.25 [83.7, 87.7] | 56.2 [55.9, 57.3] | 0.659 | yes |
| europa share of pages, beside the cell | 0.5997 [0.5706, 0.6049] | 0.7316 [0.7301, 0.736] | 1.220 | yes |
| hyperion share of pages, beside the cell | 0.202 [0.2007, 0.2317] | 0.1365 [0.132, 0.1411] | 0.676 | yes |
| titan share of pages, beside the cell | 0.1965 [0.1943, 0.2013] | 0.1316 [0.1288, 0.1325] | 0.670 | yes |
| pages a leader's copy answered, beside the cell | 0.1626 [0.1418, 0.1847] | 0.258 [0.2018, 0.3055] | 1.586 | yes |
| tablets taken from another lane, beside the cell | 0 [0, 0] | 0 [0, 0] | - | no |
| paced insert p99 ms, median second before | 28.13 [22.35, 30.78] | 29.09 [26.62, 30.16] | 1.034 | no |
| paced insert p99 ms, median second during | 28.09 [20.7, 29.15] | 28.27 [28.25, 29.02] | 1.006 | no |
| Zen1 map bytes a partition, beside the cell | 72.09 [70.36, 73.33] | 75.16 [74.58, 75.37] | 1.043 | yes |
| Zen1 map bytes a data byte, beside the cell | 0.06932 [0.06766, 0.07051] | 0.07227 [0.07171, 0.07247] | 1.043 | yes |
| Zen1 map bytes a read, beside the cell | 3.039e+04 [3e+04, 3.099e+04] | 3.194e+04 [3.146e+04, 3.2e+04] | 1.051 | yes |
| Zen1 map pages cached a page read, beside the cell | 0.2661 [0.2573, 0.2752] | 0.2579 [0.2565, 0.2624] | 0.969 | no |
| cell alone inserts/s | 1709 [1684, 2948] | 1743 [1696, 1929] | 1.019 | no |
| cell alone read p99 ms | 3.627 [3.483, 3.859] | 3.684 [3.633, 3.725] | 1.016 | no |
| cell alone insert p99 ms | 33.36 [21.36, 33.89] | 32.85 [29.66, 34.05] | 0.985 | no |
| Big alone partitions/s | 6.178e+04 [6.173e+04, 6.198e+04] | 9.316e+04 [9.251e+04, 9.398e+04] | 1.508 | yes |
| Big alone MiB/s | 60.85 [60.81, 61.05] | 91.76 [91.12, 92.57] | 1.508 | yes |
| europa share of pages, Big alone | 0.4263 [0.4182, 0.4312] | 0.6183 [0.6125, 0.6213] | 1.450 | yes |
| hyperion share of pages, Big alone | 0.2874 [0.282, 0.2889] | 0.1902 [0.1882, 0.1946] | 0.662 | yes |
| titan share of pages, Big alone | 0.2891 [0.2811, 0.2929] | 0.192 [0.1891, 0.1934] | 0.664 | yes |
| pages a leader's copy answered, Big alone | 0.09015 [0.08879, 0.1017] | 0.1921 [0.1282, 0.2085] | 2.131 | yes |
| tablets taken from another lane, Big alone | 0 [0, 0] | 0 [0, 0] | - | no |
| Zen1 map bytes a partition, Big alone | 71.42 [70.59, 71.71] | 71.25 [70.78, 72.08] | 0.998 | no |
| Zen1 map bytes a data byte, Big alone | 0.06868 [0.06788, 0.06895] | 0.06851 [0.06806, 0.06931] | 0.998 | no |
| Zen1 map bytes a read, Big alone | 3.131e+04 [3.115e+04, 3.144e+04] | 3.027e+04 [3.006e+04, 3.102e+04] | 0.967 | yes |
| Zen1 map pages cached a page read, Big alone | 0.2846 [0.2792, 0.2874] | 0.2744 [0.271, 0.2748] | 0.964 | yes |
| Big alone partitions/s over its arm | 7.42e+04 [7.388e+04, 7.45e+04] | 9.317e+04 [9.3e+04, 9.336e+04] | 1.256 | yes |
| Zen1 partitions/s, Big alone | 3.529e+04 [3.514e+04, 3.567e+04] | 3.58e+04 [3.558e+04, 3.584e+04] | 1.014 | no |
| node cpu ms a 1,000 partitions over its arm, Big alone | 29.8 [29.6, 30] | 20.79 [20.51, 20.86] | 0.698 | yes |
| Zen1 partitions a device read, Big alone | 23.3 [23.29, 23.35] | 23.35 [23.27, 23.4] | 1.002 | no |
| node cpu ms a 1,000 partitions, Big alone | 95.69 [94.21, 95.87] | 55.19 [54.86, 55.9] | 0.577 | yes |
| Zen1 long captures a 10,000 | 0.7612 [0, 1.522] | 0.3784 [0, 2.29] | 0.497 | no |
| Zen1 view-held captures a 10,000 | 0 [0, 0] | 0.3784 [0, 0.7634] | - | no |
| Zen1 steps past 100 us by the wall alone a 10,000, Big alone | 0.4181 [0, 0.5868] | 0.8235 [0.2967, 1.317] | 1.970 | no |
| steps past 100 us by the wall alone, Big alone | 1.5 [0, 2] | 3 [1, 5] | 2.000 | no |
| Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | 2.562 [1.404, 3.754] | 3.818 [1.851, 4.039] | 1.490 | no |
| steps past 100 us by the wall alone, cell beside Big | 2 [1, 3] | 2 [1, 2] | 1.000 | no |
| restart returned s | 10.35 [9.658, 12.02] | 10.5 [8.338, 13.45] | 1.014 | no |
| restart to every member up s | 11.18 [10.44, 12.83] | 11.27 [10.25, 14.17] | 1.008 | no |
