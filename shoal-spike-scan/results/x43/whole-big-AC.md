# X43's leg 4: Big rounds, side A against side C

<!-- written by python3 -I shoal-spike-scan/results/ab-report.py big ../shoal-benchmarks/shoal-spike-scan/results/x43/whole/m23 --pair A,C -->

### Every big round

| Round | Side | cell inserts/s | cell read p99 ms | cell insert p99 ms | whole scan beside the cell s | europa share of pages, beside the cell | hyperion share of pages, beside the cell | titan share of pages, beside the cell | europa tablets taken from another lane, beside the cell | hyperion tablets taken from another lane, beside the cell | titan tablets taken from another lane, beside the cell | pages a leader's copy answered, beside the cell | tablets taken from another lane, beside the cell | Zen1 map bytes a partition, beside the cell | Zen1 map bytes a data byte, beside the cell | Zen1 map bytes a read, beside the cell | Zen1 map pages cached a page read, beside the cell | europa dry s a minute, beside the cell | europa paced MiB/s while reading, beside the cell | hyperion dry s a minute, beside the cell | hyperion paced MiB/s while reading, beside the cell | titan dry s a minute, beside the cell | titan paced MiB/s while reading, beside the cell | cell alone inserts/s | cell alone read p99 ms | cell alone insert p99 ms | Big alone partitions/s | Big alone MiB/s | Big alone pages a million partitions | europa share of pages, Big alone | hyperion share of pages, Big alone | titan share of pages, Big alone | europa tablets taken from another lane, Big alone | hyperion tablets taken from another lane, Big alone | titan tablets taken from another lane, Big alone | pages a leader's copy answered, Big alone | tablets taken from another lane, Big alone | Zen1 map bytes a partition, Big alone | Zen1 map bytes a data byte, Big alone | Zen1 map bytes a read, Big alone | Zen1 map pages cached a page read, Big alone | europa dry s a minute, Big alone | europa paced MiB/s while reading, Big alone | hyperion dry s a minute, Big alone | hyperion paced MiB/s while reading, Big alone | titan dry s a minute, Big alone | titan paced MiB/s while reading, Big alone | Big alone partitions/s over its arm | Zen1 partitions/s, Big alone | node cpu ms a 1,000 partitions over its arm, Big alone | Zen1 partitions a device read, Big alone | node cpu ms a 1,000 partitions, Big alone | Zen1 long captures a 10,000 | Zen1 view-held captures a 10,000 | Keyword alone partitions/s | Keyword alone partitions/s over its arm | Keyword alone pages a million partitions | node cpu ms a 1,000 partitions, Keyword alone | Zen1 partitions a device read, Keyword alone | Zen1 steps past 100 us by the wall alone a 10,000, Big alone | steps past 100 us by the wall alone, Big alone | Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | steps past 100 us by the wall alone, cell beside Big | restart returned s | restart to every member up s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 2894 | 3.953 | 38.94 | 26.2 | 0.8881 | 0.04803 | 0.06383 | 2264 | 0 | 0 | 0.374 | 2264 | 47.04 | 0.04523 | 4.784e+04 | 0.5362 | 0.7498 | 119.3 | 0 | 6.107 | 0 | 8.11 | 2900 | 4.943 | 37.6 | 1.626e+05 | 160.1 | 1023 | 0.684 | 0.1564 | 0.1596 | 4753 | 40 | 24 | 0.2078 | 4817 | 47.82 | 0.04598 | 4.354e+04 | 0.487 | 0 | 129.3 | 0 | 30.24 | 0 | 30.57 | 1.633e+05 | 5.217e+04 | 9.38 | 29.28 | 25.13 | 16.46 | 1.543 | 2.407e+05 | 2.41e+05 | 849.9 | 16.58 | 54.18 | 1.53 | 3 | 36.01 | 3 | 10.4 | 11.8 |
| 2 | C | 2878 | 4.503 | 43.45 | 3.6 | 0.9291 | 0.03543 | 0.03543 | 2437 | 0 | 0 | 0.2515 | 2437 | 53.14 | 0.05109 | 4.434e+04 | 0.4155 | 0.7497 | 817.4 | 0 | 21.12 | 0 | 21.16 | 2900 | 4.827 | 37.15 | 9.287e+05 | 914.7 | 1038 | 0.9339 | 0.03368 | 0.0324 | 4.506e+04 | 0 | 0 | 0.2525 | 4.506e+04 | 52.25 | 0.05024 | 4.413e+04 | 0.4233 | 0 | 1013 | 0 | 35.94 | 0 | 35.83 | 9.279e+05 | 6.079e+04 | 2.848 | 26.87 | 7.587 | 21.16 | 3.602 | 1.893e+06 | 1.893e+06 | 824.7 | 5.399 | 60.67 | 2.232 | 5 | 57.92 | 3 | 12.21 | 13.16 |
| 3 | B | 2894 | 3.773 | 39.04 | 26.3 | 0.8724 | 0.06282 | 0.06476 | 2199 | 0 | 0 | 0.4214 | 2199 | 49.79 | 0.04788 | 4.97e+04 | 0.5179 | 0.7498 | 117.6 | 0 | 7.99 | 0 | 8.323 | 2901 | 4.747 | 36.48 | 9.484e+05 | 934.2 | 1038 | 0.9347 | 0.03173 | 0.03362 | 4.663e+04 | 0 | 0 | 0.475 | 4.663e+04 | 48.31 | 0.04646 | 4.86e+04 | 0.5204 | 0 | 1038 | 0 | 35.24 | 0 | 36.03 | 9.475e+05 | 6.116e+04 | 2.849 | 29.44 | 7.589 | 21.47 | 2.237 | 1.846e+06 | 1.836e+06 | 831.1 | 5.709 | 47.01 | 3.55 | 8 | 10.67 | 1 | 13.7 | 14.57 |
| 4 | B | 2893 | 3.739 | 36.73 | 27.2 | 0.8756 | 0.0601 | 0.0643 | 2212 | 0 | 0 | 0.3738 | 2212 | 50.08 | 0.04682 | 4.748e+04 | 0.5669 | 1.5 | 109.5 | 0 | 6.736 | 0.7497 | 7.685 | 2900 | 4.871 | 35.87 | 9.387e+05 | 924.6 | 1038 | 0.9363 | 0.03194 | 0.03176 | 4.671e+04 | 0 | 0 | 0.4237 | 4.671e+04 | 49.73 | 0.04782 | 4.728e+04 | 0.4897 | 0 | 1026 | 0 | 35.42 | 0 | 35.18 | 9.365e+05 | 6.035e+04 | 2.919 | 28.67 | 7.767 | 19.95 | 4.534 | 1.899e+06 | 1.901e+06 | 827 | 5.499 | 58.23 | 4.948 | 11 | 20.1 | 2 | 11.37 | 12.32 |
| 5 | C | 2882 | 4.087 | 39.49 | 3.9 | 0.9241 | 0.03812 | 0.0378 | 2417 | 0 | 0 | 0.5157 | 2417 | 42.95 | 0.03446 | 4.722e+04 | 1.889 | 2.25 | 812.6 | 0.7501 | 27.72 | 0.7501 | 20.61 | 2901 | 4.767 | 35.17 | 9.432e+05 | 929 | 1036 | 0.9314 | 0.0343 | 0.03435 | 4.639e+04 | 0 | 0 | 0.5233 | 4.639e+04 | 48.54 | 0.04668 | 4.898e+04 | 0.5226 | 0 | 992.6 | 0 | 36.2 | 0 | 36.75 | 9.07e+05 | 6.263e+04 | 2.916 | 29.61 | 7.479 | 21.83 | 4.802 | 1.83e+06 | 1.831e+06 | 829.4 | 5.988 | 37.88 | 3.028 | 7 | 19.44 | 2 | 9.824 | 11.93 |
| 6 | A | 2894 | 3.821 | 38.3 | 26.9 | 0.8775 | 0.06445 | 0.05801 | 2219 | 0 | 0 | 0.4331 | 2219 | 50.62 | 0.0484 | 4.783e+04 | 0.5224 | 1.5 | 109.8 | 0.7497 | 7.687 | 0 | 6.659 | 2901 | 4.771 | 35.33 | 1.605e+05 | 158.1 | 1023 | 0.6835 | 0.1603 | 0.1562 | 4526 | 16 | 18 | 0.2508 | 4560 | 51.05 | 0.04908 | 4.541e+04 | 0.4575 | 0 | 127.9 | 0 | 30.44 | 0 | 29.97 | 1.609e+05 | 5.149e+04 | 9.524 | 28.38 | 25.47 | 20.84 | 2.605 | 1.963e+05 | 1.971e+05 | 876.8 | 19.84 | 25.88 | 3.619 | 7 | 0 | 0 | 10.21 | 11.12 |
| 7 | A | 2893 | 3.635 | 38.69 | 26.6 | 0.8808 | 0.05926 | 0.0599 | 2232 | 0 | 0 | 0.3681 | 2232 | 50.15 | 0.0474 | 4.761e+04 | 0.53 | 2.25 | 117.5 | 1.5 | 7.579 | 0 | 6.971 | 2901 | 4.803 | 35.62 | 1.613e+05 | 158.8 | 1025 | 0.688 | 0.1548 | 0.1572 | 4565 | 4 | 18 | 0.2045 | 4587 | 51.08 | 0.04911 | 4.396e+04 | 0.4509 | 0 | 127.4 | 0 | 29.88 | 0 | 30.03 | 1.613e+05 | 5.108e+04 | 9.506 | 28.35 | 25.36 | 15.24 | 3.152 | 2.366e+05 | 2.354e+05 | 844.8 | 16.78 | 46.9 | 2.084 | 4 | 43.34 | 4 | 14.71 | 15.63 |
| 8 | C | 2876 | 4.375 | 42.37 | 3.7 | 0.928 | 0.03615 | 0.03583 | 2435 | 0 | 0 | 0.3861 | 2435 | 43.36 | 0.0408 | 4.291e+04 | 0.7038 | 1.5 | 803 | 0 | 15.75 | 0.7497 | 21.04 | 2900 | 4.883 | 38.24 | 9.725e+05 | 957.8 | 1037 | 0.9339 | 0.03302 | 0.0331 | 4.834e+04 | 0 | 0 | 0.3956 | 4.834e+04 | 47.7 | 0.04587 | 4.642e+04 | 0.5154 | 0 | 1046 | 0 | 36.98 | 0 | 37.26 | 9.735e+05 | 6.384e+04 | 2.813 | 29.75 | 7.51 | 22.72 | 2.572 | 1.897e+06 | 1.894e+06 | 823.5 | 5.281 | 64.77 | 2.976 | 7 | 35.21 | 2 | 12.53 | 13.46 |
| 9 | B | 2894 | 3.665 | 37.12 | 26.1 | 0.8724 | 0.06123 | 0.06639 | 2197 | 0 | 0 | 0.4306 | 2197 | 46.78 | 0.042 | 4.762e+04 | 0.9998 | 2.25 | 116.2 | 0.7498 | 9.537 | 1.5 | 8.503 | 2901 | 4.827 | 36.9 | 9.602e+05 | 945.8 | 1038 | 0.935 | 0.03129 | 0.03368 | 4.682e+04 | 0 | 0 | 0.4802 | 4.682e+04 | 47.4 | 0.04557 | 4.847e+04 | 0.5331 | 0 | 1043 | 0 | 35.26 | 0 | 37.33 | 9.6e+05 | 6.238e+04 | 2.864 | 29.8 | 7.635 | 24.57 | 3.071 | 1.761e+06 | 1.766e+06 | 837.8 | 7.011 | 23.14 | 3.475 | 9 | 21.77 | 3 | 11.65 | 13.05 |
| 10 | B | 2892 | 3.565 | 36.64 | 27 | 0.8764 | 0.06178 | 0.06178 | 2215 | 0 | 0 | 0.3822 | 2215 | 48.03 | 0.04618 | 4.451e+04 | 0.4971 | 0 | 109.6 | 0 | 7.89 | 0 | 7.903 | 2901 | 4.723 | 36.54 | 9.573e+05 | 942.9 | 1038 | 0.935 | 0.0315 | 0.03348 | 4.734e+04 | 0 | 0 | 0.4351 | 4.734e+04 | 46.96 | 0.04516 | 4.789e+04 | 0.5366 | 0 | 1043 | 0 | 35.2 | 0 | 36.99 | 9.52e+05 | 6.207e+04 | 2.855 | 29.66 | 7.572 | 28.4 | 4.882 | 1.835e+06 | 1.838e+06 | 827.4 | 5.406 | 62.22 | 4.841 | 12 | 21.91 | 2 | 11.5 | 12.41 |
| 11 | C | 2875 | 4.111 | 40.06 | 3.8 | 0.9261 | 0.03693 | 0.03693 | 2422 | 0 | 0 | 0.456 | 2422 | 39.6 | 0.02987 | 4.886e+04 | 2.573 | 1.5 | 803 | 0 | 28.94 | 0.7498 | 35.8 | 2901 | 4.963 | 36.06 | 9.719e+05 | 957.3 | 1037 | 0.9358 | 0.03336 | 0.03079 | 4.829e+04 | 0 | 0 | 0.4647 | 4.829e+04 | 46.13 | 0.04435 | 4.709e+04 | 0.5468 | 0 | 1047 | 0 | 37.57 | 0 | 35 | 9.701e+05 | 6.267e+04 | 2.839 | 30.82 | 7.557 | 28.82 | 5.676 | 1.872e+06 | 1.872e+06 | 830.4 | 5.879 | 38.55 | 3.446 | 8 | 7.342 | 1 | 11.54 | 12.45 |
| 12 | A | 2894 | 3.701 | 37.34 | 26.7 | 0.8755 | 0.0624 | 0.06208 | 2212 | 0 | 4 | 0.4062 | 2216 | 51.97 | 0.04997 | 4.952e+04 | 0.4841 | 0 | 109.1 | 0 | 7.987 | 0 | 7.973 | 2901 | 4.787 | 35.71 | 1.594e+05 | 157 | 1024 | 0.6834 | 0.1573 | 0.1593 | 4396 | 45 | 26 | 0.2264 | 4467 | 51.54 | 0.04955 | 4.542e+04 | 0.454 | 0 | 128.1 | 0 | 30.06 | 0 | 30.27 | 1.599e+05 | 5.142e+04 | 9.558 | 28.3 | 25.56 | 16.91 | 1.057 | 1.933e+05 | 1.932e+05 | 873.6 | 20.23 | 23.66 | 4.723 | 9 | 54.7 | 5 | 9.048 | 9.941 |

### Side A against side C

| Figure | A, median [range] | C, median [range] | C/A | Disjoint |
| --- | --- | --- | --- | --- |
| cell inserts/s | 2894 [2893, 2894] | 2877 [2875, 2882] | 0.994 | yes |
| cell read p99 ms | 3.761 [3.635, 3.953] | 4.243 [4.087, 4.503] | 1.128 | yes |
| cell insert p99 ms | 38.49 [37.34, 38.94] | 41.22 [39.49, 43.45] | 1.071 | yes |
| whole scan beside the cell s | 26.65 [26.2, 26.9] | 3.75 [3.6, 3.9] | 0.141 | yes |
| europa share of pages, beside the cell | 0.8792 [0.8755, 0.8881] | 0.9271 [0.9241, 0.9291] | 1.054 | yes |
| hyperion share of pages, beside the cell | 0.06083 [0.04803, 0.06445] | 0.03654 [0.03543, 0.03812] | 0.601 | yes |
| titan share of pages, beside the cell | 0.06099 [0.05801, 0.06383] | 0.03638 [0.03543, 0.0378] | 0.596 | yes |
| europa tablets taken from another lane, beside the cell | 2226 [2212, 2264] | 2428 [2417, 2437] | 1.091 | yes |
| hyperion tablets taken from another lane, beside the cell | 0 [0, 0] | 0 [0, 0] | - | no |
| titan tablets taken from another lane, beside the cell | 0 [0, 4] | 0 [0, 0] | - | no |
| pages a leader's copy answered, beside the cell | 0.3901 [0.3681, 0.4331] | 0.421 [0.2515, 0.5157] | 1.079 | no |
| tablets taken from another lane, beside the cell | 2226 [2216, 2264] | 2428 [2417, 2437] | 1.091 | yes |
| Zen1 map bytes a partition, beside the cell | 50.39 [47.04, 51.97] | 43.16 [39.6, 53.14] | 0.856 | no |
| Zen1 map bytes a data byte, beside the cell | 0.0479 [0.04523, 0.04997] | 0.03763 [0.02987, 0.05109] | 0.786 | no |
| Zen1 map bytes a read, beside the cell | 4.784e+04 [4.761e+04, 4.952e+04] | 4.578e+04 [4.291e+04, 4.886e+04] | 0.957 | no |
| Zen1 map pages cached a page read, beside the cell | 0.5262 [0.4841, 0.5362] | 1.297 [0.4155, 2.573] | 2.464 | no |
| europa dry s a minute, beside the cell | 1.125 [0, 2.25] | 1.5 [0.7497, 2.25] | 1.333 | no |
| europa paced MiB/s while reading, beside the cell | 113.6 [109.1, 119.3] | 807.8 [803, 817.4] | 7.110 | yes |
| hyperion dry s a minute, beside the cell | 0.3748 [0, 1.5] | 0 [0, 0.7501] | 0.000 | no |
| hyperion paced MiB/s while reading, beside the cell | 7.633 [6.107, 7.987] | 24.42 [15.75, 28.94] | 3.199 | yes |
| titan dry s a minute, beside the cell | 0 [0, 0] | 0.7497 [0, 0.7501] | - | no |
| titan paced MiB/s while reading, beside the cell | 7.472 [6.659, 8.11] | 21.1 [20.61, 35.8] | 2.824 | yes |
| cell alone inserts/s | 2901 [2900, 2901] | 2900 [2900, 2901] | 1.000 | no |
| cell alone read p99 ms | 4.795 [4.771, 4.943] | 4.855 [4.767, 4.963] | 1.013 | no |
| cell alone insert p99 ms | 35.66 [35.33, 37.6] | 36.61 [35.17, 38.24] | 1.026 | no |
| Big alone partitions/s | 1.609e+05 [1.594e+05, 1.626e+05] | 9.576e+05 [9.287e+05, 9.725e+05] | 5.953 | yes |
| Big alone MiB/s | 158.4 [157, 160.1] | 943.2 [914.7, 957.8] | 5.953 | yes |
| Big alone pages a million partitions | 1023 [1023, 1025] | 1037 [1036, 1038] | 1.013 | yes |
| europa share of pages, Big alone | 0.6838 [0.6834, 0.688] | 0.9339 [0.9314, 0.9358] | 1.366 | yes |
| hyperion share of pages, Big alone | 0.1568 [0.1548, 0.1603] | 0.03352 [0.03302, 0.0343] | 0.214 | yes |
| titan share of pages, Big alone | 0.1582 [0.1562, 0.1596] | 0.03275 [0.03079, 0.03435] | 0.207 | yes |
| europa tablets taken from another lane, Big alone | 4546 [4396, 4753] | 4.734e+04 [4.506e+04, 4.834e+04] | 10.414 | yes |
| hyperion tablets taken from another lane, Big alone | 28 [4, 45] | 0 [0, 0] | 0.000 | yes |
| titan tablets taken from another lane, Big alone | 21 [18, 26] | 0 [0, 0] | 0.000 | yes |
| pages a leader's copy answered, Big alone | 0.2171 [0.2045, 0.2508] | 0.4302 [0.2525, 0.5233] | 1.981 | yes |
| tablets taken from another lane, Big alone | 4574 [4467, 4817] | 4.734e+04 [4.506e+04, 4.834e+04] | 10.351 | yes |
| Zen1 map bytes a partition, Big alone | 51.06 [47.82, 51.54] | 48.12 [46.13, 52.25] | 0.942 | no |
| Zen1 map bytes a data byte, Big alone | 0.0491 [0.04598, 0.04955] | 0.04627 [0.04435, 0.05024] | 0.942 | no |
| Zen1 map bytes a read, Big alone | 4.469e+04 [4.354e+04, 4.542e+04] | 4.676e+04 [4.413e+04, 4.898e+04] | 1.046 | no |
| Zen1 map pages cached a page read, Big alone | 0.4557 [0.4509, 0.487] | 0.519 [0.4233, 0.5468] | 1.139 | no |
| europa dry s a minute, Big alone | 0 [0, 0] | 0 [0, 0] | - | no |
| europa paced MiB/s while reading, Big alone | 128 [127.4, 129.3] | 1030 [992.6, 1047] | 8.046 | yes |
| hyperion dry s a minute, Big alone | 0 [0, 0] | 0 [0, 0] | - | no |
| hyperion paced MiB/s while reading, Big alone | 30.15 [29.88, 30.44] | 36.59 [35.94, 37.57] | 1.213 | yes |
| titan dry s a minute, Big alone | 0 [0, 0] | 0 [0, 0] | - | no |
| titan paced MiB/s while reading, Big alone | 30.15 [29.97, 30.57] | 36.29 [35, 37.26] | 1.204 | yes |
| Big alone partitions/s over its arm | 1.611e+05 [1.599e+05, 1.633e+05] | 9.49e+05 [9.07e+05, 9.735e+05] | 5.890 | yes |
| Zen1 partitions/s, Big alone | 5.145e+04 [5.108e+04, 5.217e+04] | 6.265e+04 [6.079e+04, 6.384e+04] | 1.218 | yes |
| node cpu ms a 1,000 partitions over its arm, Big alone | 9.515 [9.38, 9.558] | 2.843 [2.813, 2.916] | 0.299 | yes |
| Zen1 partitions a device read, Big alone | 28.36 [28.3, 29.28] | 29.68 [26.87, 30.82] | 1.047 | no |
| node cpu ms a 1,000 partitions, Big alone | 25.41 [25.13, 25.56] | 7.533 [7.479, 7.587] | 0.296 | yes |
| Zen1 long captures a 10,000 | 16.69 [15.24, 20.84] | 22.27 [21.16, 28.82] | 1.335 | yes |
| Zen1 view-held captures a 10,000 | 2.074 [1.057, 3.152] | 4.202 [2.572, 5.676] | 2.026 | no |
| Keyword alone partitions/s | 2.164e+05 [1.933e+05, 2.407e+05] | 1.882e+06 [1.83e+06, 1.897e+06] | 8.696 | yes |
| Keyword alone partitions/s over its arm | 2.163e+05 [1.932e+05, 2.41e+05] | 1.883e+06 [1.831e+06, 1.894e+06] | 8.705 | yes |
| Keyword alone pages a million partitions | 861.7 [844.8, 876.8] | 827.1 [823.5, 830.4] | 0.960 | yes |
| node cpu ms a 1,000 partitions, Keyword alone | 18.31 [16.58, 20.23] | 5.639 [5.281, 5.988] | 0.308 | yes |
| Zen1 partitions a device read, Keyword alone | 36.39 [23.66, 54.18] | 49.61 [37.88, 64.77] | 1.363 | no |
| Zen1 steps past 100 us by the wall alone a 10,000, Big alone | 2.852 [1.53, 4.723] | 3.002 [2.232, 3.446] | 1.053 | no |
| steps past 100 us by the wall alone, Big alone | 5.5 [3, 9] | 7 [5, 8] | 1.273 | no |
| Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | 39.68 [0, 54.7] | 27.32 [7.342, 57.92] | 0.689 | no |
| steps past 100 us by the wall alone, cell beside Big | 3.5 [0, 5] | 2 [1, 3] | 0.571 | no |
| restart returned s | 10.31 [9.048, 14.71] | 11.87 [9.824, 12.53] | 1.152 | no |
| restart to every member up s | 11.46 [9.941, 15.63] | 12.8 [11.93, 13.46] | 1.117 | no |