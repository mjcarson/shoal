Rounds: A 12, B 12, C 12

## Each way over its runs

| State | Way | Figure | A, median [range] | B, median [range] | C, median [range] | B/A | B-A disjoint | C/A | C-A disjoint | C/B | C-B disjoint |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| resident | rows | median run, seconds | 0.18 [0.152, 0.182] | 0.164 [0.161, 0.169] | 0.1665 [0.162, 0.171] | 0.911 | no | 0.925 | no | 1.015 | no |
| resident | rows | slowest run, seconds | 0.1885 [0.158, 0.193] | 0.171 [0.167, 0.177] | 0.1735 [0.17, 0.18] | 0.907 | no | 0.920 | no | 1.015 | no |
| resident | rows | walks a run | 403 [403, 403] | 403 [403, 403] | 403 [403, 403] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | rows | pages a run | 401 [401, 401] | 401 [401, 401] | 401 [401, 401] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | rows | map reads a run | 131 [130, 131] | 131 [130, 131] | 131 [130, 131] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | rows | map reads cached a run | 2066 [2048, 2082] | 2059 [2047, 2082] | 2064 [2041, 2076] | 0.997 | no | 0.999 | no | 1.002 | no |
| resident | rows | takes waiting for their device's pace, a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | rows | take wait µs a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 338] | - | no | - | no | - | no |
| resident | rows | task cpu ms a run | 18.09 [17.92, 18.39] | 18.77 [18.47, 20.61] | 19.04 [18.64, 19.52] | 1.038 | yes | 1.053 | yes | 1.014 | no |
| resident | rows | merge cpu ms a run | 93.94 [92.71, 96.23] | 91.33 [90.64, 92.76] | 90.47 [89.74, 92.53] | 0.972 | no | 0.963 | yes | 0.991 | no |
| resident | count | median run, seconds | 0.115 [0.114, 0.116] | 0.116 [0.115, 0.123] | 0.1075 [0.106, 0.109] | 1.009 | no | 0.935 | yes | 0.927 | yes |
| resident | count | slowest run, seconds | 0.1155 [0.114, 0.118] | 0.117 [0.115, 0.124] | 0.108 [0.107, 0.111] | 1.013 | no | 0.935 | yes | 0.923 | yes |
| resident | count | walks a run | 43 [43, 43] | 43 [43, 43] | 43 [43, 43] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | count | pages a run | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | count | map reads a run | 126 [125, 130] | 126 [124, 128] | 126 [124, 127] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | count | map reads cached a run | 385.5 [334, 407] | 393.5 [331, 427] | 391.5 [349, 413] | 1.021 | no | 1.016 | no | 0.995 | no |
| resident | count | takes waiting for their device's pace, a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | count | take wait µs a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | count | task cpu ms a run | 2 [1.97, 2.05] | 1.86 [1.84, 1.87] | 0.065 [0.06, 0.07] | 0.930 | yes | 0.033 | yes | 0.035 | yes |
| resident | count | merge cpu ms a run | 73.23 [72.41, 74.61] | 70.81 [69.75, 74.83] | 63.86 [62.88, 66.01] | 0.967 | no | 0.872 | yes | 0.902 | yes |
| resident | sum | median run, seconds | 0.167 [0.166, 0.169] | 0.173 [0.172, 0.174] | 0.172 [0.171, 0.175] | 1.036 | yes | 1.030 | yes | 0.994 | no |
| resident | sum | slowest run, seconds | 0.168 [0.166, 0.17] | 0.173 [0.172, 0.175] | 0.173 [0.172, 0.175] | 1.030 | yes | 1.030 | yes | 1.000 | no |
| resident | sum | walks a run | 43 [43, 43] | 43 [43, 43] | 43 [43, 43] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | sum | pages a run | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | sum | map reads a run | 125 [123, 129] | 125 [124, 128] | 125 [123, 128] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | sum | map reads cached a run | 404.5 [336, 438] | 397.5 [350, 438] | 399 [357, 442] | 0.983 | no | 0.986 | no | 1.004 | no |
| resident | sum | takes waiting for their device's pace, a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sum | take wait µs a run | 0 [0, 0] | 0 [0, 339] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sum | task cpu ms a run | 10.01 [9.91, 10.07] | 11.6 [11.52, 11.89] | 11.77 [11.64, 12.16] | 1.159 | yes | 1.176 | yes | 1.015 | no |
| resident | sum | merge cpu ms a run | 91.94 [90.57, 93.84] | 88.99 [87.97, 90.27] | 88.3 [86.73, 99.33] | 0.968 | yes | 0.960 | no | 0.992 | no |
| resident | sales count | median run, seconds | 0.008 [0.008, 0.008] | 0.008 [0.008, 0.009] | 0.007 [0.007, 0.008] | 1.000 | no | 0.875 | no | 0.875 | no |
| resident | sales count | slowest run, seconds | 0.009 [0.009, 0.009] | 0.009 [0.009, 0.009] | 0.009 [0.008, 0.009] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | sales count | walks a run | 20 [20, 20] | 11 [11, 11] | 11 [11, 11] | 0.550 | yes | 0.550 | yes | 1.000 | no |
| resident | sales count | pages a run | 5 [5, 5] | 5 [5, 5] | 5 [5, 5] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | sales count | map reads a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | map reads cached a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | takes waiting for their device's pace, a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | take wait µs a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | task cpu ms a run | 0.25 [0.25, 0.26] | 0.215 [0.21, 0.22] | 0.02 [0.02, 0.02] | 0.860 | yes | 0.080 | yes | 0.093 | yes |
| resident | sales count | merge cpu ms a run | 5.415 [5.31, 5.76] | 5.25 [5.08, 5.36] | 4.575 [4.42, 4.83] | 0.970 | no | 0.845 | yes | 0.871 | yes |
| resident | sales sum | median run, seconds | 0.018 [0.018, 0.019] | 0.02 [0.019, 0.02] | 0.02 [0.02, 0.02] | 1.111 | no | 1.111 | yes | 1.000 | no |
| resident | sales sum | slowest run, seconds | 0.019 [0.018, 0.019] | 0.02 [0.02, 0.02] | 0.02 [0.02, 0.02] | 1.053 | yes | 1.053 | yes | 1.000 | no |
| resident | sales sum | walks a run | 21 [21, 21] | 21 [21, 21] | 21 [21, 21] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | sales sum | pages a run | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | sales sum | map reads a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | map reads cached a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | takes waiting for their device's pace, a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | take wait µs a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | task cpu ms a run | 2.07 [2.05, 2.11] | 2.27 [2.26, 2.29] | 2.35 [2.33, 2.4] | 1.097 | yes | 1.135 | yes | 1.035 | yes |
| resident | sales sum | merge cpu ms a run | 7.41 [7.28, 7.81] | 7.315 [7.06, 7.44] | 7.225 [7.09, 7.41] | 0.987 | no | 0.975 | no | 0.988 | no |
| archived | rows | median run, seconds | 0.6355 [0.633, 0.638] | 0.617 [0.615, 0.62] | 0.6155 [0.609, 0.621] | 0.971 | yes | 0.969 | yes | 0.998 | no |
| archived | rows | slowest run, seconds | 0.638 [0.634, 0.644] | 0.619 [0.616, 0.624] | 0.617 [0.614, 0.625] | 0.970 | yes | 0.967 | yes | 0.997 | no |
| archived | rows | walks a run | 403 [403, 403] | 403 [403, 403] | 403 [403, 403] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | pages a run | 401 [401, 401] | 401 [401, 401] | 401 [401, 401] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | map reads a run | 399 [399, 399] | 399 [399, 399] | 399 [399, 399] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | map reads cached a run | 24 [24, 24] | 24 [24, 24] | 24 [24, 24] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | takes waiting for their device's pace, a run | 780.5 [779, 784] | 780 [779, 782] | 780 [779, 781] | 0.999 | no | 0.999 | no | 1.000 | no |
| archived | rows | take wait µs a run | 9.768e+05 [9.706e+05, 9.865e+05] | 9.288e+05 [9.233e+05, 9.371e+05] | 9.291e+05 [9.234e+05, 9.372e+05] | 0.951 | yes | 0.951 | yes | 1.000 | no |
| archived | rows | task cpu ms a run | 16.64 [16.41, 17.01] | 15.99 [15.88, 17.07] | 16.12 [15.94, 16.39] | 0.961 | no | 0.969 | yes | 1.008 | no |
| archived | rows | merge cpu ms a run | 168.1 [165.5, 169.9] | 169.7 [167.2, 173.2] | 166.4 [163.5, 169.2] | 1.009 | no | 0.990 | no | 0.981 | no |
| archived | count | median run, seconds | 0.121 [0.12, 0.122] | 0.1175 [0.115, 0.138] | 0.1165 [0.115, 0.13] | 0.971 | no | 0.963 | no | 0.991 | no |
| archived | count | slowest run, seconds | 0.129 [0.128, 0.131] | 0.1425 [0.14, 0.156] | 0.136 [0.135, 0.148] | 1.105 | yes | 1.054 | yes | 0.954 | no |
| archived | count | walks a run | 18 [18, 18] | 10 [10, 10] | 10 [10, 10] | 0.556 | yes | 0.556 | yes | 1.000 | no |
| archived | count | pages a run | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | count | map reads a run | 183 [183, 183] | 176 [176, 176] | 176 [176, 176] | 0.962 | yes | 0.962 | yes | 1.000 | no |
| archived | count | map reads cached a run | 29 [29, 29] | 20 [20, 20] | 20 [20, 20] | 0.690 | yes | 0.690 | yes | 1.000 | no |
| archived | count | takes waiting for their device's pace, a run | 101 [96, 105] | 10 [6, 13] | 26.5 [8, 37] | 0.099 | yes | 0.262 | yes | 2.650 | no |
| archived | count | take wait µs a run | 7.046e+04 [6.76e+04, 7.312e+04] | 7776 [3503, 9392] | 2.107e+04 [5597, 2.522e+04] | 0.110 | yes | 0.299 | yes | 2.710 | no |
| archived | count | task cpu ms a run | 2.155 [2.02, 2.21] | 2.455 [2.35, 3.53] | 0.07 [0.07, 0.08] | 1.139 | yes | 0.032 | yes | 0.029 | yes |
| archived | count | merge cpu ms a run | 93.28 [90.35, 95.42] | 142.8 [136.7, 163.9] | 131.7 [127.9, 156.2] | 1.531 | yes | 1.411 | yes | 0.922 | no |
| archived | sum | median run, seconds | 0.4505 [0.447, 0.461] | 0.442 [0.428, 0.475] | 0.437 [0.423, 0.45] | 0.981 | no | 0.970 | no | 0.989 | no |
| archived | sum | slowest run, seconds | 0.456 [0.451, 0.473] | 0.446 [0.431, 0.477] | 0.4455 [0.423, 0.454] | 0.978 | no | 0.977 | no | 0.999 | no |
| archived | sum | walks a run | 18 [18, 18] | 18 [18, 18] | 18 [18, 18] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | pages a run | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | map reads a run | 183 [183, 183] | 183 [183, 183] | 183 [183, 183] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | map reads cached a run | 29 [29, 29] | 29 [29, 29] | 29 [29, 29] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | takes waiting for their device's pace, a run | 125.5 [123, 128] | 117.5 [112, 124] | 118.5 [115, 120] | 0.936 | no | 0.944 | yes | 1.009 | no |
| archived | sum | take wait µs a run | 4.716e+05 [4.556e+05, 4.939e+05] | 4.316e+05 [4.103e+05, 4.692e+05] | 4.276e+05 [4.138e+05, 4.508e+05] | 0.915 | no | 0.907 | yes | 0.991 | no |
| archived | sum | task cpu ms a run | 9.385 [9.29, 9.45] | 10.23 [10.16, 12.29] | 10.24 [10.14, 10.26] | 1.091 | yes | 1.091 | yes | 1.000 | no |
| archived | sum | merge cpu ms a run | 157.9 [155.7, 159.6] | 161.8 [158.6, 164.4] | 159.5 [154.4, 161.2] | 1.025 | no | 1.010 | no | 0.986 | no |
| archived | sales count | median run, seconds | 0.02 [0.019, 0.02] | 0.013 [0.012, 0.013] | 0.012 [0.012, 0.013] | 0.650 | yes | 0.600 | yes | 0.923 | no |
| archived | sales count | slowest run, seconds | 0.021 [0.02, 0.022] | 0.013 [0.012, 0.013] | 0.013 [0.012, 0.013] | 0.619 | yes | 0.619 | yes | 1.000 | no |
| archived | sales count | walks a run | 18 [18, 18] | 6 [6, 6] | 6 [6, 6] | 0.333 | yes | 0.333 | yes | 1.000 | no |
| archived | sales count | pages a run | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales count | map reads a run | 30 [30, 30] | 19 [19, 19] | 19 [19, 19] | 0.633 | yes | 0.633 | yes | 1.000 | no |
| archived | sales count | map reads cached a run | 31 [31, 31] | 26 [26, 26] | 26 [26, 26] | 0.839 | yes | 0.839 | yes | 1.000 | no |
| archived | sales count | takes waiting for their device's pace, a run | 21 [20, 22] | 5 [3, 6] | 7 [5, 8] | 0.238 | yes | 0.333 | yes | 1.400 | no |
| archived | sales count | take wait µs a run | 1.63e+04 [1.517e+04, 1.748e+04] | 4209 [2672, 5269] | 5226 [4161, 6541] | 0.258 | yes | 0.321 | yes | 1.242 | no |
| archived | sales count | task cpu ms a run | 0.25 [0.24, 0.26] | 0.22 [0.22, 0.23] | 0.02 [0.02, 0.03] | 0.880 | yes | 0.080 | yes | 0.091 | yes |
| archived | sales count | merge cpu ms a run | 10.69 [10.47, 10.95] | 10.35 [9.97, 10.74] | 9.005 [8.7, 9.56] | 0.968 | no | 0.842 | yes | 0.870 | yes |
| archived | sales sum | median run, seconds | 0.1625 [0.151, 0.168] | 0.1555 [0.148, 0.162] | 0.1565 [0.15, 0.168] | 0.957 | no | 0.963 | no | 1.006 | no |
| archived | sales sum | slowest run, seconds | 0.1745 [0.168, 0.19] | 0.1705 [0.163, 0.185] | 0.1675 [0.164, 0.182] | 0.977 | no | 0.960 | no | 0.982 | no |
| archived | sales sum | walks a run | 18 [18, 18] | 18 [18, 18] | 18 [18, 18] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | pages a run | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | map reads a run | 30 [30, 30] | 30 [30, 30] | 30 [30, 30] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | map reads cached a run | 31 [31, 31] | 31 [31, 31] | 31 [31, 31] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | takes waiting for their device's pace, a run | 26.5 [25, 27] | 26 [25, 27] | 26 [25, 27] | 0.981 | no | 0.981 | no | 1.000 | no |
| archived | sales sum | take wait µs a run | 2.049e+05 [1.949e+05, 2.229e+05] | 1.979e+05 [1.859e+05, 2.097e+05] | 1.975e+05 [1.906e+05, 2.11e+05] | 0.966 | no | 0.964 | no | 0.998 | no |
| archived | sales sum | task cpu ms a run | 1.205 [1.2, 1.22] | 1.31 [1.29, 1.45] | 1.32 [1.31, 1.4] | 1.087 | yes | 1.095 | yes | 1.008 | no |
| archived | sales sum | merge cpu ms a run | 18.05 [17.79, 18.63] | 17.76 [17.19, 18.17] | 17.33 [16.99, 17.98] | 0.984 | no | 0.960 | no | 0.976 | no |

## Each run by its place

A run's place is its turn among its way's runs, the first right after the way before it.

| State | Way | Figure | Run | A, median [range] | B, median [range] | C, median [range] | B/A | B-A disjoint | C/A | C-A disjoint | C/B | C-B disjoint |
| --- | --- | --- | ---: | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| resident | rows | seconds | 1 | 0.1888 [0.1581, 0.1928] | 0.1711 [0.1634, 0.1775] | 0.1714 [0.1652, 0.1797] | 0.906 | no | 0.908 | no | 1.002 | no |
| resident | rows | seconds | 2 | 0.1785 [0.148, 0.1816] | 0.1636 [0.1599, 0.169] | 0.1633 [0.1523, 0.1689] | 0.916 | no | 0.915 | no | 0.998 | no |
| resident | rows | seconds | 3 | 0.1794 [0.1488, 0.1812] | 0.1638 [0.161, 0.1702] | 0.1667 [0.1609, 0.1752] | 0.913 | no | 0.929 | no | 1.018 | no |
| resident | rows | shards' cpu ms | 1 | 260.6 [257.4, 265.4] | 263.5 [260.3, 267.5] | 264.4 [260.9, 271] | 1.011 | no | 1.015 | no | 1.004 | no |
| resident | rows | shards' cpu ms | 2 | 258.7 [255.9, 263.8] | 263.2 [256.5, 266.7] | 263.3 [258.9, 269.7] | 1.017 | no | 1.018 | no | 1.000 | no |
| resident | rows | shards' cpu ms | 3 | 259.7 [255.7, 266.8] | 263.3 [257.2, 267.3] | 264.3 [258.5, 269.7] | 1.014 | no | 1.018 | no | 1.004 | no |
| resident | rows | shards' run-queue ms | 1 | 0.01 [0, 0.02] | 0.01 [0, 0.04] | 0.02 [0, 0.02] | 1.000 | no | 2.000 | no | 2.000 | no |
| resident | rows | shards' run-queue ms | 2 | 0.02 [0, 0.05] | 0.01 [0, 0.03] | 0.01 [0, 0.03] | 0.500 | no | 0.500 | no | 1.000 | no |
| resident | rows | shards' run-queue ms | 3 | 0.01 [0, 0.03] | 0.01 [0, 0.04] | 0.015 [0.01, 0.03] | 1.000 | no | 1.500 | no | 1.500 | no |
| resident | rows | shards' minor faults | 1 | 12.5 [10, 17] | 13 [11, 17] | 11 [10, 16] | 1.040 | no | 0.880 | no | 0.846 | no |
| resident | rows | shards' minor faults | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | rows | shards' minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | rows | process minor faults | 1 | 83.5 [72, 109] | 79.5 [63, 103] | 79 [52, 87] | 0.952 | no | 0.946 | no | 0.994 | no |
| resident | rows | process minor faults | 2 | 14 [1, 29] | 14 [1, 23] | 14.5 [1, 44] | 1.000 | no | 1.036 | no | 1.036 | no |
| resident | rows | process minor faults | 3 | 9 [2, 46] | 4.5 [2, 28] | 19 [4, 46] | 0.500 | no | 2.111 | no | 4.222 | no |
| resident | rows | process system ms | 1 | 27.9 [5.94, 51.34] | 24.11 [15.29, 33.64] | 24.44 [21.12, 33.87] | 0.864 | no | 0.876 | no | 1.014 | no |
| resident | rows | process system ms | 2 | 26.48 [17.57, 44.04] | 25.2 [9.96, 37.21] | 26.43 [20.84, 35.48] | 0.952 | no | 0.998 | no | 1.049 | no |
| resident | rows | process system ms | 3 | 25.05 [5.97, 49.94] | 24.44 [12.27, 33.66] | 25.99 [16.06, 32.99] | 0.976 | no | 1.038 | no | 1.063 | no |
| resident | rows | merge cpu ms | 1 | 94.06 [92.45, 96.57] | 91.27 [90.21, 93.88] | 90.45 [89.59, 94.18] | 0.970 | no | 0.962 | no | 0.991 | no |
| resident | rows | merge cpu ms | 2 | 93.91 [92.37, 96.27] | 91.38 [89.23, 93.14] | 90.52 [89.57, 91.79] | 0.973 | no | 0.964 | yes | 0.991 | no |
| resident | rows | merge cpu ms | 3 | 93.56 [92.62, 98.05] | 91.5 [89.59, 92.84] | 90.94 [88.55, 95.27] | 0.978 | no | 0.972 | no | 0.994 | no |
| resident | rows | map reads | 1 | 131 [130, 131] | 131 [130, 131] | 131 [130, 131] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | rows | map reads | 2 | 131 [130, 131] | 131 [130, 131] | 131 [130, 131] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | rows | map reads | 3 | 131 [130, 131] | 131 [130, 131] | 131 [130, 131] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | rows | map reads cached | 1 | 2066 [2048, 2082] | 2059 [2047, 2082] | 2064 [2041, 2076] | 0.997 | no | 0.999 | no | 1.002 | no |
| resident | rows | map reads cached | 2 | 2066 [2048, 2082] | 2059 [2047, 2082] | 2064 [2041, 2076] | 0.997 | no | 0.999 | no | 1.002 | no |
| resident | rows | map reads cached | 3 | 2066 [2048, 2082] | 2059 [2047, 2082] | 2064 [2041, 2076] | 0.997 | no | 0.999 | no | 1.002 | no |
| resident | rows | take wait µs | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | rows | take wait µs | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 1016] | - | no | - | no | - | no |
| resident | rows | take wait µs | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | count | seconds | 1 | 0.1148 [0.1126, 0.1155] | 0.1159 [0.1144, 0.118] | 0.1069 [0.1056, 0.1094] | 1.009 | no | 0.932 | yes | 0.923 | yes |
| resident | count | seconds | 2 | 0.1147 [0.1137, 0.1168] | 0.1165 [0.1151, 0.1229] | 0.1075 [0.1059, 0.1098] | 1.016 | no | 0.937 | yes | 0.923 | yes |
| resident | count | seconds | 3 | 0.1148 [0.1137, 0.1183] | 0.1158 [0.1151, 0.1239] | 0.1074 [0.1055, 0.1105] | 1.009 | no | 0.935 | yes | 0.927 | yes |
| resident | count | shards' cpu ms | 1 | 137 [135.2, 138] | 139.1 [136.7, 141.9] | 127.5 [125.5, 130.2] | 1.016 | no | 0.931 | yes | 0.916 | yes |
| resident | count | shards' cpu ms | 2 | 136.8 [135.8, 139.4] | 139.1 [137.3, 145.1] | 127.6 [126, 130.7] | 1.017 | no | 0.933 | yes | 0.918 | yes |
| resident | count | shards' cpu ms | 3 | 137 [135.8, 140.2] | 138.3 [137.1, 146] | 127.9 [125.5, 131.5] | 1.010 | no | 0.934 | yes | 0.924 | yes |
| resident | count | shards' run-queue ms | 1 | 0 [0, 0.03] | 0.015 [0, 0.05] | 0.01 [0, 0.04] | - | no | - | no | 0.667 | no |
| resident | count | shards' run-queue ms | 2 | 0.01 [0, 0.02] | 0.005 [0, 0.03] | 0.005 [0, 0.03] | 0.500 | no | 0.500 | no | 1.000 | no |
| resident | count | shards' run-queue ms | 3 | 0.01 [0, 0.03] | 0.01 [0, 0.04] | 0.01 [0, 0.04] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | count | shards' minor faults | 1 | 0 [0, 1] | 0 [0, 1] | 0 [0, 0] | - | no | - | no | - | no |
| resident | count | shards' minor faults | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | count | shards' minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | count | process minor faults | 1 | 0 [0, 14] | 0 [0, 21] | 0 [0, 21] | - | no | - | no | - | no |
| resident | count | process minor faults | 2 | 0 [0, 13] | 0 [0, 0] | 0 [0, 16] | - | no | - | no | - | no |
| resident | count | process minor faults | 3 | 0 [0, 0] | 0 [0, 13] | 0 [0, 1] | - | no | - | no | - | no |
| resident | count | process system ms | 1 | 0 [0, 2.16] | 0.105 [0, 4.89] | 0 [0, 2.76] | - | no | - | no | 0.000 | no |
| resident | count | process system ms | 2 | 0 [0, 1.43] | 0 [0, 7.23] | 0.195 [0, 5.47] | - | no | - | no | - | no |
| resident | count | process system ms | 3 | 0 [0, 0.8] | 0.535 [0, 4.46] | 0 [0, 6.28] | - | no | - | no | 0.000 | no |
| resident | count | merge cpu ms | 1 | 73.07 [72.46, 74.63] | 71.21 [69.85, 72.47] | 63.64 [62.44, 66.24] | 0.974 | no | 0.871 | yes | 0.894 | yes |
| resident | count | merge cpu ms | 2 | 72.9 [72.16, 74.97] | 70.93 [69.69, 75.75] | 63.78 [62.55, 65.87] | 0.973 | no | 0.875 | yes | 0.899 | yes |
| resident | count | merge cpu ms | 3 | 73.17 [72.16, 76.31] | 70.59 [69.71, 76.89] | 64.08 [62.03, 67.03] | 0.965 | no | 0.876 | yes | 0.908 | yes |
| resident | count | map reads | 1 | 127 [126, 130] | 128 [125, 131] | 128 [126, 130] | 1.008 | no | 1.008 | no | 1.000 | no |
| resident | count | map reads | 2 | 126 [124, 130] | 125 [124, 128] | 125 [124, 127] | 0.992 | no | 0.992 | no | 1.000 | no |
| resident | count | map reads | 3 | 126 [124, 130] | 125 [124, 128] | 125 [124, 127] | 0.992 | no | 0.992 | no | 1.000 | no |
| resident | count | map reads cached | 1 | 384.5 [334, 407] | 391 [331, 426] | 388.5 [348, 412] | 1.017 | no | 1.010 | no | 0.994 | no |
| resident | count | map reads cached | 2 | 386.5 [334, 408] | 395 [332, 428] | 393 [350, 414] | 1.022 | no | 1.017 | no | 0.995 | no |
| resident | count | map reads cached | 3 | 386.5 [334, 408] | 395 [332, 428] | 393 [350, 414] | 1.022 | no | 1.017 | no | 0.995 | no |
| resident | count | take wait µs | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | count | take wait µs | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | count | take wait µs | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sum | seconds | 1 | 0.1674 [0.1664, 0.1693] | 0.1731 [0.1718, 0.1746] | 0.1725 [0.1714, 0.1751] | 1.034 | yes | 1.030 | yes | 0.996 | no |
| resident | sum | seconds | 2 | 0.1669 [0.1658, 0.1698] | 0.1721 [0.1709, 0.1741] | 0.172 [0.1708, 0.1735] | 1.031 | yes | 1.031 | yes | 0.999 | no |
| resident | sum | seconds | 3 | 0.1674 [0.1658, 0.1693] | 0.1726 [0.1714, 0.1741] | 0.1723 [0.1709, 0.1747] | 1.031 | yes | 1.029 | yes | 0.998 | no |
| resident | sum | shards' cpu ms | 1 | 218.2 [217, 220.8] | 225.2 [223.6, 226.4] | 224.7 [222.9, 242.2] | 1.032 | yes | 1.030 | yes | 0.997 | no |
| resident | sum | shards' cpu ms | 2 | 217.8 [216.3, 221.2] | 224.4 [222.5, 225.8] | 223.8 [222.8, 226] | 1.030 | yes | 1.027 | yes | 0.997 | no |
| resident | sum | shards' cpu ms | 3 | 218.3 [216.2, 220.4] | 224.9 [223.2, 225.9] | 223.8 [222.3, 241.4] | 1.030 | yes | 1.025 | yes | 0.995 | no |
| resident | sum | shards' run-queue ms | 1 | 0.01 [0, 0.03] | 0.01 [0, 0.02] | 0.01 [0, 0.04] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | sum | shards' run-queue ms | 2 | 0.02 [0, 0.04] | 0.02 [0, 0.04] | 0.02 [0.01, 0.04] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | sum | shards' run-queue ms | 3 | 0.015 [0, 0.04] | 0.01 [0.01, 0.08] | 0.01 [0, 0.03] | 0.667 | no | 0.667 | no | 1.000 | no |
| resident | sum | shards' minor faults | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sum | shards' minor faults | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sum | shards' minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sum | process minor faults | 1 | 0 [0, 14] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sum | process minor faults | 2 | 0 [0, 13] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sum | process minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 21] | - | no | - | no | - | no |
| resident | sum | process system ms | 1 | 1.025 [0, 4.42] | 4.605 [0, 10.25] | 3.15 [0, 17.01] | 4.493 | no | 3.073 | no | 0.684 | no |
| resident | sum | process system ms | 2 | 0.62 [0, 7.75] | 4.07 [0, 16.88] | 5.925 [1.4, 17.37] | 6.565 | no | 9.556 | no | 1.456 | no |
| resident | sum | process system ms | 3 | 5.18 [0, 12.38] | 5.68 [0.59, 12.43] | 8.33 [3.73, 13.48] | 1.097 | no | 1.608 | no | 1.467 | no |
| resident | sum | merge cpu ms | 1 | 91.75 [90.68, 93.91] | 89.33 [87.95, 90.38] | 88.35 [86.75, 104.4] | 0.974 | yes | 0.963 | no | 0.989 | no |
| resident | sum | merge cpu ms | 2 | 91.89 [90.38, 93.94] | 88.9 [87.54, 90.27] | 88.1 [86.65, 89.32] | 0.967 | yes | 0.959 | yes | 0.991 | no |
| resident | sum | merge cpu ms | 3 | 92.34 [90.59, 93.98] | 88.73 [87.91, 90.53] | 88.09 [86.51, 104.3] | 0.961 | yes | 0.954 | no | 0.993 | no |
| resident | sum | map reads | 1 | 126 [125, 130] | 125.5 [124, 129] | 125 [124, 128] | 0.996 | no | 0.992 | no | 0.996 | no |
| resident | sum | map reads | 2 | 125 [123, 129] | 125 [124, 128] | 125 [123, 128] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | sum | map reads | 3 | 125 [123, 129] | 125 [124, 128] | 125 [123, 128] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | sum | map reads cached | 1 | 404.5 [336, 437] | 397.5 [350, 438] | 399 [357, 442] | 0.983 | no | 0.986 | no | 1.004 | no |
| resident | sum | map reads cached | 2 | 405.5 [337, 439] | 398 [351, 439] | 399.5 [357, 443] | 0.982 | no | 0.985 | no | 1.004 | no |
| resident | sum | map reads cached | 3 | 405.5 [337, 439] | 398 [351, 439] | 399.5 [357, 443] | 0.982 | no | 0.985 | no | 1.004 | no |
| resident | sum | take wait µs | 1 | 0 [0, 0] | 0 [0, 1018] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sum | take wait µs | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sum | take wait µs | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | seconds | 1 | 0.0092 [0.0089, 0.0095] | 0.00925 [0.0091, 0.0094] | 0.00855 [0.0083, 0.0087] | 1.005 | no | 0.929 | yes | 0.924 | yes |
| resident | sales count | seconds | 2 | 0.00795 [0.0077, 0.0084] | 0.0081 [0.0078, 0.0085] | 0.00725 [0.007, 0.0077] | 1.019 | no | 0.912 | no | 0.895 | yes |
| resident | sales count | seconds | 3 | 0.007 [0.0069, 0.0073] | 0.0073 [0.0071, 0.0075] | 0.0065 [0.0063, 0.0069] | 1.043 | no | 0.929 | no | 0.890 | yes |
| resident | sales count | shards' cpu ms | 1 | 11.88 [11.57, 12.13] | 12.02 [11.82, 12.16] | 11.11 [10.73, 11.66] | 1.012 | no | 0.935 | no | 0.924 | yes |
| resident | sales count | shards' cpu ms | 2 | 10.33 [10.07, 10.74] | 10.6 [10.29, 11.15] | 9.47 [9.13, 9.89] | 1.026 | no | 0.917 | yes | 0.894 | yes |
| resident | sales count | shards' cpu ms | 3 | 9.075 [8.98, 9.39] | 9.495 [9.31, 9.85] | 8.475 [8.17, 8.9] | 1.046 | no | 0.934 | yes | 0.893 | yes |
| resident | sales count | shards' run-queue ms | 1 | 0 [0, 0.01] | 0 [0, 0] | 0 [0, 0.01] | - | no | - | no | - | no |
| resident | sales count | shards' run-queue ms | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | shards' run-queue ms | 3 | 0 [0, 0] | 0 [0, 0.01] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | shards' minor faults | 1 | 1 [1, 1] | 0 [0, 0] | 0 [0, 0] | 0.000 | yes | 0.000 | yes | - | no |
| resident | sales count | shards' minor faults | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | shards' minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | process minor faults | 1 | 1 [1, 29] | 0 [0, 28] | 0 [0, 0] | 0.000 | no | 0.000 | yes | - | no |
| resident | sales count | process minor faults | 2 | 0 [0, 28] | 0 [0, 3] | 0 [0, 27] | - | no | - | no | - | no |
| resident | sales count | process minor faults | 3 | 0 [0, 28] | 0 [0, 28] | 0 [0, 4] | - | no | - | no | - | no |
| resident | sales count | process system ms | 1 | 0 [0, 2.88] | 0.45 [0, 2.96] | 0.115 [0, 2.51] | - | no | - | no | 0.256 | no |
| resident | sales count | process system ms | 2 | 0 [0, 0.51] | 0.87 [0, 2.36] | 0.635 [0, 2.21] | - | no | - | no | 0.730 | no |
| resident | sales count | process system ms | 3 | 0 [0, 2.12] | 0.755 [0, 1.83] | 0.05 [0, 0.88] | - | no | - | no | 0.066 | no |
| resident | sales count | merge cpu ms | 1 | 5.39 [5.26, 5.73] | 5.23 [5.08, 5.37] | 4.55 [4.42, 4.79] | 0.970 | no | 0.844 | yes | 0.870 | yes |
| resident | sales count | merge cpu ms | 2 | 5.425 [5.26, 5.84] | 5.235 [5.08, 5.49] | 4.56 [4.42, 4.81] | 0.965 | no | 0.841 | yes | 0.871 | yes |
| resident | sales count | merge cpu ms | 3 | 5.42 [5.26, 5.72] | 5.245 [5.07, 5.31] | 4.59 [4.41, 4.9] | 0.968 | no | 0.847 | yes | 0.875 | yes |
| resident | sales count | map reads | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | map reads | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | map reads | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | map reads cached | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | map reads cached | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | map reads cached | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | take wait µs | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | take wait µs | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | take wait µs | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | seconds | 1 | 0.0185 [0.0183, 0.0193] | 0.0201 [0.0196, 0.0202] | 0.0199 [0.0196, 0.0203] | 1.086 | yes | 1.076 | yes | 0.990 | no |
| resident | sales sum | seconds | 2 | 0.0183 [0.0177, 0.0193] | 0.0197 [0.0193, 0.0199] | 0.01975 [0.0195, 0.0204] | 1.077 | no | 1.079 | yes | 1.003 | no |
| resident | sales sum | seconds | 3 | 0.01805 [0.0179, 0.0184] | 0.01925 [0.019, 0.02] | 0.0194 [0.0192, 0.0197] | 1.066 | yes | 1.075 | yes | 1.008 | no |
| resident | sales sum | shards' cpu ms | 1 | 23.85 [23.55, 24.71] | 25.91 [25.36, 26.26] | 25.74 [25.4, 26.46] | 1.086 | yes | 1.079 | yes | 0.994 | no |
| resident | sales sum | shards' cpu ms | 2 | 23.48 [22.85, 24.93] | 25.36 [24.81, 25.88] | 25.45 [25.21, 26.23] | 1.080 | no | 1.084 | yes | 1.004 | no |
| resident | sales sum | shards' cpu ms | 3 | 23.22 [23.11, 23.61] | 24.82 [24.45, 25.72] | 25.09 [24.71, 25.31] | 1.069 | yes | 1.081 | yes | 1.010 | no |
| resident | sales sum | shards' run-queue ms | 1 | 0 [0, 0.01] | 0 [0, 0.01] | 0 [0, 0.01] | - | no | - | no | - | no |
| resident | sales sum | shards' run-queue ms | 2 | 0 [0, 0.01] | 0 [0, 0.05] | 0 [0, 0.01] | - | no | - | no | - | no |
| resident | sales sum | shards' run-queue ms | 3 | 0 [0, 0.01] | 0 [0, 0.01] | 0 [0, 0.01] | - | no | - | no | - | no |
| resident | sales sum | shards' minor faults | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | shards' minor faults | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | shards' minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | process minor faults | 1 | 0 [0, 28] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | process minor faults | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 3] | - | no | - | no | - | no |
| resident | sales sum | process minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | process system ms | 1 | 0.1 [0, 2.83] | 0.775 [0, 2.3] | 0.975 [0, 6.48] | 7.750 | no | 9.750 | no | 1.258 | no |
| resident | sales sum | process system ms | 2 | 0.34 [0, 2.12] | 0.455 [0, 5.32] | 2.295 [0, 4.53] | 1.338 | no | 6.750 | no | 5.044 | no |
| resident | sales sum | process system ms | 3 | 0.26 [0, 2.62] | 0.525 [0, 4.05] | 1.685 [0.21, 4.11] | 2.019 | no | 6.481 | no | 3.210 | no |
| resident | sales sum | merge cpu ms | 1 | 7.42 [7.28, 7.85] | 7.265 [7.08, 7.5] | 7.245 [7.11, 7.51] | 0.979 | no | 0.976 | no | 0.997 | no |
| resident | sales sum | merge cpu ms | 2 | 7.355 [7.27, 7.77] | 7.33 [7.05, 7.64] | 7.215 [7.06, 7.37] | 0.997 | no | 0.981 | no | 0.984 | no |
| resident | sales sum | merge cpu ms | 3 | 7.385 [7.28, 7.81] | 7.235 [7.06, 7.47] | 7.195 [7.05, 7.38] | 0.980 | no | 0.974 | no | 0.994 | no |
| resident | sales sum | map reads | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | map reads | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | map reads | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | map reads cached | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | map reads cached | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | map reads cached | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | take wait µs | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | take wait µs | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | take wait µs | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | rows | seconds | 1 | 0.6 [0.5955, 0.6083] | 0.5802 [0.5724, 0.5855] | 0.5795 [0.5738, 0.5891] | 0.967 | yes | 0.966 | yes | 0.999 | no |
| archived | rows | seconds | 2 | 0.6364 [0.6336, 0.642] | 0.6185 [0.6147, 0.6239] | 0.6168 [0.6128, 0.624] | 0.972 | yes | 0.969 | yes | 0.997 | no |
| archived | rows | seconds | 3 | 0.6371 [0.6333, 0.6436] | 0.6174 [0.6158, 0.6203] | 0.6154 [0.6093, 0.6255] | 0.969 | yes | 0.966 | yes | 0.997 | no |
| archived | rows | shards' cpu ms | 1 | 278 [270.6, 286.1] | 278.8 [274.9, 291.8] | 278.5 [273.6, 291] | 1.003 | no | 1.002 | no | 0.999 | no |
| archived | rows | shards' cpu ms | 2 | 280.4 [271.2, 289.6] | 284.2 [278.4, 294.4] | 279.7 [274.7, 292.5] | 1.013 | no | 0.997 | no | 0.984 | no |
| archived | rows | shards' cpu ms | 3 | 280.8 [271.4, 293.1] | 279.8 [277.2, 287.8] | 281.1 [275.4, 293.6] | 0.996 | no | 1.001 | no | 1.005 | no |
| archived | rows | shards' run-queue ms | 1 | 0.02 [0.01, 0.08] | 0.03 [0.01, 0.19] | 0.02 [0.01, 0.14] | 1.500 | no | 1.000 | no | 0.667 | no |
| archived | rows | shards' run-queue ms | 2 | 0.025 [0.01, 0.19] | 0.04 [0.02, 0.07] | 0.03 [0.01, 0.11] | 1.600 | no | 1.200 | no | 0.750 | no |
| archived | rows | shards' run-queue ms | 3 | 0.02 [0, 1.35] | 0.025 [0.02, 0.2] | 0.03 [0.01, 0.17] | 1.250 | no | 1.500 | no | 1.200 | no |
| archived | rows | shards' minor faults | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | rows | shards' minor faults | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | rows | shards' minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | rows | process minor faults | 1 | 0 [0, 22] | 0 [0, 28] | 0 [0, 8] | - | no | - | no | - | no |
| archived | rows | process minor faults | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 2] | - | no | - | no | - | no |
| archived | rows | process minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 28] | - | no | - | no | - | no |
| archived | rows | process system ms | 1 | 49.09 [41.05, 74.31] | 55.33 [46.58, 73.63] | 55.16 [45.39, 72.2] | 1.127 | no | 1.124 | no | 0.997 | no |
| archived | rows | process system ms | 2 | 54.67 [42.8, 65.01] | 61.38 [41.67, 77.14] | 53.32 [44.06, 66.18] | 1.123 | no | 0.975 | no | 0.869 | no |
| archived | rows | process system ms | 3 | 56.59 [45.08, 64.03] | 56.69 [50.94, 65.34] | 54.48 [38.65, 64.2] | 1.002 | no | 0.963 | no | 0.961 | no |
| archived | rows | merge cpu ms | 1 | 168.2 [165.6, 169.5] | 169.6 [167.3, 173.3] | 166.4 [163.6, 169.3] | 1.008 | no | 0.989 | no | 0.981 | no |
| archived | rows | merge cpu ms | 2 | 168 [165.4, 170.3] | 169.8 [167.3, 173.1] | 166.2 [163.7, 168.8] | 1.011 | no | 0.990 | no | 0.979 | no |
| archived | rows | merge cpu ms | 3 | 167.8 [165.6, 170.8] | 169.6 [167.1, 173] | 166.6 [163.2, 169.4] | 1.011 | no | 0.993 | no | 0.982 | no |
| archived | rows | map reads | 1 | 399 [399, 399] | 399 [399, 399] | 399 [399, 399] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | map reads | 2 | 399 [399, 399] | 399 [399, 399] | 399 [399, 399] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | map reads | 3 | 399 [399, 399] | 399 [399, 399] | 399 [399, 399] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | map reads cached | 1 | 24 [24, 24] | 24 [24, 24] | 24 [24, 24] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | map reads cached | 2 | 24 [24, 24] | 24 [24, 24] | 24 [24, 24] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | map reads cached | 3 | 24 [24, 24] | 24 [24, 24] | 24 [24, 24] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | take wait µs | 1 | 9.239e+05 [9.157e+05, 9.471e+05] | 8.782e+05 [8.669e+05, 8.929e+05] | 8.776e+05 [8.698e+05, 8.939e+05] | 0.951 | yes | 0.950 | yes | 0.999 | no |
| archived | rows | take wait µs | 2 | 1.002e+06 [9.966e+05, 1.008e+06] | 9.548e+05 [9.492e+05, 9.652e+05] | 9.576e+05 [9.49e+05, 9.665e+05] | 0.953 | yes | 0.956 | yes | 1.003 | no |
| archived | rows | take wait µs | 3 | 1.002e+06 [9.924e+05, 1.008e+06] | 9.556e+05 [9.499e+05, 9.638e+05] | 9.531e+05 [9.417e+05, 9.641e+05] | 0.954 | yes | 0.951 | yes | 0.997 | no |
| archived | count | seconds | 1 | 0.1293 [0.1283, 0.1313] | 0.1426 [0.1405, 0.1561] | 0.1361 [0.1348, 0.1478] | 1.102 | yes | 1.053 | yes | 0.955 | no |
| archived | count | seconds | 2 | 0.1212 [0.12, 0.1216] | 0.1177 [0.1131, 0.1368] | 0.116 [0.1146, 0.1304] | 0.972 | no | 0.957 | no | 0.985 | no |
| archived | count | seconds | 3 | 0.1207 [0.1199, 0.1222] | 0.1166 [0.1149, 0.1376] | 0.1151 [0.1126, 0.1305] | 0.966 | no | 0.954 | no | 0.988 | no |
| archived | count | shards' cpu ms | 1 | 112 [106.3, 113.9] | 172.9 [159.5, 188.2] | 154.6 [144.2, 178] | 1.544 | yes | 1.381 | yes | 0.894 | no |
| archived | count | shards' cpu ms | 2 | 105.2 [102.2, 107.4] | 152.1 [146.8, 173.5] | 136.9 [134.3, 162.3] | 1.446 | yes | 1.302 | yes | 0.900 | no |
| archived | count | shards' cpu ms | 3 | 105.2 [102, 107.4] | 150.8 [146.6, 173.9] | 136.5 [134.1, 162.3] | 1.433 | yes | 1.297 | yes | 0.905 | no |
| archived | count | shards' run-queue ms | 1 | 0.01 [0, 0.03] | 0 [0, 0.08] | 0.01 [0.01, 0.04] | 0.000 | no | 1.000 | no | - | no |
| archived | count | shards' run-queue ms | 2 | 0.015 [0, 0.04] | 0.015 [0, 0.05] | 0.01 [0, 0.04] | 1.000 | no | 0.667 | no | 0.667 | no |
| archived | count | shards' run-queue ms | 3 | 0.01 [0, 0.03] | 0.015 [0, 0.1] | 0.015 [0, 0.04] | 1.500 | no | 1.500 | no | 1.000 | no |
| archived | count | shards' minor faults | 1 | 5201 [2357, 5864] | 4.275e+04 [3.327e+04, 5.016e+04] | 4.136e+04 [2.863e+04, 5.329e+04] | 8.219 | yes | 7.951 | yes | 0.967 | no |
| archived | count | shards' minor faults | 2 | 0 [0, 0] | 2.423e+04 [2.356e+04, 3.842e+04] | 2.356e+04 [2.356e+04, 3.844e+04] | - | yes | - | yes | 0.973 | no |
| archived | count | shards' minor faults | 3 | 0 [0, 0] | 2.356e+04 [2.356e+04, 3.842e+04] | 2.356e+04 [2.356e+04, 3.844e+04] | - | yes | - | yes | 1.000 | no |
| archived | count | process minor faults | 1 | 5201 [2357, 5864] | 4.275e+04 [3.327e+04, 5.016e+04] | 4.136e+04 [2.863e+04, 5.329e+04] | 8.219 | yes | 7.951 | yes | 0.967 | no |
| archived | count | process minor faults | 2 | 0 [0, 0] | 2.423e+04 [2.356e+04, 3.842e+04] | 2.356e+04 [2.356e+04, 3.844e+04] | - | yes | - | yes | 0.973 | no |
| archived | count | process minor faults | 3 | 0 [0, 0] | 2.356e+04 [2.356e+04, 3.842e+04] | 2.356e+04 [2.356e+04, 3.844e+04] | - | yes | - | yes | 1.000 | no |
| archived | count | process system ms | 1 | 8.75 [3.46, 12.16] | 49.19 [40.07, 64.03] | 52.74 [34.19, 66.87] | 5.622 | yes | 6.027 | yes | 1.072 | no |
| archived | count | process system ms | 2 | 4.25 [0, 8.13] | 32.5 [26.32, 50.91] | 32.41 [28.17, 45.69] | 7.647 | yes | 7.625 | yes | 0.997 | no |
| archived | count | process system ms | 3 | 3.53 [0, 8.49] | 37.27 [31.44, 54.63] | 34.35 [23.73, 47.81] | 10.559 | yes | 9.731 | yes | 0.922 | no |
| archived | count | merge cpu ms | 1 | 97.68 [92.55, 99.72] | 157.2 [143.7, 177.4] | 143.1 [132.8, 166.5] | 1.610 | yes | 1.465 | yes | 0.910 | no |
| archived | count | merge cpu ms | 2 | 91.22 [88.46, 93.35] | 137 [132.1, 158.1] | 125.5 [122.5, 151.1] | 1.501 | yes | 1.376 | yes | 0.916 | no |
| archived | count | merge cpu ms | 3 | 91.24 [88.42, 93.21] | 136.1 [131.9, 158.5] | 125.3 [122.7, 151.1] | 1.491 | yes | 1.373 | yes | 0.921 | no |
| archived | count | map reads | 1 | 183 [183, 183] | 176 [176, 176] | 176 [176, 176] | 0.962 | yes | 0.962 | yes | 1.000 | no |
| archived | count | map reads | 2 | 183 [183, 183] | 176 [176, 176] | 176 [176, 176] | 0.962 | yes | 0.962 | yes | 1.000 | no |
| archived | count | map reads | 3 | 183 [183, 183] | 176 [176, 176] | 176 [176, 176] | 0.962 | yes | 0.962 | yes | 1.000 | no |
| archived | count | map reads cached | 1 | 29 [29, 29] | 20 [20, 20] | 20 [20, 20] | 0.690 | yes | 0.690 | yes | 1.000 | no |
| archived | count | map reads cached | 2 | 29 [29, 29] | 20 [20, 20] | 20 [20, 20] | 0.690 | yes | 0.690 | yes | 1.000 | no |
| archived | count | map reads cached | 3 | 29 [29, 29] | 20 [20, 20] | 20 [20, 20] | 0.690 | yes | 0.690 | yes | 1.000 | no |
| archived | count | take wait µs | 1 | 7.378e+04 [7.035e+04, 7.842e+04] | 2.333e+04 [1.051e+04, 2.788e+04] | 3.106e+04 [1.679e+04, 3.92e+04] | 0.316 | yes | 0.421 | yes | 1.331 | no |
| archived | count | take wait µs | 2 | 6.934e+04 [6.65e+04, 7.117e+04] | 0 [0, 1451] | 1.549e+04 [0, 2.112e+04] | 0.000 | yes | 0.223 | yes | - | no |
| archived | count | take wait µs | 3 | 6.826e+04 [6.595e+04, 7.064e+04] | 0 [0, 4223] | 1.428e+04 [0, 1.866e+04] | 0.000 | yes | 0.209 | yes | - | no |
| archived | sum | seconds | 1 | 0.4443 [0.4347, 0.453] | 0.4143 [0.3663, 0.4339] | 0.4185 [0.3714, 0.4287] | 0.932 | yes | 0.942 | yes | 1.010 | no |
| archived | sum | seconds | 2 | 0.4538 [0.4478, 0.4735] | 0.4435 [0.4279, 0.4766] | 0.4412 [0.4155, 0.4538] | 0.977 | no | 0.972 | no | 0.995 | no |
| archived | sum | seconds | 3 | 0.4531 [0.4465, 0.4714] | 0.4444 [0.4314, 0.4755] | 0.4423 [0.4226, 0.4517] | 0.981 | no | 0.976 | no | 0.995 | no |
| archived | sum | shards' cpu ms | 1 | 186.7 [175.5, 188.8] | 198.3 [186.2, 201.2] | 195.7 [190, 198.3] | 1.062 | no | 1.048 | yes | 0.987 | no |
| archived | sum | shards' cpu ms | 2 | 180.4 [172.6, 187.8] | 193.1 [185.1, 200.5] | 190.1 [182.1, 197.3] | 1.071 | no | 1.054 | no | 0.984 | no |
| archived | sum | shards' cpu ms | 3 | 186 [175.6, 188.2] | 195.3 [187.6, 200.9] | 191.8 [179, 197.5] | 1.050 | no | 1.031 | no | 0.982 | no |
| archived | sum | shards' run-queue ms | 1 | 0.02 [0, 0.1] | 0.02 [0, 0.09] | 0.01 [0, 0.04] | 1.000 | no | 0.500 | no | 0.500 | no |
| archived | sum | shards' run-queue ms | 2 | 0 [0, 0.06] | 0 [0, 0.03] | 0 [0, 0.05] | - | no | - | no | - | no |
| archived | sum | shards' run-queue ms | 3 | 0.01 [0, 0.18] | 0.005 [0, 0.03] | 0 [0, 0.04] | 0.500 | no | 0.000 | no | 0.000 | no |
| archived | sum | shards' minor faults | 1 | 89.5 [0, 128] | 0 [0, 29] | 0 [0, 26] | 0.000 | no | 0.000 | no | - | no |
| archived | sum | shards' minor faults | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sum | shards' minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sum | process minor faults | 1 | 89.5 [0, 128] | 0 [0, 29] | 0 [0, 26] | 0.000 | no | 0.000 | no | - | no |
| archived | sum | process minor faults | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sum | process minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sum | process system ms | 1 | 5.49 [1.61, 10.06] | 9.71 [6.73, 17.07] | 10.68 [1.95, 19.81] | 1.769 | no | 1.944 | no | 1.099 | no |
| archived | sum | process system ms | 2 | 8 [1.85, 12.51] | 10.61 [3.54, 18.82] | 9.81 [1.14, 18.79] | 1.326 | no | 1.226 | no | 0.925 | no |
| archived | sum | process system ms | 3 | 6.795 [1.65, 13.05] | 9.39 [6.41, 19.5] | 12.56 [5.42, 17.82] | 1.382 | no | 1.849 | no | 1.338 | no |
| archived | sum | merge cpu ms | 1 | 157.7 [155.3, 159.7] | 161.8 [158.8, 165] | 159.5 [154.2, 161.9] | 1.026 | no | 1.011 | no | 0.986 | no |
| archived | sum | merge cpu ms | 2 | 157.7 [155.8, 160] | 161.8 [157.8, 165] | 159.6 [154.5, 161] | 1.026 | no | 1.012 | no | 0.986 | no |
| archived | sum | merge cpu ms | 3 | 157.6 [155.4, 160.1] | 162 [159, 165.1] | 159.3 [153.9, 161.3] | 1.028 | no | 1.011 | no | 0.983 | no |
| archived | sum | map reads | 1 | 183 [183, 183] | 183 [183, 183] | 183 [183, 183] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | map reads | 2 | 183 [183, 183] | 183 [183, 183] | 183 [183, 183] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | map reads | 3 | 183 [183, 183] | 183 [183, 183] | 183 [183, 183] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | map reads cached | 1 | 29 [29, 29] | 29 [29, 29] | 29 [29, 29] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | map reads cached | 2 | 29 [29, 29] | 29 [29, 29] | 29 [29, 29] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | map reads cached | 3 | 29 [29, 29] | 29 [29, 29] | 29 [29, 29] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | take wait µs | 1 | 4.645e+05 [4.456e+05, 4.832e+05] | 4.113e+05 [3.393e+05, 4.468e+05] | 4.152e+05 [3.659e+05, 4.366e+05] | 0.886 | no | 0.894 | yes | 1.010 | no |
| archived | sum | take wait µs | 2 | 4.735e+05 [4.612e+05, 5.078e+05] | 4.402e+05 [4.227e+05, 4.807e+05] | 4.367e+05 [4.008e+05, 4.726e+05] | 0.930 | no | 0.922 | no | 0.992 | no |
| archived | sum | take wait µs | 3 | 4.704e+05 [4.6e+05, 4.911e+05] | 4.476e+05 [4.159e+05, 4.803e+05] | 4.399e+05 [4.178e+05, 4.595e+05] | 0.951 | no | 0.935 | yes | 0.983 | no |
| archived | sales count | seconds | 1 | 0.01875 [0.0174, 0.0195] | 0.0107 [0.0103, 0.0117] | 0.0102 [0.0089, 0.0109] | 0.571 | yes | 0.544 | yes | 0.953 | no |
| archived | sales count | seconds | 2 | 0.0208 [0.0198, 0.0217] | 0.0128 [0.0123, 0.0134] | 0.0127 [0.0115, 0.0131] | 0.615 | yes | 0.611 | yes | 0.992 | no |
| archived | sales count | seconds | 3 | 0.0199 [0.0193, 0.0205] | 0.0127 [0.0121, 0.013] | 0.0125 [0.0117, 0.0128] | 0.638 | yes | 0.628 | yes | 0.984 | no |
| archived | sales count | shards' cpu ms | 1 | 13.14 [12.83, 13.47] | 12.51 [12.26, 12.88] | 11 [10.55, 11.52] | 0.952 | no | 0.837 | yes | 0.879 | yes |
| archived | sales count | shards' cpu ms | 2 | 12.99 [12.73, 13.2] | 12.21 [11.9, 12.54] | 10.69 [10.2, 11.18] | 0.940 | yes | 0.823 | yes | 0.876 | yes |
| archived | sales count | shards' cpu ms | 3 | 12.91 [12.59, 13.13] | 12.23 [11.85, 12.65] | 10.59 [10.37, 11.07] | 0.947 | no | 0.820 | yes | 0.866 | yes |
| archived | sales count | shards' run-queue ms | 1 | 0 [0, 0.01] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales count | shards' run-queue ms | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0.01] | - | no | - | no | - | no |
| archived | sales count | shards' run-queue ms | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales count | shards' minor faults | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales count | shards' minor faults | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales count | shards' minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales count | process minor faults | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales count | process minor faults | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales count | process minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales count | process system ms | 1 | 0.87 [0, 1.9] | 0.365 [0, 3.57] | 0.915 [0, 2.59] | 0.420 | no | 1.052 | no | 2.507 | no |
| archived | sales count | process system ms | 2 | 1.045 [0, 2.72] | 0.595 [0, 2.83] | 0.175 [0, 1.33] | 0.569 | no | 0.167 | no | 0.294 | no |
| archived | sales count | process system ms | 3 | 0.93 [0, 2.97] | 0.175 [0, 1.24] | 0.77 [0, 2.61] | 0.188 | no | 0.828 | no | 4.400 | no |
| archived | sales count | merge cpu ms | 1 | 10.84 [10.54, 11.06] | 10.59 [10.24, 10.98] | 9.255 [8.9, 9.85] | 0.977 | no | 0.854 | yes | 0.874 | yes |
| archived | sales count | merge cpu ms | 2 | 10.61 [10.43, 10.91] | 10.24 [9.81, 10.56] | 8.89 [8.53, 9.47] | 0.965 | no | 0.837 | yes | 0.868 | yes |
| archived | sales count | merge cpu ms | 3 | 10.59 [10.36, 10.87] | 10.25 [9.86, 10.71] | 8.885 [8.62, 9.42] | 0.967 | no | 0.839 | yes | 0.867 | yes |
| archived | sales count | map reads | 1 | 30 [30, 30] | 19 [19, 19] | 19 [19, 19] | 0.633 | yes | 0.633 | yes | 1.000 | no |
| archived | sales count | map reads | 2 | 30 [30, 30] | 19 [19, 19] | 19 [19, 19] | 0.633 | yes | 0.633 | yes | 1.000 | no |
| archived | sales count | map reads | 3 | 30 [30, 30] | 19 [19, 19] | 19 [19, 19] | 0.633 | yes | 0.633 | yes | 1.000 | no |
| archived | sales count | map reads cached | 1 | 31 [31, 31] | 26 [26, 26] | 26 [26, 26] | 0.839 | yes | 0.839 | yes | 1.000 | no |
| archived | sales count | map reads cached | 2 | 31 [31, 31] | 26 [26, 26] | 26 [26, 26] | 0.839 | yes | 0.839 | yes | 1.000 | no |
| archived | sales count | map reads cached | 3 | 31 [31, 31] | 26 [26, 26] | 26 [26, 26] | 0.839 | yes | 0.839 | yes | 1.000 | no |
| archived | sales count | take wait µs | 1 | 1.461e+04 [1.285e+04, 1.591e+04] | 621.5 [174, 2625] | 1438 [267, 3550] | 0.043 | yes | 0.098 | yes | 2.315 | no |
| archived | sales count | take wait µs | 2 | 1.784e+04 [1.675e+04, 1.91e+04] | 6093 [4078, 7158] | 7200 [6260, 8427] | 0.342 | yes | 0.404 | yes | 1.182 | no |
| archived | sales count | take wait µs | 3 | 1.653e+04 [1.59e+04, 1.755e+04] | 5913 [3535, 6556] | 7112 [5958, 7648] | 0.358 | yes | 0.430 | yes | 1.203 | no |
| archived | sales sum | seconds | 1 | 0.174 [0.1681, 0.1895] | 0.1705 [0.1633, 0.185] | 0.1674 [0.1643, 0.1825] | 0.980 | no | 0.962 | no | 0.982 | no |
| archived | sales sum | seconds | 2 | 0.1573 [0.1504, 0.168] | 0.1544 [0.1422, 0.162] | 0.1514 [0.1455, 0.1675] | 0.981 | no | 0.962 | no | 0.981 | no |
| archived | sales sum | seconds | 3 | 0.1577 [0.1496, 0.1665] | 0.1524 [0.1455, 0.1607] | 0.153 [0.1446, 0.1639] | 0.966 | no | 0.970 | no | 1.004 | no |
| archived | sales sum | shards' cpu ms | 1 | 25.18 [24.15, 25.73] | 25.51 [24.59, 26.39] | 25.12 [24.19, 26.05] | 1.013 | no | 0.997 | no | 0.985 | no |
| archived | sales sum | shards' cpu ms | 2 | 24.91 [23.89, 25.29] | 25.27 [24.1, 25.99] | 25.04 [24.02, 25.61] | 1.014 | no | 1.005 | no | 0.991 | no |
| archived | sales sum | shards' cpu ms | 3 | 24.84 [24.51, 25.94] | 25.28 [24.66, 25.87] | 24.76 [24.29, 25.48] | 1.018 | no | 0.997 | no | 0.979 | no |
| archived | sales sum | shards' run-queue ms | 1 | 0 [0, 0.02] | 0 [0, 0.02] | 0 [0, 0.01] | - | no | - | no | - | no |
| archived | sales sum | shards' run-queue ms | 2 | 0 [0, 0.02] | 0 [0, 0.01] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales sum | shards' run-queue ms | 3 | 0 [0, 0.07] | 0 [0, 0.01] | 0 [0, 0.01] | - | no | - | no | - | no |
| archived | sales sum | shards' minor faults | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 11] | - | no | - | no | - | no |
| archived | sales sum | shards' minor faults | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales sum | shards' minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales sum | process minor faults | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 11] | - | no | - | no | - | no |
| archived | sales sum | process minor faults | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales sum | process minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales sum | process system ms | 1 | 3.405 [0.15, 6.1] | 2.98 [0, 8.74] | 3.51 [1.34, 6.45] | 0.875 | no | 1.031 | no | 1.178 | no |
| archived | sales sum | process system ms | 2 | 2.28 [0, 4.87] | 3.955 [0, 8.04] | 3.135 [1.02, 5.46] | 1.735 | no | 1.375 | no | 0.793 | no |
| archived | sales sum | process system ms | 3 | 3.095 [0.74, 5.5] | 4.71 [1.94, 6.47] | 4.27 [1.29, 9.93] | 1.522 | no | 1.380 | no | 0.907 | no |
| archived | sales sum | merge cpu ms | 1 | 18.13 [17.41, 18.74] | 17.94 [17.07, 18.49] | 17.47 [16.94, 18.36] | 0.989 | no | 0.963 | no | 0.974 | no |
| archived | sales sum | merge cpu ms | 2 | 18.02 [17.52, 18.52] | 17.74 [16.99, 18.22] | 17.4 [16.65, 18.07] | 0.984 | no | 0.965 | no | 0.981 | no |
| archived | sales sum | merge cpu ms | 3 | 17.99 [17.55, 18.94] | 17.73 [17.41, 18.11] | 17.32 [16.85, 18.06] | 0.985 | no | 0.963 | no | 0.977 | no |
| archived | sales sum | map reads | 1 | 30 [30, 30] | 30 [30, 30] | 30 [30, 30] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | map reads | 2 | 30 [30, 30] | 30 [30, 30] | 30 [30, 30] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | map reads | 3 | 30 [30, 30] | 30 [30, 30] | 30 [30, 30] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | map reads cached | 1 | 31 [31, 31] | 31 [31, 31] | 31 [31, 31] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | map reads cached | 2 | 31 [31, 31] | 31 [31, 31] | 31 [31, 31] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | map reads cached | 3 | 31 [31, 31] | 31 [31, 31] | 31 [31, 31] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | take wait µs | 1 | 2.192e+05 [2.078e+05, 2.438e+05] | 2.126e+05 [2.01e+05, 2.341e+05] | 2.083e+05 [2.03e+05, 2.291e+05] | 0.970 | no | 0.950 | no | 0.980 | no |
| archived | sales sum | take wait µs | 2 | 1.983e+05 [1.856e+05, 2.136e+05] | 1.918e+05 [1.733e+05, 2.058e+05] | 1.891e+05 [1.794e+05, 2.119e+05] | 0.967 | no | 0.953 | no | 0.986 | no |
| archived | sales sum | take wait µs | 3 | 1.967e+05 [1.851e+05, 2.113e+05] | 1.885e+05 [1.783e+05, 2.026e+05] | 1.89e+05 [1.78e+05, 2.053e+05] | 0.958 | no | 0.961 | no | 1.003 | no |

## Which run was each round's slowest

| State | Way | Side | Rounds whose slowest run was the first, second, ... |
| --- | --- | --- | --- |
| resident | rows | A | run 1: 12 |
| resident | rows | B | run 1: 9, run 3: 3 |
| resident | rows | C | run 1: 11, run 3: 1 |
| resident | count | A | run 1: 4, run 2: 3, run 3: 5 |
| resident | count | B | run 1: 2, run 2: 6, run 3: 4 |
| resident | count | C | run 1: 4, run 2: 6, run 3: 2 |
| resident | sum | A | run 1: 5, run 2: 4, run 3: 3 |
| resident | sum | B | run 1: 9, run 2: 1, run 3: 2 |
| resident | sum | C | run 1: 8, run 2: 2, run 3: 2 |
| resident | sales count | A | run 1: 12 |
| resident | sales count | B | run 1: 12 |
| resident | sales count | C | run 1: 12 |
| resident | sales sum | A | run 1: 11, run 2: 1 |
| resident | sales sum | B | run 1: 12 |
| resident | sales sum | C | run 1: 10, run 2: 2 |
| archived | rows | A | run 2: 6, run 3: 6 |
| archived | rows | B | run 2: 9, run 3: 3 |
| archived | rows | C | run 2: 8, run 3: 4 |
| archived | count | A | run 1: 12 |
| archived | count | B | run 1: 12 |
| archived | count | C | run 1: 12 |
| archived | sum | A | run 2: 8, run 3: 4 |
| archived | sum | B | run 2: 4, run 3: 8 |
| archived | sum | C | run 1: 1, run 2: 6, run 3: 5 |
| archived | sales count | A | run 2: 12 |
| archived | sales count | B | run 2: 12 |
| archived | sales count | C | run 2: 10, run 3: 2 |
| archived | sales sum | A | run 1: 12 |
| archived | sales sum | B | run 1: 12 |
| archived | sales sum | C | run 1: 12 |

## The host around each round

| Round | Free 2 MiB blocks before | compact_stall | compact_fail | compact_success | thp_fault_alloc | thp_fault_fallback |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| r1-A.txt | 1052 | 0 | 0 | 0 | 0 | 0 |
| r6-A.txt | 1107 | 0 | 0 | 0 | 0 | 0 |
| r8-A.txt | 1109 | 0 | 0 | 0 | 0 | 0 |
| r10-A.txt | 1111 | 0 | 0 | 0 | 0 | 0 |
| r14-A.txt | 1111 | 0 | 0 | 0 | 0 | 0 |
| r18-A.txt | 1111 | 0 | 0 | 0 | 0 | 0 |
| r19-A.txt | 1111 | 0 | 0 | 0 | 0 | 0 |
| r24-A.txt | 1111 | 0 | 0 | 0 | 0 | 0 |
| r26-A.txt | 1112 | 0 | 0 | 0 | 0 | 0 |
| r28-A.txt | 1112 | 0 | 0 | 0 | 0 | 0 |
| r32-A.txt | 1112 | 0 | 0 | 0 | 0 | 0 |
| r36-A.txt | 1112 | 0 | 0 | 0 | 0 | 0 |
| r2-B.txt | 1098 | 0 | 0 | 0 | 0 | 0 |
| r4-B.txt | 1104 | 0 | 0 | 0 | 0 | 0 |
| r9-B.txt | 1109 | 0 | 0 | 0 | 0 | 0 |
| r12-B.txt | 1111 | 0 | 0 | 0 | 0 | 0 |
| r13-B.txt | 1111 | 0 | 0 | 0 | 0 | 0 |
| r17-B.txt | 1111 | 0 | 0 | 0 | 0 | 0 |
| r20-B.txt | 1111 | 0 | 0 | 0 | 0 | 0 |
| r22-B.txt | 1111 | 0 | 0 | 0 | 0 | 0 |
| r27-B.txt | 1112 | 0 | 0 | 0 | 0 | 0 |
| r30-B.txt | 1112 | 0 | 0 | 0 | 0 | 0 |
| r31-B.txt | 1112 | 0 | 0 | 0 | 0 | 0 |
| r35-B.txt | 1112 | 0 | 0 | 0 | 0 | 0 |
| r3-C.txt | 1100 | 0 | 0 | 0 | 0 | 0 |
| r5-C.txt | 1106 | 0 | 0 | 0 | 0 | 0 |
| r7-C.txt | 1109 | 0 | 0 | 0 | 0 | 0 |
| r11-C.txt | 1111 | 0 | 0 | 0 | 0 | 0 |
| r15-C.txt | 1111 | 0 | 0 | 0 | 0 | 0 |
| r16-C.txt | 1111 | 0 | 0 | 0 | 0 | 0 |
| r21-C.txt | 1111 | 0 | 0 | 0 | 0 | 0 |
| r23-C.txt | 1111 | 0 | 0 | 0 | 0 | 0 |
| r25-C.txt | 1112 | 0 | 0 | 0 | 0 | 0 |
| r29-C.txt | 1112 | 0 | 0 | 0 | 0 | 0 |
| r33-C.txt | 1112 | 0 | 0 | 0 | 0 | 0 |
| r34-C.txt | 1112 | 0 | 0 | 0 | 0 | 0 |
