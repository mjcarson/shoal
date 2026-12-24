Rounds: A 12, B 12, C 12

## Each way over its runs

| State | Way | Figure | A, median [range] | B, median [range] | C, median [range] | B/A | B-A disjoint | C/A | C-A disjoint | C/B | C-B disjoint |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| resident | rows | median run, seconds | 0.174 [0.142, 0.178] | 0.1605 [0.157, 0.167] | 0.1605 [0.157, 0.167] | 0.922 | no | 0.922 | no | 1.000 | no |
| resident | rows | slowest run, seconds | 0.184 [0.152, 0.378] | 0.1705 [0.165, 0.176] | 0.168 [0.161, 0.176] | 0.927 | no | 0.913 | no | 0.985 | no |
| resident | rows | walks a run | 403 [403, 403] | 403 [403, 403] | 403 [403, 403] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | rows | pages a run | 401 [401, 401] | 401 [401, 401] | 401 [401, 401] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | rows | map reads a run | 131 [130, 131] | 131 [130, 131] | 131 [130, 131] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | rows | map reads cached a run | 2063 [2039, 2085] | 2055 [2042, 2067] | 2058 [2048, 2070] | 0.996 | no | 0.998 | no | 1.001 | no |
| resident | rows | takes waiting for their device's pace, a run | 0 [0, 40] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | rows | take wait µs a run | 0 [0, 1.527e+05] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | rows | task cpu ms a run | 17.1 [16.91, 17.35] | 17.66 [17.44, 18.3] | 17.84 [17.55, 18.31] | 1.033 | yes | 1.043 | yes | 1.010 | no |
| resident | rows | merge cpu ms a run | 93.07 [92.65, 94.46] | 92.43 [91.77, 93.25] | 89.03 [88.57, 93.35] | 0.993 | no | 0.957 | no | 0.963 | no |
| resident | count | median run, seconds | 0.111 [0.111, 0.112] | 0.115 [0.115, 0.116] | 0.104 [0.103, 0.119] | 1.036 | yes | 0.937 | no | 0.904 | no |
| resident | count | slowest run, seconds | 0.112 [0.111, 0.115] | 0.116 [0.115, 0.118] | 0.104 [0.103, 0.119] | 1.036 | no | 0.929 | no | 0.897 | no |
| resident | count | walks a run | 43 [43, 43] | 43 [43, 43] | 43 [43, 43] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | count | pages a run | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | count | map reads a run | 127 [124, 128] | 126 [123, 127] | 125.5 [123, 129] | 0.992 | no | 0.988 | no | 0.996 | no |
| resident | count | map reads cached a run | 366 [348, 414] | 390 [351, 436] | 386.5 [337, 426] | 1.066 | no | 1.056 | no | 0.991 | no |
| resident | count | takes waiting for their device's pace, a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | count | take wait µs a run | 0 [0, 0] | 0 [0, 678] | 0 [0, 0] | - | no | - | no | - | no |
| resident | count | task cpu ms a run | 2 [1.97, 2.08] | 1.86 [1.84, 1.87] | 0.07 [0.06, 0.13] | 0.930 | yes | 0.035 | yes | 0.038 | yes |
| resident | count | merge cpu ms a run | 72.73 [72.34, 73.71] | 72.11 [71.72, 72.47] | 62.82 [62.61, 66.17] | 0.991 | no | 0.864 | yes | 0.871 | yes |
| resident | sum | median run, seconds | 0.159 [0.159, 0.16] | 0.167 [0.165, 0.168] | 0.164 [0.164, 0.182] | 1.050 | yes | 1.031 | yes | 0.982 | no |
| resident | sum | slowest run, seconds | 0.16 [0.159, 0.161] | 0.167 [0.166, 0.169] | 0.165 [0.164, 0.191] | 1.044 | yes | 1.031 | yes | 0.988 | no |
| resident | sum | walks a run | 43 [43, 43] | 43 [43, 43] | 43 [43, 43] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | sum | pages a run | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | sum | map reads a run | 126.5 [123, 128] | 125 [122, 128] | 124.5 [122, 128] | 0.988 | no | 0.984 | no | 0.996 | no |
| resident | sum | map reads cached a run | 376 [347, 432] | 393.5 [376, 451] | 401 [348, 444] | 1.047 | no | 1.066 | no | 1.019 | no |
| resident | sum | takes waiting for their device's pace, a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sum | take wait µs a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 338] | - | no | - | no | - | no |
| resident | sum | task cpu ms a run | 9.74 [9.68, 10.07] | 11.32 [11.25, 11.56] | 11.41 [11.31, 11.95] | 1.162 | yes | 1.171 | yes | 1.008 | no |
| resident | sum | merge cpu ms a run | 91.03 [90.67, 91.95] | 90.34 [89.99, 90.61] | 86.82 [86.65, 90.87] | 0.992 | yes | 0.954 | no | 0.961 | no |
| resident | sales count | median run, seconds | 0.007 [0.007, 0.007] | 0.007 [0.007, 0.007] | 0.006 [0.006, 0.007] | 1.000 | no | 0.857 | no | 0.857 | no |
| resident | sales count | slowest run, seconds | 0.009 [0.008, 0.009] | 0.009 [0.009, 0.009] | 0.008 [0.008, 0.009] | 1.000 | no | 0.889 | no | 0.889 | no |
| resident | sales count | walks a run | 20 [20, 20] | 11 [11, 11] | 11 [11, 11] | 0.550 | yes | 0.550 | yes | 1.000 | no |
| resident | sales count | pages a run | 5 [5, 5] | 5 [5, 5] | 5 [5, 5] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | sales count | map reads a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | map reads cached a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | takes waiting for their device's pace, a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | take wait µs a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | task cpu ms a run | 0.25 [0.25, 0.26] | 0.22 [0.21, 0.22] | 0.02 [0.02, 0.02] | 0.880 | yes | 0.080 | yes | 0.091 | yes |
| resident | sales count | merge cpu ms a run | 5.32 [5.27, 5.38] | 5.37 [5.35, 5.4] | 4.51 [4.46, 4.85] | 1.009 | no | 0.848 | yes | 0.840 | yes |
| resident | sales sum | median run, seconds | 0.017 [0.017, 0.017] | 0.018 [0.018, 0.019] | 0.018 [0.018, 0.022] | 1.059 | yes | 1.059 | yes | 1.000 | no |
| resident | sales sum | slowest run, seconds | 0.018 [0.017, 0.018] | 0.019 [0.019, 0.019] | 0.019 [0.019, 0.022] | 1.056 | yes | 1.056 | yes | 1.000 | no |
| resident | sales sum | walks a run | 21 [21, 21] | 21 [21, 21] | 21 [21, 21] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | sales sum | pages a run | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | sales sum | map reads a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | map reads cached a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | takes waiting for their device's pace, a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | take wait µs a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | task cpu ms a run | 2.065 [2.05, 2.08] | 2.26 [2.26, 2.28] | 2.32 [2.31, 2.37] | 1.094 | yes | 1.123 | yes | 1.027 | yes |
| resident | sales sum | merge cpu ms a run | 7.36 [7.29, 7.46] | 7.39 [7.36, 7.42] | 7.085 [7.02, 7.54] | 1.004 | no | 0.963 | no | 0.959 | no |
| archived | rows | median run, seconds | 0.621 [0.612, 0.628] | 0.6025 [0.598, 0.608] | 0.6035 [0.598, 0.61] | 0.970 | yes | 0.972 | yes | 1.002 | no |
| archived | rows | slowest run, seconds | 0.6225 [0.613, 0.63] | 0.6045 [0.598, 0.61] | 0.607 [0.599, 0.613] | 0.971 | yes | 0.975 | no | 1.004 | no |
| archived | rows | walks a run | 403 [403, 403] | 403 [403, 403] | 403 [403, 403] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | pages a run | 401 [401, 401] | 401 [401, 401] | 401 [401, 401] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | map reads a run | 399 [399, 399] | 399 [399, 399] | 399 [399, 399] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | map reads cached a run | 24 [24, 24] | 24 [24, 24] | 24 [24, 24] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | takes waiting for their device's pace, a run | 781.5 [779, 783] | 779 [778, 781] | 779 [778, 782] | 0.997 | no | 0.997 | no | 1.000 | no |
| archived | rows | take wait µs a run | 9.521e+05 [9.398e+05, 9.703e+05] | 9.041e+05 [8.946e+05, 9.094e+05] | 9.102e+05 [8.993e+05, 9.202e+05] | 0.950 | yes | 0.956 | yes | 1.007 | no |
| archived | rows | task cpu ms a run | 16.66 [16.56, 16.82] | 15.68 [15.56, 16.51] | 15.86 [15.65, 16.11] | 0.941 | yes | 0.951 | yes | 1.011 | no |
| archived | rows | merge cpu ms a run | 163.8 [162.8, 164.4] | 168 [166.7, 169.3] | 164.5 [163.7, 166.4] | 1.026 | yes | 1.004 | no | 0.979 | yes |
| archived | count | median run, seconds | 0.119 [0.116, 0.12] | 0.116 [0.115, 0.118] | 0.114 [0.113, 0.115] | 0.975 | no | 0.958 | yes | 0.983 | no |
| archived | count | slowest run, seconds | 0.127 [0.125, 0.128] | 0.129 [0.127, 0.132] | 0.125 [0.124, 0.127] | 1.016 | no | 0.984 | no | 0.969 | no |
| archived | count | walks a run | 18 [18, 18] | 10 [10, 10] | 10 [10, 10] | 0.556 | yes | 0.556 | yes | 1.000 | no |
| archived | count | pages a run | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | count | map reads a run | 183 [183, 183] | 176 [176, 176] | 176 [176, 176] | 0.962 | yes | 0.962 | yes | 1.000 | no |
| archived | count | map reads cached a run | 29 [29, 29] | 20 [20, 20] | 20 [20, 20] | 0.690 | yes | 0.690 | yes | 1.000 | no |
| archived | count | takes waiting for their device's pace, a run | 98 [88, 103] | 50 [43, 54] | 73 [70, 76] | 0.510 | yes | 0.745 | yes | 1.460 | yes |
| archived | count | take wait µs a run | 6.825e+04 [6.079e+04, 6.989e+04] | 3.667e+04 [3.261e+04, 3.847e+04] | 5.394e+04 [5.104e+04, 5.559e+04] | 0.537 | yes | 0.790 | yes | 1.471 | yes |
| archived | count | task cpu ms a run | 2.075 [2.05, 2.23] | 2.455 [2.36, 2.55] | 0.08 [0.08, 0.09] | 1.183 | yes | 0.039 | yes | 0.033 | yes |
| archived | count | merge cpu ms a run | 92.22 [90.77, 98.26] | 109.3 [108, 112.4] | 96.4 [94.71, 97.82] | 1.185 | yes | 1.045 | no | 0.882 | yes |
| archived | sum | median run, seconds | 0.4235 [0.403, 0.445] | 0.408 [0.397, 0.438] | 0.4055 [0.386, 0.438] | 0.963 | no | 0.957 | no | 0.994 | no |
| archived | sum | slowest run, seconds | 0.4295 [0.407, 0.45] | 0.4135 [0.401, 0.441] | 0.4115 [0.395, 0.445] | 0.963 | no | 0.958 | no | 0.995 | no |
| archived | sum | walks a run | 18 [18, 18] | 18 [18, 18] | 18 [18, 18] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | pages a run | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | map reads a run | 183 [183, 183] | 183 [183, 183] | 183 [183, 183] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | map reads cached a run | 29 [29, 29] | 29 [29, 29] | 29 [29, 29] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | takes waiting for their device's pace, a run | 121.5 [117, 125] | 116 [114, 120] | 117 [113, 120] | 0.955 | no | 0.963 | no | 1.009 | no |
| archived | sum | take wait µs a run | 4.354e+05 [4.047e+05, 4.641e+05] | 4.069e+05 [3.857e+05, 4.383e+05] | 4.02e+05 [3.743e+05, 4.367e+05] | 0.935 | no | 0.923 | no | 0.988 | no |
| archived | sum | task cpu ms a run | 9.25 [9.2, 9.42] | 10.07 [10.04, 10.18] | 10.13 [10.09, 10.33] | 1.089 | yes | 1.095 | yes | 1.006 | no |
| archived | sum | merge cpu ms a run | 152.8 [151.7, 156] | 157.9 [156, 161.8] | 155 [152.9, 156.3] | 1.034 | yes | 1.015 | no | 0.981 | no |
| archived | sales count | median run, seconds | 0.019 [0.018, 0.02] | 0.011 [0.01, 0.013] | 0.012 [0.01, 0.013] | 0.579 | yes | 0.632 | yes | 1.091 | no |
| archived | sales count | slowest run, seconds | 0.0195 [0.018, 0.02] | 0.012 [0.011, 0.013] | 0.012 [0.011, 0.013] | 0.615 | yes | 0.615 | yes | 1.000 | no |
| archived | sales count | walks a run | 18 [18, 18] | 6 [6, 6] | 6 [6, 6] | 0.333 | yes | 0.333 | yes | 1.000 | no |
| archived | sales count | pages a run | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales count | map reads a run | 30 [30, 30] | 19 [19, 19] | 19 [19, 19] | 0.633 | yes | 0.633 | yes | 1.000 | no |
| archived | sales count | map reads cached a run | 31 [31, 31] | 26 [26, 26] | 26 [26, 26] | 0.839 | yes | 0.839 | yes | 1.000 | no |
| archived | sales count | takes waiting for their device's pace, a run | 19 [16, 22] | 2.5 [1, 5] | 7 [3, 8] | 0.132 | yes | 0.368 | yes | 2.800 | no |
| archived | sales count | take wait µs a run | 1.476e+04 [1.25e+04, 1.643e+04] | 2280 [1124, 3948] | 4938 [2656, 6096] | 0.154 | yes | 0.335 | yes | 2.166 | no |
| archived | sales count | task cpu ms a run | 0.25 [0.25, 0.26] | 0.22 [0.22, 0.23] | 0.02 [0.02, 0.02] | 0.880 | yes | 0.080 | yes | 0.091 | yes |
| archived | sales count | merge cpu ms a run | 10.47 [10.43, 11.07] | 10.25 [10.19, 10.69] | 8.915 [8.78, 9.08] | 0.979 | no | 0.851 | yes | 0.870 | yes |
| archived | sales sum | median run, seconds | 0.1575 [0.149, 0.163] | 0.1485 [0.146, 0.159] | 0.152 [0.143, 0.161] | 0.943 | no | 0.965 | no | 1.024 | no |
| archived | sales sum | slowest run, seconds | 0.167 [0.164, 0.177] | 0.164 [0.157, 0.175] | 0.1645 [0.159, 0.173] | 0.982 | no | 0.985 | no | 1.003 | no |
| archived | sales sum | walks a run | 18 [18, 18] | 18 [18, 18] | 18 [18, 18] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | pages a run | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | map reads a run | 30 [30, 30] | 30 [30, 30] | 30 [30, 30] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | map reads cached a run | 31 [31, 31] | 31 [31, 31] | 31 [31, 31] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | takes waiting for their device's pace, a run | 26 [25, 27] | 26 [24, 27] | 26 [25, 26] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | take wait µs a run | 1.978e+05 [1.94e+05, 2.11e+05] | 1.897e+05 [1.837e+05, 1.993e+05] | 1.941e+05 [1.838e+05, 2.04e+05] | 0.959 | no | 0.981 | no | 1.023 | no |
| archived | sales sum | task cpu ms a run | 1.19 [1.17, 1.21] | 1.29 [1.27, 1.31] | 1.31 [1.29, 1.35] | 1.084 | yes | 1.101 | yes | 1.016 | no |
| archived | sales sum | merge cpu ms a run | 17.96 [17.63, 18.25] | 17.63 [17.45, 17.91] | 17.31 [16.97, 17.57] | 0.981 | no | 0.964 | yes | 0.982 | no |

## Each run by its place

A run's place is its turn among its way's runs, the first right after the way before it.

| State | Way | Figure | Run | A, median [range] | B, median [range] | C, median [range] | B/A | B-A disjoint | C/A | C-A disjoint | C/B | C-B disjoint |
| --- | --- | --- | ---: | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| resident | rows | seconds | 1 | 0.1837 [0.151, 0.3784] | 0.1706 [0.1598, 0.1764] | 0.1676 [0.1603, 0.1756] | 0.929 | no | 0.912 | no | 0.982 | no |
| resident | rows | seconds | 2 | 0.1734 [0.1424, 0.178] | 0.1577 [0.1534, 0.167] | 0.1593 [0.1531, 0.1644] | 0.909 | no | 0.919 | no | 1.010 | no |
| resident | rows | seconds | 3 | 0.173 [0.1356, 0.1773] | 0.1575 [0.1493, 0.168] | 0.1583 [0.1519, 0.168] | 0.910 | no | 0.914 | no | 1.005 | no |
| resident | rows | shards' cpu ms | 1 | 252.1 [248.7, 271.1] | 256.6 [253.4, 264] | 255.2 [251.2, 262.4] | 1.018 | no | 1.013 | no | 0.995 | no |
| resident | rows | shards' cpu ms | 2 | 251.2 [247.4, 257.3] | 254.3 [251.4, 263.2] | 253.4 [249.5, 259.6] | 1.013 | no | 1.009 | no | 0.997 | no |
| resident | rows | shards' cpu ms | 3 | 250.7 [247, 255.6] | 254.8 [251.7, 264.5] | 253.3 [249.8, 267.3] | 1.016 | no | 1.010 | no | 0.994 | no |
| resident | rows | shards' run-queue ms | 1 | 0.01 [0, 0.04] | 0.02 [0, 0.05] | 0.015 [0, 0.04] | 2.000 | no | 1.500 | no | 0.750 | no |
| resident | rows | shards' run-queue ms | 2 | 0.01 [0, 0.02] | 0.02 [0, 0.04] | 0.01 [0, 0.03] | 2.000 | no | 1.000 | no | 0.500 | no |
| resident | rows | shards' run-queue ms | 3 | 0.02 [0, 0.04] | 0.02 [0, 0.03] | 0.01 [0, 0.02] | 1.000 | no | 0.500 | no | 0.500 | no |
| resident | rows | shards' minor faults | 1 | 12.5 [10, 35] | 18.5 [12, 290] | 13 [10, 496] | 1.480 | no | 1.040 | no | 0.703 | no |
| resident | rows | shards' minor faults | 2 | 0 [0, 416] | 0 [0, 208] | 0 [0, 208] | - | no | - | no | - | no |
| resident | rows | shards' minor faults | 3 | 0 [0, 407] | 0 [0, 244] | 46 [0, 208] | - | no | - | no | - | no |
| resident | rows | process minor faults | 1 | 45.5 [37, 66] | 22.5 [14, 294] | 17 [14, 498] | 0.495 | no | 0.374 | no | 0.756 | no |
| resident | rows | process minor faults | 2 | 6 [5, 422] | 0.5 [0, 209] | 1 [0, 209] | 0.083 | no | 0.167 | no | 2.000 | no |
| resident | rows | process minor faults | 3 | 29 [0, 408] | 1 [0, 244] | 47.5 [0, 209] | 0.034 | no | 1.638 | no | 47.500 | no |
| resident | rows | process system ms | 1 | 28.62 [22.76, 35.41] | 22.59 [10.54, 30.4] | 24.41 [17.43, 36.98] | 0.789 | no | 0.853 | no | 1.081 | no |
| resident | rows | process system ms | 2 | 24.12 [12.41, 31.91] | 26.27 [19.71, 44.28] | 27.18 [22.58, 35.98] | 1.089 | no | 1.127 | no | 1.035 | no |
| resident | rows | process system ms | 3 | 28.14 [16.25, 35.8] | 20.34 [10.34, 30.22] | 28.59 [10.97, 41.47] | 0.723 | no | 1.016 | no | 1.406 | no |
| resident | rows | merge cpu ms | 1 | 93.12 [92.66, 98.1] | 92.47 [91.86, 93.17] | 88.92 [88.54, 93.28] | 0.993 | no | 0.955 | no | 0.962 | no |
| resident | rows | merge cpu ms | 2 | 92.91 [92.53, 93.67] | 92.52 [91.7, 93.34] | 89.09 [88.49, 93.49] | 0.996 | no | 0.959 | no | 0.963 | no |
| resident | rows | merge cpu ms | 3 | 92.97 [92.66, 93.71] | 92.41 [91.75, 93.24] | 89 [88.68, 93.27] | 0.994 | no | 0.957 | no | 0.963 | no |
| resident | rows | map reads | 1 | 131 [130, 131] | 131 [130, 131] | 131 [130, 131] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | rows | map reads | 2 | 131 [130, 131] | 131 [130, 131] | 131 [130, 131] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | rows | map reads | 3 | 131 [130, 131] | 131 [130, 131] | 131 [130, 131] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | rows | map reads cached | 1 | 2063 [2039, 2085] | 2055 [2042, 2067] | 2058 [2048, 2070] | 0.996 | no | 0.998 | no | 1.001 | no |
| resident | rows | map reads cached | 2 | 2063 [2039, 2085] | 2055 [2042, 2067] | 2058 [2048, 2070] | 0.996 | no | 0.998 | no | 1.001 | no |
| resident | rows | map reads cached | 3 | 2063 [2039, 2085] | 2055 [2042, 2067] | 2058 [2048, 2070] | 0.996 | no | 0.998 | no | 1.001 | no |
| resident | rows | take wait µs | 1 | 0 [0, 4.418e+05] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | rows | take wait µs | 2 | 0 [0, 1.629e+04] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | rows | take wait µs | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | count | seconds | 1 | 0.1115 [0.11, 0.1149] | 0.1155 [0.114, 0.1176] | 0.1036 [0.1025, 0.1191] | 1.036 | no | 0.929 | no | 0.897 | no |
| resident | count | seconds | 2 | 0.1112 [0.1106, 0.1123] | 0.1152 [0.1146, 0.1159] | 0.1036 [0.103, 0.119] | 1.036 | yes | 0.931 | no | 0.899 | no |
| resident | count | seconds | 3 | 0.1112 [0.1109, 0.1124] | 0.1153 [0.1146, 0.1162] | 0.1036 [0.1029, 0.1175] | 1.036 | yes | 0.931 | no | 0.898 | no |
| resident | count | shards' cpu ms | 1 | 133.4 [131.5, 137] | 138.4 [136.2, 140.3] | 123.4 [122.4, 141.5] | 1.038 | no | 0.925 | no | 0.891 | no |
| resident | count | shards' cpu ms | 2 | 133 [132.6, 134.1] | 137.8 [137, 138.8] | 123.3 [122.7, 141] | 1.036 | yes | 0.927 | no | 0.895 | no |
| resident | count | shards' cpu ms | 3 | 133 [132.6, 134.3] | 137.9 [137, 138.9] | 123.3 [122.7, 139.4] | 1.037 | yes | 0.928 | no | 0.894 | no |
| resident | count | shards' run-queue ms | 1 | 0.01 [0, 0.02] | 0.01 [0, 0.05] | 0 [0, 0.04] | 1.000 | no | 0.000 | no | 0.000 | no |
| resident | count | shards' run-queue ms | 2 | 0.01 [0, 0.02] | 0.01 [0, 0.03] | 0 [0, 0.01] | 1.000 | no | 0.000 | no | 0.000 | no |
| resident | count | shards' run-queue ms | 3 | 0.02 [0, 0.03] | 0.005 [0, 0.04] | 0.01 [0, 0.04] | 0.250 | no | 0.500 | no | 2.000 | no |
| resident | count | shards' minor faults | 1 | 45 [0, 302] | 1 [0, 405] | 4 [0, 264] | 0.022 | no | 0.089 | no | 4.000 | no |
| resident | count | shards' minor faults | 2 | 0 [0, 246] | 0 [0, 61] | 0 [0, 215] | - | no | - | no | - | no |
| resident | count | shards' minor faults | 3 | 0 [0, 215] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | count | process minor faults | 1 | 45 [0, 302] | 1 [0, 405] | 4.5 [0, 265] | 0.022 | no | 0.100 | no | 4.500 | no |
| resident | count | process minor faults | 2 | 0 [0, 246] | 0 [0, 61] | 0 [0, 215] | - | no | - | no | - | no |
| resident | count | process minor faults | 3 | 0 [0, 215] | 0 [0, 0] | 0 [0, 1] | - | no | - | no | - | no |
| resident | count | process system ms | 1 | 0 [0, 1.54] | 0.82 [0, 5.41] | 0 [0, 1.32] | - | no | - | no | 0.000 | no |
| resident | count | process system ms | 2 | 0 [0, 0.89] | 0.735 [0, 5.84] | 0.975 [0, 7.54] | - | no | - | no | 1.327 | no |
| resident | count | process system ms | 3 | 0 [0, 0] | 1.67 [0, 5.2] | 0 [0, 6.25] | - | no | - | no | 0.000 | no |
| resident | count | merge cpu ms | 1 | 72.86 [72.5, 73.84] | 72.25 [71.74, 72.78] | 62.92 [62.69, 66.16] | 0.992 | no | 0.864 | yes | 0.871 | yes |
| resident | count | merge cpu ms | 2 | 72.75 [72.31, 73.63] | 71.97 [71.63, 72.42] | 62.77 [62.57, 66.38] | 0.989 | no | 0.863 | yes | 0.872 | yes |
| resident | count | merge cpu ms | 3 | 72.65 [72.14, 73.66] | 72.09 [71.63, 72.38] | 62.75 [62.57, 65.96] | 0.992 | no | 0.864 | yes | 0.871 | yes |
| resident | count | map reads | 1 | 127.5 [125, 130] | 128 [127, 130] | 127 [125, 130] | 1.004 | no | 0.996 | no | 0.992 | no |
| resident | count | map reads | 2 | 126.5 [124, 128] | 125.5 [122, 127] | 125.5 [123, 129] | 0.992 | no | 0.992 | no | 1.000 | no |
| resident | count | map reads | 3 | 126.5 [124, 128] | 125.5 [122, 127] | 125.5 [123, 129] | 0.992 | no | 0.992 | no | 1.000 | no |
| resident | count | map reads cached | 1 | 365 [348, 414] | 388 [350, 433] | 386 [337, 423] | 1.063 | no | 1.058 | no | 0.995 | no |
| resident | count | map reads cached | 2 | 367 [349, 415] | 391.5 [352, 438] | 387.5 [337, 428] | 1.067 | no | 1.056 | no | 0.990 | no |
| resident | count | map reads cached | 3 | 367 [349, 415] | 391.5 [352, 438] | 387.5 [337, 428] | 1.067 | no | 1.056 | no | 0.990 | no |
| resident | count | take wait µs | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | count | take wait µs | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | count | take wait µs | 3 | 0 [0, 0] | 0 [0, 2034] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sum | seconds | 1 | 0.1599 [0.1591, 0.1612] | 0.1668 [0.1657, 0.168] | 0.1646 [0.164, 0.1913] | 1.043 | yes | 1.029 | yes | 0.987 | no |
| resident | sum | seconds | 2 | 0.1593 [0.1585, 0.161] | 0.1665 [0.1654, 0.1691] | 0.1642 [0.1636, 0.182] | 1.045 | yes | 1.030 | yes | 0.986 | no |
| resident | sum | seconds | 3 | 0.159 [0.1585, 0.1606] | 0.1664 [0.1654, 0.169] | 0.1646 [0.1635, 0.1815] | 1.047 | yes | 1.035 | yes | 0.989 | no |
| resident | sum | shards' cpu ms | 1 | 208.3 [207.3, 209.8] | 217.1 [215.9, 218.5] | 214 [213.2, 249.4] | 1.042 | yes | 1.027 | yes | 0.986 | no |
| resident | sum | shards' cpu ms | 2 | 207.7 [206.4, 209.3] | 216.7 [215.2, 219.9] | 213.5 [212.8, 238] | 1.043 | yes | 1.028 | yes | 0.986 | no |
| resident | sum | shards' cpu ms | 3 | 207.2 [206.5, 209.3] | 216.5 [215.4, 220.8] | 214 [212.7, 237.5] | 1.045 | yes | 1.033 | yes | 0.988 | no |
| resident | sum | shards' run-queue ms | 1 | 0.02 [0, 0.06] | 0.01 [0, 0.03] | 0.02 [0, 0.04] | 0.500 | no | 1.000 | no | 2.000 | no |
| resident | sum | shards' run-queue ms | 2 | 0.01 [0, 0.02] | 0.015 [0, 0.03] | 0.01 [0, 0.03] | 1.500 | no | 1.000 | no | 0.667 | no |
| resident | sum | shards' run-queue ms | 3 | 0.01 [0, 0.03] | 0.01 [0, 0.03] | 0.02 [0, 0.05] | 1.000 | no | 2.000 | no | 2.000 | no |
| resident | sum | shards' minor faults | 1 | 0 [0, 382] | 0 [0, 135] | 41.5 [0, 218] | - | no | - | no | - | no |
| resident | sum | shards' minor faults | 2 | 0 [0, 25] | 0 [0, 224] | 0.5 [0, 215] | - | no | - | no | - | no |
| resident | sum | shards' minor faults | 3 | 0 [0, 3] | 0 [0, 112] | 0 [0, 215] | - | no | - | no | - | no |
| resident | sum | process minor faults | 1 | 2 [0, 384] | 3.5 [1, 137] | 43 [0, 221] | 1.750 | no | 21.500 | no | 12.286 | no |
| resident | sum | process minor faults | 2 | 0.5 [0, 25] | 0.5 [0, 225] | 0.5 [0, 215] | 1.000 | no | 1.000 | no | 1.000 | no |
| resident | sum | process minor faults | 3 | 0 [0, 3] | 0 [0, 112] | 0 [0, 215] | - | no | - | no | - | no |
| resident | sum | process system ms | 1 | 0 [0, 2.69] | 5.255 [0, 11.61] | 1.83 [0, 8.39] | - | no | - | no | 0.348 | no |
| resident | sum | process system ms | 2 | 0.285 [0, 5.05] | 6.555 [0.88, 10.22] | 7.825 [0, 12.19] | 23.000 | no | 27.456 | no | 1.194 | no |
| resident | sum | process system ms | 3 | 3.61 [0, 8.43] | 7.72 [2.78, 11.76] | 6.445 [0, 16.11] | 2.139 | no | 1.785 | no | 0.835 | no |
| resident | sum | merge cpu ms | 1 | 91.08 [90.59, 91.54] | 90.24 [89.99, 90.62] | 86.94 [86.6, 90.89] | 0.991 | no | 0.955 | no | 0.963 | no |
| resident | sum | merge cpu ms | 2 | 91.06 [90.68, 92.17] | 90.38 [90.01, 90.69] | 86.79 [86.54, 90.89] | 0.993 | no | 0.953 | no | 0.960 | no |
| resident | sum | merge cpu ms | 3 | 91.02 [90.66, 92.13] | 90.25 [89.97, 90.69] | 86.78 [86.53, 90.84] | 0.992 | no | 0.953 | no | 0.961 | no |
| resident | sum | map reads | 1 | 127 [124, 129] | 125.5 [122, 128] | 125.5 [123, 129] | 0.988 | no | 0.988 | no | 1.000 | no |
| resident | sum | map reads | 2 | 126.5 [123, 128] | 125 [122, 128] | 124.5 [122, 128] | 0.988 | no | 0.984 | no | 0.996 | no |
| resident | sum | map reads | 3 | 126.5 [123, 128] | 125 [122, 128] | 124.5 [122, 128] | 0.988 | no | 0.984 | no | 0.996 | no |
| resident | sum | map reads cached | 1 | 375.5 [347, 432] | 393.5 [376, 451] | 401 [348, 444] | 1.048 | no | 1.068 | no | 1.019 | no |
| resident | sum | map reads cached | 2 | 376.5 [347, 433] | 393.5 [376, 451] | 402 [349, 445] | 1.045 | no | 1.068 | no | 1.022 | no |
| resident | sum | map reads cached | 3 | 376.5 [347, 433] | 393.5 [376, 451] | 402 [349, 445] | 1.045 | no | 1.068 | no | 1.022 | no |
| resident | sum | take wait µs | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sum | take wait µs | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sum | take wait µs | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 1015] | - | no | - | no | - | no |
| resident | sales count | seconds | 1 | 0.0086 [0.0084, 0.0088] | 0.0089 [0.0088, 0.009] | 0.0081 [0.008, 0.0086] | 1.035 | no | 0.942 | no | 0.910 | yes |
| resident | sales count | seconds | 2 | 0.0069 [0.0068, 0.0072] | 0.0074 [0.0073, 0.0075] | 0.0065 [0.0064, 0.007] | 1.072 | yes | 0.942 | no | 0.878 | yes |
| resident | sales count | seconds | 3 | 0.0065 [0.0064, 0.0067] | 0.0071 [0.0068, 0.0072] | 0.0062 [0.0059, 0.007] | 1.092 | yes | 0.954 | no | 0.873 | no |
| resident | sales count | shards' cpu ms | 1 | 11.07 [10.92, 11.31] | 11.52 [11.44, 11.69] | 10.43 [10.35, 11.38] | 1.041 | yes | 0.942 | no | 0.905 | yes |
| resident | sales count | shards' cpu ms | 2 | 9.09 [8.86, 9.24] | 9.615 [9.57, 9.69] | 8.44 [8.31, 9.19] | 1.058 | yes | 0.928 | no | 0.878 | yes |
| resident | sales count | shards' cpu ms | 3 | 8.545 [8.41, 8.68] | 9.145 [8.91, 9.28] | 8.04 [7.67, 9.14] | 1.070 | yes | 0.941 | no | 0.879 | no |
| resident | sales count | shards' run-queue ms | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0.01] | - | no | - | no | - | no |
| resident | sales count | shards' run-queue ms | 2 | 0 [0, 0.01] | 0 [0, 0.01] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | shards' run-queue ms | 3 | 0 [0, 0.01] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | shards' minor faults | 1 | 1 [1, 17] | 0 [0, 0] | 0 [0, 0] | 0.000 | yes | 0.000 | yes | - | no |
| resident | sales count | shards' minor faults | 2 | 0 [0, 0] | 0 [0, 22] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | shards' minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | process minor faults | 1 | 10.5 [1, 29] | 0 [0, 0] | 0 [0, 0] | 0.000 | yes | 0.000 | yes | - | no |
| resident | sales count | process minor faults | 2 | 0 [0, 0] | 0 [0, 22] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | process minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | process system ms | 1 | 0 [0, 1.48] | 0.505 [0, 1.71] | 0.555 [0, 2.2] | - | no | - | no | 1.099 | no |
| resident | sales count | process system ms | 2 | 0 [0, 2.61] | 0.155 [0, 1.79] | 0.29 [0, 1.67] | - | no | - | no | 1.871 | no |
| resident | sales count | process system ms | 3 | 0 [0, 1.23] | 0.085 [0, 3] | 0 [0, 0.84] | - | no | - | no | 0.000 | no |
| resident | sales count | merge cpu ms | 1 | 5.27 [5.2, 5.49] | 5.375 [5.34, 5.4] | 4.485 [4.46, 5.35] | 1.020 | no | 0.851 | no | 0.834 | no |
| resident | sales count | merge cpu ms | 2 | 5.3 [5.18, 5.44] | 5.365 [5.34, 5.39] | 4.475 [4.44, 4.69] | 1.012 | no | 0.844 | yes | 0.834 | yes |
| resident | sales count | merge cpu ms | 3 | 5.37 [5.28, 5.44] | 5.36 [5.33, 5.45] | 4.52 [4.44, 4.62] | 0.998 | no | 0.842 | yes | 0.843 | yes |
| resident | sales count | map reads | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | map reads | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | map reads | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | map reads cached | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | map reads cached | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | map reads cached | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | take wait µs | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | take wait µs | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales count | take wait µs | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | seconds | 1 | 0.01755 [0.0172, 0.0179] | 0.01925 [0.0188, 0.0194] | 0.01875 [0.0185, 0.0211] | 1.097 | yes | 1.068 | yes | 0.974 | no |
| resident | sales sum | seconds | 2 | 0.0167 [0.0165, 0.0169] | 0.01825 [0.0176, 0.019] | 0.018 [0.0175, 0.022] | 1.093 | yes | 1.078 | yes | 0.986 | no |
| resident | sales sum | seconds | 3 | 0.0164 [0.0157, 0.0168] | 0.01785 [0.0175, 0.0185] | 0.0176 [0.0173, 0.022] | 1.088 | yes | 1.073 | yes | 0.986 | no |
| resident | sales sum | shards' cpu ms | 1 | 22.51 [22.2, 22.93] | 24.62 [24.2, 24.83] | 23.95 [23.61, 27.2] | 1.094 | yes | 1.064 | yes | 0.973 | no |
| resident | sales sum | shards' cpu ms | 2 | 21.54 [21.22, 21.8] | 23.32 [22.73, 24.44] | 23.02 [22.44, 29.09] | 1.083 | yes | 1.069 | yes | 0.987 | no |
| resident | sales sum | shards' cpu ms | 3 | 21.03 [20.31, 21.45] | 22.84 [22.53, 23.77] | 22.55 [22.13, 28.99] | 1.086 | yes | 1.072 | yes | 0.987 | no |
| resident | sales sum | shards' run-queue ms | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0.01] | - | no | - | no | - | no |
| resident | sales sum | shards' run-queue ms | 2 | 0 [0, 0.01] | 0 [0, 0] | 0 [0, 0.04] | - | no | - | no | - | no |
| resident | sales sum | shards' run-queue ms | 3 | 0 [0, 0.01] | 0 [0, 0.01] | 0 [0, 0.01] | - | no | - | no | - | no |
| resident | sales sum | shards' minor faults | 1 | 4.5 [0, 128] | 13 [0, 128] | 69.5 [0, 128] | 2.889 | no | 15.444 | no | 5.346 | no |
| resident | sales sum | shards' minor faults | 2 | 0 [0, 4] | 0 [0, 0] | 0 [0, 4] | - | no | - | no | - | no |
| resident | sales sum | shards' minor faults | 3 | 0 [0, 1] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | process minor faults | 1 | 4.5 [0, 128] | 13 [0, 128] | 69.5 [0, 128] | 2.889 | no | 15.444 | no | 5.346 | no |
| resident | sales sum | process minor faults | 2 | 0 [0, 4] | 0 [0, 0] | 0 [0, 4] | - | no | - | no | - | no |
| resident | sales sum | process minor faults | 3 | 0 [0, 1] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | process system ms | 1 | 0 [0, 3.95] | 1.005 [0, 4.83] | 0.885 [0, 4.39] | - | no | - | no | 0.881 | no |
| resident | sales sum | process system ms | 2 | 0.4 [0, 2.44] | 0.84 [0, 6] | 1.51 [0.23, 3.6] | 2.100 | no | 3.775 | no | 1.798 | no |
| resident | sales sum | process system ms | 3 | 0.575 [0, 2.71] | 1.86 [0, 3.94] | 1.81 [0, 4.68] | 3.235 | no | 3.148 | no | 0.973 | no |
| resident | sales sum | merge cpu ms | 1 | 7.37 [7.29, 7.62] | 7.39 [7.37, 7.45] | 7.105 [7.04, 7.29] | 1.003 | no | 0.964 | no | 0.961 | yes |
| resident | sales sum | merge cpu ms | 2 | 7.365 [7.26, 7.45] | 7.38 [7.3, 7.43] | 7.08 [7.01, 7.76] | 1.002 | no | 0.961 | no | 0.959 | no |
| resident | sales sum | merge cpu ms | 3 | 7.325 [7.26, 7.44] | 7.38 [7.33, 7.46] | 7.085 [6.99, 7.58] | 1.008 | no | 0.967 | no | 0.960 | no |
| resident | sales sum | map reads | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | map reads | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | map reads | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | map reads cached | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | map reads cached | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | map reads cached | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | take wait µs | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | take wait µs | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| resident | sales sum | take wait µs | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | rows | seconds | 1 | 0.5867 [0.5791, 0.5984] | 0.565 [0.5606, 0.5723] | 0.5685 [0.5624, 0.5733] | 0.963 | yes | 0.969 | yes | 1.006 | no |
| archived | rows | seconds | 2 | 0.6223 [0.6124, 0.6303] | 0.6039 [0.5982, 0.6098] | 0.6058 [0.5994, 0.6132] | 0.970 | yes | 0.973 | no | 1.003 | no |
| archived | rows | seconds | 3 | 0.6208 [0.6133, 0.6277] | 0.6028 [0.5976, 0.6091] | 0.6035 [0.5977, 0.6098] | 0.971 | yes | 0.972 | yes | 1.001 | no |
| archived | rows | shards' cpu ms | 1 | 271.9 [265.2, 282.5] | 277.4 [272.8, 289.5] | 274.4 [268.6, 285.6] | 1.020 | no | 1.009 | no | 0.989 | no |
| archived | rows | shards' cpu ms | 2 | 273.8 [267.8, 284.3] | 279.2 [273.9, 292.1] | 276.4 [270.7, 287.7] | 1.020 | no | 1.009 | no | 0.990 | no |
| archived | rows | shards' cpu ms | 3 | 270.8 [267.3, 274.6] | 279 [273.7, 291.1] | 276 [269.7, 288.1] | 1.031 | no | 1.019 | no | 0.989 | no |
| archived | rows | shards' run-queue ms | 1 | 0.03 [0.02, 0.04] | 0.02 [0.01, 0.06] | 0.02 [0.01, 0.04] | 0.667 | no | 0.667 | no | 1.000 | no |
| archived | rows | shards' run-queue ms | 2 | 0.03 [0.02, 0.07] | 0.03 [0.01, 0.05] | 0.02 [0.01, 0.06] | 1.000 | no | 0.667 | no | 0.667 | no |
| archived | rows | shards' run-queue ms | 3 | 0.025 [0.01, 0.04] | 0.02 [0.01, 0.04] | 0.02 [0.01, 0.04] | 0.800 | no | 0.800 | no | 1.000 | no |
| archived | rows | shards' minor faults | 1 | 0 [0, 43] | 0 [0, 50] | 4.5 [0, 34] | - | no | - | no | - | no |
| archived | rows | shards' minor faults | 2 | 0 [0, 0] | 0 [0, 34] | 0 [0, 14] | - | no | - | no | - | no |
| archived | rows | shards' minor faults | 3 | 0 [0, 0] | 0 [0, 36] | 0 [0, 34] | - | no | - | no | - | no |
| archived | rows | process minor faults | 1 | 1 [1, 66] | 1 [1, 52] | 10.5 [1, 50] | 1.000 | no | 10.500 | no | 10.500 | no |
| archived | rows | process minor faults | 2 | 2 [2, 35] | 2 [2, 36] | 2 [2, 16] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | process minor faults | 3 | 2 [2, 3] | 2 [2, 38] | 4.5 [2, 36] | 1.000 | no | 2.250 | no | 2.250 | no |
| archived | rows | process system ms | 1 | 49.69 [34.33, 68.42] | 53.56 [45.27, 62.17] | 52.23 [45.83, 68.98] | 1.078 | no | 1.051 | no | 0.975 | no |
| archived | rows | process system ms | 2 | 57.81 [47.88, 70.89] | 58.43 [35.11, 67.56] | 58.76 [41.7, 75.47] | 1.011 | no | 1.016 | no | 1.006 | no |
| archived | rows | process system ms | 3 | 55.83 [49.03, 72.34] | 58.86 [47.61, 68.6] | 55.54 [45.23, 69.24] | 1.054 | no | 0.995 | no | 0.944 | no |
| archived | rows | merge cpu ms | 1 | 164 [163.2, 164.4] | 168.2 [167.1, 170.3] | 164.7 [163.9, 166] | 1.026 | yes | 1.004 | no | 0.979 | yes |
| archived | rows | merge cpu ms | 2 | 163.8 [162.6, 164.4] | 167.9 [166.4, 169.3] | 164.4 [163.7, 166.6] | 1.025 | yes | 1.003 | no | 0.979 | no |
| archived | rows | merge cpu ms | 3 | 163.6 [162.7, 164.4] | 167.9 [166.7, 169.1] | 164.3 [163.3, 166.5] | 1.026 | yes | 1.004 | no | 0.978 | yes |
| archived | rows | map reads | 1 | 399 [399, 399] | 399 [399, 399] | 399 [399, 399] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | map reads | 2 | 399 [399, 399] | 399 [399, 399] | 399 [399, 399] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | map reads | 3 | 399 [399, 399] | 399 [399, 399] | 399 [399, 399] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | map reads cached | 1 | 24 [24, 24] | 24 [24, 24] | 24 [24, 24] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | map reads cached | 2 | 24 [24, 24] | 24 [24, 24] | 24 [24, 24] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | map reads cached | 3 | 24 [24, 24] | 24 [24, 24] | 24 [24, 24] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | rows | take wait µs | 1 | 9.003e+05 [8.89e+05, 9.207e+05] | 8.512e+05 [8.348e+05, 8.605e+05] | 8.608e+05 [8.49e+05, 8.694e+05] | 0.945 | yes | 0.956 | yes | 1.011 | no |
| archived | rows | take wait µs | 2 | 9.782e+05 [9.598e+05, 9.976e+05] | 9.292e+05 [9.196e+05, 9.397e+05] | 9.359e+05 [9.25e+05, 9.499e+05] | 0.950 | yes | 0.957 | yes | 1.007 | no |
| archived | rows | take wait µs | 3 | 9.757e+05 [9.619e+05, 9.926e+05] | 9.304e+05 [9.185e+05, 9.385e+05] | 9.33e+05 [9.214e+05, 9.463e+05] | 0.954 | yes | 0.956 | yes | 1.003 | no |
| archived | count | seconds | 1 | 0.1268 [0.1249, 0.128] | 0.1293 [0.1275, 0.1321] | 0.1253 [0.124, 0.1272] | 1.021 | no | 0.989 | no | 0.969 | yes |
| archived | count | seconds | 2 | 0.1189 [0.1158, 0.12] | 0.1155 [0.1141, 0.1174] | 0.1138 [0.1128, 0.1151] | 0.972 | no | 0.957 | yes | 0.985 | no |
| archived | count | seconds | 3 | 0.1188 [0.1156, 0.1198] | 0.1154 [0.1121, 0.1185] | 0.1134 [0.1108, 0.1147] | 0.971 | no | 0.955 | yes | 0.983 | no |
| archived | count | shards' cpu ms | 1 | 107.8 [106.5, 114.5] | 128.1 [126.7, 132.5] | 112.3 [110.2, 115.9] | 1.188 | yes | 1.041 | no | 0.877 | yes |
| archived | count | shards' cpu ms | 2 | 104.6 [103.2, 110.1] | 124.3 [122.4, 127.6] | 107.8 [107.3, 109.7] | 1.189 | yes | 1.031 | no | 0.867 | yes |
| archived | count | shards' cpu ms | 3 | 104.5 [103.3, 110.3] | 125 [123.2, 126.9] | 107.4 [106.1, 109.6] | 1.197 | yes | 1.028 | no | 0.859 | yes |
| archived | count | shards' run-queue ms | 1 | 0.01 [0, 0.03] | 0.01 [0, 0.03] | 0.01 [0, 0.07] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | count | shards' run-queue ms | 2 | 0.01 [0, 0.02] | 0.01 [0, 0.03] | 0.015 [0, 0.04] | 1.000 | no | 1.500 | no | 1.500 | no |
| archived | count | shards' run-queue ms | 3 | 0 [0, 0.04] | 0.015 [0, 0.03] | 0.01 [0, 0.04] | - | no | - | no | 0.667 | no |
| archived | count | shards' minor faults | 1 | 1036 [14, 2045] | 1543 [546, 3765] | 1372 [111, 3265] | 1.489 | no | 1.325 | no | 0.890 | no |
| archived | count | shards' minor faults | 2 | 0 [0, 0] | 0 [0, 517] | 0 [0, 901] | - | no | - | no | - | no |
| archived | count | shards' minor faults | 3 | 0 [0, 0] | 0 [0, 756] | 0 [0, 11] | - | no | - | no | - | no |
| archived | count | process minor faults | 1 | 1036 [14, 2045] | 1543 [546, 3765] | 1372 [111, 3265] | 1.489 | no | 1.325 | no | 0.890 | no |
| archived | count | process minor faults | 2 | 0 [0, 0] | 0 [0, 517] | 0 [0, 901] | - | no | - | no | - | no |
| archived | count | process minor faults | 3 | 0 [0, 0] | 0 [0, 756] | 0 [0, 11] | - | no | - | no | - | no |
| archived | count | process system ms | 1 | 6.98 [0.95, 11.58] | 10.03 [0.24, 20.66] | 7.875 [4.82, 19.8] | 1.437 | no | 1.128 | no | 0.785 | no |
| archived | count | process system ms | 2 | 2.915 [0.54, 7.85] | 3.155 [0, 7] | 4.85 [0.84, 7.47] | 1.082 | no | 1.664 | no | 1.537 | no |
| archived | count | process system ms | 3 | 3.73 [0, 6.73] | 2.34 [0, 6.94] | 3.295 [1.16, 8.81] | 0.627 | no | 0.883 | no | 1.408 | no |
| archived | count | merge cpu ms | 1 | 94.09 [92.36, 100.8] | 110.8 [109.9, 115.1] | 98.81 [96.49, 102.7] | 1.177 | yes | 1.050 | no | 0.892 | yes |
| archived | count | merge cpu ms | 2 | 91.34 [89.95, 97.02] | 107.9 [105.8, 111.2] | 94.87 [94.11, 96.5] | 1.181 | yes | 1.039 | no | 0.880 | yes |
| archived | count | merge cpu ms | 3 | 91.2 [89.99, 96.91] | 108.4 [106.7, 111] | 94.44 [93.03, 96.66] | 1.189 | yes | 1.036 | no | 0.871 | yes |
| archived | count | map reads | 1 | 183 [183, 183] | 176 [176, 176] | 176 [176, 176] | 0.962 | yes | 0.962 | yes | 1.000 | no |
| archived | count | map reads | 2 | 183 [183, 183] | 176 [176, 176] | 176 [176, 176] | 0.962 | yes | 0.962 | yes | 1.000 | no |
| archived | count | map reads | 3 | 183 [183, 183] | 176 [176, 176] | 176 [176, 176] | 0.962 | yes | 0.962 | yes | 1.000 | no |
| archived | count | map reads cached | 1 | 29 [29, 29] | 20 [20, 20] | 20 [20, 20] | 0.690 | yes | 0.690 | yes | 1.000 | no |
| archived | count | map reads cached | 2 | 29 [29, 29] | 20 [20, 20] | 20 [20, 20] | 0.690 | yes | 0.690 | yes | 1.000 | no |
| archived | count | map reads cached | 3 | 29 [29, 29] | 20 [20, 20] | 20 [20, 20] | 0.690 | yes | 0.690 | yes | 1.000 | no |
| archived | count | take wait µs | 1 | 7.342e+04 [6.562e+04, 7.536e+04] | 4.527e+04 [3.756e+04, 4.721e+04] | 5.981e+04 [5.521e+04, 6.386e+04] | 0.617 | yes | 0.815 | yes | 1.321 | yes |
| archived | count | take wait µs | 2 | 6.491e+04 [5.817e+04, 6.806e+04] | 3.308e+04 [2.932e+04, 3.602e+04] | 5.162e+04 [4.758e+04, 5.397e+04] | 0.510 | yes | 0.795 | yes | 1.560 | yes |
| archived | count | take wait µs | 3 | 6.502e+04 [5.858e+04, 6.734e+04] | 3.179e+04 [2.777e+04, 3.691e+04] | 5.133e+04 [4.702e+04, 5.324e+04] | 0.489 | yes | 0.789 | yes | 1.614 | yes |
| archived | sum | seconds | 1 | 0.4147 [0.3965, 0.4334] | 0.4014 [0.3882, 0.4381] | 0.4 [0.3823, 0.4207] | 0.968 | no | 0.964 | no | 0.996 | no |
| archived | sum | seconds | 2 | 0.4282 [0.3893, 0.4498] | 0.4122 [0.3969, 0.4379] | 0.4113 [0.3954, 0.438] | 0.963 | no | 0.961 | no | 0.998 | no |
| archived | sum | seconds | 3 | 0.4235 [0.4034, 0.4454] | 0.4124 [0.4007, 0.4407] | 0.4054 [0.386, 0.445] | 0.974 | no | 0.957 | no | 0.983 | no |
| archived | sum | shards' cpu ms | 1 | 180.8 [177.2, 183.7] | 193.4 [190.4, 198] | 189.8 [186.5, 191.8] | 1.070 | yes | 1.050 | yes | 0.981 | no |
| archived | sum | shards' cpu ms | 2 | 179.8 [169.9, 184.7] | 192.6 [188.9, 194.8] | 187.9 [178.7, 191.3] | 1.071 | yes | 1.045 | no | 0.976 | no |
| archived | sum | shards' cpu ms | 3 | 172.7 [170, 180.2] | 186.1 [180.8, 194] | 180 [176.2, 190.6] | 1.078 | yes | 1.042 | no | 0.967 | no |
| archived | sum | shards' run-queue ms | 1 | 0.01 [0, 0.02] | 0.02 [0, 0.03] | 0.01 [0, 0.03] | 2.000 | no | 1.000 | no | 0.500 | no |
| archived | sum | shards' run-queue ms | 2 | 0 [0, 0.21] | 0.01 [0, 0.03] | 0.01 [0, 0.06] | - | no | - | no | 1.000 | no |
| archived | sum | shards' run-queue ms | 3 | 0 [0, 0.06] | 0 [0, 0.03] | 0 [0, 0.03] | - | no | - | no | - | no |
| archived | sum | shards' minor faults | 1 | 182 [0, 1488] | 350.5 [1, 721] | 403 [0, 1455] | 1.926 | no | 2.214 | no | 1.150 | no |
| archived | sum | shards' minor faults | 2 | 0 [0, 259] | 0 [0, 21] | 0 [0, 59] | - | no | - | no | - | no |
| archived | sum | shards' minor faults | 3 | 0 [0, 60] | 0 [0, 0] | 0 [0, 3] | - | no | - | no | - | no |
| archived | sum | process minor faults | 1 | 182 [0, 1488] | 350.5 [1, 721] | 403 [0, 1455] | 1.926 | no | 2.214 | no | 1.150 | no |
| archived | sum | process minor faults | 2 | 0 [0, 259] | 0 [0, 21] | 0 [0, 59] | - | no | - | no | - | no |
| archived | sum | process minor faults | 3 | 0 [0, 60] | 0 [0, 0] | 0 [0, 3] | - | no | - | no | - | no |
| archived | sum | process system ms | 1 | 6.5 [1.9, 10.3] | 8.74 [0, 14.35] | 8.855 [4.59, 18.54] | 1.345 | no | 1.362 | no | 1.013 | no |
| archived | sum | process system ms | 2 | 3.73 [0, 14.51] | 9.59 [2.17, 16.52] | 9.94 [3.26, 14.59] | 2.571 | no | 2.665 | no | 1.036 | no |
| archived | sum | process system ms | 3 | 5.045 [0.46, 9.53] | 10.27 [5.44, 18.64] | 7.88 [1.41, 17.5] | 2.036 | no | 1.562 | no | 0.767 | no |
| archived | sum | merge cpu ms | 1 | 152.9 [150.7, 155.9] | 158.6 [155.4, 163.1] | 155.2 [152.9, 157.2] | 1.038 | no | 1.015 | no | 0.978 | no |
| archived | sum | merge cpu ms | 2 | 152.8 [151.7, 156.8] | 157.8 [156.2, 159.8] | 154.7 [153, 156.7] | 1.033 | no | 1.012 | no | 0.980 | no |
| archived | sum | merge cpu ms | 3 | 152.9 [150.8, 156] | 158.2 [156.2, 162.4] | 154.9 [152.8, 156.3] | 1.035 | yes | 1.013 | no | 0.979 | no |
| archived | sum | map reads | 1 | 183 [183, 183] | 183 [183, 183] | 183 [183, 183] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | map reads | 2 | 183 [183, 183] | 183 [183, 183] | 183 [183, 183] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | map reads | 3 | 183 [183, 183] | 183 [183, 183] | 183 [183, 183] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | map reads cached | 1 | 29 [29, 29] | 29 [29, 29] | 29 [29, 29] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | map reads cached | 2 | 29 [29, 29] | 29 [29, 29] | 29 [29, 29] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | map reads cached | 3 | 29 [29, 29] | 29 [29, 29] | 29 [29, 29] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sum | take wait µs | 1 | 4.224e+05 [4.053e+05, 4.617e+05] | 3.95e+05 [3.819e+05, 4.412e+05] | 3.932e+05 [3.752e+05, 4.178e+05] | 0.935 | no | 0.931 | no | 0.995 | no |
| archived | sum | take wait µs | 2 | 4.492e+05 [3.88e+05, 4.806e+05] | 4.105e+05 [3.743e+05, 4.363e+05] | 4.102e+05 [3.84e+05, 4.507e+05] | 0.914 | no | 0.913 | no | 0.999 | no |
| archived | sum | take wait µs | 3 | 4.357e+05 [4.082e+05, 4.621e+05] | 4.054e+05 [3.987e+05, 4.377e+05] | 3.999e+05 [3.632e+05, 4.552e+05] | 0.930 | no | 0.918 | no | 0.987 | no |
| archived | sales count | seconds | 1 | 0.0172 [0.0145, 0.0188] | 0.01005 [0.0098, 0.0106] | 0.00965 [0.0088, 0.0111] | 0.584 | yes | 0.561 | yes | 0.960 | no |
| archived | sales count | seconds | 2 | 0.01955 [0.0182, 0.0205] | 0.01165 [0.0097, 0.0127] | 0.0121 [0.0103, 0.013] | 0.596 | yes | 0.619 | yes | 1.039 | no |
| archived | sales count | seconds | 3 | 0.01905 [0.0182, 0.0195] | 0.01165 [0.0113, 0.0127] | 0.012 [0.0108, 0.0127] | 0.612 | yes | 0.630 | yes | 1.030 | no |
| archived | sales count | shards' cpu ms | 1 | 12.89 [12.71, 13.63] | 12.34 [5.88, 12.82] | 10.79 [10.64, 11] | 0.957 | no | 0.837 | yes | 0.875 | no |
| archived | sales count | shards' cpu ms | 2 | 12.76 [6.47, 13.43] | 12.09 [11.78, 12.5] | 10.51 [10.28, 10.73] | 0.947 | no | 0.824 | no | 0.869 | yes |
| archived | sales count | shards' cpu ms | 3 | 12.7 [12.39, 13.33] | 12.06 [0.87, 12.62] | 10.52 [10.19, 10.69] | 0.950 | no | 0.828 | yes | 0.872 | no |
| archived | sales count | shards' run-queue ms | 1 | 0 [0, 0.01] | 0 [0, 0] | 0 [0, 0.01] | - | no | - | no | - | no |
| archived | sales count | shards' run-queue ms | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0.03] | - | no | - | no | - | no |
| archived | sales count | shards' run-queue ms | 3 | 0 [0, 0] | 0 [0, 0.01] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales count | shards' minor faults | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales count | shards' minor faults | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales count | shards' minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales count | process minor faults | 1 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales count | process minor faults | 2 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales count | process minor faults | 3 | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales count | process system ms | 1 | 0.455 [0, 2.21] | 0.215 [0, 1.6] | 0.805 [0, 1.41] | 0.473 | no | 1.769 | no | 3.744 | no |
| archived | sales count | process system ms | 2 | 0.28 [0, 2.28] | 0.25 [0, 2.42] | 0.055 [0, 2.46] | 0.893 | no | 0.196 | no | 0.220 | no |
| archived | sales count | process system ms | 3 | 0.24 [0, 2.57] | 0.79 [0, 2.54] | 0.245 [0, 2.19] | 3.292 | no | 1.021 | no | 0.310 | no |
| archived | sales count | merge cpu ms | 1 | 10.61 [10.44, 11.2] | 10.5 [10.33, 10.88] | 9.145 [9.08, 9.33] | 0.989 | no | 0.862 | yes | 0.871 | yes |
| archived | sales count | merge cpu ms | 2 | 10.41 [10.36, 10.95] | 10.19 [10.01, 10.58] | 8.8 [8.64, 8.97] | 0.978 | no | 0.845 | yes | 0.864 | yes |
| archived | sales count | merge cpu ms | 3 | 10.41 [10.29, 11.04] | 10.14 [10.01, 10.62] | 8.83 [8.59, 9.01] | 0.974 | no | 0.848 | yes | 0.871 | yes |
| archived | sales count | map reads | 1 | 30 [30, 30] | 19 [19, 19] | 19 [19, 19] | 0.633 | yes | 0.633 | yes | 1.000 | no |
| archived | sales count | map reads | 2 | 30 [30, 30] | 19 [19, 19] | 19 [19, 19] | 0.633 | yes | 0.633 | yes | 1.000 | no |
| archived | sales count | map reads | 3 | 30 [30, 30] | 19 [19, 19] | 19 [19, 19] | 0.633 | yes | 0.633 | yes | 1.000 | no |
| archived | sales count | map reads cached | 1 | 31 [31, 31] | 26 [26, 26] | 26 [26, 26] | 0.839 | yes | 0.839 | yes | 1.000 | no |
| archived | sales count | map reads cached | 2 | 31 [31, 31] | 26 [26, 26] | 26 [26, 26] | 0.839 | yes | 0.839 | yes | 1.000 | no |
| archived | sales count | map reads cached | 3 | 31 [31, 31] | 26 [26, 26] | 26 [26, 26] | 0.839 | yes | 0.839 | yes | 1.000 | no |
| archived | sales count | take wait µs | 1 | 1.236e+04 [7825, 1.536e+04] | 0 [0, 848] | 1117 [0, 2921] | 0.000 | yes | 0.090 | yes | - | no |
| archived | sales count | take wait µs | 2 | 1.626e+04 [1.491e+04, 1.757e+04] | 3335 [315, 6172] | 6846 [3313, 7978] | 0.205 | yes | 0.421 | yes | 2.053 | no |
| archived | sales count | take wait µs | 3 | 1.556e+04 [1.477e+04, 1.636e+04] | 3806 [2248, 5752] | 6708 [4656, 7496] | 0.245 | yes | 0.431 | yes | 1.762 | no |
| archived | sales sum | seconds | 1 | 0.1667 [0.1622, 0.1767] | 0.1639 [0.1565, 0.1749] | 0.1645 [0.1591, 0.1727] | 0.983 | no | 0.987 | no | 1.004 | no |
| archived | sales sum | seconds | 2 | 0.152 [0.1475, 0.1597] | 0.1479 [0.1431, 0.1587] | 0.1497 [0.1411, 0.1606] | 0.973 | no | 0.985 | no | 1.013 | no |
| archived | sales sum | seconds | 3 | 0.1572 [0.1484, 0.1635] | 0.1482 [0.1435, 0.1531] | 0.1502 [0.1423, 0.1598] | 0.943 | no | 0.956 | no | 1.013 | no |
| archived | sales sum | shards' cpu ms | 1 | 24.22 [23.38, 24.99] | 24.76 [14.81, 25.34] | 24.27 [14.93, 25.27] | 1.022 | no | 1.002 | no | 0.980 | no |
| archived | sales sum | shards' cpu ms | 2 | 24.17 [23.37, 24.74] | 24.38 [23.85, 25.32] | 24.21 [23.42, 24.81] | 1.009 | no | 1.002 | no | 0.993 | no |
| archived | sales sum | shards' cpu ms | 3 | 24.05 [23.59, 24.9] | 24.79 [23.65, 25.56] | 24.12 [23.6, 24.97] | 1.031 | no | 1.003 | no | 0.973 | no |
| archived | sales sum | shards' run-queue ms | 1 | 0 [0, 0.03] | 0 [0, 0.01] | 0 [0, 0.01] | - | no | - | no | - | no |
| archived | sales sum | shards' run-queue ms | 2 | 0 [0, 0.02] | 0 [0, 0.02] | 0 [0, 0.02] | - | no | - | no | - | no |
| archived | sales sum | shards' run-queue ms | 3 | 0 [0, 0.01] | 0 [0, 0.02] | 0 [0, 0.02] | - | no | - | no | - | no |
| archived | sales sum | shards' minor faults | 1 | 4.5 [0, 88] | 24.5 [0, 326] | 69 [0, 375] | 5.444 | no | 15.333 | no | 2.816 | no |
| archived | sales sum | shards' minor faults | 2 | 0 [0, 69] | 0 [0, 49] | 0 [0, 26] | - | no | - | no | - | no |
| archived | sales sum | shards' minor faults | 3 | 0 [0, 0] | 0 [0, 69] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales sum | process minor faults | 1 | 4.5 [0, 88] | 24.5 [0, 326] | 69 [0, 375] | 5.444 | no | 15.333 | no | 2.816 | no |
| archived | sales sum | process minor faults | 2 | 0 [0, 69] | 0 [0, 49] | 0 [0, 26] | - | no | - | no | - | no |
| archived | sales sum | process minor faults | 3 | 0 [0, 0] | 0 [0, 69] | 0 [0, 0] | - | no | - | no | - | no |
| archived | sales sum | process system ms | 1 | 3.515 [0, 6.38] | 3.76 [1.88, 8.96] | 2.525 [0, 5.14] | 1.070 | no | 0.718 | no | 0.672 | no |
| archived | sales sum | process system ms | 2 | 3.325 [0, 6.33] | 2.885 [0, 7.92] | 2.925 [0.03, 6.65] | 0.868 | no | 0.880 | no | 1.014 | no |
| archived | sales sum | process system ms | 3 | 0.8 [0, 4.62] | 4.31 [1.77, 7.44] | 3.045 [0, 8.54] | 5.388 | no | 3.806 | no | 0.706 | no |
| archived | sales sum | merge cpu ms | 1 | 17.84 [17.49, 18.66] | 17.71 [17.35, 18.18] | 17.38 [16.86, 17.7] | 0.992 | no | 0.974 | no | 0.981 | no |
| archived | sales sum | merge cpu ms | 2 | 17.93 [17.36, 18.25] | 17.58 [16.96, 18.23] | 17.23 [16.88, 17.88] | 0.980 | no | 0.961 | no | 0.980 | no |
| archived | sales sum | merge cpu ms | 3 | 17.91 [17.42, 18.6] | 17.77 [16.84, 18.13] | 17.25 [16.7, 17.88] | 0.992 | no | 0.963 | no | 0.971 | no |
| archived | sales sum | map reads | 1 | 30 [30, 30] | 30 [30, 30] | 30 [30, 30] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | map reads | 2 | 30 [30, 30] | 30 [30, 30] | 30 [30, 30] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | map reads | 3 | 30 [30, 30] | 30 [30, 30] | 30 [30, 30] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | map reads cached | 1 | 31 [31, 31] | 31 [31, 31] | 31 [31, 31] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | map reads cached | 2 | 31 [31, 31] | 31 [31, 31] | 31 [31, 31] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | map reads cached | 3 | 31 [31, 31] | 31 [31, 31] | 31 [31, 31] | 1.000 | no | 1.000 | no | 1.000 | no |
| archived | sales sum | take wait µs | 1 | 2.084e+05 [1.998e+05, 2.247e+05] | 2.034e+05 [1.931e+05, 2.216e+05] | 2.059e+05 [1.967e+05, 2.189e+05] | 0.976 | no | 0.988 | no | 1.012 | no |
| archived | sales sum | take wait µs | 2 | 1.895e+05 [1.815e+05, 2.011e+05] | 1.819e+05 [1.766e+05, 1.993e+05] | 1.867e+05 [1.736e+05, 2.024e+05] | 0.960 | no | 0.985 | no | 1.026 | no |
| archived | sales sum | take wait µs | 3 | 1.951e+05 [1.833e+05, 2.088e+05] | 1.834e+05 [1.761e+05, 1.913e+05] | 1.878e+05 [1.743e+05, 1.996e+05] | 0.940 | no | 0.962 | no | 1.024 | no |

## Which run was each round's slowest

| State | Way | Side | Rounds whose slowest run was the first, second, ... |
| --- | --- | --- | --- |
| resident | rows | A | run 1: 10, run 3: 2 |
| resident | rows | B | run 1: 11, run 3: 1 |
| resident | rows | C | run 1: 10, run 3: 2 |
| resident | count | A | run 1: 7, run 2: 1, run 3: 4 |
| resident | count | B | run 1: 8, run 2: 1, run 3: 3 |
| resident | count | C | run 1: 4, run 2: 5, run 3: 3 |
| resident | sum | A | run 1: 8, run 2: 3, run 3: 1 |
| resident | sum | B | run 1: 8, run 2: 2, run 3: 2 |
| resident | sum | C | run 1: 8, run 3: 4 |
| resident | sales count | A | run 1: 12 |
| resident | sales count | B | run 1: 12 |
| resident | sales count | C | run 1: 12 |
| resident | sales sum | A | run 1: 12 |
| resident | sales sum | B | run 1: 12 |
| resident | sales sum | C | run 1: 11, run 2: 1 |
| archived | rows | A | run 2: 10, run 3: 2 |
| archived | rows | B | run 2: 9, run 3: 3 |
| archived | rows | C | run 2: 11, run 3: 1 |
| archived | count | A | run 1: 12 |
| archived | count | B | run 1: 12 |
| archived | count | C | run 1: 12 |
| archived | sum | A | run 2: 9, run 3: 3 |
| archived | sum | B | run 2: 5, run 3: 7 |
| archived | sum | C | run 2: 10, run 3: 2 |
| archived | sales count | A | run 2: 12 |
| archived | sales count | B | run 2: 5, run 3: 7 |
| archived | sales count | C | run 2: 8, run 3: 4 |
| archived | sales sum | A | run 1: 11, run 3: 1 |
| archived | sales sum | B | run 1: 12 |
| archived | sales sum | C | run 1: 12 |

## The host around each round

| Round | Free 2 MiB blocks before | compact_stall | compact_fail | compact_success | thp_fault_alloc | thp_fault_fallback |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| r1-A.txt | 1113 | 0 | 0 | 0 | 258 | 0 |
| r6-A.txt | 1093 | 0 | 0 | 0 | 235 | 0 |
| r8-A.txt | 1084 | 0 | 0 | 0 | 243 | 0 |
| r10-A.txt | 1092 | 0 | 0 | 0 | 253 | 0 |
| r14-A.txt | 1084 | 0 | 0 | 0 | 244 | 0 |
| r18-A.txt | 1097 | 0 | 0 | 0 | 238 | 0 |
| r19-A.txt | 1098 | 0 | 0 | 0 | 250 | 0 |
| r24-A.txt | 1092 | 0 | 0 | 0 | 231 | 0 |
| r26-A.txt | 1086 | 0 | 0 | 0 | 246 | 0 |
| r28-A.txt | 1096 | 0 | 0 | 0 | 243 | 0 |
| r32-A.txt | 1093 | 0 | 0 | 0 | 240 | 0 |
| r36-A.txt | 1099 | 0 | 0 | 0 | 239 | 0 |
| r2-B.txt | 1097 | 0 | 0 | 0 | 293 | 0 |
| r4-B.txt | 1095 | 0 | 0 | 0 | 283 | 0 |
| r9-B.txt | 1097 | 0 | 0 | 0 | 283 | 0 |
| r12-B.txt | 1089 | 0 | 0 | 0 | 293 | 0 |
| r13-B.txt | 1092 | 0 | 0 | 0 | 297 | 0 |
| r17-B.txt | 1092 | 0 | 0 | 0 | 309 | 0 |
| r20-B.txt | 1099 | 0 | 0 | 0 | 308 | 0 |
| r22-B.txt | 1094 | 0 | 0 | 0 | 286 | 0 |
| r27-B.txt | 1094 | 0 | 0 | 0 | 274 | 0 |
| r30-B.txt | 1094 | 0 | 0 | 0 | 310 | 0 |
| r31-B.txt | 1090 | 0 | 0 | 0 | 301 | 0 |
| r35-B.txt | 1101 | 0 | 0 | 0 | 283 | 0 |
| r3-C.txt | 1095 | 0 | 0 | 0 | 312 | 0 |
| r5-C.txt | 1095 | 0 | 0 | 0 | 285 | 0 |
| r7-C.txt | 1093 | 0 | 0 | 0 | 277 | 0 |
| r11-C.txt | 1094 | 0 | 0 | 0 | 291 | 0 |
| r15-C.txt | 1095 | 0 | 0 | 0 | 264 | 0 |
| r16-C.txt | 1095 | 0 | 0 | 0 | 305 | 0 |
| r21-C.txt | 1092 | 0 | 0 | 0 | 316 | 0 |
| r23-C.txt | 1095 | 0 | 0 | 0 | 287 | 0 |
| r25-C.txt | 1099 | 0 | 0 | 0 | 299 | 0 |
| r29-C.txt | 1094 | 0 | 0 | 0 | 284 | 0 |
| r33-C.txt | 1090 | 0 | 0 | 0 | 286 | 0 |
| r34-C.txt | 1097 | 0 | 0 | 0 | 301 | 0 |
