### Where each side's shards' io_uring workers and blocking threads ran

| Side | Host | Workers' cpus | Blocking threads' cpus |
| --- | --- | --- | --- |
| A | europa | 1, 2, 3, 4, 5, 6 | 1 |
| A | hyperion | 2, 3, 4, 5, 6 | 2 |
| A | titan | 2, 3, 4, 5, 6 | 2 |
| B | europa | 0,16 | 0,16 |
| B | hyperion | 0-1 | 0-1 |
| B | titan | 0-1 | 0-1 |
| C | europa | 7-15,17-31, 7-31 | 7-15,17-31, 7-31 |
| C | hyperion | 1,7, 7 | 1,7, 7 |
| C | titan | 1,7, 7 | 1,7, 7 |

### Every capture

#### big

| Round | Side | shard involuntary switches/s, median europa | shard involuntary switches/s, median hyperion | shard involuntary switches/s, median titan | shard io workers cpu ms/s europa | shard io workers cpu ms/s hyperion | shard io workers cpu ms/s titan | shard run-queue wait ms/s, median europa | shard run-queue wait ms/s, median hyperion | shard run-queue wait ms/s, median titan | shard run-queue wait ms/s, worst europa | shard run-queue wait ms/s, worst hyperion | shard run-queue wait ms/s, worst titan |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 807.4 | 222.9 | 221.9 | 0 | 0 | 0 | 6.708 | 8.855 | 9.258 | 7.203 | 9.648 | 10.29 |
| 2 | B | 12.63 | 9.479 | 11.68 | 0 | 0.003037 | 0 | 0.1641 | 0.8786 | 1.423 | 0.3715 | 1.169 | 1.611 |
| 3 | C | 5.783 | 11.39 | 12.62 | 0 | 0 | 0.003094 | 0.1249 | 0.8635 | 1.454 | 0.2698 | 1.467 | 1.684 |
| 4 | C | 12.26 | 10.22 | 13.21 | 0 | 0.002464 | 0.001458 | 0.1215 | 0.8503 | 1.445 | 0.3187 | 1.26 | 1.703 |
| 5 | B | 9.648 | 15.63 | 10.09 | 0 | 0 | 0.004028 | 0.149 | 0.9402 | 1.526 | 0.2898 | 1.169 | 1.798 |
| 6 | A | 789.4 | 228.7 | 217.6 | 0 | 0 | 0.001644 | 6.554 | 8.816 | 9.228 | 6.901 | 10.32 | 10.43 |
| 7 | A | 787.2 | 236.2 | 241 | 0 | 0 | 0.00146 | 6.654 | 9.225 | 9.517 | 6.762 | 9.821 | 9.848 |
| 8 | B | 13.04 | 10.43 | 8.924 | 0 | 0.00334 | 0.001451 | 0.1463 | 0.8272 | 1.513 | 0.2805 | 1.406 | 1.834 |
| 9 | C | 11.36 | 9.229 | 6.748 | 0 | 0.001207 | 0 | 0.0975 | 0.9115 | 1.478 | 0.2881 | 1.266 | 1.724 |
| 10 | C | 11.8 | 6.523 | 9.862 | 0 | 0.003201 | 0.001506 | 0.1336 | 0.8578 | 1.456 | 0.2245 | 1.282 | 1.72 |
| 11 | B | 12.84 | 8.561 | 9.475 | 0 | 0.001122 | 0.001512 | 0.1461 | 0.9154 | 1.415 | 0.4097 | 1.229 | 1.79 |
| 12 | A | 792.5 | 225.4 | 210.3 | 0 | 0 | 0 | 6.595 | 8.871 | 9.703 | 6.77 | 10.16 | 10.3 |

#### cell

| Round | Side | shard involuntary switches/s, median europa | shard involuntary switches/s, median hyperion | shard involuntary switches/s, median titan | shard io workers cpu ms/s europa | shard io workers cpu ms/s hyperion | shard io workers cpu ms/s titan | shard run-queue wait ms/s, median europa | shard run-queue wait ms/s, median hyperion | shard run-queue wait ms/s, median titan | shard run-queue wait ms/s, worst europa | shard run-queue wait ms/s, worst hyperion | shard run-queue wait ms/s, worst titan |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 1263 | 250 | 253.9 | 0 | 0 | 0 | 10.41 | 11.19 | 11.15 | 10.67 | 12.28 | 11.88 |
| 2 | B | 22.04 | 20.21 | 20.04 | 0 | 0 | 0 | 0.1933 | 0.8228 | 1.255 | 0.8288 | 1.413 | 1.593 |
| 3 | C | 15.91 | 21.94 | 15.87 | 0 | 0 | 0 | 0.1675 | 1.006 | 1.346 | 0.2339 | 1.15 | 1.848 |
| 4 | C | 6.984 | 24.57 | 33.32 | 0 | 0 | 0 | 0.1822 | 0.9658 | 1.452 | 0.3644 | 1.342 | 1.964 |
| 5 | B | 21.51 | 20.44 | 29.33 | 0 | 0 | 0 | 0.2267 | 0.9344 | 1.326 | 0.4323 | 1.521 | 1.702 |
| 6 | A | 1266 | 261.4 | 276.4 | 0 | 0 | 0 | 10.46 | 10.9 | 12.01 | 10.72 | 11.65 | 12.38 |
| 7 | A | 1270 | 263.7 | 256.4 | 0 | 0 | 0 | 10.57 | 10.87 | 11.12 | 10.79 | 11.78 | 11.86 |
| 8 | B | 9.427 | 25.09 | 36.57 | 0 | 0 | 0 | 0.162 | 0.8917 | 1.417 | 0.4417 | 1.201 | 2.06 |
| 9 | C | 9.603 | 17.47 | 18.87 | 0 | 0 | 0 | 0.1974 | 0.814 | 1.302 | 0.2473 | 1.211 | 1.748 |
| 10 | C | 13.27 | 28.64 | 25.34 | 0 | 0 | 0 | 0.1873 | 0.952 | 1.388 | 0.3922 | 1.398 | 1.84 |
| 11 | B | 14.37 | 16.85 | 26.61 | 0 | 0 | 0 | 0.2476 | 0.926 | 1.397 | 0.7522 | 1.488 | 1.675 |
| 12 | A | 1252 | 280.5 | 278.3 | 0 | 0 | 0 | 10.18 | 11.85 | 11.86 | 10.47 | 12.24 | 12.39 |

#### mixed

| Round | Side | shard involuntary switches/s, median europa | shard involuntary switches/s, median hyperion | shard involuntary switches/s, median titan | shard io workers cpu ms/s europa | shard io workers cpu ms/s hyperion | shard io workers cpu ms/s titan | shard run-queue wait ms/s, median europa | shard run-queue wait ms/s, median hyperion | shard run-queue wait ms/s, median titan | shard run-queue wait ms/s, worst europa | shard run-queue wait ms/s, worst hyperion | shard run-queue wait ms/s, worst titan |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 5191 | 448.4 | 445.5 | 0.002043 | 0.002153 | 0.003197 | 38.79 | 20.36 | 19.15 | 40.41 | 25.28 | 28.36 |
| 2 | B | 35.84 | 21.58 | 23.07 | 0.00056 | 0 | 0.001326 | 0.3083 | 0.8862 | 1.776 | 0.4667 | 1.34 | 2.603 |
| 3 | C | 26.92 | 23.05 | 20.65 | 0 | 0.001574 | 0 | 0.1552 | 0.8302 | 1.192 | 0.2997 | 2.067 | 1.673 |
| 4 | C | 29.82 | 18.79 | 25.95 | 0.001782 | 0 | 0.003403 | 0.1988 | 1.114 | 1.37 | 0.7399 | 1.202 | 2.263 |
| 5 | B | 29.79 | 24.52 | 36.81 | 0 | 0.001867 | 0.002279 | 0.3266 | 0.8841 | 2.097 | 0.5264 | 1.385 | 2.853 |
| 6 | A | 5091 | 451.9 | 398.3 | 0.001497 | 0 | 0.001076 | 38.55 | 19.74 | 20.43 | 39.61 | 25.1 | 24.75 |
| 7 | A | 5660 | 350.9 | 396.8 | 0.0009598 | 0.001462 | 0.002119 | 43.42 | 17.14 | 18.21 | 46.37 | 22.06 | 25.08 |
| 8 | B | 37.8 | 23.61 | 25.47 | 0.0008409 | 0 | 0.001915 | 0.2835 | 1.074 | 1.131 | 0.6428 | 1.45 | 2.196 |
| 9 | C | 32.84 | 26.15 | 23.14 | 0.001055 | 0.002199 | 10.13 | 0.2046 | 0.7677 | 1.896 | 0.3587 | 1.225 | 2.526 |
| 10 | C | 30.49 | 19.24 | 22 | 0.0007481 | 0 | 0 | 0.1799 | 0.7515 | 1.475 | 0.7089 | 1.69 | 2.203 |
| 11 | B | 20.62 | 35.77 | 33.01 | 0 | 0 | 0.001514 | 0.264 | 0.9364 | 1.459 | 0.5394 | 1.328 | 2.004 |
| 12 | A | 5250 | 384.6 | 385.4 | 0.002049 | 0 | 0.00121 | 40.83 | 17.79 | 18.29 | 43.12 | 23.43 | 23.98 |

### Side A against side B

| Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| big shard involuntary switches/s, median europa | 791 [787.2, 807.4] | 12.74 [9.648, 13.04] | 0.016 | yes |
| big shard involuntary switches/s, median hyperion | 227 [222.9, 236.2] | 9.953 [8.561, 15.63] | 0.044 | yes |
| big shard involuntary switches/s, median titan | 219.7 [210.3, 241] | 9.781 [8.924, 11.68] | 0.045 | yes |
| big shard io workers cpu ms/s europa | 0 [0, 0] | 0 [0, 0] | - | no |
| big shard io workers cpu ms/s hyperion | 0 [0, 0] | 0.002079 [0, 0.00334] | - | no |
| big shard io workers cpu ms/s titan | 0.0007302 [0, 0.001644] | 0.001482 [0, 0.004028] | 2.029 | no |
| big shard run-queue wait ms/s, median europa | 6.624 [6.554, 6.708] | 0.1476 [0.1461, 0.1641] | 0.022 | yes |
| big shard run-queue wait ms/s, median hyperion | 8.863 [8.816, 9.225] | 0.897 [0.8272, 0.9402] | 0.101 | yes |
| big shard run-queue wait ms/s, median titan | 9.388 [9.228, 9.703] | 1.468 [1.415, 1.526] | 0.156 | yes |
| big shard run-queue wait ms/s, worst europa | 6.836 [6.762, 7.203] | 0.3307 [0.2805, 0.4097] | 0.048 | yes |
| big shard run-queue wait ms/s, worst hyperion | 9.99 [9.648, 10.32] | 1.199 [1.169, 1.406] | 0.120 | yes |
| big shard run-queue wait ms/s, worst titan | 10.29 [9.848, 10.43] | 1.794 [1.611, 1.834] | 0.174 | yes |
| cell shard involuntary switches/s, median europa | 1265 [1252, 1270] | 17.94 [9.427, 22.04] | 0.014 | yes |
| cell shard involuntary switches/s, median hyperion | 262.5 [250, 280.5] | 20.32 [16.85, 25.09] | 0.077 | yes |
| cell shard involuntary switches/s, median titan | 266.4 [253.9, 278.3] | 27.97 [20.04, 36.57] | 0.105 | yes |
| cell shard io workers cpu ms/s europa | 0 [0, 0] | 0 [0, 0] | - | no |
| cell shard io workers cpu ms/s hyperion | 0 [0, 0] | 0 [0, 0] | - | no |
| cell shard io workers cpu ms/s titan | 0 [0, 0] | 0 [0, 0] | - | no |
| cell shard run-queue wait ms/s, median europa | 10.43 [10.18, 10.57] | 0.21 [0.162, 0.2476] | 0.020 | yes |
| cell shard run-queue wait ms/s, median hyperion | 11.05 [10.87, 11.85] | 0.9088 [0.8228, 0.9344] | 0.082 | yes |
| cell shard run-queue wait ms/s, median titan | 11.51 [11.12, 12.01] | 1.361 [1.255, 1.417] | 0.118 | yes |
| cell shard run-queue wait ms/s, worst europa | 10.7 [10.47, 10.79] | 0.597 [0.4323, 0.8288] | 0.056 | yes |
| cell shard run-queue wait ms/s, worst hyperion | 12.01 [11.65, 12.28] | 1.45 [1.201, 1.521] | 0.121 | yes |
| cell shard run-queue wait ms/s, worst titan | 12.13 [11.86, 12.39] | 1.689 [1.593, 2.06] | 0.139 | yes |
| mixed shard involuntary switches/s, median europa | 5220 [5091, 5660] | 32.81 [20.62, 37.8] | 0.006 | yes |
| mixed shard involuntary switches/s, median hyperion | 416.5 [350.9, 451.9] | 24.07 [21.58, 35.77] | 0.058 | yes |
| mixed shard involuntary switches/s, median titan | 397.5 [385.4, 445.5] | 29.24 [23.07, 36.81] | 0.074 | yes |
| mixed shard io workers cpu ms/s europa | 0.00177 [0.0009598, 0.002049] | 0.00028 [0, 0.0008409] | 0.158 | yes |
| mixed shard io workers cpu ms/s hyperion | 0.0007312 [0, 0.002153] | 0 [0, 0.001867] | 0.000 | no |
| mixed shard io workers cpu ms/s titan | 0.001664 [0.001076, 0.003197] | 0.001715 [0.001326, 0.002279] | 1.030 | no |
| mixed shard run-queue wait ms/s, median europa | 39.81 [38.55, 43.42] | 0.2959 [0.264, 0.3266] | 0.007 | yes |
| mixed shard run-queue wait ms/s, median hyperion | 18.76 [17.14, 20.36] | 0.9113 [0.8841, 1.074] | 0.049 | yes |
| mixed shard run-queue wait ms/s, median titan | 18.72 [18.21, 20.43] | 1.617 [1.131, 2.097] | 0.086 | yes |
| mixed shard run-queue wait ms/s, worst europa | 41.76 [39.61, 46.37] | 0.5329 [0.4667, 0.6428] | 0.013 | yes |
| mixed shard run-queue wait ms/s, worst hyperion | 24.27 [22.06, 25.28] | 1.362 [1.328, 1.45] | 0.056 | yes |
| mixed shard run-queue wait ms/s, worst titan | 24.91 [23.98, 28.36] | 2.4 [2.004, 2.853] | 0.096 | yes |

### Side A against side C

| Figure | A, median [range] | C, median [range] | C/A | Disjoint |
| --- | --- | --- | --- | --- |
| big shard involuntary switches/s, median europa | 791 [787.2, 807.4] | 11.58 [5.783, 12.26] | 0.015 | yes |
| big shard involuntary switches/s, median hyperion | 227 [222.9, 236.2] | 9.726 [6.523, 11.39] | 0.043 | yes |
| big shard involuntary switches/s, median titan | 219.7 [210.3, 241] | 11.24 [6.748, 13.21] | 0.051 | yes |
| big shard io workers cpu ms/s europa | 0 [0, 0] | 0 [0, 0] | - | no |
| big shard io workers cpu ms/s hyperion | 0 [0, 0] | 0.001835 [0, 0.003201] | - | no |
| big shard io workers cpu ms/s titan | 0.0007302 [0, 0.001644] | 0.001482 [0, 0.003094] | 2.030 | no |
| big shard run-queue wait ms/s, median europa | 6.624 [6.554, 6.708] | 0.1232 [0.0975, 0.1336] | 0.019 | yes |
| big shard run-queue wait ms/s, median hyperion | 8.863 [8.816, 9.225] | 0.8607 [0.8503, 0.9115] | 0.097 | yes |
| big shard run-queue wait ms/s, median titan | 9.388 [9.228, 9.703] | 1.455 [1.445, 1.478] | 0.155 | yes |
| big shard run-queue wait ms/s, worst europa | 6.836 [6.762, 7.203] | 0.2789 [0.2245, 0.3187] | 0.041 | yes |
| big shard run-queue wait ms/s, worst hyperion | 9.99 [9.648, 10.32] | 1.274 [1.26, 1.467] | 0.127 | yes |
| big shard run-queue wait ms/s, worst titan | 10.29 [9.848, 10.43] | 1.711 [1.684, 1.724] | 0.166 | yes |
| cell shard involuntary switches/s, median europa | 1265 [1252, 1270] | 11.44 [6.984, 15.91] | 0.009 | yes |
| cell shard involuntary switches/s, median hyperion | 262.5 [250, 280.5] | 23.26 [17.47, 28.64] | 0.089 | yes |
| cell shard involuntary switches/s, median titan | 266.4 [253.9, 278.3] | 22.11 [15.87, 33.32] | 0.083 | yes |
| cell shard io workers cpu ms/s europa | 0 [0, 0] | 0 [0, 0] | - | no |
| cell shard io workers cpu ms/s hyperion | 0 [0, 0] | 0 [0, 0] | - | no |
| cell shard io workers cpu ms/s titan | 0 [0, 0] | 0 [0, 0] | - | no |
| cell shard run-queue wait ms/s, median europa | 10.43 [10.18, 10.57] | 0.1847 [0.1675, 0.1974] | 0.018 | yes |
| cell shard run-queue wait ms/s, median hyperion | 11.05 [10.87, 11.85] | 0.9589 [0.814, 1.006] | 0.087 | yes |
| cell shard run-queue wait ms/s, median titan | 11.51 [11.12, 12.01] | 1.367 [1.302, 1.452] | 0.119 | yes |
| cell shard run-queue wait ms/s, worst europa | 10.7 [10.47, 10.79] | 0.3059 [0.2339, 0.3922] | 0.029 | yes |
| cell shard run-queue wait ms/s, worst hyperion | 12.01 [11.65, 12.28] | 1.276 [1.15, 1.398] | 0.106 | yes |
| cell shard run-queue wait ms/s, worst titan | 12.13 [11.86, 12.39] | 1.844 [1.748, 1.964] | 0.152 | yes |
| mixed shard involuntary switches/s, median europa | 5220 [5091, 5660] | 30.16 [26.92, 32.84] | 0.006 | yes |
| mixed shard involuntary switches/s, median hyperion | 416.5 [350.9, 451.9] | 21.15 [18.79, 26.15] | 0.051 | yes |
| mixed shard involuntary switches/s, median titan | 397.5 [385.4, 445.5] | 22.57 [20.65, 25.95] | 0.057 | yes |
| mixed shard io workers cpu ms/s europa | 0.00177 [0.0009598, 0.002049] | 0.0009016 [0, 0.001782] | 0.510 | no |
| mixed shard io workers cpu ms/s hyperion | 0.0007312 [0, 0.002153] | 0.000787 [0, 0.002199] | 1.076 | no |
| mixed shard io workers cpu ms/s titan | 0.001664 [0.001076, 0.003197] | 0.001701 [0, 10.13] | 1.022 | no |
| mixed shard run-queue wait ms/s, median europa | 39.81 [38.55, 43.42] | 0.1894 [0.1552, 0.2046] | 0.005 | yes |
| mixed shard run-queue wait ms/s, median hyperion | 18.76 [17.14, 20.36] | 0.7989 [0.7515, 1.114] | 0.043 | yes |
| mixed shard run-queue wait ms/s, median titan | 18.72 [18.21, 20.43] | 1.422 [1.192, 1.896] | 0.076 | yes |
| mixed shard run-queue wait ms/s, worst europa | 41.76 [39.61, 46.37] | 0.5338 [0.2997, 0.7399] | 0.013 | yes |
| mixed shard run-queue wait ms/s, worst hyperion | 24.27 [22.06, 25.28] | 1.457 [1.202, 2.067] | 0.060 | yes |
| mixed shard run-queue wait ms/s, worst titan | 24.91 [23.98, 28.36] | 2.233 [1.673, 2.526] | 0.090 | yes |

### Side B against side C

| Figure | B, median [range] | C, median [range] | C/B | Disjoint |
| --- | --- | --- | --- | --- |
| big shard involuntary switches/s, median europa | 12.74 [9.648, 13.04] | 11.58 [5.783, 12.26] | 0.909 | no |
| big shard involuntary switches/s, median hyperion | 9.953 [8.561, 15.63] | 9.726 [6.523, 11.39] | 0.977 | no |
| big shard involuntary switches/s, median titan | 9.781 [8.924, 11.68] | 11.24 [6.748, 13.21] | 1.149 | no |
| big shard io workers cpu ms/s europa | 0 [0, 0] | 0 [0, 0] | - | no |
| big shard io workers cpu ms/s hyperion | 0.002079 [0, 0.00334] | 0.001835 [0, 0.003201] | 0.883 | no |
| big shard io workers cpu ms/s titan | 0.001482 [0, 0.004028] | 0.001482 [0, 0.003094] | 1.000 | no |
| big shard run-queue wait ms/s, median europa | 0.1476 [0.1461, 0.1641] | 0.1232 [0.0975, 0.1336] | 0.834 | yes |
| big shard run-queue wait ms/s, median hyperion | 0.897 [0.8272, 0.9402] | 0.8607 [0.8503, 0.9115] | 0.959 | no |
| big shard run-queue wait ms/s, median titan | 1.468 [1.415, 1.526] | 1.455 [1.445, 1.478] | 0.991 | no |
| big shard run-queue wait ms/s, worst europa | 0.3307 [0.2805, 0.4097] | 0.2789 [0.2245, 0.3187] | 0.844 | no |
| big shard run-queue wait ms/s, worst hyperion | 1.199 [1.169, 1.406] | 1.274 [1.26, 1.467] | 1.062 | no |
| big shard run-queue wait ms/s, worst titan | 1.794 [1.611, 1.834] | 1.711 [1.684, 1.724] | 0.954 | no |
| cell shard involuntary switches/s, median europa | 17.94 [9.427, 22.04] | 11.44 [6.984, 15.91] | 0.637 | no |
| cell shard involuntary switches/s, median hyperion | 20.32 [16.85, 25.09] | 23.26 [17.47, 28.64] | 1.144 | no |
| cell shard involuntary switches/s, median titan | 27.97 [20.04, 36.57] | 22.11 [15.87, 33.32] | 0.790 | no |
| cell shard io workers cpu ms/s europa | 0 [0, 0] | 0 [0, 0] | - | no |
| cell shard io workers cpu ms/s hyperion | 0 [0, 0] | 0 [0, 0] | - | no |
| cell shard io workers cpu ms/s titan | 0 [0, 0] | 0 [0, 0] | - | no |
| cell shard run-queue wait ms/s, median europa | 0.21 [0.162, 0.2476] | 0.1847 [0.1675, 0.1974] | 0.880 | no |
| cell shard run-queue wait ms/s, median hyperion | 0.9088 [0.8228, 0.9344] | 0.9589 [0.814, 1.006] | 1.055 | no |
| cell shard run-queue wait ms/s, median titan | 1.361 [1.255, 1.417] | 1.367 [1.302, 1.452] | 1.004 | no |
| cell shard run-queue wait ms/s, worst europa | 0.597 [0.4323, 0.8288] | 0.3059 [0.2339, 0.3922] | 0.512 | yes |
| cell shard run-queue wait ms/s, worst hyperion | 1.45 [1.201, 1.521] | 1.276 [1.15, 1.398] | 0.880 | no |
| cell shard run-queue wait ms/s, worst titan | 1.689 [1.593, 2.06] | 1.844 [1.748, 1.964] | 1.092 | no |
| mixed shard involuntary switches/s, median europa | 32.81 [20.62, 37.8] | 30.16 [26.92, 32.84] | 0.919 | no |
| mixed shard involuntary switches/s, median hyperion | 24.07 [21.58, 35.77] | 21.15 [18.79, 26.15] | 0.879 | no |
| mixed shard involuntary switches/s, median titan | 29.24 [23.07, 36.81] | 22.57 [20.65, 25.95] | 0.772 | no |
| mixed shard io workers cpu ms/s europa | 0.00028 [0, 0.0008409] | 0.0009016 [0, 0.001782] | 3.220 | no |
| mixed shard io workers cpu ms/s hyperion | 0 [0, 0.001867] | 0.000787 [0, 0.002199] | - | no |
| mixed shard io workers cpu ms/s titan | 0.001715 [0.001326, 0.002279] | 0.001701 [0, 10.13] | 0.992 | no |
| mixed shard run-queue wait ms/s, median europa | 0.2959 [0.264, 0.3266] | 0.1894 [0.1552, 0.2046] | 0.640 | yes |
| mixed shard run-queue wait ms/s, median hyperion | 0.9113 [0.8841, 1.074] | 0.7989 [0.7515, 1.114] | 0.877 | no |
| mixed shard run-queue wait ms/s, median titan | 1.617 [1.131, 2.097] | 1.422 [1.192, 1.896] | 0.880 | no |
| mixed shard run-queue wait ms/s, worst europa | 0.5329 [0.4667, 0.6428] | 0.5338 [0.2997, 0.7399] | 1.002 | no |
| mixed shard run-queue wait ms/s, worst hyperion | 1.362 [1.328, 1.45] | 1.457 [1.202, 2.067] | 1.070 | no |
| mixed shard run-queue wait ms/s, worst titan | 2.4 [2.004, 2.853] | 2.233 [1.673, 2.526] | 0.931 | no |

