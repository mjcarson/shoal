
## On mimalloc


### Encode steps' own cpu, ns a row

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 275 [270, 279] | 181 [178, 181] | 172 [171, 174] | 0.657 (disjoint) | 0.624 (disjoint) | 0.949 (disjoint) |
| events | 1000 | rows | 286 [281, 287] | 186 [185, 186] | 176 [175, 179] | 0.650 (disjoint) | 0.615 (disjoint) | 0.947 (disjoint) |
| items | 64 | a sum of every row's kind | 186 [185, 188] | 183 [177, 188] | 177 [176, 179] | 0.979 | 0.949 (disjoint) | 0.970 |
| items | 64 | filtered, one kind in a hundred | 188 [187, 191] | 182 [180, 191] | 49.44 [48.30, 50.20] | 0.969 | 0.263 (disjoint) | 0.271 (disjoint) |
| items | 64 | projected to its title | 186 [185, 190] | 181 [177, 188] | 83.04 [81.01, 84.61] | 0.976 | 0.447 (disjoint) | 0.458 (disjoint) |
| items | 64 | rows | 201 [201, 204] | 196 [195, 198] | 188 [187, 189] | 0.973 (disjoint) | 0.934 (disjoint) | 0.960 (disjoint) |
| items | 1000 | a sum of every row's kind | 323 [322, 327] | 301 [287, 303] | 276 [276, 281] | 0.930 (disjoint) | 0.854 (disjoint) | 0.917 (disjoint) |
| items | 1000 | filtered, one kind in a hundred | 326 [325, 330] | 302 [287, 309] | 54.37 [53.50, 55.22] | 0.927 (disjoint) | 0.167 (disjoint) | 0.180 (disjoint) |
| items | 1000 | projected to its title | 313 [311, 316] | 293 [284, 295] | 86.29 [83.88, 91.43] | 0.937 (disjoint) | 0.276 (disjoint) | 0.294 (disjoint) |
| items | 1000 | rows | 357 [351, 360] | 329 [310, 329] | 300 [289, 308] | 0.923 (disjoint) | 0.842 (disjoint) | 0.913 (disjoint) |

### Captures' own cpu, ns a row

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 13.32 [13.23, 15.89] | 14.77 [13.76, 15.92] | 15.61 [14.06, 15.85] | 1.109 | 1.172 | 1.057 |
| events | 1000 | rows | 33.25 [32.99, 33.57] | 33.16 [29.85, 34.05] | 32.77 [29.62, 33.35] | 0.997 | 0.986 | 0.988 |
| items | 64 | a sum of every row's kind | 117 [116, 119] | 118 [116, 123] | 111 [111, 112] | 1.003 | 0.947 (disjoint) | 0.945 (disjoint) |
| items | 64 | filtered, one kind in a hundred | 118 [117, 119] | 119 [117, 120] | 106 [100, 106] | 1.005 | 0.895 (disjoint) | 0.891 (disjoint) |
| items | 64 | projected to its title | 123 [123, 125] | 124 [122, 126] | 112 [111, 113] | 1.006 | 0.908 (disjoint) | 0.903 (disjoint) |
| items | 64 | rows | 128 [128, 129] | 128 [128, 131] | 128 [127, 129] | 1.001 | 1.001 | 1.000 |
| items | 1000 | a sum of every row's kind | 128 [127, 130] | 128 [126, 131] | 126 [126, 127] | 0.999 | 0.988 (disjoint) | 0.989 |
| items | 1000 | filtered, one kind in a hundred | 128 [127, 130] | 128 [126, 131] | 115 [114, 122] | 0.999 | 0.903 (disjoint) | 0.903 (disjoint) |
| items | 1000 | projected to its title | 129 [128, 130] | 129 [128, 133] | 114 [113, 118] | 1.003 | 0.883 (disjoint) | 0.880 (disjoint) |
| items | 1000 | rows | 134 [133, 136] | 134 [133, 137] | 134 [134, 134] | 0.997 | 0.999 | 1.002 |

### The shard's cpu, ns a row

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 1157 [1146, 1165] | 1042 [1038, 1043] | 1067 [1056, 1089] | 0.900 (disjoint) | 0.922 (disjoint) | 1.024 (disjoint) |
| events | 1000 | rows | 1467 [1440, 1473] | 1361 [1347, 1377] | 1404 [1378, 1418] | 0.928 (disjoint) | 0.957 (disjoint) | 1.031 (disjoint) |
| items | 64 | a sum of every row's kind | 877 [866, 882] | 873 [866, 881] | 849 [847, 850] | 0.995 | 0.968 (disjoint) | 0.973 (disjoint) |
| items | 64 | filtered, one kind in a hundred | 883 [876, 888] | 877 [876, 888] | 672 [668, 678] | 0.993 | 0.761 (disjoint) | 0.766 (disjoint) |
| items | 64 | projected to its title | 1002 [997, 1011] | 998 [993, 1007] | 847 [844, 853] | 0.995 | 0.845 (disjoint) | 0.849 (disjoint) |
| items | 64 | rows | 1027 [1025, 1045] | 1023 [1022, 1025] | 1003 [1001, 1006] | 0.996 (disjoint) | 0.977 (disjoint) | 0.981 (disjoint) |
| items | 1000 | a sum of every row's kind | 1107 [1106, 1119] | 1088 [1073, 1095] | 1056 [1052, 1062] | 0.983 (disjoint) | 0.954 (disjoint) | 0.971 (disjoint) |
| items | 1000 | filtered, one kind in a hundred | 1119 [1117, 1131] | 1101 [1081, 1107] | 759 [752, 765] | 0.984 (disjoint) | 0.678 (disjoint) | 0.689 (disjoint) |
| items | 1000 | projected to its title | 1214 [1213, 1214] | 1195 [1183, 1203] | 907 [903, 917] | 0.984 (disjoint) | 0.747 (disjoint) | 0.759 (disjoint) |
| items | 1000 | rows | 1434 [1427, 1454] | 1413 [1390, 1421] | 1381 [1360, 1386] | 0.985 (disjoint) | 0.963 (disjoint) | 0.977 (disjoint) |

### The client's cpu, ns a row

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 30.20 [28.49, 30.38] | 30.33 [29.47, 30.81] | 29.76 [28.54, 30.43] | 1.004 | 0.985 | 0.981 |
| events | 1000 | rows | 343 [341, 347] | 335 [334, 345] | 341 [337, 343] | 0.976 | 0.994 | 1.017 |
| items | 64 | a sum of every row's kind | 4.83 [4.77, 4.88] | 4.79 [4.70, 4.97] | 4.67 [4.58, 4.87] | 0.991 | 0.967 | 0.975 |
| items | 64 | filtered, one kind in a hundred | 6.18 [6.10, 6.31] | 6.28 [6.18, 6.35] | 6.56 [6.24, 6.58] | 1.016 | 1.062 | 1.045 |
| items | 64 | projected to its title | 60.34 [59.62, 61.12] | 60.04 [59.93, 61.09] | 58.63 [58.48, 58.72] | 0.995 | 0.972 (disjoint) | 0.976 (disjoint) |
| items | 64 | rows | 88.22 [87.87, 89.35] | 89.31 [88.52, 89.61] | 88.32 [88.18, 88.90] | 1.012 | 1.001 | 0.989 |
| items | 1000 | a sum of every row's kind | 30.29 [30.16, 30.77] | 30.29 [29.67, 30.45] | 30.22 [29.93, 31.26] | 1.000 | 0.998 | 0.998 |
| items | 1000 | filtered, one kind in a hundred | 34.90 [34.58, 39.16] | 34.96 [34.82, 35.20] | 35.13 [33.90, 35.19] | 1.002 | 1.006 | 1.005 |
| items | 1000 | projected to its title | 64.70 [64.14, 67.21] | 65.10 [64.89, 66.64] | 62.83 [62.31, 63.45] | 1.006 | 0.971 (disjoint) | 0.965 (disjoint) |
| items | 1000 | rows | 269 [261, 289] | 263 [262, 287] | 262 [258, 265] | 0.978 | 0.974 | 0.996 |

### Merges and wave readers, ns a row

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 296 [294, 299] | 289 [287, 289] | 303 [298, 303] | 0.974 (disjoint) | 1.021 | 1.048 (disjoint) |
| events | 1000 | rows | 313 [309, 316] | 306 [305, 310] | 319 [318, 321] | 0.977 | 1.021 (disjoint) | 1.045 (disjoint) |
| items | 64 | a sum of every row's kind | 381 [377, 393] | 384 [383, 384] | 373 [372, 373] | 1.006 | 0.977 (disjoint) | 0.971 (disjoint) |
| items | 64 | filtered, one kind in a hundred | 382 [377, 394] | 383 [382, 384] | 356 [355, 356] | 1.003 | 0.932 (disjoint) | 0.929 (disjoint) |
| items | 64 | projected to its title | 388 [384, 400] | 390 [389, 390] | 379 [378, 379] | 1.003 | 0.976 (disjoint) | 0.973 (disjoint) |
| items | 64 | rows | 388 [385, 401] | 390 [388, 390] | 379 [377, 379] | 1.006 | 0.977 (disjoint) | 0.970 (disjoint) |
| items | 1000 | a sum of every row's kind | 409 [407, 420] | 417 [415, 423] | 407 [403, 413] | 1.020 | 0.993 | 0.974 (disjoint) |
| items | 1000 | filtered, one kind in a hundred | 411 [409, 421] | 418 [417, 423] | 390 [387, 396] | 1.019 | 0.949 (disjoint) | 0.931 (disjoint) |
| items | 1000 | projected to its title | 416 [413, 424] | 421 [419, 425] | 410 [408, 416] | 1.012 | 0.985 | 0.973 (disjoint) |
| items | 1000 | rows | 421 [419, 437] | 430 [429, 441] | 421 [415, 428] | 1.021 | 0.999 | 0.978 (disjoint) |

### Tasks, ns a row

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 58.29 [57.23, 59.49] | 52.60 [51.61, 54.04] | 57.53 [57.14, 57.81] | 0.902 (disjoint) | 0.987 | 1.094 (disjoint) |
| events | 1000 | rows | 105 [104, 105] | 99.04 [97.30, 102.08] | 105 [102, 106] | 0.947 (disjoint) | 1.006 | 1.062 |
| items | 64 | a sum of every row's kind | 62.85 [62.37, 63.32] | 62.88 [62.20, 63.58] | 62.57 [62.15, 62.84] | 1.000 | 0.996 | 0.995 |
| items | 64 | filtered, one kind in a hundred | 65.51 [65.18, 65.97] | 65.59 [64.85, 66.22] | 36.88 [36.59, 39.83] | 1.001 | 0.563 (disjoint) | 0.562 (disjoint) |
| items | 64 | projected to its title | 91.51 [91.13, 91.91] | 92.42 [92.25, 93.64] | 66.29 [65.55, 69.24] | 1.010 (disjoint) | 0.724 (disjoint) | 0.717 (disjoint) |
| items | 64 | rows | 87.87 [87.06, 88.08] | 87.29 [86.95, 88.29] | 87.20 [86.44, 88.49] | 0.993 | 0.992 | 0.999 |
| items | 1000 | a sum of every row's kind | 85.80 [85.09, 86.37] | 83.17 [82.00, 83.77] | 85.68 [85.53, 86.07] | 0.969 (disjoint) | 0.999 | 1.030 (disjoint) |
| items | 1000 | filtered, one kind in a hundred | 88.44 [88.18, 88.66] | 87.52 [85.63, 87.67] | 39.87 [39.69, 40.13] | 0.990 (disjoint) | 0.451 (disjoint) | 0.456 (disjoint) |
| items | 1000 | projected to its title | 116 [115, 116] | 114 [113, 119] | 66.81 [66.02, 67.37] | 0.988 | 0.577 (disjoint) | 0.584 (disjoint) |
| items | 1000 | rows | 147 [146, 150] | 146 [144, 149] | 148 [146, 149] | 0.993 | 1.004 | 1.012 |

### Bytes the encode steps copied, a row

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 1055 [1055, 1055] | 1055 [1055, 1055] | 1055 [1055, 1055] | 1.000 | 1.000 | 1.000 |
| events | 1000 | rows | 1055 [1055, 1055] | 1055 [1055, 1055] | 1055 [1055, 1055] | 1.000 | 1.000 | 1.000 |
| items | 64 | a sum of every row's kind | 136 [136, 136] | 136 [136, 136] | 136 [136, 136] | 1.000 | 1.000 | 1.000 |
| items | 64 | filtered, one kind in a hundred | 136 [136, 136] | 136 [136, 136] | 1.36 [1.36, 1.36] | 1.000 | 0.010 (disjoint) | 0.010 (disjoint) |
| items | 64 | projected to its title | 136 [136, 136] | 136 [136, 136] | 31.92 [31.92, 31.92] | 1.000 | 0.235 (disjoint) | 0.235 (disjoint) |
| items | 64 | rows | 136 [136, 136] | 136 [136, 136] | 136 [136, 136] | 1.000 | 1.000 | 1.000 |
| items | 1000 | a sum of every row's kind | 1078 [1078, 1079] | 1079 [1078, 1079] | 1078 [1078, 1079] | 1.000 | 1.000 | 1.000 |
| items | 1000 | filtered, one kind in a hundred | 1078 [1078, 1079] | 1078 [1078, 1079] | 10.80 [10.79, 10.81] | 1.000 | 0.010 (disjoint) | 0.010 (disjoint) |
| items | 1000 | projected to its title | 1072 [1072, 1072] | 1072 [1072, 1072] | 31.92 [31.92, 31.92] | 1.000 | 0.030 (disjoint) | 0.030 (disjoint) |
| items | 1000 | rows | 1072 [1072, 1072] | 1072 [1072, 1072] | 1072 [1072, 1072] | 1.000 | 1.000 | 1.000 |

### Keys an encode step

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 1.00 [1.00, 1.00] | 1.00 [1.00, 1.00] | 1.00 [1.00, 1.00] | 1.000 | 1.000 | 1.000 |
| events | 1000 | rows | 1.00 [1.00, 1.00] | 1.00 [1.00, 1.00] | 1.00 [1.00, 1.00] | 1.000 | 1.000 | 1.000 |
| items | 64 | a sum of every row's kind | 47.99 [47.98, 47.99] | 47.99 [47.96, 48.01] | 47.99 [47.97, 48.00] | 1.000 | 1.000 | 1.000 |
| items | 64 | filtered, one kind in a hundred | 47.94 [47.94, 47.95] | 47.94 [47.91, 47.96] | 48.03 [48.03, 48.03] | 1.000 | 1.002 (disjoint) | 1.002 (disjoint) |
| items | 64 | projected to its title | 45.99 [45.98, 45.99] | 45.99 [45.98, 45.99] | 46.01 [46.01, 46.01] | 1.000 | 1.000 (disjoint) | 1.000 (disjoint) |
| items | 64 | rows | 45.98 [45.95, 45.98] | 45.98 [45.98, 45.99] | 45.98 [45.96, 45.99] | 1.000 | 1.000 | 1.000 |
| items | 1000 | a sum of every row's kind | 45.89 [45.87, 45.94] | 45.95 [45.87, 45.98] | 45.94 [45.91, 45.97] | 1.001 | 1.001 | 1.000 |
| items | 1000 | filtered, one kind in a hundred | 45.84 [45.83, 45.90] | 45.94 [45.84, 45.98] | 46.18 [46.17, 46.19] | 1.002 | 1.007 (disjoint) | 1.005 (disjoint) |
| items | 1000 | projected to its title | 44.30 [44.26, 44.33] | 44.36 [44.34, 44.40] | 44.59 [44.58, 44.59] | 1.001 (disjoint) | 1.007 (disjoint) | 1.005 (disjoint) |
| items | 1000 | rows | 43.29 [43.26, 43.29] | 43.37 [43.35, 43.38] | 43.35 [43.34, 43.42] | 1.002 (disjoint) | 1.001 (disjoint) | 1.000 |

### Wall time, ms

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 2009 [2009, 2009] | 2009 [2009, 2009] | 2009 [2009, 2009] | 1.000 | 1.000 | 1.000 |
| events | 1000 | rows | 2007 [2007, 2009] | 2007 [2007, 2007] | 2007 [2007, 2007] | 1.000 | 1.000 (disjoint) | 1.000 |
| items | 64 | a sum of every row's kind | 178 [175, 179] | 177 [175, 179] | 172 [171, 172] | 0.995 | 0.968 (disjoint) | 0.973 (disjoint) |
| items | 64 | filtered, one kind in a hundred | 179 [177, 180] | 178 [177, 180] | 137 [136, 138] | 0.993 | 0.764 (disjoint) | 0.770 (disjoint) |
| items | 64 | projected to its title | 209 [207, 210] | 208 [207, 210] | 177 [177, 179] | 0.995 | 0.849 (disjoint) | 0.853 (disjoint) |
| items | 64 | rows | 218 [217, 222] | 217 [217, 217] | 213 [212, 214] | 0.997 | 0.979 (disjoint) | 0.982 (disjoint) |
| items | 1000 | a sum of every row's kind | 227 [226, 230] | 223 [220, 225] | 217 [216, 218] | 0.982 (disjoint) | 0.955 (disjoint) | 0.972 (disjoint) |
| items | 1000 | filtered, one kind in a hundred | 230 [229, 232] | 226 [222, 227] | 157 [156, 159] | 0.981 (disjoint) | 0.684 (disjoint) | 0.697 (disjoint) |
| items | 1000 | projected to its title | 250 [250, 251] | 247 [244, 248] | 189 [188, 190] | 0.986 (disjoint) | 0.754 (disjoint) | 0.765 (disjoint) |
| items | 1000 | rows | 311 [310, 321] | 307 [301, 311] | 299 [295, 302] | 0.986 | 0.961 (disjoint) | 0.974 |

### The decision rules on mimalloc

- B's first clause, a kibibyte item's encode cpu a row in rows lower than A's, disjoint: held
- B's second clause, no way slower than A beyond its ranges: held
- C's first clause, the filtered and projected kibibyte items' encode cpu a row lower than B's, disjoint: held
- C's second clause, no way slower than A beyond its ranges: held

## On system


### Encode steps' own cpu, ns a row

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 276 [272, 283] | 172 [170, 173] | 173 [171, 175] | 0.623 (disjoint) | 0.628 (disjoint) | 1.008 |
| events | 1000 | rows | 286 [279, 289] | 174 [173, 176] | 176 [175, 178] | 0.607 (disjoint) | 0.613 (disjoint) | 1.011 |
| items | 64 | a sum of every row's kind | 228 [224, 243] | 194 [189, 197] | 180 [177, 182] | 0.852 (disjoint) | 0.790 (disjoint) | 0.927 (disjoint) |
| items | 64 | filtered, one kind in a hundred | 227 [223, 229] | 196 [192, 205] | 48.27 [48.01, 49.21] | 0.860 (disjoint) | 0.212 (disjoint) | 0.247 (disjoint) |
| items | 64 | projected to its title | 229 [225, 232] | 197 [194, 203] | 144 [142, 150] | 0.860 (disjoint) | 0.630 (disjoint) | 0.733 (disjoint) |
| items | 64 | rows | 235 [231, 249] | 201 [197, 212] | 185 [182, 189] | 0.855 (disjoint) | 0.786 (disjoint) | 0.919 (disjoint) |
| items | 1000 | a sum of every row's kind | 411 [405, 415] | 301 [301, 302] | 278 [277, 279] | 0.733 (disjoint) | 0.677 (disjoint) | 0.924 (disjoint) |
| items | 1000 | filtered, one kind in a hundred | 415 [411, 418] | 302 [288, 302] | 52.46 [52.23, 52.57] | 0.726 (disjoint) | 0.126 (disjoint) | 0.174 (disjoint) |
| items | 1000 | projected to its title | 409 [402, 415] | 298 [298, 299] | 130 [127, 137] | 0.730 (disjoint) | 0.318 (disjoint) | 0.436 (disjoint) |
| items | 1000 | rows | 422 [420, 423] | 298 [298, 299] | 277 [270, 277] | 0.707 (disjoint) | 0.655 (disjoint) | 0.927 (disjoint) |

### Captures' own cpu, ns a row

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 14.00 [13.40, 16.63] | 16.39 [14.37, 17.03] | 17.11 [16.77, 17.43] | 1.171 | 1.222 (disjoint) | 1.044 |
| events | 1000 | rows | 32.13 [30.63, 33.43] | 31.22 [31.12, 31.72] | 33.25 [31.48, 35.23] | 0.972 | 1.035 | 1.065 |
| items | 64 | a sum of every row's kind | 126 [125, 130] | 124 [122, 125] | 123 [122, 124] | 0.984 | 0.974 (disjoint) | 0.989 |
| items | 64 | filtered, one kind in a hundred | 126 [125, 127] | 125 [123, 126] | 120 [120, 123] | 0.991 | 0.956 (disjoint) | 0.964 (disjoint) |
| items | 64 | projected to its title | 132 [131, 133] | 131 [130, 131] | 127 [126, 129] | 0.989 | 0.964 (disjoint) | 0.974 (disjoint) |
| items | 64 | rows | 134 [132, 134] | 133 [131, 133] | 132 [130, 133] | 0.994 | 0.989 | 0.994 |
| items | 1000 | a sum of every row's kind | 135 [135, 137] | 135 [134, 135] | 135 [135, 136] | 0.998 | 1.001 | 1.003 |
| items | 1000 | filtered, one kind in a hundred | 136 [135, 137] | 135 [135, 135] | 130 [128, 133] | 0.996 | 0.956 (disjoint) | 0.961 (disjoint) |
| items | 1000 | projected to its title | 137 [136, 138] | 136 [136, 138] | 131 [129, 133] | 0.992 | 0.952 (disjoint) | 0.960 (disjoint) |
| items | 1000 | rows | 141 [140, 141] | 140 [138, 141] | 141 [139, 141] | 0.993 | 0.999 | 1.006 |

### The shard's cpu, ns a row

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 1184 [1166, 1203] | 1062 [1056, 1074] | 1078 [1077, 1085] | 0.897 (disjoint) | 0.911 (disjoint) | 1.015 (disjoint) |
| events | 1000 | rows | 1479 [1465, 1504] | 1363 [1360, 1370] | 1413 [1406, 1448] | 0.922 (disjoint) | 0.955 (disjoint) | 1.037 (disjoint) |
| items | 64 | a sum of every row's kind | 954 [948, 982] | 922 [922, 927] | 903 [897, 905] | 0.967 (disjoint) | 0.947 (disjoint) | 0.979 (disjoint) |
| items | 64 | filtered, one kind in a hundred | 960 [958, 960] | 930 [930, 943] | 704 [701, 708] | 0.969 (disjoint) | 0.733 (disjoint) | 0.756 (disjoint) |
| items | 64 | projected to its title | 1113 [1108, 1115] | 1089 [1087, 1094] | 978 [967, 981] | 0.978 (disjoint) | 0.878 (disjoint) | 0.897 (disjoint) |
| items | 64 | rows | 1112 [1109, 1128] | 1086 [1078, 1093] | 1061 [1055, 1068] | 0.977 (disjoint) | 0.954 (disjoint) | 0.977 (disjoint) |
| items | 1000 | a sum of every row's kind | 1253 [1231, 1263] | 1134 [1130, 1138] | 1102 [1096, 1107] | 0.905 (disjoint) | 0.880 (disjoint) | 0.972 (disjoint) |
| items | 1000 | filtered, one kind in a hundred | 1270 [1253, 1274] | 1143 [1132, 1148] | 785 [784, 789] | 0.900 (disjoint) | 0.618 (disjoint) | 0.687 (disjoint) |
| items | 1000 | projected to its title | 1407 [1393, 1444] | 1287 [1282, 1290] | 1020 [1010, 1029] | 0.915 (disjoint) | 0.725 (disjoint) | 0.793 (disjoint) |
| items | 1000 | rows | 1569 [1549, 1589] | 1436 [1431, 1440] | 1411 [1403, 1417] | 0.916 (disjoint) | 0.899 (disjoint) | 0.982 (disjoint) |

### The client's cpu, ns a row

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 30.66 [30.43, 30.74] | 30.00 [29.55, 31.01] | 31.06 [30.59, 31.21] | 0.978 | 1.013 | 1.035 |
| events | 1000 | rows | 338 [331, 340] | 322 [319, 323] | 335 [329, 347] | 0.952 (disjoint) | 0.991 | 1.042 (disjoint) |
| items | 64 | a sum of every row's kind | 4.60 [3.74, 4.80] | 4.75 [4.68, 4.80] | 4.81 [4.76, 4.93] | 1.033 | 1.045 | 1.012 |
| items | 64 | filtered, one kind in a hundred | 6.51 [6.24, 6.70] | 6.37 [6.19, 6.62] | 6.88 [6.85, 7.21] | 0.978 | 1.057 (disjoint) | 1.081 (disjoint) |
| items | 64 | projected to its title | 75.32 [74.99, 75.74] | 75.86 [74.96, 77.18] | 73.50 [73.14, 80.86] | 1.007 | 0.976 | 0.969 |
| items | 64 | rows | 114 [113, 115] | 115 [114, 115] | 115 [114, 122] | 1.005 | 1.007 | 1.002 |
| items | 1000 | a sum of every row's kind | 30.14 [28.98, 30.42] | 30.43 [30.13, 30.53] | 30.40 [30.30, 30.45] | 1.009 | 1.008 | 0.999 |
| items | 1000 | filtered, one kind in a hundred | 35.23 [34.90, 35.42] | 35.01 [34.79, 35.50] | 35.45 [35.24, 35.55] | 0.994 | 1.006 | 1.013 |
| items | 1000 | projected to its title | 84.99 [82.70, 87.77] | 80.17 [79.28, 81.28] | 78.79 [78.20, 86.08] | 0.943 (disjoint) | 0.927 | 0.983 |
| items | 1000 | rows | 275 [262, 286] | 247 [244, 250] | 251 [247, 261] | 0.899 (disjoint) | 0.913 (disjoint) | 1.015 |

### Merges and wave readers, ns a row

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 304 [302, 318] | 294 [291, 301] | 303 [301, 305] | 0.967 (disjoint) | 0.997 | 1.031 |
| events | 1000 | rows | 318 [316, 328] | 316 [316, 318] | 325 [320, 329] | 0.993 | 1.021 | 1.028 (disjoint) |
| items | 64 | a sum of every row's kind | 394 [384, 394] | 398 [398, 400] | 392 [385, 396] | 1.011 (disjoint) | 0.996 | 0.985 (disjoint) |
| items | 64 | filtered, one kind in a hundred | 390 [388, 394] | 394 [393, 396] | 363 [362, 365] | 1.010 | 0.931 (disjoint) | 0.922 (disjoint) |
| items | 64 | projected to its title | 398 [395, 402] | 409 [406, 409] | 397 [392, 401] | 1.027 (disjoint) | 0.998 | 0.973 (disjoint) |
| items | 64 | rows | 400 [399, 401] | 408 [407, 410] | 403 [398, 406] | 1.020 (disjoint) | 1.008 | 0.988 (disjoint) |
| items | 1000 | a sum of every row's kind | 432 [418, 438] | 434 [425, 438] | 421 [416, 426] | 1.004 | 0.975 | 0.971 |
| items | 1000 | filtered, one kind in a hundred | 427 [423, 433] | 429 [428, 432] | 396 [395, 399] | 1.006 | 0.929 (disjoint) | 0.924 (disjoint) |
| items | 1000 | projected to its title | 436 [428, 457] | 437 [434, 440] | 430 [421, 433] | 1.002 | 0.986 | 0.984 (disjoint) |
| items | 1000 | rows | 439 [431, 444] | 442 [438, 443] | 437 [432, 439] | 1.006 | 0.995 | 0.989 |

### Tasks, ns a row

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 59.57 [58.99, 61.43] | 54.60 [53.62, 55.19] | 58.87 [58.53, 59.07] | 0.917 (disjoint) | 0.988 | 1.078 (disjoint) |
| events | 1000 | rows | 107 [104, 109] | 98.82 [95.59, 99.95] | 104 [103, 108] | 0.926 (disjoint) | 0.973 | 1.050 (disjoint) |
| items | 64 | a sum of every row's kind | 81.61 [79.33, 84.21] | 78.73 [77.96, 79.05] | 78.89 [76.25, 79.29] | 0.965 (disjoint) | 0.967 (disjoint) | 1.002 |
| items | 64 | filtered, one kind in a hundred | 86.19 [83.99, 87.27] | 86.58 [85.42, 86.94] | 41.03 [39.88, 41.35] | 1.004 | 0.476 (disjoint) | 0.474 (disjoint) |
| items | 64 | projected to its title | 133 [131, 136] | 135 [133, 136] | 89.32 [87.08, 90.32] | 1.008 | 0.669 (disjoint) | 0.664 (disjoint) |
| items | 64 | rows | 115 [113, 117] | 114 [113, 114] | 113 [109, 114] | 0.985 | 0.979 | 0.994 |
| items | 1000 | a sum of every row's kind | 101 [100, 101] | 96.74 [96.27, 98.19] | 100 [99, 106] | 0.958 (disjoint) | 0.995 | 1.039 (disjoint) |
| items | 1000 | filtered, one kind in a hundred | 109 [108, 110] | 105 [104, 106] | 43.22 [43.16, 43.34] | 0.959 (disjoint) | 0.396 (disjoint) | 0.413 (disjoint) |
| items | 1000 | projected to its title | 169 [167, 173] | 163 [162, 164] | 90.45 [88.98, 90.77] | 0.963 (disjoint) | 0.534 (disjoint) | 0.555 (disjoint) |
| items | 1000 | rows | 171 [169, 175] | 163 [161, 165] | 165 [164, 167] | 0.951 (disjoint) | 0.962 (disjoint) | 1.012 |

### Bytes the encode steps copied, a row

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 1055 [1055, 1055] | 1055 [1055, 1055] | 1055 [1055, 1055] | 1.000 (disjoint) | 1.000 (disjoint) | 1.000 |
| events | 1000 | rows | 1055 [1055, 1055] | 1055 [1055, 1055] | 1055 [1055, 1055] | 1.000 | 1.000 | 1.000 |
| items | 64 | a sum of every row's kind | 136 [136, 136] | 136 [136, 136] | 136 [136, 136] | 1.000 | 1.000 | 1.000 |
| items | 64 | filtered, one kind in a hundred | 136 [136, 136] | 136 [136, 136] | 1.36 [1.36, 1.36] | 1.000 | 0.010 (disjoint) | 0.010 (disjoint) |
| items | 64 | projected to its title | 136 [136, 136] | 136 [136, 136] | 31.92 [31.92, 31.92] | 1.000 | 0.235 (disjoint) | 0.235 (disjoint) |
| items | 64 | rows | 136 [136, 136] | 136 [136, 136] | 136 [136, 136] | 1.000 | 1.000 | 1.000 |
| items | 1000 | a sum of every row's kind | 1079 [1078, 1079] | 1078 [1078, 1079] | 1079 [1078, 1079] | 1.000 | 1.000 | 1.000 |
| items | 1000 | filtered, one kind in a hundred | 1079 [1078, 1079] | 1079 [1078, 1079] | 10.80 [10.80, 10.80] | 1.000 | 0.010 (disjoint) | 0.010 (disjoint) |
| items | 1000 | projected to its title | 1072 [1072, 1072] | 1072 [1072, 1072] | 31.92 [31.92, 31.92] | 1.000 | 0.030 (disjoint) | 0.030 (disjoint) |
| items | 1000 | rows | 1072 [1072, 1072] | 1072 [1072, 1072] | 1072 [1072, 1072] | 1.000 | 1.000 | 1.000 |

### Keys an encode step

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 1.00 [1.00, 1.00] | 1.00 [1.00, 1.00] | 1.00 [1.00, 1.00] | 1.000 | 1.000 | 1.000 |
| events | 1000 | rows | 1.00 [1.00, 1.00] | 1.00 [1.00, 1.00] | 1.00 [1.00, 1.00] | 1.000 | 1.000 | 1.000 |
| items | 64 | a sum of every row's kind | 47.95 [47.55, 47.96] | 47.97 [47.95, 47.98] | 47.99 [47.97, 48.00] | 1.000 | 1.001 (disjoint) | 1.000 |
| items | 64 | filtered, one kind in a hundred | 47.92 [47.90, 47.94] | 47.94 [47.91, 47.95] | 48.03 [48.03, 48.03] | 1.000 | 1.002 (disjoint) | 1.002 (disjoint) |
| items | 64 | projected to its title | 45.97 [45.95, 45.98] | 45.98 [45.97, 46.00] | 46.00 [45.99, 46.00] | 1.000 | 1.001 (disjoint) | 1.000 |
| items | 64 | rows | 45.95 [45.95, 45.97] | 45.97 [45.96, 45.98] | 45.99 [45.98, 45.99] | 1.000 | 1.001 (disjoint) | 1.000 |
| items | 1000 | a sum of every row's kind | 45.33 [45.27, 45.74] | 46.12 [46.12, 46.14] | 46.12 [46.10, 46.13] | 1.017 (disjoint) | 1.017 (disjoint) | 1.000 |
| items | 1000 | filtered, one kind in a hundred | 45.11 [45.04, 45.32] | 46.13 [46.09, 46.16] | 46.18 [46.18, 46.19] | 1.022 (disjoint) | 1.024 (disjoint) | 1.001 (disjoint) |
| items | 1000 | projected to its title | 43.69 [43.45, 44.02] | 44.52 [44.48, 44.53] | 44.59 [44.58, 44.59] | 1.019 (disjoint) | 1.021 (disjoint) | 1.002 (disjoint) |
| items | 1000 | rows | 42.24 [42.14, 42.39] | 43.54 [43.54, 43.55] | 43.54 [43.54, 43.57] | 1.031 (disjoint) | 1.031 (disjoint) | 1.000 |

### Wall time, ms

| Table | Rows' bytes | Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 2008 [2008, 2009] | 2008 [2008, 2009] | 2008 [2008, 2008] | 1.000 | 1.000 | 1.000 |
| events | 1000 | rows | 2008 [2007, 2009] | 2007 [2007, 2007] | 2007 [2007, 2007] | 0.999 | 0.999 | 1.000 |
| items | 64 | a sum of every row's kind | 193 [192, 208] | 187 [187, 188] | 183 [182, 183] | 0.968 (disjoint) | 0.947 (disjoint) | 0.979 (disjoint) |
| items | 64 | filtered, one kind in a hundred | 194 [194, 194] | 188 [188, 191] | 143 [143, 144] | 0.970 (disjoint) | 0.736 (disjoint) | 0.760 (disjoint) |
| items | 64 | projected to its title | 234 [232, 234] | 229 [229, 230] | 207 [204, 207] | 0.980 (disjoint) | 0.884 (disjoint) | 0.903 (disjoint) |
| items | 64 | rows | 240 [239, 243] | 235 [233, 236] | 230 [230, 231] | 0.979 (disjoint) | 0.959 (disjoint) | 0.980 (disjoint) |
| items | 1000 | a sum of every row's kind | 256 [251, 258] | 232 [231, 233] | 226 [224, 227] | 0.907 (disjoint) | 0.883 (disjoint) | 0.973 (disjoint) |
| items | 1000 | filtered, one kind in a hundred | 259 [256, 260] | 234 [232, 235] | 163 [162, 163] | 0.902 (disjoint) | 0.627 (disjoint) | 0.695 (disjoint) |
| items | 1000 | projected to its title | 292 [290, 300] | 268 [267, 268] | 214 [213, 216] | 0.917 (disjoint) | 0.734 (disjoint) | 0.801 (disjoint) |
| items | 1000 | rows | 342 [336, 348] | 311 [310, 312] | 307 [305, 308] | 0.909 (disjoint) | 0.898 (disjoint) | 0.988 (disjoint) |

### The decision rules on system

- B's first clause, a kibibyte item's encode cpu a row in rows lower than A's, disjoint: held
- B's second clause, no way slower than A beyond its ranges: held
- C's first clause, the filtered and projected kibibyte items' encode cpu a row lower than B's, disjoint: held
- C's second clause, no way slower than A beyond its ranges: missed: items 64 filtered, one kind in a hundred: the client's cpu, ns a row
