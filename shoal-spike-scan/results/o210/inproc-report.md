Rounds a side: {'A': 4, 'B': 4}

### Archive reads

| Table | Rows' bytes | Way | A | B | B/A |
| --- | ---: | --- | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 1946 [1946, 1946] | 7.00 [7.00, 7.00] | 0.004 (disjoint) |
| events | 1000 | rows | 1946 [1946, 1946] | 7.00 [7.00, 7.00] | 0.004 (disjoint) |
| items | 64 | a sum of every row's kind | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | nan |
| items | 64 | filtered, one kind in a hundred | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | nan |
| items | 64 | projected to its title | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | nan |
| items | 64 | rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | nan |
| items | 1000 | a sum of every row's kind | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | nan |
| items | 1000 | filtered, one kind in a hundred | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | nan |
| items | 1000 | projected to its title | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | nan |
| items | 1000 | rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | nan |

### Partitions from memory

| Table | Rows' bytes | Way | A | B | B/A |
| --- | ---: | --- | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 2000 [2000, 2000] | 2000 [2000, 2000] | 1.000 |
| events | 1000 | rows | 2000 [2000, 2000] | 2000 [2000, 2000] | 1.000 |
| items | 64 | a sum of every row's kind | 200000 [200000, 200000] | 200000 [200000, 200000] | 1.000 |
| items | 64 | filtered, one kind in a hundred | 200000 [200000, 200000] | 200000 [200000, 200000] | 1.000 |
| items | 64 | projected to its title | 200000 [200000, 200000] | 200000 [200000, 200000] | 1.000 |
| items | 64 | rows | 200000 [200000, 200000] | 200000 [200000, 200000] | 1.000 |
| items | 1000 | a sum of every row's kind | 200000 [200000, 200000] | 200000 [200000, 200000] | 1.000 |
| items | 1000 | filtered, one kind in a hundred | 200000 [200000, 200000] | 200000 [200000, 200000] | 1.000 |
| items | 1000 | projected to its title | 200000 [200000, 200000] | 200000 [200000, 200000] | 1.000 |
| items | 1000 | rows | 200000 [200000, 200000] | 200000 [200000, 200000] | 1.000 |

### Wall time, ms

| Table | Rows' bytes | Way | A | B | B/A |
| --- | ---: | --- | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 1854 [1755, 1868] | 99.13 [98.93, 100.63] | 0.053 (disjoint) |
| events | 1000 | rows | 1880 [1785, 1885] | 167 [165, 168] | 0.089 (disjoint) |
| items | 64 | a sum of every row's kind | 155 [152, 162] | 151 [149, 157] | 0.975 |
| items | 64 | filtered, one kind in a hundred | 118 [118, 122] | 119 [118, 123] | 1.002 |
| items | 64 | projected to its title | 159 [156, 170] | 156 [156, 168] | 0.982 |
| items | 64 | rows | 193 [189, 195] | 189 [189, 251] | 0.978 |
| items | 1000 | a sum of every row's kind | 192 [190, 199] | 192 [191, 193] | 1.000 |
| items | 1000 | filtered, one kind in a hundred | 138 [136, 143] | 137 [137, 138] | 0.995 |
| items | 1000 | projected to its title | 172 [165, 189] | 167 [166, 170] | 0.975 |
| items | 1000 | rows | 277 [262, 296] | 266 [266, 269] | 0.962 |

### The shard's cpu, ms

| Table | Rows' bytes | Way | A | B | B/A |
| --- | ---: | --- | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 221 [214, 232] | 97.71 [97.53, 97.94] | 0.441 (disjoint) |
| events | 1000 | rows | 293 [287, 299] | 152 [150, 153] | 0.518 (disjoint) |
| items | 64 | a sum of every row's kind | 153 [149, 160] | 149 [147, 155] | 0.975 |
| items | 64 | filtered, one kind in a hundred | 116 [115, 119] | 116 [115, 121] | 1.002 |
| items | 64 | projected to its title | 151 [148, 161] | 148 [147, 159] | 0.981 |
| items | 64 | rows | 181 [177, 183] | 177 [177, 239] | 0.977 |
| items | 1000 | a sum of every row's kind | 187 [185, 195] | 187 [185, 188] | 0.999 |
| items | 1000 | filtered, one kind in a hundred | 133 [130, 139] | 133 [131, 133] | 0.997 |
| items | 1000 | projected to its title | 164 [157, 181] | 160 [158, 162] | 0.974 |
| items | 1000 | rows | 254 [243, 271] | 246 [245, 250] | 0.967 |

### The client's cpu, ms

| Table | Rows' bytes | Way | A | B | B/A |
| --- | ---: | --- | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 6.50 [6.01, 8.25] | 4.32 [4.24, 5.32] | 0.665 (disjoint) |
| events | 1000 | rows | 67.88 [67.17, 68.77] | 44.42 [43.99, 44.86] | 0.654 (disjoint) |
| items | 64 | a sum of every row's kind | 0.95 [0.91, 1.22] | 0.97 [0.93, 1.15] | 1.025 |
| items | 64 | filtered, one kind in a hundred | 1.35 [1.35, 1.36] | 1.37 [1.35, 1.47] | 1.013 |
| items | 64 | projected to its title | 12.21 [12.15, 12.76] | 12.33 [12.24, 12.94] | 1.010 |
| items | 64 | rows | 17.74 [17.66, 18.27] | 17.78 [17.55, 19.92] | 1.003 |
| items | 1000 | a sum of every row's kind | 6.05 [5.44, 6.13] | 6.11 [6.10, 6.13] | 1.011 |
| items | 1000 | filtered, one kind in a hundred | 6.25 [5.40, 6.89] | 6.27 [5.71, 6.65] | 1.005 |
| items | 1000 | projected to its title | 13.16 [13.06, 13.59] | 13.36 [13.19, 13.86] | 1.016 |
| items | 1000 | rows | 52.76 [48.37, 56.95] | 50.21 [49.66, 51.29] | 0.952 |

### Merges and wave readers, ms

| Table | Rows' bytes | Way | A | B | B/A |
| --- | ---: | --- | ---: | ---: | ---: |
| events | 1000 | filtered, one kind in a hundred | 60.57 [60.51, 66.05] | 34.15 [34.05, 34.32] | 0.564 (disjoint) |
| events | 1000 | rows | 64.31 [64.12, 65.36] | 35.91 [35.43, 36.55] | 0.558 (disjoint) |
| items | 64 | a sum of every row's kind | 52.80 [51.91, 56.66] | 52.37 [52.21, 53.03] | 0.992 |
| items | 64 | filtered, one kind in a hundred | 51.37 [51.22, 55.12] | 51.47 [51.26, 52.58] | 1.002 |
| items | 64 | projected to its title | 52.12 [51.54, 56.16] | 51.81 [51.59, 53.04] | 0.994 |
| items | 64 | rows | 52.01 [51.53, 56.22] | 51.81 [51.72, 66.59] | 0.996 |
| items | 1000 | a sum of every row's kind | 58.88 [58.31, 59.81] | 59.16 [58.84, 60.06] | 1.005 |
| items | 1000 | filtered, one kind in a hundred | 57.83 [56.78, 59.69] | 57.65 [57.29, 58.40] | 0.997 |
| items | 1000 | projected to its title | 57.13 [56.67, 60.45] | 57.17 [56.85, 58.15] | 1.001 |
| items | 1000 | rows | 59.32 [58.07, 62.09] | 59.20 [58.47, 59.60] | 0.998 |

### O210's criteria

- The events' archive reads in rows, B at most 1% of A's: B 7.00 [7.00, 7.00] against A 1946 [1946, 1946], held
- Their wall time, B at most half A's, the ranges disjoint: B 167 [165, 168] against A 1880 [1785, 1885], held
