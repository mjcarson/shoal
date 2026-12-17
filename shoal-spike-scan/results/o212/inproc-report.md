# O212's in-process A/B: the report

Written by `inproc-report.py` from the runs `inproc.sh` wrote to `../shoal-benchmarks/shoal-spike-scan/results/o212/inproc` (2026-12-17, europa, one shard on cpu 8, the client on 12 to 14, mimalloc, europa's tmdb node stopped, reef.service running). Side A is `f44ea802`, side B O212's commit `4f88c389`.

Rounds: A 4, B 4, on mimalloc; a cell is a side's median [least, greatest].

### The shard's cpu, ns a row

| State | Items | Rows | Way | A | B | B − A | B/A |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 1,015 [1,013, 1,040] | 957 [953, 963] | -57.86 | 0.943 (disjoint) |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 1,090 [1,089, 1,117] | 1,016 [1,013, 1,020] | -74.08 | 0.932 (disjoint) |
| archived | 64 B | 200,000 | projected to its title | 1,199 [1,184, 1,218] | 1,109 [1,103, 1,114] | -89.85 | 0.925 (disjoint) |
| archived | 64 B | 200,000 | rows | 1,188 [1,175, 1,205] | 1,109 [1,098, 1,110] | -78.89 | 0.934 (disjoint) |
| archived | 1000 B | 50,000 | a sum of every row's kind | 2,200 [2,184, 2,249] | 1,904 [1,897, 1,912] | -296 | 0.865 (disjoint) |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 2,240 [2,223, 2,253] | 1,931 [1,913, 1,946] | -309 | 0.862 (disjoint) |
| archived | 1000 B | 50,000 | projected to its title | 2,453 [2,447, 2,461] | 2,123 [2,106, 2,136] | -330 | 0.866 (disjoint) |
| archived | 1000 B | 50,000 | rows | 2,679 [2,657, 2,741] | 2,362 [2,345, 2,370] | -316 | 0.882 (disjoint) |
| archived | 1000 B | 200,000 | a sum of every row's kind | 2,044 [2,035, 2,047] | 1,925 [1,919, 1,952] | -119 | 0.942 (disjoint) |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 2,066 [2,057, 2,072] | 1,942 [1,938, 1,975] | -125 | 0.940 (disjoint) |
| archived | 1000 B | 200,000 | projected to its title | 2,164 [2,150, 2,168] | 2,036 [2,014, 2,060] | -127 | 0.941 (disjoint) |
| archived | 1000 B | 200,000 | rows | 2,367 [2,361, 2,373] | 2,220 [2,217, 2,230] | -147 | 0.938 (disjoint) |
| resident | 64 B | 200,000 | a sum of every row's kind | 754 [752, 758] | 690 [679, 697] | -64.23 | 0.915 (disjoint) |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 583 [581, 601] | 517 [513, 519] | -66.32 | 0.886 (disjoint) |
| resident | 64 B | 200,000 | projected to its title | 742 [737, 746] | 676 [670, 676] | -65.97 | 0.911 (disjoint) |
| resident | 64 B | 200,000 | rows | 898 [898, 902] | 829 [819, 833] | -68.41 | 0.924 (disjoint) |
| resident | 1000 B | 50,000 | a sum of every row's kind | 1,435 [1,414, 1,460] | 1,177 [1,166, 1,185] | -258 | 0.820 (disjoint) |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 1,116 [1,108, 1,140] | 868 [859, 878] | -248 | 0.778 (disjoint) |
| resident | 1000 B | 50,000 | projected to its title | 1,278 [1,270, 1,303] | 1,038 [1,033, 1,042] | -240 | 0.812 (disjoint) |
| resident | 1000 B | 50,000 | rows | 1,726 [1,697, 1,737] | 1,475 [1,460, 1,490] | -251 | 0.854 (disjoint) |
| resident | 1000 B | 200,000 | a sum of every row's kind | 930 [930, 935] | 867 [860, 872] | -63.09 | 0.932 (disjoint) |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 659 [656, 661] | 589 [588, 595] | -69.22 | 0.895 (disjoint) |
| resident | 1000 B | 200,000 | projected to its title | 791 [784, 794] | 720 [720, 722] | -70.40 | 0.911 (disjoint) |
| resident | 1000 B | 200,000 | rows | 1,245 [1,235, 1,250] | 1,153 [1,150, 1,155] | -92.28 | 0.926 (disjoint) |

### The shard's system time, ns a row

| State | Items | Rows | Way | A | B | B − A | B/A |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 100 [100, 100] | 50.00 [0.00, 50.00] | -50.00 | 0.500 (disjoint) |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 100 [100, 150] | 75.00 [50.00, 100] | -25.00 | 0.750 |
| archived | 64 B | 200,000 | projected to its title | 175 [150, 200] | 100 [100, 100] | -75.00 | 0.571 (disjoint) |
| archived | 64 B | 200,000 | rows | 150 [150, 200] | 100 [100, 100] | -50.00 | 0.667 (disjoint) |
| archived | 1000 B | 50,000 | a sum of every row's kind | 400 [400, 600] | 200 [200, 200] | -200 | 0.500 (disjoint) |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 400 [400, 400] | 200 [200, 400] | -200 | 0.500 |
| archived | 1000 B | 50,000 | projected to its title | 500 [400, 600] | 200 [200, 200] | -300 | 0.400 (disjoint) |
| archived | 1000 B | 50,000 | rows | 800 [600, 800] | 400 [400, 600] | -400 | 0.500 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 450 [450, 500] | 375 [350, 400] | -75.00 | 0.833 (disjoint) |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 475 [450, 500] | 350 [350, 400] | -125 | 0.737 (disjoint) |
| archived | 1000 B | 200,000 | projected to its title | 500 [500, 500] | 400 [400, 450] | -100 | 0.800 (disjoint) |
| archived | 1000 B | 200,000 | rows | 650 [600, 700] | 575 [550, 650] | -75.00 | 0.885 |
| resident | 64 B | 200,000 | a sum of every row's kind | 50.00 [50.00, 50.00] | 25.00 [0.00, 50.00] | -25.00 | 0.500 |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 75.00 [50.00, 100] | 50.00 [0.00, 50.00] | -25.00 | 0.667 |
| resident | 64 B | 200,000 | projected to its title | 100 [100, 100] | 75.00 [50.00, 100] | -25.00 | 0.750 |
| resident | 64 B | 200,000 | rows | 100 [100, 100] | 75.00 [50.00, 100] | -25.00 | 0.750 |
| resident | 1000 B | 50,000 | a sum of every row's kind | 200 [200, 200] | 0.00 [0.00, 0.00] | -200 | 0.000 (disjoint) |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 200 [200, 200] | 0.00 [0.00, 200] | -200 | 0.000 |
| resident | 1000 B | 50,000 | projected to its title | 200 [200, 400] | 200 [0.00, 200] | 0.00 | 1.000 |
| resident | 1000 B | 50,000 | rows | 400 [200, 400] | 200 [200, 400] | -200 | 0.500 |
| resident | 1000 B | 200,000 | a sum of every row's kind | 100 [50.00, 100] | 50.00 [50.00, 50.00] | -50.00 | 0.500 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 100 [100, 100] | 50.00 [50.00, 50.00] | -50.00 | 0.500 (disjoint) |
| resident | 1000 B | 200,000 | projected to its title | 100 [100, 150] | 100 [50.00, 100] | 0.00 | 1.000 |
| resident | 1000 B | 200,000 | rows | 250 [200, 250] | 200 [150, 200] | -50.00 | 0.800 |

### The shard's user time, ns a row

| State | Items | Rows | Way | A | B | B − A | B/A |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 950 [900, 950] | 925 [900, 950] | -25.00 | 0.974 |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 975 [950, 1,000] | 950 [950, 1,000] | -25.00 | 0.974 |
| archived | 64 B | 200,000 | projected to its title | 1,050 [1,000, 1,150] | 1,000 [950, 1,050] | -50.00 | 0.952 |
| archived | 64 B | 200,000 | rows | 1,050 [1,000, 1,100] | 1,000 [1,000, 1,000] | -50.00 | 0.952 |
| archived | 1000 B | 50,000 | a sum of every row's kind | 1,800 [1,600, 1,800] | 1,600 [1,600, 1,800] | -200 | 0.889 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 1,800 [1,800, 1,800] | 1,600 [1,600, 1,800] | -200 | 0.889 |
| archived | 1000 B | 50,000 | projected to its title | 2,000 [2,000, 2,000] | 1,800 [1,800, 2,000] | -200 | 0.900 |
| archived | 1000 B | 50,000 | rows | 2,000 [2,000, 2,000] | 1,800 [1,800, 2,000] | -200 | 0.900 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 1,600 [1,550, 1,600] | 1,600 [1,500, 1,600] | 0.00 | 1.000 |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 1,600 [1,550, 1,600] | 1,600 [1,550, 1,650] | 0.00 | 1.000 |
| archived | 1000 B | 200,000 | projected to its title | 1,650 [1,600, 1,650] | 1,600 [1,600, 1,650] | -50.00 | 0.970 |
| archived | 1000 B | 200,000 | rows | 1,700 [1,650, 1,750] | 1,650 [1,600, 1,700] | -50.00 | 0.971 |
| resident | 64 B | 200,000 | a sum of every row's kind | 700 [700, 700] | 650 [650, 650] | -50.00 | 0.929 (disjoint) |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 500 [500, 550] | 500 [500, 500] | 0.00 | 1.000 |
| resident | 64 B | 200,000 | projected to its title | 650 [650, 650] | 600 [600, 600] | -50.00 | 0.923 (disjoint) |
| resident | 64 B | 200,000 | rows | 800 [800, 800] | 750 [750, 750] | -50.00 | 0.938 (disjoint) |
| resident | 1000 B | 50,000 | a sum of every row's kind | 1,200 [1,200, 1,200] | 1,000 [1,000, 1,200] | -200 | 0.833 |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 1,000 [800, 1,000] | 800 [800, 800] | -200 | 0.800 |
| resident | 1000 B | 50,000 | projected to its title | 1,000 [1,000, 1,000] | 800 [800, 1,000] | -200 | 0.800 |
| resident | 1000 B | 50,000 | rows | 1,400 [1,400, 1,400] | 1,200 [1,200, 1,200] | -200 | 0.857 (disjoint) |
| resident | 1000 B | 200,000 | a sum of every row's kind | 850 [850, 850] | 800 [800, 850] | -50.00 | 0.941 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 600 [550, 600] | 550 [550, 550] | -50.00 | 0.917 |
| resident | 1000 B | 200,000 | projected to its title | 675 [650, 700] | 650 [600, 650] | -25.00 | 0.963 |
| resident | 1000 B | 200,000 | rows | 1,000 [1,000, 1,050] | 950 [950, 950] | -50.00 | 0.950 (disjoint) |

### Merges and wave readers, ns a row (A by the thread's clock, B by the wall)

| State | Items | Rows | Way | A | B | B − A | B/A |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 691 [688, 717] | 656 [653, 660] | -34.65 | 0.950 (disjoint) |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 710 [709, 737] | 666 [664, 669] | -43.28 | 0.939 (disjoint) |
| archived | 64 B | 200,000 | projected to its title | 713 [702, 736] | 659 [653, 662] | -54.08 | 0.924 (disjoint) |
| archived | 64 B | 200,000 | rows | 706 [697, 729] | 655 [654, 657] | -50.87 | 0.928 (disjoint) |
| archived | 1000 B | 50,000 | a sum of every row's kind | 1,256 [1,247, 1,292] | 1,063 [1,059, 1,063] | -194 | 0.846 (disjoint) |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 1,266 [1,253, 1,288] | 1,065 [1,051, 1,075] | -201 | 0.841 (disjoint) |
| archived | 1000 B | 50,000 | projected to its title | 1,305 [1,302, 1,311] | 1,089 [1,076, 1,092] | -216 | 0.834 (disjoint) |
| archived | 1000 B | 50,000 | rows | 1,327 [1,315, 1,375] | 1,112 [1,105, 1,119] | -216 | 0.838 (disjoint) |
| archived | 1000 B | 200,000 | a sum of every row's kind | 1,237 [1,232, 1,246] | 1,162 [1,141, 1,179] | -74.71 | 0.940 (disjoint) |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 1,242 [1,240, 1,253] | 1,162 [1,141, 1,185] | -79.58 | 0.936 (disjoint) |
| archived | 1000 B | 200,000 | projected to its title | 1,210 [1,201, 1,216] | 1,126 [1,108, 1,141] | -84.12 | 0.930 (disjoint) |
| archived | 1000 B | 200,000 | rows | 1,221 [1,215, 1,230] | 1,127 [1,123, 1,136] | -94.25 | 0.923 (disjoint) |
| resident | 64 B | 200,000 | a sum of every row's kind | 270 [268, 271] | 248 [248, 249] | -21.66 | 0.920 (disjoint) |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 264 [264, 265] | 243 [243, 244] | -21.20 | 0.920 (disjoint) |
| resident | 64 B | 200,000 | projected to its title | 266 [264, 266] | 245 [245, 247] | -20.17 | 0.924 (disjoint) |
| resident | 64 B | 200,000 | rows | 265 [264, 266] | 246 [245, 246] | -19.54 | 0.926 (disjoint) |
| resident | 1000 B | 50,000 | a sum of every row's kind | 410 [406, 433] | 332 [329, 338] | -77.53 | 0.811 (disjoint) |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 399 [397, 422] | 326 [324, 331] | -72.81 | 0.818 (disjoint) |
| resident | 1000 B | 50,000 | projected to its title | 397 [395, 421] | 327 [326, 333] | -70.40 | 0.823 (disjoint) |
| resident | 1000 B | 50,000 | rows | 406 [404, 427] | 332 [330, 337] | -73.38 | 0.819 (disjoint) |
| resident | 1000 B | 200,000 | a sum of every row's kind | 298 [298, 299] | 278 [274, 279] | -20.46 | 0.931 (disjoint) |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 293 [292, 294] | 271 [270, 272] | -21.83 | 0.925 (disjoint) |
| resident | 1000 B | 200,000 | projected to its title | 289 [288, 291] | 271 [269, 272] | -18.20 | 0.937 (disjoint) |
| resident | 1000 B | 200,000 | rows | 299 [298, 300] | 278 [276, 278] | -21.22 | 0.929 (disjoint) |

### Tasks, ns a row (A by the thread's clock, B by the wall)

| State | Items | Rows | Way | A | B | B − A | B/A |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 202 [201, 203] | 193 [191, 194] | -8.91 | 0.956 (disjoint) |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 184 [183, 184] | 173 [172, 175] | -11.11 | 0.940 (disjoint) |
| archived | 64 B | 200,000 | projected to its title | 216 [215, 223] | 204 [202, 205] | -12.32 | 0.943 (disjoint) |
| archived | 64 B | 200,000 | rows | 206 [204, 208] | 195 [193, 196] | -11.21 | 0.946 (disjoint) |
| archived | 1000 B | 50,000 | a sum of every row's kind | 305 [303, 309] | 260 [258, 269] | -44.95 | 0.853 (disjoint) |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 322 [320, 325] | 279 [276, 283] | -43.03 | 0.866 (disjoint) |
| archived | 1000 B | 50,000 | projected to its title | 372 [366, 375] | 325 [321, 327] | -47.08 | 0.873 (disjoint) |
| archived | 1000 B | 50,000 | rows | 403 [396, 409] | 359 [354, 367] | -43.63 | 0.892 (disjoint) |
| archived | 1000 B | 200,000 | a sum of every row's kind | 202 [201, 204] | 191 [189, 193] | -11.32 | 0.944 (disjoint) |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 213 [213, 215] | 201 [199, 202] | -12.71 | 0.940 (disjoint) |
| archived | 1000 B | 200,000 | projected to its title | 245 [244, 248] | 231 [231, 233] | -14.11 | 0.942 (disjoint) |
| archived | 1000 B | 200,000 | rows | 282 [281, 283] | 262 [261, 274] | -19.72 | 0.930 (disjoint) |
| resident | 64 B | 200,000 | a sum of every row's kind | 64.63 [64.56, 64.75] | 54.46 [53.97, 54.98] | -10.18 | 0.843 (disjoint) |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 40.38 [40.15, 40.48] | 28.70 [28.30, 29.26] | -11.68 | 0.711 (disjoint) |
| resident | 64 B | 200,000 | projected to its title | 70.53 [70.39, 70.93] | 58.69 [58.42, 59.40] | -11.84 | 0.832 (disjoint) |
| resident | 64 B | 200,000 | rows | 95.39 [94.95, 95.74] | 83.12 [82.80, 84.19] | -12.28 | 0.871 (disjoint) |
| resident | 1000 B | 50,000 | a sum of every row's kind | 151 [148, 152] | 106 [104, 107] | -45.49 | 0.700 (disjoint) |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 115 [113, 116] | 70.04 [69.72, 70.35] | -44.98 | 0.609 (disjoint) |
| resident | 1000 B | 50,000 | projected to its title | 155 [152, 155] | 107 [106, 109] | -47.11 | 0.695 (disjoint) |
| resident | 1000 B | 50,000 | rows | 240 [236, 243] | 194 [191, 194] | -46.59 | 0.806 (disjoint) |
| resident | 1000 B | 200,000 | a sum of every row's kind | 83.27 [83.03, 83.78] | 72.12 [71.58, 72.50] | -11.15 | 0.866 (disjoint) |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 42.83 [42.49, 43.52] | 31.34 [30.93, 32.15] | -11.49 | 0.732 (disjoint) |
| resident | 1000 B | 200,000 | projected to its title | 71.82 [71.14, 72.09] | 59.31 [58.96, 59.40] | -12.51 | 0.826 (disjoint) |
| resident | 1000 B | 200,000 | rows | 153 [151, 156] | 140 [139, 142] | -13.61 | 0.911 (disjoint) |

### Loop steps, ns a row

| State | Items | Rows | Way | A | B | B − A | B/A |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 9.00 [8.98, 9.04] | 9.33 [9.15, 9.46] | 0.33 | 1.037 (disjoint) |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 9.59 [9.43, 9.64] | 9.84 [9.78, 9.96] | 0.25 | 1.027 (disjoint) |
| archived | 64 B | 200,000 | projected to its title | 11.55 [11.48, 11.82] | 12.05 [11.97, 12.22] | 0.50 | 1.043 (disjoint) |
| archived | 64 B | 200,000 | rows | 11.48 [11.36, 11.55] | 12.00 [11.89, 12.14] | 0.52 | 1.046 (disjoint) |
| archived | 1000 B | 50,000 | a sum of every row's kind | 37.44 [37.11, 37.53] | 38.29 [37.76, 38.86] | 0.85 | 1.023 (disjoint) |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 37.42 [37.34, 38.35] | 38.30 [37.96, 38.65] | 0.87 | 1.023 |
| archived | 1000 B | 50,000 | projected to its title | 40.82 [40.48, 41.90] | 42.20 [41.99, 42.27] | 1.38 | 1.034 (disjoint) |
| archived | 1000 B | 50,000 | rows | 40.20 [39.87, 41.16] | 41.76 [41.25, 42.28] | 1.56 | 1.039 (disjoint) |
| archived | 1000 B | 200,000 | a sum of every row's kind | 10.95 [10.88, 11.08] | 11.39 [11.21, 11.65] | 0.45 | 1.041 (disjoint) |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 11.15 [10.98, 11.24] | 11.40 [11.26, 11.59] | 0.24 | 1.022 (disjoint) |
| archived | 1000 B | 200,000 | projected to its title | 13.87 [13.73, 14.06] | 14.40 [14.16, 14.51] | 0.53 | 1.038 (disjoint) |
| archived | 1000 B | 200,000 | rows | 13.80 [13.58, 14.06] | 14.36 [14.19, 14.44] | 0.56 | 1.041 (disjoint) |
| resident | 64 B | 200,000 | a sum of every row's kind | 298 [297, 300] | 297 [289, 303] | -0.64 | 0.998 |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 158 [156, 174] | 157 [155, 160] | -0.92 | 0.994 |
| resident | 64 B | 200,000 | projected to its title | 212 [210, 216] | 211 [206, 211] | -1.15 | 0.995 |
| resident | 64 B | 200,000 | rows | 330 [328, 331] | 327 [317, 330] | -2.74 | 0.992 |
| resident | 1000 B | 50,000 | a sum of every row's kind | 457 [443, 460] | 448 [437, 454] | -9.56 | 0.979 |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 191 [190, 197] | 187 [174, 199] | -4.33 | 0.977 |
| resident | 1000 B | 50,000 | projected to its title | 252 [250, 254] | 251 [250, 253] | -0.80 | 0.997 |
| resident | 1000 B | 50,000 | rows | 455 [453, 459] | 454 [450, 457] | -1.28 | 0.997 |
| resident | 1000 B | 200,000 | a sum of every row's kind | 392 [392, 394] | 393 [389, 397] | 1.39 | 1.004 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 170 [169, 170] | 169 [168, 172] | -0.82 | 0.995 |
| resident | 1000 B | 200,000 | projected to its title | 216 [212, 221] | 212 [210, 215] | -4.50 | 0.979 |
| resident | 1000 B | 200,000 | rows | 422 [420, 425] | 407 [407, 411] | -14.89 | 0.965 (disjoint) |

### Merge polls a walk

| State | Items | Rows | Way | A | B | B − A | B/A |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 1.09 [1.09, 1.09] | 1.09 [1.09, 1.09] | -0.00 | 0.999 |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 1.21 [1.20, 1.21] | 1.21 [1.21, 1.21] | 0.01 | 1.005 (disjoint) |
| archived | 64 B | 200,000 | projected to its title | 1.19 [1.19, 1.19] | 1.20 [1.20, 1.20] | 0.01 | 1.006 (disjoint) |
| archived | 64 B | 200,000 | rows | 1.19 [1.19, 1.19] | 1.20 [1.19, 1.20] | 0.01 | 1.006 (disjoint) |
| archived | 1000 B | 50,000 | a sum of every row's kind | 1.12 [1.12, 1.12] | 1.12 [1.12, 1.12] | 0.00 | 1.001 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 1.12 [1.12, 1.12] | 1.12 [1.12, 1.12] | 0.00 | 1.001 (disjoint) |
| archived | 1000 B | 50,000 | projected to its title | 1.15 [1.15, 1.15] | 1.15 [1.15, 1.15] | 0.00 | 1.002 (disjoint) |
| archived | 1000 B | 50,000 | rows | 1.16 [1.16, 1.16] | 1.16 [1.16, 1.17] | 0.00 | 1.003 (disjoint) |
| archived | 1000 B | 200,000 | a sum of every row's kind | 1.93 [1.91, 1.94] | 2.03 [2.01, 2.04] | 0.10 | 1.052 (disjoint) |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 1.93 [1.92, 1.94] | 2.04 [2.01, 2.04] | 0.11 | 1.055 (disjoint) |
| archived | 1000 B | 200,000 | projected to its title | 1.92 [1.91, 1.94] | 2.03 [2.02, 2.04] | 0.11 | 1.056 (disjoint) |
| archived | 1000 B | 200,000 | rows | 1.93 [1.92, 1.94] | 2.02 [2.00, 2.04] | 0.09 | 1.048 (disjoint) |
| resident | 64 B | 200,000 | a sum of every row's kind | 2.02 [2.02, 2.02] | 2.02 [2.02, 2.02] | -0.00 | 1.000 |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 1.97 [1.97, 2.00] | 1.97 [1.96, 1.98] | -0.00 | 0.998 |
| resident | 64 B | 200,000 | projected to its title | 1.74 [1.74, 1.74] | 1.74 [1.74, 1.74] | -0.00 | 0.999 |
| resident | 64 B | 200,000 | rows | 1.74 [1.74, 1.74] | 1.74 [1.74, 1.74] | -0.00 | 1.000 |
| resident | 1000 B | 50,000 | a sum of every row's kind | 1.78 [1.75, 1.78] | 1.76 [1.75, 1.77] | -0.02 | 0.990 |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 1.71 [1.71, 1.71] | 1.71 [1.71, 1.71] | 0.00 | 1.000 |
| resident | 1000 B | 50,000 | projected to its title | 1.60 [1.60, 1.60] | 1.60 [1.60, 1.60] | 0.00 | 1.000 |
| resident | 1000 B | 50,000 | rows | 1.64 [1.64, 1.64] | 1.64 [1.63, 1.64] | -0.00 | 1.000 |
| resident | 1000 B | 200,000 | a sum of every row's kind | 2.05 [2.05, 2.05] | 2.05 [2.05, 2.05] | 0.00 | 1.000 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 2.03 [2.02, 2.03] | 2.03 [2.03, 2.03] | -0.00 | 1.000 |
| resident | 1000 B | 200,000 | projected to its title | 1.74 [1.74, 1.74] | 1.74 [1.73, 1.74] | 0.00 | 1.000 |
| resident | 1000 B | 200,000 | rows | 1.76 [1.76, 1.76] | 1.76 [1.76, 1.76] | -0.00 | 0.999 |

### Reader polls a walk

| State | Items | Rows | Way | A | B | B − A | B/A |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 1.12 [1.11, 1.12] | 1.11 [1.11, 1.12] | -0.00 | 0.999 |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 1.32 [1.32, 1.33] | 1.33 [1.33, 1.33] | 0.01 | 1.005 (disjoint) |
| archived | 64 B | 200,000 | projected to its title | 1.29 [1.29, 1.29] | 1.29 [1.29, 1.30] | 0.01 | 1.004 (disjoint) |
| archived | 64 B | 200,000 | rows | 1.29 [1.29, 1.29] | 1.29 [1.29, 1.29] | 0.00 | 1.004 (disjoint) |
| archived | 1000 B | 50,000 | a sum of every row's kind | 1.19 [1.19, 1.20] | 1.20 [1.20, 1.20] | 0.00 | 1.002 (disjoint) |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 1.19 [1.19, 1.20] | 1.20 [1.20, 1.20] | 0.00 | 1.001 (disjoint) |
| archived | 1000 B | 50,000 | projected to its title | 1.25 [1.25, 1.25] | 1.26 [1.25, 1.26] | 0.01 | 1.005 (disjoint) |
| archived | 1000 B | 50,000 | rows | 1.29 [1.29, 1.29] | 1.29 [1.29, 1.29] | 0.01 | 1.005 (disjoint) |
| archived | 1000 B | 200,000 | a sum of every row's kind | 2.28 [2.26, 2.29] | 2.37 [2.35, 2.39] | 0.09 | 1.038 (disjoint) |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 2.28 [2.28, 2.29] | 2.38 [2.36, 2.40] | 0.10 | 1.042 (disjoint) |
| archived | 1000 B | 200,000 | projected to its title | 2.28 [2.27, 2.29] | 2.38 [2.37, 2.40] | 0.10 | 1.043 (disjoint) |
| archived | 1000 B | 200,000 | rows | 2.35 [2.34, 2.36] | 2.44 [2.41, 2.46] | 0.09 | 1.040 (disjoint) |
| resident | 64 B | 200,000 | a sum of every row's kind | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 | 0.000 |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 | 0.000 |
| resident | 64 B | 200,000 | projected to its title | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 | 0.000 |
| resident | 64 B | 200,000 | rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 | 0.000 |
| resident | 1000 B | 50,000 | a sum of every row's kind | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 | 0.000 |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 | 0.000 |
| resident | 1000 B | 50,000 | projected to its title | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 | 0.000 |
| resident | 1000 B | 50,000 | rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 | 0.000 |
| resident | 1000 B | 200,000 | a sum of every row's kind | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 | 0.000 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 | 0.000 |
| resident | 1000 B | 200,000 | projected to its title | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 | 0.000 |
| resident | 1000 B | 200,000 | rows | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 | 0.000 |

### The client's cpu, ns a row

| State | Items | Rows | Way | A | B | B − A | B/A |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 5.17 [4.84, 5.78] | 5.08 [4.87, 5.23] | -0.09 | 0.982 |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 6.53 [6.43, 6.77] | 6.74 [6.27, 6.88] | 0.21 | 1.032 |
| archived | 64 B | 200,000 | projected to its title | 128 [106, 131] | 121 [104, 130] | -7.47 | 0.942 |
| archived | 64 B | 200,000 | rows | 177 [143, 181] | 159 [138, 179] | -17.02 | 0.904 |
| archived | 1000 B | 50,000 | a sum of every row's kind | 31.12 [30.57, 33.17] | 32.03 [31.90, 32.45] | 0.92 | 1.029 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 36.66 [35.19, 36.93] | 37.75 [36.56, 39.89] | 1.09 | 1.030 |
| archived | 1000 B | 50,000 | projected to its title | 144 [143, 148] | 143 [141, 143] | -1.18 | 0.992 |
| archived | 1000 B | 50,000 | rows | 460 [443, 464] | 421 [411, 445] | -39.59 | 0.914 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 26.99 [26.84, 27.21] | 27.14 [26.13, 27.46] | 0.15 | 1.006 |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 33.35 [31.71, 34.37] | 33.22 [31.92, 34.96] | -0.13 | 0.996 |
| archived | 1000 B | 200,000 | projected to its title | 135 [133, 136] | 136 [132, 136] | 1.17 | 1.009 |
| archived | 1000 B | 200,000 | rows | 389 [382, 396] | 388 [380, 398] | -0.44 | 0.999 |
| resident | 64 B | 200,000 | a sum of every row's kind | 4.99 [4.81, 5.36] | 5.21 [4.91, 5.33] | 0.22 | 1.044 |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 6.85 [6.58, 7.16] | 7.01 [6.64, 7.30] | 0.17 | 1.024 |
| resident | 64 B | 200,000 | projected to its title | 60.13 [59.83, 60.32] | 60.91 [59.89, 61.48] | 0.78 | 1.013 |
| resident | 64 B | 200,000 | rows | 88.39 [88.28, 88.61] | 88.82 [88.46, 90.07] | 0.43 | 1.005 |
| resident | 1000 B | 50,000 | a sum of every row's kind | 52.19 [51.26, 57.10] | 55.03 [51.14, 56.01] | 2.84 | 1.054 |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 62.56 [58.99, 64.49] | 64.37 [63.32, 68.98] | 1.82 | 1.029 |
| resident | 1000 B | 50,000 | projected to its title | 96.87 [91.78, 102] | 88.93 [88.10, 94.33] | -7.94 | 0.918 |
| resident | 1000 B | 50,000 | rows | 353 [347, 364] | 327 [308, 331] | -25.97 | 0.926 (disjoint) |
| resident | 1000 B | 200,000 | a sum of every row's kind | 33.35 [32.22, 34.38] | 32.96 [32.64, 34.11] | -0.39 | 0.988 |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 36.25 [34.79, 38.15] | 33.59 [30.33, 37.01] | -2.66 | 0.927 |
| resident | 1000 B | 200,000 | projected to its title | 66.47 [65.87, 67.50] | 67.32 [66.14, 69.02] | 0.85 | 1.013 |
| resident | 1000 B | 200,000 | rows | 258 [254, 261] | 255 [253, 256] | -3.63 | 0.986 |

### Wall time, ms

| State | Items | Rows | Way | A | B | B − A | B/A |
| --- | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| archived | 64 B | 200,000 | a sum of every row's kind | 400 [385, 417] | 411 [405, 417] | 10.37 | 1.026 |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | 484 [482, 487] | 476 [474, 481] | -7.68 | 0.984 (disjoint) |
| archived | 64 B | 200,000 | projected to its title | 488 [483, 489] | 478 [473, 483] | -10.33 | 0.979 |
| archived | 64 B | 200,000 | rows | 488 [487, 489] | 478 [473, 480] | -9.81 | 0.980 (disjoint) |
| archived | 1000 B | 50,000 | a sum of every row's kind | 428 [421, 445] | 435 [419, 451] | 7.59 | 1.018 |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | 435 [426, 442] | 428 [420, 445] | -6.15 | 0.986 |
| archived | 1000 B | 50,000 | projected to its title | 459 [449, 471] | 451 [439, 469] | -7.98 | 0.983 |
| archived | 1000 B | 50,000 | rows | 498 [488, 508] | 489 [475, 493] | -9.22 | 0.981 |
| archived | 1000 B | 200,000 | a sum of every row's kind | 1,968 [1,957, 1,971] | 1,901 [1,887, 1,919] | -67.54 | 0.966 (disjoint) |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | 1,970 [1,957, 1,974] | 1,905 [1,888, 1,933] | -65.60 | 0.967 (disjoint) |
| archived | 1000 B | 200,000 | projected to its title | 2,100 [2,085, 2,104] | 2,016 [2,011, 2,035] | -83.30 | 0.960 (disjoint) |
| archived | 1000 B | 200,000 | rows | 2,148 [2,138, 2,156] | 2,061 [2,052, 2,078] | -87.21 | 0.959 (disjoint) |
| resident | 64 B | 200,000 | a sum of every row's kind | 153 [153, 154] | 140 [138, 142] | -12.85 | 0.916 (disjoint) |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | 119 [118, 123] | 106 [105, 106] | -13.23 | 0.889 (disjoint) |
| resident | 64 B | 200,000 | projected to its title | 156 [156, 157] | 143 [143, 144] | -12.95 | 0.917 (disjoint) |
| resident | 64 B | 200,000 | rows | 192 [192, 193] | 178 [176, 179] | -13.70 | 0.929 (disjoint) |
| resident | 1000 B | 50,000 | a sum of every row's kind | 73.11 [71.98, 74.40] | 60.15 [59.66, 60.51] | -12.97 | 0.823 (disjoint) |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | 57.21 [56.81, 58.52] | 45.07 [44.50, 46.69] | -12.15 | 0.788 (disjoint) |
| resident | 1000 B | 50,000 | projected to its title | 66.03 [65.87, 67.14] | 54.06 [53.58, 54.20] | -11.97 | 0.819 (disjoint) |
| resident | 1000 B | 50,000 | rows | 94.42 [94.26, 95.26] | 81.26 [79.80, 81.82] | -13.16 | 0.861 (disjoint) |
| resident | 1000 B | 200,000 | a sum of every row's kind | 191 [191, 192] | 179 [177, 180] | -12.37 | 0.935 (disjoint) |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | 137 [137, 137] | 123 [121, 124] | -13.88 | 0.899 (disjoint) |
| resident | 1000 B | 200,000 | projected to its title | 166 [164, 166] | 152 [152, 152] | -14.01 | 0.915 (disjoint) |
| resident | 1000 B | 200,000 | rows | 270 [268, 272] | 252 [250, 253] | -18.73 | 0.931 (disjoint) |

### O212's criterion

- The shard's cpu an archived kibibyte row, every row handed out: A 2,367 [2,361, 2,373], B 2,220 [2,217, 2,230], 147 ns less, disjoint: met (at least 100 ns less, disjoint)
- reef figures (o212-archived-shard-ns): before [2367, 2361, 2373], after [2220, 2217, 2230]
