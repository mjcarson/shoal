# O219's purge budget in process: the reports

Written by [`inproc-report.py`](inproc-report.py) over `../shoal-benchmarks/shoal-spike-scan/results/o219/inproc/<run>`,
each run at `1fdb7797` with the fork at `996af4d`. [The README](README.md) says what was measured and what it found.

## O219's purge budget in process: runs

Medians and ranges over each side's runs (d100 4, b50 4, b25 4).

| Figure | d100 | b50 | b25 |
| --- | ---: | ---: | ---: |
| bursts past 100 µs a run | 235 [228, 240] | 2.5 [1, 6] | 8 [3, 14] |
| bursts past 500 µs a run | 9 [5, 13] | 0 [0, 0] | 0 [0, 0] |
| longest burst, µs | 1,270 [1,007, 1,574] | 202.5 [106, 245] | 254.5 [158, 433] |
| its returns | 66 [34, 115] | 1 [1, 1] | 1 [1, 1] |
| its MiB | 35.19 [29, 40.31] | 0.1562 [0.0625, 0.4375] | 0.09375 [0.0625, 0.125] |
| cpus a burst past 100 µs held | 4 [4, 4] | 1.5 [1, 2] | 2.5 [1, 3] |
| returns a second | 271.8 [257.1, 289.3] | 341.2 [313.8, 348.5] | 379.5 [361.2, 402.8] |
| MiB returned a second | 68.75 [68.06, 78.66] | 44.37 [40.26, 45.44] | 36.17 [33.46, 41.37] |
| longest single return, µs | 210.5 [104, 254] | 197 [96, 241] | 226.5 [153, 287] |
| other madvises past 50 µs a run | 0 [0, 0] | 0 [0, 1] | 0 [0, 1] |
| longest other madvise, µs | 0 [0, 0] | 0 [0, 61] | 0 [0, 3,047] |
| node's faults a second, traced cpus | 13,414 [12,375, 14,525] | 8,688 [8,403, 10,131] | 8,158 [6,818, 10,537] |
| process's minor faults a second | 13,312 [12,167, 14,396] | 8,857 [8,296, 10,037] | 7,997 [6,662, 10,697] |
| TLB shootdowns taken a second | 1,302 [962, 1,467] | 1,068 [925, 1,125] | 1,156 [888, 1,673] |
| TLB shootdowns sent a second | 558.1 [435.2, 696.8] | 473.2 [444.9, 532.1] | 555.8 [431, 744.7] |
| partitions evicted for memory a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| eviction passes a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| checks past the floor a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| resident at the window's end, MiB | 6,464 [6,336, 6,935] | 6,589 [6,239, 6,861] | 6,736 [6,532, 7,088] |
| resident at its peak, MiB | 6,471 [6,336, 6,935] | 6,591 [6,239, 6,861] | 6,736 [6,532, 7,088] |
| inserts a second | 113,536 [109,565, 123,207] | 115,635 [107,049, 121,248] | 117,142 [111,988, 125,138] |
| insert p99, ms | 7.95 [7.142, 8.189] | 7.97 [7.497, 8.258] | 7.602 [7.235, 7.848] |
| insert p99.9, ms | 12.26 [11.83, 15.06] | 11.9 [11.63, 12.19] | 12.48 [11.06, 14.85] |
| merge polls past 100 µs | 40,680 [39,273, 45,185] | 40,836 [36,070, 43,681] | 42,373 [41,202, 45,633] |
| longest merge poll by its cpu, µs | 24,305 [1,528, 58,240] | 16,321 [1,473, 36,680] | 15,280 [1,645, 30,505] |
| longest merge poll by the wall, µs | 26,907 [3,899, 58,252] | 17,481 [3,806, 36,687] | 16,432 [3,770, 30,508] |
| cpu an insert, µs | 48.61 [46.24, 50.11] | 48.55 [46.55, 49.98] | 47.85 [45.74, 49.6] |
| seconds traced | 29 [29, 29] | 29 [29, 29] | 29 [29, 29] |

### The burst gate against `d100` (235 bursts past 100 µs a run at the median)

| Side | Longest burst in any round, µs | Bursts past 100 µs, median | Over the baseline's | Met |
| --- | ---: | ---: | ---: | --- |
| d100 | 1,574 | 235 | 1.000 | no |
| b50 | 245 | 2.5 | 0.011 | yes |
| b25 | 433 | 8 | 0.034 | yes |

### Runs that did not match their side

None: every run took its side's settings.
## O219's purge budget in process: pressed

Medians and ranges over each side's runs (d100 4, b50 4).

| Figure | d100 | b50 |
| --- | ---: | ---: |
| bursts past 100 µs a run | 307 [292, 354] | 2.5 [2, 7] |
| bursts past 500 µs a run | 27.5 [26, 30] | 0 [0, 0] |
| longest burst, µs | 2,084 [1,597, 2,744] | 186 [108, 215] |
| its returns | 146 [102, 346] | 1 [1, 13] |
| its MiB | 38.16 [29.62, 42.31] | 0.375 [0.0625, 2.5] |
| cpus a burst past 100 µs held | 4 [4, 4] | 2 [1, 3] |
| returns a second | 324.5 [314.1, 398.6] | 631.3 [594.1, 723.6] |
| MiB returned a second | 95.79 [92.97, 121.8] | 110.3 [99.42, 126.8] |
| longest single return, µs | 181 [165, 317] | 182 [96, 212] |
| other madvises past 50 µs a run | 0 [0, 0] | 0 [0, 0] |
| longest other madvise, µs | 0 [0, 0] | 0 [0, 0] |
| node's faults a second, traced cpus | 15,202 [13,283, 16,396] | 12,948 [11,554, 15,278] |
| process's minor faults a second | 15,008 [13,246, 16,268] | 12,872 [12,084, 15,570] |
| TLB shootdowns taken a second | 809.4 [783.6, 991.7] | 1,313 [1,164, 1,517] |
| TLB shootdowns sent a second | 372.6 [366.8, 455.8] | 606.4 [579.3, 682.4] |
| partitions evicted for memory a run | 2,452,561 [2,138,579, 3,396,479] | 3,073,411 [2,725,918, 3,263,576] |
| eviction passes a run | 10 [8, 13] | 13 [12, 14] |
| checks past the floor a run | 0 [0, 0] | 0 [0, 0] |
| resident at the window's end, MiB | 3,970 [3,863, 4,138] | 3,739 [3,631, 3,821] |
| resident at its peak, MiB | 4,117 [4,090, 4,138] | 4,087 [4,060, 4,129] |
| inserts a second | 117,280 [115,429, 122,707] | 121,199 [118,358, 124,723] |
| insert p99, ms | 7.345 [7.146, 7.782] | 7.331 [7.155, 7.438] |
| insert p99.9, ms | 11.41 [10.93, 11.97] | 11.78 [11.7, 12.1] |
| merge polls past 100 µs | 43,150 [41,897, 46,710] | 44,848 [43,014, 46,223] |
| longest merge poll by its cpu, µs | 2,558 [2,053, 3,352] | 3,231 [1,498, 3,770] |
| longest merge poll by the wall, µs | 3,547 [3,397, 4,026] | 5,310 [3,638, 6,350] |
| cpu an insert, µs | 47.9 [46.47, 48.49] | 46.72 [45.48, 47.46] |
| seconds traced | 29 [29, 29] | 29 [29, 29] |

### The burst gate against `d100` (307 bursts past 100 µs a run at the median)

| Side | Longest burst in any round, µs | Bursts past 100 µs, median | Over the baseline's | Met |
| --- | ---: | ---: | ---: | --- |
| d100 | 2,744 | 307 | 1.000 | no |
| b50 | 215 | 2.5 | 0.008 | yes |

### The eviction gate against `d100` (2,452,561 partitions evicted for memory a run at the median)

| Side | Partitions evicted, median | Over the baseline's | Checks past the floor, most in a run | Met |
| --- | ---: | ---: | ---: | --- |
| d100 | 2,452,561 | 1.000 | 0 | yes |
| b50 | 3,073,411 | 1.253 | 0 | no |

### Runs that did not match their side

None: every run took its side's settings.
## O219's purge budget in process: pressed2

Medians and ranges over each side's runs (d100 6, b50s50 6, b50 6).

| Figure | d100 | b50s50 | b50 |
| --- | ---: | ---: | ---: |
| bursts past 100 µs a run | 388.5 [340, 400] | 7 [4, 11] | 3.5 [0, 6] |
| bursts past 500 µs a run | 40.5 [28, 45] | 0 [0, 0] | 0 [0, 0] |
| longest burst, µs | 1,844 [1,256, 2,339] | 166 [133, 223] | 119 [100, 173] |
| its returns | 178.5 [46, 274] | 1 [1, 5] | 1 [1, 5] |
| its MiB | 26.66 [18.44, 56.94] | 0.09375 [0.0625, 0.5625] | 0.1875 [0.0625, 1] |
| cpus a burst past 100 µs held | 4 [4, 4] | 3 [1, 4] | 1.5 [0, 3] |
| returns a second | 419.8 [399.8, 451] | 639.7 [557.8, 798.4] | 629.5 [570.5, 712.8] |
| MiB returned a second | 120 [103.3, 135.7] | 103.7 [90.73, 136.6] | 103.8 [98.39, 120.4] |
| longest single return, µs | 246 [194, 631] | 151.5 [127, 218] | 109 [92, 171] |
| other madvises past 50 µs a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| longest other madvise, µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| node's faults a second, traced cpus | 16,245 [10,752, 17,019] | 14,370 [12,388, 17,806] | 12,445 [10,714, 13,863] |
| process's minor faults a second | 16,050 [11,754, 17,845] | 14,458 [12,326, 17,549] | 12,173 [10,571, 14,948] |
| TLB shootdowns taken a second | 977.1 [956, 1,069] | 1,319 [1,152, 1,712] | 1,361 [1,088, 1,507] |
| TLB shootdowns sent a second | 475.1 [453.5, 508.3] | 624.5 [535.6, 764.3] | 616.4 [549.1, 679.7] |
| partitions evicted for memory a run | 2,681,678 [2,472,831, 2,968,462] | 2,679,776 [2,308,074, 3,299,578] | 2,750,421 [2,451,282, 3,146,497] |
| eviction passes a run | 11.5 [10, 13] | 11.5 [9, 15] | 12 [10, 14] |
| checks past the floor a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| resident at the window's end, MiB | 3,632 [3,398, 4,048] | 3,736 [3,531, 4,006] | 3,585 [3,405, 3,759] |
| resident at its peak, MiB | 4,105 [4,060, 4,217] | 4,084 [4,059, 4,186] | 4,116 [4,067, 4,158] |
| inserts a second | 118,569 [111,280, 124,848] | 118,722 [114,804, 126,061] | 115,299 [109,579, 121,746] |
| insert p99, ms | 7.42 [7.071, 8.044] | 7.41 [6.868, 7.938] | 7.7 [7.126, 8.023] |
| insert p99.9, ms | 11.71 [11.4, 12.55] | 11.43 [10.74, 12.11] | 11.7 [11.1, 12.29] |
| merge polls past 100 µs | 44,466 [41,355, 46,054] | 43,815 [40,581, 46,795] | 41,342 [40,388, 44,546] |
| longest merge poll by its cpu, µs | 2,657 [1,691, 4,086] | 3,357 [2,692, 3,515] | 2,360 [1,700, 3,366] |
| longest merge poll by the wall, µs | 4,011 [2,014, 5,024] | 3,732 [3,516, 5,355] | 3,851 [3,327, 4,759] |
| cpu an insert, µs | 47.14 [45.91, 49.49] | 47.46 [45.35, 48.56] | 47.95 [46.71, 50.35] |
| seconds traced | 29 [29, 29] | 29 [29, 29] | 29 [29, 29] |

### The burst gate against `d100` (388.5 bursts past 100 µs a run at the median)

| Side | Longest burst in any round, µs | Bursts past 100 µs, median | Over the baseline's | Met |
| --- | ---: | ---: | ---: | --- |
| d100 | 2,339 | 388.5 | 1.000 | no |
| b50s50 | 223 | 7 | 0.018 | yes |
| b50 | 173 | 3.5 | 0.009 | yes |

### The eviction gate against `d100` (2,681,678 partitions evicted for memory a run at the median)

| Side | Partitions evicted, median | Over the baseline's | Checks past the floor, most in a run | Met |
| --- | ---: | ---: | ---: | --- |
| d100 | 2,681,678 | 1.000 | 0 | yes |
| b50s50 | 2,679,776 | 0.999 | 0 | yes |
| b50 | 2,750,421 | 1.026 | 0 | yes |

### Runs that did not match their side

None: every run took its side's settings.
## O219's purge budget in process: pressed and pressed2 pooled

`d100` and `b50`'s rounds from both, `pressed`'s r1 to r4 kept and `pressed2`'s r1 to r6 numbered r5 to r10, each
linked into one directory as `inproc-report.py` reads it.

Medians and ranges over each side's runs (d100 10, b50 10).

| Figure | d100 | b50 |
| --- | ---: | ---: |
| bursts past 100 µs a run | 347 [292, 400] | 3 [0, 7] |
| bursts past 500 µs a run | 31.5 [26, 45] | 0 [0, 0] |
| longest burst, µs | 1,997 [1,256, 2,744] | 141.5 [100, 215] |
| its returns | 152 [46, 346] | 1 [1, 13] |
| its MiB | 32.31 [18.44, 56.94] | 0.2812 [0.0625, 2.5] |
| cpus a burst past 100 µs held | 4 [4, 4] | 2 [0, 3] |
| returns a second | 405.4 [314.1, 451] | 629.5 [570.5, 723.6] |
| MiB returned a second | 112 [92.97, 135.7] | 106.6 [98.39, 126.8] |
| longest single return, µs | 226.5 [165, 631] | 133.5 [92, 212] |
| other madvises past 50 µs a run | 0 [0, 0] | 0 [0, 0] |
| longest other madvise, µs | 0 [0, 0] | 0 [0, 0] |
| node's faults a second, traced cpus | 15,882 [10,752, 17,019] | 12,553 [10,714, 15,278] |
| process's minor faults a second | 15,629 [11,754, 17,845] | 12,347 [10,571, 15,570] |
| TLB shootdowns taken a second | 966.3 [783.6, 1,069] | 1,346 [1,088, 1,517] |
| TLB shootdowns sent a second | 458.1 [366.8, 508.3] | 608.4 [549.1, 682.4] |
| partitions evicted for memory a run | 2,632,089 [2,138,579, 3,396,479] | 2,785,157 [2,451,282, 3,263,576] |
| eviction passes a run | 11 [8, 13] | 12 [10, 14] |
| checks past the floor a run | 0 [0, 0] | 0 [0, 0] |
| resident at the window's end, MiB | 3,875 [3,398, 4,138] | 3,666 [3,405, 3,821] |
| resident at its peak, MiB | 4,117 [4,060, 4,217] | 4,094 [4,060, 4,158] |
| inserts a second | 117,766 [111,280, 124,848] | 118,166 [109,579, 124,723] |
| insert p99, ms | 7.345 [7.071, 8.044] | 7.438 [7.126, 8.023] |
| insert p99.9, ms | 11.68 [10.93, 12.55] | 11.78 [11.1, 12.29] |
| merge polls past 100 µs | 44,199 [41,355, 46,710] | 43,363 [40,388, 46,223] |
| longest merge poll by its cpu, µs | 2,558 [1,691, 4,086] | 2,546 [1,498, 3,770] |
| longest merge poll by the wall, µs | 3,777 [2,014, 5,024] | 3,920 [3,327, 6,350] |
| cpu an insert, µs | 47.52 [45.91, 49.49] | 47.44 [45.48, 50.35] |
| seconds traced | 29 [29, 29] | 29 [29, 29] |

### The burst gate against `d100` (347 bursts past 100 µs a run at the median)

| Side | Longest burst in any round, µs | Bursts past 100 µs, median | Over the baseline's | Met |
| --- | ---: | ---: | ---: | --- |
| d100 | 2,744 | 347 | 1.000 | no |
| b50 | 215 | 3 | 0.009 | yes |

### The eviction gate against `d100` (2,632,089 partitions evicted for memory a run at the median)

| Side | Partitions evicted, median | Over the baseline's | Checks past the floor, most in a run | Met |
| --- | ---: | ---: | ---: | --- |
| d100 | 2,632,089 | 1.000 | 0 | yes |
| b50 | 2,785,157 | 1.058 | 0 | no |

### Runs that did not match their side

None: every run took its side's settings.