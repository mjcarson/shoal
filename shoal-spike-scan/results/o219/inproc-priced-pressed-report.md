# O219's purge budget in process: pressed

Medians and ranges over each side's runs (d100 4, b50 4).

| Figure | d100 | b50 |
| --- | ---: | ---: |
| bursts past 100 µs a run | 401.5 [289, 447] | 7.5 [7, 9] |
| bursts past 500 µs a run | 29 [18, 47] | 0 [0, 0] |
| longest burst, µs | 2,399 [1,715, 3,625] | 143 [129, 159] |
| its returns | 262.5 [160, 417] | 1.5 [1, 3] |
| its MiB | 58.06 [41, 157.1] | 1.781 [0.0625, 2.5] |
| cpus a burst past 100 µs held | 4 [4, 4] | 3.5 [2, 4] |
| returns a second | 455.2 [365.2, 561.1] | 432.2 [379.7, 454.8] |
| MiB returned a second | 129.5 [107.8, 156.7] | 113.7 [86.61, 117] |
| longest single return, µs | 217.5 [139, 252] | 130.5 [109, 155] |
| other madvises past 50 µs a run | 0 [0, 0] | 0 [0, 1] |
| longest other madvise, µs | 0 [0, 0] | 0 [0, 77] |
| node's faults a second, traced cpus | 16,012 [13,816, 17,838] | 13,123 [12,084, 13,191] |
| process's minor faults a second | 15,943 [13,697, 17,907] | 12,832 [11,898, 12,923] |
| TLB shootdowns taken a second | 1,088 [908, 1,396] | 996.7 [819.9, 1,467] |
| TLB shootdowns sent a second | 514.3 [409.4, 616.4] | 476 [417.1, 744.1] |
| partitions evicted for memory a run | 2,885,116 [2,425,434, 3,472,763] | 2,838,228 [2,732,645, 3,564,362] |
| eviction passes a run | 12.5 [10, 16] | 13 [12, 14] |
| checks past the floor a run | 0 [0, 0] | 0 [0, 0] |
| resident at the window's end, MiB | 3,542 [3,400, 3,788] | 3,863 [3,552, 4,091] |
| resident at its peak, MiB | 4,089 [4,052, 4,115] | 4,110 [4,079, 4,208] |
| inserts a second | 118,716 [113,684, 121,196] | 120,390 [116,412, 124,988] |
| insert p99, ms | 7.425 [6.972, 7.819] | 7.262 [6.934, 7.671] |
| insert p99.9, ms | 11.16 [10.95, 12.05] | 11.2 [10.71, 12.57] |
| merge polls past 100 µs | 43,622 [41,389, 46,019] | 44,669 [43,185, 47,078] |
| longest merge poll by its cpu, µs | 4,220 [2,325, 5,013] | 2,587 [2,086, 3,119] |
| longest merge poll by the wall, µs | 4,987 [3,138, 6,068] | 3,257 [3,215, 3,546] |
| cpu an insert, µs | 47.45 [46.58, 48.94] | 46.79 [45.58, 48.38] |
| seconds traced | 29 [29, 29] | 29 [29, 29] |

## The burst gate against `d100` (401.5 bursts past 100 µs a run at the median)

| Side | Longest burst in any round, µs | Bursts past 100 µs, median | Over the baseline's | Met |
| --- | ---: | ---: | ---: | --- |
| d100 | 3,625 | 401.5 | 1.000 | no |
| b50 | 159 | 7.5 | 0.019 | yes |

## The eviction gate against `d100` (2,885,116 partitions evicted for memory a run at the median)

| Side | Partitions evicted, median | Over the baseline's | Checks past the floor, most in a run | Met |
| --- | ---: | ---: | ---: | --- |
| d100 | 2,885,116 | 1.000 | 0 | yes |
| b50 | 2,838,228 | 0.984 | 0 | yes |

## Runs that did not match their side

None: every run took its side's settings.