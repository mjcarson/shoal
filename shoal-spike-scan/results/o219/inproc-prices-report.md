# O219's purge budget in process: prices

Medians and ranges over each side's runs (d100 4, b50 4, xb50 4).

| Figure | d100 | b50 | xb50 |
| --- | ---: | ---: | ---: |
| bursts past 100 µs a run | 214.5 [180, 229] | 23.5 [19, 35] | 22.5 [13, 28] |
| bursts past 500 µs a run | 18 [15, 24] | 0 [0, 0] | 0 [0, 0] |
| longest burst, µs | 1,934 [1,463, 2,288] | 257 [245, 373] | 340 [198, 492] |
| its returns | 61.5 [44, 137] | 1.5 [1, 3] | 1 [1, 1] |
| its MiB | 26.88 [26.75, 34.94] | 0.5 [0.0625, 0.6875] | 0.0625 [0.0625, 0.0625] |
| cpus a burst past 100 µs held | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] |
| returns a second | 240.7 [214.4, 264.8] | 245.1 [229.6, 256.2] | 332.4 [305.8, 364.2] |
| MiB returned a second | 65.87 [58.87, 79.85] | 46.99 [39.9, 51.78] | 41.71 [38.18, 46.97] |
| longest single return, µs | 291 [224, 327] | 247 [229, 362] | 332.5 [192, 485] |
| other madvises past 50 µs a run | 0 [0, 1] | 0 [0, 1] | 0 [0, 0] |
| longest other madvise, µs | 0 [0, 396] | 0 [0, 61] | 0 [0, 0] |
| node's faults a second, traced cpus | 19,560 [17,922, 21,143] | 13,280 [12,369, 17,384] | 16,334 [13,342, 16,879] |
| process's minor faults a second | 19,074 [17,738, 19,817] | 13,160 [12,243, 17,102] | 16,135 [13,472, 17,025] |
| TLB shootdowns taken a second | 3,303 [2,344, 4,508] | 2,099 [1,405, 3,423] | 3,088 [2,069, 3,408] |
| TLB shootdowns sent a second | 1,550 [1,261, 1,877] | 1,179 [855, 1,876] | 1,598 [1,194, 1,650] |
| partitions evicted for memory a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| eviction passes a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| checks past the floor a run | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| resident at the window's end, MiB | 6,696 [6,446, 6,926] | 6,430 [6,288, 6,775] | 6,848 [6,359, 6,941] |
| resident at its peak, MiB | 6,696 [6,446, 6,926] | 6,430 [6,288, 6,775] | 6,848 [6,359, 6,941] |
| inserts a second | 118,105 [111,287, 123,995] | 111,553 [108,204, 118,198] | 119,378 [108,155, 122,910] |
| insert p99, ms | 7.584 [7.321, 8.044] | 8.059 [7.794, 8.284] | 7.78 [7.195, 8.123] |
| insert p99.9, ms | 24.84 [23.45, 30.34] | 24.47 [20.01, 30.4] | 30.05 [28.53, 33.16] |
| merge polls past 100 µs | 43,922 [40,545, 46,667] | 40,852 [36,534, 45,066] | 45,356 [38,451, 46,110] |
| longest merge poll by its cpu, µs | 96,990 [46,297, 124,736] | 86,351 [67,195, 99,728] | 72,317 [64,371, 88,395] |
| longest merge poll by the wall, µs | 97,089 [46,301, 124,749] | 86,493 [67,201, 100,320] | 72,589 [65,056, 88,402] |
| cpu an insert, µs | 47.5 [45.87, 49.51] | 49.15 [47.08, 50.16] | 46.91 [45.93, 50.52] |
| seconds traced | 29 [29, 29] | 29 [29, 29] | 29 [29, 29] |

## The burst gate against `d100` (214.5 bursts past 100 µs a run at the median)

| Side | Longest burst in any round, µs | Bursts past 100 µs, median | Over the baseline's | Met |
| --- | ---: | ---: | ---: | --- |
| d100 | 2,288 | 214.5 | 1.000 | no |
| b50 | 373 | 23.5 | 0.110 | yes |
| xb50 | 492 | 22.5 | 0.105 | yes |

## Runs that did not match their side

None: every run took its side's settings.