# O219's purge budget in process: runs

Medians and ranges over each side's runs (d100 4, b50 4).

| Figure | d100 | b50 |
| --- | ---: | ---: |
| bursts past 100 µs a run | 230.5 [204, 242] | 35.5 [29, 68] |
| bursts past 500 µs a run | 17.5 [7, 34] | 0 [0, 1] |
| longest burst, µs | 1,998 [1,587, 2,067] | 404.5 [256, 538] |
| its returns | 60.5 [56, 68] | 1 [1, 1] |
| its MiB | 46.19 [24.5, 47.56] | 0.0625 [0.0625, 0.375] |
| cpus a burst past 100 µs held | 4 [4, 4] | 4 [4, 4] |
| returns a second | 226.9 [218.9, 252.1] | 247.2 [238.2, 257.1] |
| MiB returned a second | 67.53 [58.77, 74.69] | 46.69 [44.96, 52.44] |
| longest single return, µs | 301.5 [237, 340] | 399 [245, 537] |
| other madvises past 50 µs a run | 0 [0, 2] | 0 [0, 1] |
| longest other madvise, µs | 0 [0, 491] | 0 [0, 6,551] |
| node's faults a second, traced cpus | 19,083 [12,288, 32,106] | 17,713 [14,788, 24,196] |
| process's minor faults a second | 19,304 [12,177, 31,517] | 17,410 [14,860, 23,518] |
| TLB shootdowns taken a second | 2,496 [1,286, 3,205] | 3,163 [2,322, 3,476] |
| TLB shootdowns sent a second | 1,235 [771, 1,636] | 1,523 [1,479, 2,031] |
| partitions evicted for memory a run | 0 [0, 0] | 0 [0, 0] |
| eviction passes a run | 0 [0, 0] | 0 [0, 0] |
| checks past the floor a run | 0 [0, 0] | 0 [0, 0] |
| resident at the window's end, MiB | 6,483 [5,881, 6,911] | 6,697 [6,556, 6,941] |
| resident at its peak, MiB | 6,483 [5,881, 6,911] | 6,697 [6,556, 6,941] |
| inserts a second | 113,109 [99,160, 120,394] | 117,891 [113,737, 121,588] |
| insert p99, ms | 8.267 [7.712, 8.895] | 7.862 [7.433, 8.207] |
| insert p99.9, ms | 31.22 [14.1, 32.26] | 29.23 [25.58, 39.91] |
| merge polls past 100 µs | 42,439 [34,174, 45,389] | 43,848 [41,937, 45,026] |
| longest merge poll by its cpu, µs | 75,931 [48,601, 151,383] | 70,817 [32,357, 116,450] |
| longest merge poll by the wall, µs | 76,032 [48,655, 151,405] | 70,997 [32,361, 116,471] |
| cpu an insert, µs | 48.78 [46.58, 52.22] | 47.52 [46.01, 48.31] |
| seconds traced | 29 [29, 29] | 29 [29, 29] |

## The burst gate against `d100` (230.5 bursts past 100 µs a run at the median)

| Side | Longest burst in any round, µs | Bursts past 100 µs, median | Over the baseline's | Met |
| --- | ---: | ---: | ---: | --- |
| d100 | 2,067 | 230.5 | 1.000 | no |
| b50 | 538 | 35.5 | 0.154 | no |

## Runs that did not match their side

None: every run took its side's settings.