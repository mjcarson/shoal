# O219's in-process check of the payment in steps (2026-12-19)

The fork at `178cf74`, the node at `dbdf32d3`, through `inproc.sh` on europa at a 4 GiB node: `d100` and `b50` two
rounds each, and `b50s1` (the budget renewed at 1%) one round. The data is
`../shoal-benchmarks/shoal-spike-scan/results/o219/steps-check/`; each part below is `inproc-report.py` over one
of its folders. Each run's owed figures, from its `merge_holds` line:

| Run | Payments begun | Pieces | MiB | Evictions put off | Eviction passes |
| --- | ---: | ---: | ---: | ---: | ---: |
| d100 r1 | 0 | 0 | 0 | 0 | 8 |
| d100 r2 | 0 | 0 | 0 | 0 | 14 |
| b50 r1 | 0 | 0 | 0 | 0 | 12 |
| b50 r2 | 0 | 0 | 0 | 0 | 8 |
| b50s1 r1 | 6 | 689 | 250.4 | 6 | 9 |

## O219's purge budget in process: pressed

Medians and ranges over each side's runs (d100 2, b50 2).

| Figure | d100 | b50 |
| --- | ---: | ---: |
| bursts past 100 µs a run | 358 [351, 365] | 39.5 [29, 50] |
| bursts past 500 µs a run | 57.5 [57, 58] | 0 [0, 0] |
| longest burst, µs | 2,268 [2,088, 2,447] | 304.5 [243, 366] |
| its returns | 67 [65, 69] | 2 [1, 3] |
| its MiB | 40.69 [26.75, 54.62] | 0.7812 [0.1875, 1.375] |
| cpus a burst past 100 µs held | 4 [4, 4] | 4 [4, 4] |
| returns a second | 367.7 [336, 399.4] | 359.3 [317.4, 401.1] |
| MiB returned a second | 117.9 [112.8, 122.9] | 92.04 [76, 108.1] |
| longest single return, µs | 712 [507, 917] | 295.5 [226, 365] |
| other madvises past 50 µs a run | 0.5 [0, 1] | 0 [0, 0] |
| longest other madvise, µs | 137.5 [0, 275] | 0 [0, 0] |
| node's faults a second, traced cpus | 21,136 [14,716, 27,557] | 15,551 [14,095, 17,007] |
| process's minor faults a second | 20,847 [14,571, 27,124] | 15,511 [14,306, 16,716] |
| TLB shootdowns taken a second | 1,333 [1,248, 1,419] | 1,152 [1,146, 1,159] |
| TLB shootdowns sent a second | 697.2 [691.3, 703.1] | 599.4 [512.7, 686] |
| partitions evicted for memory a run | 2,477,972 [1,783,254, 3,172,690] | 2,454,748 [2,137,943, 2,771,553] |
| eviction passes a run | 11 [8, 14] | 10 [8, 12] |
| checks past the floor a run | 0 [0, 0] | 0 [0, 0] |
| resident at the window's end, MiB | 3,874 [3,763, 3,985] | 3,954 [3,765, 4,142] |
| resident at its peak, MiB | 4,064 [4,030, 4,098] | 4,149 [4,142, 4,155] |
| inserts a second | 108,204 [106,258, 110,150] | 115,154 [112,323, 117,985] |
| insert p99, ms | 8.778 [8.382, 9.174] | 7.865 [7.47, 8.261] |
| insert p99.9, ms | 33.39 [29.6, 37.19] | 18.81 [11.55, 26.07] |
| merge polls past 100 µs | 41,422 [41,261, 41,583] | 43,524 [42,846, 44,202] |
| longest merge poll by its cpu, µs | 42,958 [38,961, 46,954] | 58,824 [25,596, 92,052] |
| longest merge poll by the wall, µs | 42,996 [38,980, 47,012] | 58,837 [25,614, 92,059] |
| cpu an insert, µs | 49.15 [48.68, 49.62] | 46.98 [46.37, 47.6] |
| seconds traced | 29 [29, 29] | 29 [29, 29] |

## The burst gate against `d100` (358 bursts past 100 µs a run at the median)

| Side | Longest burst in any round, µs | Bursts past 100 µs, median | Over the baseline's | Met |
| --- | ---: | ---: | ---: | --- |
| d100 | 2,447 | 358 | 1.000 | no |
## O219's purge budget in process: pressed-s1

Medians and ranges over each side's runs (b50s1 1).

| Figure | b50s1 |
| --- | ---: |
| bursts past 100 µs a run | 18 [18, 18] |
| bursts past 500 µs a run | 0 [0, 0] |
| longest burst, µs | 271 [271, 271] |
| its returns | 1 [1, 1] |
| its MiB | 1.5 [1.5, 1.5] |
| cpus a burst past 100 µs held | 4 [4, 4] |
| returns a second | 227.4 [227.4, 227.4] |
| MiB returned a second | 77.84 [77.84, 77.84] |
| longest single return, µs | 266 [266, 266] |
| other madvises past 50 µs a run | 0 [0, 0] |
| longest other madvise, µs | 0 [0, 0] |
| node's faults a second, traced cpus | 11,990 [11,990, 11,990] |
| process's minor faults a second | 11,805 [11,805, 11,805] |
| TLB shootdowns taken a second | 675.7 [675.7, 675.7] |
| TLB shootdowns sent a second | 357.4 [357.4, 357.4] |
| partitions evicted for memory a run | 1,883,085 [1,883,085, 1,883,085] |
| eviction passes a run | 9 [9, 9] |
| checks past the floor a run | 0 [0, 0] |
| resident at the window's end, MiB | 4,062 [4,062, 4,062] |
| resident at its peak, MiB | 4,197 [4,197, 4,197] |
| inserts a second | 108,322 [108,322, 108,322] |
| insert p99, ms | 8.222 [8.222, 8.222] |
| insert p99.9, ms | 12.41 [12.41, 12.41] |
| merge polls past 100 µs | 41,199 [41,199, 41,199] |
| longest merge poll by its cpu, µs | 8,089 [8,089, 8,089] |
| longest merge poll by the wall, µs | 8,094 [8,094, 8,094] |
| cpu an insert, µs | 49.51 [49.51, 49.51] |
| seconds traced | 29 [29, 29] |

## Runs that did not match their side

None: every run took its side's settings.