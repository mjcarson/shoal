# O214 at the node's setting with O219's purge budget (2026-12-19)

`DEPTHS=256 ROUNDS=8 NAME=budget sh shoal-spike-scan/results/o214/inproc.sh` at `916ea7e0`, the fork at `178cf74`:
mimalloc's collection every 1,000,000 slow allocations, its purge 100 ms after a free from a budget of 50 µs, as every
unit `shoaladm` renders. The data is `../shoal-benchmarks/shoal-spike-scan/results/o214/inproc/budget.jsonl`.

## what_a_merge_holds on europa, 16 runs, against mapheld

| Depth | Figure | mapheld | on | on / mapheld, disjoint |
| ---: | --- | ---: | ---: | ---: |
| 256 | inserts a second | 119,484 [110,921, 123,351] | 119,908 [114,725, 124,838] | 1.004, no |
| 256 | insert p50, ms | 1.665 [1.593, 1.778] | 1.648 [1.624, 1.781] | 0.990, no |
| 256 | insert p99, ms | 7.637 [7.059, 8.247] | 7.502 [7.174, 9.205] | 0.982, no |
| 256 | insert p99.9, ms | 12.03 [11.64, 13.33] | 12.3 [11.36, 33.37] | 1.023, no |
| 256 | insert max, ms | 83.44 [45.72, 171] | 80.94 [52.12, 174] | 0.970, no |
| 256 | merge polls | 76,826 [69,515, 80,979] | 76,070 [70,862, 79,551] | 0.990, no |
| 256 | merge polls past 100 µs | 45,190 [40,847, 47,364] | 45,112 [41,137, 46,764] | 0.998, no |
| 256 | merge polls past 1 ms | 129.5 [95, 194] | 28 [21, 1,103] | 0.216, no |
| 256 | merge polls past 10 ms | 3 [0, 6] | 3 [1, 88] | 1.000, no |
| 256 | longest merge poll, µs | 70,945 [8,342, 87,641] | 57,922 [18,807, 92,194] | 0.816, no |
| 256 | merge jobs | 103.5 [96, 108] | 102 [99, 108] | 0.986, no |
| 256 | merge job, ms | 289.8 [273.6, 303.6] | 290.3 [277, 319.7] | 1.002, no |
| 256 | longest merge job, ms | 1,334 [1,061, 1,480] | 1,306 [883, 1,467] | 0.979, no |
| 256 | settle polls past 100 µs | 16,587 [15,102, 17,564] | 16,340 [15,380, 17,244] | 0.985, no |
| 256 | settle polls past 1 ms | 90.5 [58, 107] | 0 [0, 10] | 0.000, yes |
| 256 | settle polls past 1 ms, one item's | 90.5 [58, 107] | 0 [0, 10] | 0.000, yes |
| 256 | longest settle poll, µs | 1,492 [1,140, 3,410] | 542.6 [520.9, 1.063e+04] | 0.364, no |
| 256 | longest settle item, µs | 3,271 [2,946, 3,686] | 3,354 [713, 10,664] | 1.025, no |

### The settle phase, run by run

| Depth | Side | Round | Past 1 ms | Of them one item's | Longest poll, µs | Longest item, µs |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 256 | mapheld | 1 | 59 | 59 | 3,410 | 3,315 |
| 256 | mapheld | 2 | 58 | 58 | 2,067 | 2,946 |
| 256 | mapheld | 3 | 88 | 88 | 1,467 | 3,461 |
| 256 | mapheld | 4 | 80 | 80 | 1,140 | 3,092 |
| 256 | mapheld | 5 | 99 | 99 | 1,441 | 3,403 |
| 256 | mapheld | 6 | 107 | 107 | 1,254 | 3,226 |
| 256 | mapheld | 7 | 93 | 93 | 2,717 | 3,199 |
| 256 | mapheld | 8 | 103 | 103 | 1,517 | 3,686 |
| 256 | on | 1 | 10 | 10 | 10,629 | 10,664 |
| 256 | on | 2 | 0 | 0 | 954 | 713 |
| 256 | on | 3 | 0 | 0 | 545 | 3,451 |
| 256 | on | 4 | 0 | 0 | 544 | 3,209 |
| 256 | on | 5 | 0 | 0 | 523 | 2,916 |
| 256 | on | 6 | 0 | 0 | 536 | 3,256 |
| 256 | on | 7 | 0 | 0 | 521 | 3,582 |
| 256 | on | 8 | 0 | 0 | 541 | 3,505 |

### Long polls by the phases they ran in, summed over a side's runs

| Depth | Side | Phase | Past 100 µs | Past 1 ms | Past 1 ms, that phase alone | Past 1 ms, one item's | Longest, µs | Longest item, µs |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 256 | mapheld | apply | 24,962 | 32 | 32 | 32 | 8,448 | 8,439 |
| 256 | mapheld | load | 11,811 | 33 | 33 | 33 | 81,879 | 81,880 |
| 256 | mapheld | order | 412 | 0 | 0 | 0 | 461 | 1,280 |
| 256 | mapheld | read | 68,786 | 313 | 313 | 313 | 87,641 | 87,327 |
| 256 | mapheld | repoint | 9,721 | 2 | 2 | 2 | 1,389 | 3,036 |
| 256 | mapheld | report | 46 | 0 | 0 | 0 | 327 | 1,280 |
| 256 | mapheld | settle | 131,167 | 687 | 687 | 687 | 3,410 | 3,686 |
| 256 | mapheld | sort | 2,238 | 0 | 0 | 0 | 930 | 2,763 |
| 256 | mapheld | sync | 366 | 0 | 0 | 0 | 461 | 251 |
| 256 | mapheld | write | 108,101 | 16 | 16 | 16 | 39,658 | 39,675 |
| 256 | on | apply | 24,522 | 32 | 32 | 32 | 21,169 | 20,934 |
| 256 | on | load | 11,959 | 161 | 161 | 161 | 53,200 | 53,200 |
| 256 | on | order | 461 | 0 | 0 | 0 | 418 | 1,080 |
| 256 | on | read | 70,229 | 1,065 | 1,065 | 1,065 | 92,194 | 92,118 |
| 256 | on | repoint | 9,881 | 1 | 1 | 1 | 1,097 | 3,192 |
| 256 | on | report | 63 | 0 | 0 | 0 | 306 | 1,080 |
| 256 | on | settle | 130,648 | 10 | 10 | 10 | 10,629 | 10,664 |
| 256 | on | sort | 2,218 | 10 | 10 | 10 | 19,551 | 19,364 |
| 256 | on | sync | 398 | 0 | 0 | 0 | 418 | 124 |
| 256 | on | write | 106,924 | 39 | 39 | 39 | 5,603 | 5,603 |

### Where the long-item polls were held, summed over a side's runs

| Depth | Side | Phase | From | To | Polls | Longest item, µs | User, µs | System, µs | Minor faults |
| ---: | --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 256 | mapheld | settle | index/mod.rs:1145 | index/mod.rs:1268 | 679 | 2,681 | 691,705 | 78,556 | 103 |
| 256 | mapheld | read | compactor.rs:2462 | compactor.rs:2462 | 313 | 87,327 | 109,104 | 1,458,993 | 13,518 |
| 256 | mapheld | apply | compactor.rs:1904 | compactor.rs:1904 | 32 | 8,439 | 38,463 | 52,075 | 17,496 |
| 256 | mapheld | load | poll start | index/mod.rs:776 | 24 | 81,880 | 5,702 | 220,227 | 1,160 |
| 256 | mapheld | write | compactor.rs:1967 | compactor.rs:1967 | 16 | 39,675 | 19,325 | 39,685 | 64 |
| 256 | mapheld | load | index/mod.rs:776 | index/mod.rs:776 | 5 | 3,214 | 569 | 7,794 | 199 |
| 256 | mapheld | settle | index/run.rs:668 | poll end | 5 | 3,315 | 2,597 | 6,445 | 2,630 |
| 256 | mapheld | load | index/mod.rs:794 | index/mod.rs:794 | 4 | 2,981 | 1,079 | 7,135 | 148 |
| 256 | on | read | compactor.rs:2462 | compactor.rs:2462 | 1,064 | 92,118 | 266,517 | 4,100,417 | 56,450 |
| 256 | on | load | poll start | index/mod.rs:776 | 98 | 53,200 | 24,488 | 413,777 | 7,191 |
| 256 | on | write | compactor.rs:1967 | compactor.rs:1967 | 39 | 5,603 | 27,648 | 39,844 | 774 |
| 256 | on | load | index/mod.rs:776 | index/mod.rs:776 | 34 | 22,434 | 5,496 | 95,243 | 2,398 |
| 256 | on | apply | compactor.rs:1904 | compactor.rs:1904 | 32 | 20,934 | 32,378 | 89,955 | 19,288 |
| 256 | on | load | index/mod.rs:794 | index/mod.rs:794 | 29 | 14,645 | 9,975 | 53,325 | 1,543 |
| 256 | on | sort | compactor.rs:569 | compactor.rs:569 | 7 | 19,364 | 3,017 | 27,645 | 298 |
| 256 | on | settle | poll start | index/mod.rs:1236 | 7 | 8,729 | 1,858 | 16,826 | 414 |