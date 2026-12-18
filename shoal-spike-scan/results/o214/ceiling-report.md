# O214 at the node's allocator setting, `inproc-report.py` over `ceiling.jsonl`

Four rounds at 256 in flight at `2e7a704d`, 2026-12-18 06:34 to 06:40 UTC, with `MIMALLOC_GENERIC_COLLECT=1000000`, the
ceiling every unit `shoaladm` renders has set since O194 (2026-12-09), and otherwise as the A/B.

## what_a_merge_holds on europa, 8 runs, against mapheld

| Depth | Figure | mapheld | on | on / mapheld, disjoint |
| ---: | --- | ---: | ---: | ---: |
| 256 | inserts a second | 114,965 [112,305, 117,369] | 118,133 [114,982, 121,583] | 1.028, no |
| 256 | insert p50, ms | 1.739 [1.71, 1.809] | 1.695 [1.64, 1.767] | 0.974, no |
| 256 | insert p99, ms | 7.685 [7.352, 7.992] | 7.593 [7.364, 7.794] | 0.988, no |
| 256 | insert p99.9, ms | 11.73 [11.14, 11.99] | 11.74 [11.14, 12.01] | 1.001, no |
| 256 | insert max, ms | 61.52 [46.76, 62.61] | 49.6 [41.45, 71.93] | 0.806, no |
| 256 | merge polls | 73,418 [71,753, 74,888] | 75,916 [69,326, 79,950] | 1.034, no |
| 256 | merge polls past 100 µs | 42,652 [41,740, 43,069] | 44,002 [41,683, 45,528] | 1.032, no |
| 256 | merge polls past 1 ms | 96.5 [74, 109] | 13.5 [11, 24] | 0.140, yes |
| 256 | merge polls past 10 ms | 0 [0, 0] | 0 [0, 2] | -, no |
| 256 | longest merge poll, µs | 1,807 [1,776, 1,846] | 1,962 [1,922, 44,608] | 1.086, yes |
| 256 | merge jobs | 98.5 [98, 100] | 100.5 [96, 107] | 1.020, no |
| 256 | merge job, ms | 294.2 [287.3, 300.2] | 289.1 [283.4, 299.1] | 0.983, no |
| 256 | longest merge job, ms | 1,422 [1,340, 1,527] | 1,417 [1,302, 1,582] | 0.997, no |
| 256 | settle polls past 100 µs | 16,128 [15,649, 16,663] | 16,436 [15,713, 17,198] | 1.019, no |
| 256 | settle polls past 1 ms | 83 [63, 101] | 0.5 [0, 2] | 0.006, yes |
| 256 | settle polls past 1 ms, one item's | 83 [63, 101] | 0.5 [0, 2] | 0.006, yes |
| 256 | longest settle poll, µs | 1,241 [1,091, 1,408] | 1,046 [521, 1,284] | 0.843, no |
| 256 | longest settle item, µs | 3,298 [3,001, 3,750] | 3,306 [2,970, 3,483] | 1.003, no |

### The settle phase, run by run

| Depth | Side | Round | Past 1 ms | Of them one item's | Longest poll, µs | Longest item, µs |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 256 | mapheld | 1 | 63 | 63 | 1,232 | 3,750 |
| 256 | mapheld | 2 | 74 | 74 | 1,091 | 3,160 |
| 256 | mapheld | 3 | 92 | 92 | 1,250 | 3,435 |
| 256 | mapheld | 4 | 101 | 101 | 1,408 | 3,001 |
| 256 | on | 1 | 0 | 0 | 521 | 3,447 |
| 256 | on | 2 | 2 | 2 | 1,284 | 3,483 |
| 256 | on | 3 | 0 | 0 | 998 | 2,970 |
| 256 | on | 4 | 1 | 1 | 1,094 | 3,165 |

### Long polls by the phases they ran in, summed over a side's runs

| Depth | Side | Phase | Past 100 µs | Past 1 ms | Past 1 ms, that phase alone | Past 1 ms, one item's | Longest, µs | Longest item, µs |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 256 | mapheld | apply | 11,970 | 16 | 16 | 16 | 1,846 | 3,212 |
| 256 | mapheld | load | 5,792 | 0 | 0 | 0 | 827 | 3,212 |
| 256 | mapheld | order | 183 | 0 | 0 | 0 | 436 | 1,187 |
| 256 | mapheld | read | 32,799 | 19 | 19 | 19 | 1,507 | 3,380 |
| 256 | mapheld | repoint | 5,003 | 0 | 0 | 0 | 546 | 3,345 |
| 256 | mapheld | report | 29 | 0 | 0 | 0 | 426 | 1,187 |
| 256 | mapheld | settle | 64,568 | 330 | 330 | 330 | 1,408 | 3,750 |
| 256 | mapheld | sort | 1,074 | 0 | 0 | 0 | 623 | 194 |
| 256 | mapheld | sync | 154 | 0 | 0 | 0 | 436 | 82 |
| 256 | mapheld | write | 48,723 | 11 | 11 | 11 | 1,548 | 3,435 |
| 256 | on | apply | 12,362 | 16 | 16 | 16 | 1,989 | 3,468 |
| 256 | on | load | 6,179 | 3 | 3 | 3 | 4,026 | 4,025 |
| 256 | on | order | 202 | 0 | 0 | 0 | 484 | 1,256 |
| 256 | on | read | 34,313 | 25 | 25 | 25 | 44,608 | 44,510 |
| 256 | on | repoint | 5,159 | 3 | 3 | 3 | 1,936 | 1,725 |
| 256 | on | report | 36 | 0 | 0 | 0 | 484 | 1,256 |
| 256 | on | settle | 65,782 | 3 | 3 | 3 | 1,284 | 3,483 |
| 256 | on | sort | 1,106 | 0 | 0 | 0 | 581 | 160 |
| 256 | on | sync | 166 | 0 | 0 | 0 | 392 | 78 |
| 256 | on | write | 50,112 | 12 | 12 | 12 | 1,582 | 3,434 |

### Where the long-item polls were held, summed over a side's runs

| Depth | Side | Phase | From | To | Polls | Longest item, µs |
| ---: | --- | --- | --- | --- | ---: | ---: |
| 256 | mapheld | settle | poll start | poll end | 329 | 1,415 |
| 256 | mapheld | read | compactor.rs:2459 | compactor.rs:2459 | 19 | 1,329 |
| 256 | mapheld | apply | compactor.rs:1903 | compactor.rs:1903 | 16 | 1,822 |
| 256 | mapheld | write | compactor.rs:1966 | compactor.rs:1966 | 11 | 1,363 |
| 256 | mapheld | settle | index/mod.rs:1230 | index/mod.rs:1230 | 1 | 1,175 |
| 256 | on | read | compactor.rs:2459 | compactor.rs:2459 | 25 | 44,510 |
| 256 | on | apply | compactor.rs:1903 | compactor.rs:1903 | 16 | 1,631 |
| 256 | on | write | compactor.rs:1966 | compactor.rs:1966 | 12 | 1,529 |
| 256 | on | settle | poll start | poll end | 3 | 1,284 |
| 256 | on | repoint | compactor.rs:237 | compactor.rs:237 | 3 | 1,725 |
| 256 | on | load | poll start | index/mod.rs:776 | 2 | 4,025 |
| 256 | on | load | index/mod.rs:794 | index/mod.rs:794 | 1 | 1,018 |