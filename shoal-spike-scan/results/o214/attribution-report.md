<!-- python3 -I shoal-spike-scan/results/o214/inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o214/inproc attribution.jsonl filter-whole -->
<!-- attribution.jsonl is attribute.jsonl, attribute2.jsonl and attribute2-purge-off.jsonl, their side renamed filter-whole, filter-stepped and filter-stepped-purge-off; the sides ran one after the other, not in turn, so its ratios are no A/B -->

## what_a_merge_holds on europa, 24 runs, against filter-whole

| Depth | Figure | filter-whole | filter-stepped | filter-stepped-purge-off | filter-stepped / filter-whole, disjoint | filter-stepped-purge-off / filter-whole, disjoint |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 256 | inserts a second | 121,087 [111,316, 125,935] | 116,007 [100,016, 120,459] | 123,427 [118,703, 129,078] | 0.958, no | 1.019, no |
| 256 | insert p50, ms | 1.665 [1.637, 1.802] | 1.785 [1.64, 1.951] | 1.642 [1.579, 1.752] | 1.072, no | 0.986, no |
| 256 | insert p99, ms | 7.37 [7.046, 8.948] | 7.779 [7.482, 9.864] | 7.456 [6.923, 7.794] | 1.056, no | 1.012, no |
| 256 | insert p99.9, ms | 11.67 [10.95, 31.43] | 12.46 [11.39, 38.91] | 13.04 [10.9, 16.68] | 1.068, no | 1.117, no |
| 256 | insert max, ms | 63.62 [51.61, 103.1] | 66.65 [41.1, 162.2] | 64.14 [53.74, 143.3] | 1.048, no | 1.008, no |
| 256 | merge polls | 77,322 [69,842, 84,146] | 72,764 [58,119, 76,538] | 77,224 [70,562, 87,591] | 0.941, no | 0.999, no |
| 256 | merge polls past 100 µs | 44,129 [40,813, 48,021] | 41,596 [35,609, 43,219] | 42,920 [40,950, 49,058] | 0.943, no | 0.973, no |
| 256 | merge polls past 1 ms | 19 [12, 889] | 52 [9, 720] | 30.5 [9, 196] | 2.737, no | 1.605, no |
| 256 | merge polls past 10 ms | 1 [0, 44] | 3.5 [0, 58] | 1 [0, 10] | 3.500, no | 1.000, no |
| 256 | longest merge poll, µs | 28,106 [1,798, 84,242] | 40,282 [2,031, 90,235] | 10,598 [1,399, 45,550] | 1.433, no | 0.377, no |
| 256 | merge jobs | 104 [95, 108] | 98 [85, 104] | 106 [103, 109] | 0.942, no | 1.019, no |
| 256 | merge job, ms | 281.4 [272.2, 331.5] | 294.2 [286.4, 326.5] | 273.8 [264.8, 289.7] | 1.046, no | 0.973, no |
| 256 | longest merge job, ms | 1,094 [936, 1,370] | 1,371 [1,146, 1,517] | 1,296 [1,045, 1,428] | 1.254, no | 1.186, no |
| 256 | settle polls past 100 µs | 16,652 [15,440, 18,284] | 15,889 [12,448, 16,515] | 16,818 [14,869, 20,837] | 0.954, no | 1.010, no |
| 256 | settle polls past 1 ms | 1 [0, 8] | 2 [0, 5] | 0 [0, 4] | 2.000, no | 0.000, no |
| 256 | settle polls past 1 ms, one item's | 1 [0, 8] | 2 [0, 5] | 0 [0, 4] | 2.000, no | 0.000, no |
| 256 | longest settle poll, µs | 1,338 [523, 3,131] | 1,450 [524, 9,331] | 523 [519.6, 7,035] | 1.084, no | 0.391, no |
| 256 | longest settle item, µs | 3,203 [2,765, 5,092] | 3,356 [2,531, 9,334] | 3,415 [2,891, 6,972] | 1.048, no | 1.066, no |

### The settle phase, run by run

| Depth | Side | Round | Past 1 ms | Of them one item's | Longest poll, µs | Longest item, µs |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 256 | filter-stepped | 1 | 5 | 5 | 9,331 | 9,334 |
| 256 | filter-stepped | 2 | 0 | 0 | 977 | 3,460 |
| 256 | filter-stepped | 3 | 3 | 3 | 1,449 | 3,488 |
| 256 | filter-stepped | 4 | 5 | 5 | 4,475 | 4,471 |
| 256 | filter-stepped | 5 | 4 | 4 | 3,135 | 2,531 |
| 256 | filter-stepped | 6 | 1 | 1 | 1,451 | 3,032 |
| 256 | filter-stepped | 7 | 0 | 0 | 976 | 3,252 |
| 256 | filter-stepped | 8 | 0 | 0 | 524 | 3,126 |
| 256 | filter-stepped-purge-off | 1 | 4 | 4 | 1,036 | 3,327 |
| 256 | filter-stepped-purge-off | 2 | 0 | 0 | 547 | 2,891 |
| 256 | filter-stepped-purge-off | 3 | 0 | 0 | 521 | 4,913 |
| 256 | filter-stepped-purge-off | 4 | 1 | 1 | 7,035 | 6,972 |
| 256 | filter-stepped-purge-off | 5 | 0 | 0 | 521 | 3,406 |
| 256 | filter-stepped-purge-off | 6 | 0 | 0 | 521 | 3,425 |
| 256 | filter-stepped-purge-off | 7 | 0 | 0 | 520 | 3,506 |
| 256 | filter-stepped-purge-off | 8 | 0 | 0 | 525 | 3,181 |
| 256 | filter-whole | 1 | 8 | 8 | 3,131 | 3,129 |
| 256 | filter-whole | 2 | 4 | 4 | 1,942 | 5,092 |
| 256 | filter-whole | 3 | 1 | 1 | 1,348 | 3,202 |
| 256 | filter-whole | 4 | 1 | 1 | 1,356 | 3,204 |
| 256 | filter-whole | 5 | 1 | 1 | 1,328 | 3,266 |
| 256 | filter-whole | 6 | 0 | 0 | 523 | 3,128 |
| 256 | filter-whole | 7 | 0 | 0 | 528 | 2,765 |
| 256 | filter-whole | 8 | 2 | 2 | 1,260 | 3,243 |

### Long polls by the phases they ran in, summed over a side's runs

| Depth | Side | Phase | Past 100 µs | Past 1 ms | Past 1 ms, that phase alone | Past 1 ms, one item's | Longest, µs | Longest item, µs |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 256 | filter-stepped | apply | 23,174 | 31 | 31 | 31 | 29,451 | 29,395 |
| 256 | filter-stepped | load | 11,363 | 154 | 154 | 154 | 56,542 | 56,655 |
| 256 | filter-stepped | order | 405 | 1 | 0 | 0 | 1,216 | 2,098 |
| 256 | filter-stepped | read | 66,601 | 1,051 | 1,051 | 1,051 | 90,235 | 89,905 |
| 256 | filter-stepped | repoint | 9,209 | 1 | 1 | 1 | 1,043 | 3,198 |
| 256 | filter-stepped | report | 68 | 1 | 0 | 0 | 1,216 | 2,098 |
| 256 | filter-stepped | settle | 121,513 | 18 | 18 | 18 | 9,331 | 9,334 |
| 256 | filter-stepped | sort | 2,151 | 9 | 9 | 9 | 33,538 | 34,312 |
| 256 | filter-stepped | sync | 339 | 0 | 0 | 0 | 394 | 144 |
| 256 | filter-stepped | write | 88,054 | 46 | 46 | 46 | 33,396 | 33,362 |
| 256 | filter-stepped-purge-off | apply | 24,717 | 27 | 27 | 27 | 1,655 | 3,429 |
| 256 | filter-stepped-purge-off | load | 12,173 | 51 | 51 | 51 | 36,793 | 36,799 |
| 256 | filter-stepped-purge-off | order | 334 | 0 | 0 | 0 | 377 | 88 |
| 256 | filter-stepped-purge-off | read | 65,322 | 314 | 314 | 314 | 45,550 | 45,528 |
| 256 | filter-stepped-purge-off | repoint | 9,917 | 1 | 1 | 1 | 1,395 | 3,615 |
| 256 | filter-stepped-purge-off | settle | 135,727 | 5 | 5 | 5 | 7,035 | 6,972 |
| 256 | filter-stepped-purge-off | sort | 2,296 | 5 | 5 | 5 | 2,963 | 3,082 |
| 256 | filter-stepped-purge-off | sync | 334 | 0 | 0 | 0 | 377 | 88 |
| 256 | filter-stepped-purge-off | write | 95,387 | 29 | 29 | 29 | 7,648 | 7,626 |
| 256 | filter-whole | apply | 24,962 | 32 | 32 | 32 | 8,662 | 8,444 |
| 256 | filter-whole | load | 12,429 | 153 | 153 | 153 | 84,242 | 85,540 |
| 256 | filter-whole | order | 463 | 0 | 0 | 0 | 906 | 1,337 |
| 256 | filter-whole | read | 70,936 | 960 | 960 | 960 | 83,565 | 83,346 |
| 256 | filter-whole | repoint | 10,054 | 4 | 4 | 4 | 1,733 | 3,285 |
| 256 | filter-whole | report | 94 | 0 | 0 | 0 | 906 | 1,337 |
| 256 | filter-whole | settle | 133,332 | 17 | 17 | 17 | 3,131 | 5,092 |
| 256 | filter-whole | sort | 2,329 | 10 | 10 | 10 | 10,064 | 9,586 |
| 256 | filter-whole | sync | 369 | 0 | 0 | 0 | 404 | 89 |
| 256 | filter-whole | write | 99,366 | 33 | 33 | 33 | 8,480 | 8,417 |

### Where the long-item polls were held, summed over a side's runs

| Depth | Side | Phase | From | To | Polls | Longest item, µs | User, µs | System, µs | Minor faults |
| ---: | --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 256 | filter-stepped | read | compactor.rs:2462 | compactor.rs:2462 | 1,049 | 89,905 | 248,226 | 3,569,120 | 46,649 |
| 256 | filter-stepped | load | poll start | index/mod.rs:776 | 96 | 56,655 | 25,842 | 465,568 | 5,920 |
| 256 | filter-stepped | write | compactor.rs:1967 | compactor.rs:1967 | 46 | 33,362 | 28,232 | 118,582 | 698 |
| 256 | filter-stepped | load | index/mod.rs:794 | index/mod.rs:794 | 31 | 9,761 | 12,032 | 66,240 | 1,340 |
| 256 | filter-stepped | apply | compactor.rs:1904 | compactor.rs:1904 | 31 | 29,395 | 36,921 | 54,672 | 7,715 |
| 256 | filter-stepped | load | index/mod.rs:776 | index/mod.rs:776 | 26 | 41,410 | 5,066 | 145,589 | 956 |
| 256 | filter-stepped | settle | poll start | index/mod.rs:1236 | 7 | 9,334 | 1,330 | 26,804 | 188 |
| 256 | filter-stepped | sort | compactor.rs:569 | compactor.rs:577 | 4 | 34,312 | 1,396 | 39,514 | 225 |
| 256 | filter-stepped-purge-off | read | compactor.rs:2462 | compactor.rs:2462 | 314 | 45,528 | 114,129 | 1,505,661 | 8,923 |
| 256 | filter-stepped-purge-off | write | compactor.rs:1967 | compactor.rs:1967 | 29 | 7,626 | 31,798 | 27,538 | 221 |
| 256 | filter-stepped-purge-off | load | poll start | index/mod.rs:776 | 28 | 36,799 | 8,799 | 205,936 | 1,414 |
| 256 | filter-stepped-purge-off | apply | compactor.rs:1904 | compactor.rs:1904 | 27 | 1,226 | 30,827 | 2,975 | 14 |
| 256 | filter-stepped-purge-off | load | index/mod.rs:776 | index/mod.rs:776 | 13 | 7,803 | 1,505 | 67,157 | 510 |
| 256 | filter-stepped-purge-off | load | index/mod.rs:794 | index/mod.rs:794 | 9 | 7,823 | 3,072 | 33,675 | 339 |
| 256 | filter-stepped-purge-off | sort | compactor.rs:569 | compactor.rs:569 | 3 | 2,922 | 1,286 | 5,115 | 25 |
| 256 | filter-stepped-purge-off | sort | poll start | compactor.rs:569 | 2 | 1,140 | 152 | 2,152 | 2 |
| 256 | filter-whole | read | compactor.rs:2462 | compactor.rs:2462 | 956 | 83,346 | 256,993 | 2,852,592 | 35,512 |
| 256 | filter-whole | load | poll start | index/mod.rs:776 | 90 | 85,540 | 28,712 | 299,792 | 4,638 |
| 256 | filter-whole | load | index/mod.rs:794 | index/mod.rs:794 | 33 | 29,392 | 15,629 | 93,165 | 1,593 |
| 256 | filter-whole | write | compactor.rs:1967 | compactor.rs:1967 | 32 | 8,417 | 25,857 | 27,808 | 252 |
| 256 | filter-whole | apply | compactor.rs:1904 | compactor.rs:1904 | 32 | 8,444 | 35,789 | 31,461 | 9,669 |
| 256 | filter-whole | load | index/mod.rs:776 | index/mod.rs:776 | 30 | 55,640 | 3,831 | 124,268 | 1,167 |
| 256 | filter-whole | sort | compactor.rs:569 | compactor.rs:569 | 6 | 1,793 | 3,436 | 5,275 | 129 |
| 256 | filter-whole | settle | index/run.rs:585 | index/run.rs:589 | 6 | 1,936 | 1,569 | 8,066 | 2,129 |