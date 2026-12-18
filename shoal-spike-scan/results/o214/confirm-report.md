# O214's confirmation, `inproc-report.py` over `confirm.jsonl`

Two rounds at `2e7a704d`, 2026-12-18 06:18 to 06:24 UTC, the measure as corrected (an item's wall less its poll's
time off its cpu) and each long item named by the steps it ran between.

## what_a_merge_holds on europa, 8 runs, against mapheld

| Depth | Figure | mapheld | on | on / mapheld, disjoint |
| ---: | --- | ---: | ---: | ---: |
| 32 | inserts a second | 53,172 [52,708, 53,635] | 52,606 [52,332, 52,881] | 0.989, no |
| 32 | insert p50, ms | 0.5414 [0.5395, 0.5434] | 0.5406 [0.5402, 0.5409] | 0.998, no |
| 32 | insert p99, ms | 2.32 [2.243, 2.397] | 2.416 [2.399, 2.433] | 1.041, yes |
| 32 | insert p99.9, ms | 6.051 [5.996, 6.105] | 5.647 [5.591, 5.703] | 0.933, yes |
| 32 | insert max, ms | 25.65 [23.5, 27.79] | 22.78 [22.23, 23.33] | 0.888, yes |
| 32 | merge polls | 28,629 [28,570, 28,688] | 29,492 [29,472, 29,511] | 1.030, yes |
| 32 | merge polls past 100 µs | 15,535 [15,312, 15,758] | 15,590 [15,204, 15,977] | 1.004, no |
| 32 | merge polls past 1 ms | 9 [5, 13] | 12 [3, 21] | 1.333, no |
| 32 | merge polls past 10 ms | 0 [0, 0] | 0 [0, 0] | -, no |
| 32 | longest merge poll, µs | 1,493 [1,078, 1,908] | 2,999 [1,460, 4,539] | 2.009, no |
| 32 | merge jobs | 45.5 [44, 47] | 44 [44, 44] | 0.967, no |
| 32 | merge job, ms | 165.6 [164.2, 167] | 169.7 [168.4, 171] | 1.025, yes |
| 32 | longest merge job, ms | 329 [309.8, 348.2] | 338.6 [308.7, 368.4] | 1.029, no |
| 32 | settle polls past 100 µs | 4,774 [4,719, 4,830] | 5,092 [4,953, 5,232] | 1.067, yes |
| 32 | settle polls past 1 ms | 9 [5, 13] | 1 [0, 2] | 0.111, yes |
| 32 | settle polls past 1 ms, one item's | 9 [5, 13] | 1 [0, 2] | 0.111, yes |
| 32 | longest settle poll, µs | 1,493 [1,078, 1,908] | 1,105 [862, 1,348] | 0.740, no |
| 32 | longest settle item, µs | 4,471 [4,391, 4,551] | 4,416 [4,254, 4,578] | 0.988, no |
| 256 | inserts a second | 116,451 [115,908, 116,995] | 108,169 [105,455, 110,884] | 0.929, yes |
| 256 | insert p50, ms | 1.733 [1.725, 1.74] | 1.805 [1.788, 1.822] | 1.042, yes |
| 256 | insert p99, ms | 7.727 [7.56, 7.894] | 9.035 [8.161, 9.909] | 1.169, yes |
| 256 | insert p99.9, ms | 13.39 [11.05, 15.72] | 20.94 [12.18, 29.69] | 1.564, no |
| 256 | insert max, ms | 71.28 [67.36, 75.21] | 93.1 [50.43, 135.8] | 1.306, no |
| 256 | merge polls | 76,054 [75,322, 76,786] | 69,460 [66,412, 72,509] | 0.913, yes |
| 256 | merge polls past 100 µs | 44,848 [44,774, 44,923] | 41,228 [39,891, 42,565] | 0.919, yes |
| 256 | merge polls past 1 ms | 776.5 [716, 837] | 760.5 [500, 1,021] | 0.979, no |
| 256 | merge polls past 10 ms | 5.5 [0, 11] | 16 [0, 32] | 2.909, no |
| 256 | longest merge poll, µs | 32,804 [2,385, 63,223] | 29,216 [3,084, 55,347] | 0.891, no |
| 256 | merge jobs | 102.5 [101, 104] | 92.5 [89, 96] | 0.902, yes |
| 256 | merge job, ms | 297.2 [293.5, 300.9] | 322.2 [314.3, 330.2] | 1.084, yes |
| 256 | longest merge job, ms | 1,149 [1,122, 1,177] | 1,277 [1,218, 1,335] | 1.111, yes |
| 256 | settle polls past 100 µs | 16,075 [16,010, 16,140] | 14,946 [13,388, 16,504] | 0.930, no |
| 256 | settle polls past 1 ms | 85 [69, 101] | 13 [9, 17] | 0.153, yes |
| 256 | settle polls past 1 ms, one item's | 85 [69, 101] | 13 [9, 17] | 0.153, yes |
| 256 | longest settle poll, µs | 1,554 [1,486, 1,623] | 3,515 [1,631, 5,400] | 2.262, yes |
| 256 | longest settle item, µs | 3,275 [3,184, 3,366] | 4,559 [3,551, 5,566] | 1.392, yes |

### The settle phase, run by run

| Depth | Side | Round | Past 1 ms | Of them one item's | Longest poll, µs | Longest item, µs |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 32 | mapheld | 1 | 5 | 5 | 1,908 | 4,551 |
| 32 | mapheld | 2 | 13 | 13 | 1,078 | 4,391 |
| 32 | on | 1 | 0 | 0 | 862 | 4,578 |
| 32 | on | 2 | 2 | 2 | 1,348 | 4,254 |
| 256 | mapheld | 1 | 69 | 69 | 1,486 | 3,184 |
| 256 | mapheld | 2 | 101 | 101 | 1,623 | 3,366 |
| 256 | on | 1 | 17 | 17 | 5,400 | 5,566 |
| 256 | on | 2 | 9 | 9 | 1,631 | 3,551 |

### Long polls by the phases they ran in, summed over a side's runs

| Depth | Side | Phase | Past 100 µs | Past 1 ms | Past 1 ms, that phase alone | Past 1 ms, one item's | Longest, µs | Longest item, µs |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | mapheld | apply | 2,202 | 0 | 0 | 0 | 533 | 4,208 |
| 32 | mapheld | load | 921 | 0 | 0 | 0 | 755 | 574 |
| 32 | mapheld | order | 28 | 0 | 0 | 0 | 254 | 276 |
| 32 | mapheld | read | 7,315 | 0 | 0 | 0 | 817 | 703 |
| 32 | mapheld | repoint | 942 | 0 | 0 | 0 | 976 | 520 |
| 32 | mapheld | report | 1 | 0 | 0 | 0 | 194 | 276 |
| 32 | mapheld | settle | 9,549 | 18 | 18 | 18 | 1,908 | 4,551 |
| 32 | mapheld | sort | 175 | 0 | 0 | 0 | 537 | 134 |
| 32 | mapheld | sync | 27 | 0 | 0 | 0 | 254 | 72 |
| 32 | mapheld | write | 9,938 | 0 | 0 | 0 | 854 | 4,400 |
| 32 | on | apply | 2,159 | 0 | 0 | 0 | 510 | 100 |
| 32 | on | load | 978 | 5 | 5 | 5 | 2,079 | 2,084 |
| 32 | on | order | 32 | 1 | 0 | 1 | 1,460 | 2,349 |
| 32 | on | read | 7,235 | 15 | 15 | 15 | 4,539 | 4,449 |
| 32 | on | repoint | 991 | 0 | 0 | 0 | 896 | 554 |
| 32 | on | report | 2 | 1 | 0 | 1 | 1,460 | 2,349 |
| 32 | on | settle | 10,185 | 2 | 2 | 2 | 1,348 | 4,578 |
| 32 | on | sort | 171 | 0 | 0 | 0 | 890 | 739 |
| 32 | on | sync | 30 | 0 | 0 | 0 | 263 | 59 |
| 32 | on | write | 9,430 | 1 | 1 | 1 | 1,020 | 973 |
| 256 | mapheld | apply | 6,039 | 8 | 8 | 8 | 2,385 | 2,977 |
| 256 | mapheld | load | 3,006 | 31 | 31 | 31 | 25,020 | 24,820 |
| 256 | mapheld | order | 117 | 0 | 0 | 0 | 398 | 1,056 |
| 256 | mapheld | read | 18,202 | 906 | 906 | 906 | 63,223 | 63,135 |
| 256 | mapheld | repoint | 2,617 | 15 | 15 | 15 | 1,636 | 2,688 |
| 256 | mapheld | report | 24 | 0 | 0 | 0 | 297 | 1,056 |
| 256 | mapheld | settle | 32,150 | 170 | 170 | 170 | 1,623 | 3,366 |
| 256 | mapheld | sort | 560 | 1 | 1 | 1 | 1,366 | 910 |
| 256 | mapheld | sync | 93 | 0 | 0 | 0 | 398 | 73 |
| 256 | mapheld | write | 27,006 | 422 | 422 | 422 | 2,405 | 3,241 |
| 256 | on | apply | 5,634 | 8 | 8 | 8 | 18,719 | 18,655 |
| 256 | on | load | 2,888 | 72 | 72 | 72 | 28,517 | 28,520 |
| 256 | on | order | 119 | 0 | 0 | 0 | 462 | 1,854 |
| 256 | on | read | 17,620 | 1,042 | 1,042 | 1,042 | 55,347 | 55,310 |
| 256 | on | repoint | 2,368 | 12 | 12 | 12 | 1,605 | 3,160 |
| 256 | on | report | 28 | 0 | 0 | 0 | 462 | 1,854 |
| 256 | on | settle | 29,892 | 26 | 26 | 26 | 5,400 | 5,566 |
| 256 | on | sort | 543 | 7 | 7 | 7 | 2,666 | 2,174 |
| 256 | on | sync | 91 | 0 | 0 | 0 | 394 | 94 |
| 256 | on | write | 23,392 | 354 | 354 | 354 | 3,485 | 5,792 |

### Where the long-item polls were held, summed over a side's runs

| Depth | Side | Phase | From | To | Polls | Longest item, µs |
| ---: | --- | --- | --- | --- | ---: | ---: |
| 32 | mapheld | settle | poll start | poll end | 17 | 1,914 |
| 32 | mapheld | settle | index/mod.rs:1230 | index/mod.rs:1230 | 1 | 532 |
| 32 | on | read | compactor.rs:2459 | compactor.rs:2459 | 15 | 4,449 |
| 32 | on | load | poll start | index/mod.rs:776 | 4 | 2,084 |
| 32 | on | settle | poll start | poll end | 2 | 1,347 |
| 32 | on | load | index/mod.rs:776 | index/mod.rs:776 | 1 | 1,059 |
| 32 | on | write | compactor.rs:1966 | compactor.rs:1966 | 1 | 973 |
| 32 | on | order | poll start | poll end | 1 | 2,349 |
| 32 | on | report | poll start | poll end | 1 | 2,349 |
| 256 | mapheld | read | compactor.rs:2459 | compactor.rs:2459 | 901 | 63,135 |
| 256 | mapheld | write | compactor.rs:1966 | compactor.rs:1966 | 421 | 2,452 |
| 256 | mapheld | settle | poll start | poll end | 149 | 1,367 |
| 256 | mapheld | load | poll start | index/mod.rs:776 | 15 | 10,539 |
| 256 | mapheld | repoint | compactor.rs:237 | compactor.rs:237 | 15 | 1,331 |
| 256 | mapheld | settle | index/mod.rs:1230 | index/mod.rs:1230 | 12 | 1,218 |
| 256 | mapheld | load | index/mod.rs:794 | index/mod.rs:794 | 8 | 24,820 |
| 256 | mapheld | apply | compactor.rs:1903 | compactor.rs:1903 | 8 | 2,160 |
| 256 | on | read | compactor.rs:2459 | compactor.rs:2459 | 1,036 | 55,310 |
| 256 | on | write | compactor.rs:1966 | compactor.rs:1966 | 351 | 3,378 |
| 256 | on | load | poll start | index/mod.rs:776 | 42 | 28,520 |
| 256 | on | load | index/mod.rs:794 | index/mod.rs:794 | 20 | 4,037 |
| 256 | on | repoint | compactor.rs:237 | compactor.rs:237 | 12 | 1,284 |
| 256 | on | settle | index/mod.rs:1230 | index/mod.rs:1230 | 11 | 1,297 |
| 256 | on | load | index/mod.rs:776 | index/mod.rs:776 | 8 | 9,504 |
| 256 | on | apply | compactor.rs:1903 | compactor.rs:1903 | 8 | 18,655 |