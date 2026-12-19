# O215's A/B: held against on at a node's allocator setting

`SIDES=on,held DEPTHS=32,256 ROUNDS=8 NAME=ab sh shoal-spike-scan/results/o215/inproc.sh` at `d244f07a`, read by
`python3 -I shoal-spike-scan/results/o214/inproc-report.py <inproc> ab.jsonl held`. The data is
`../shoal-benchmarks/shoal-spike-scan/results/o215/inproc/ab.jsonl`.

## what_a_merge_holds on europa, 32 runs, against held

| Depth | Figure | held | on | on / held, disjoint |
| ---: | --- | ---: | ---: | ---: |
| 32 | inserts a second | 51,360 [50,058, 52,876] | 53,235 [51,072, 54,109] | 1.037, no |
| 32 | insert p50, ms | 0.5414 [0.5368, 0.5541] | 0.5413 [0.5383, 0.5577] | 1.000, no |
| 32 | insert p99, ms | 2.531 [2.371, 2.718] | 2.367 [2.257, 2.604] | 0.935, no |
| 32 | insert p99.9, ms | 12.27 [11.59, 18.56] | 5.921 [5.635, 6.799] | 0.482, yes |
| 32 | insert max, ms | 47 [36.9, 107.1] | 22.86 [20.57, 45.2] | 0.486, no |
| 32 | merge polls | 12,972 [12,570, 13,479] | 29,164 [28,434, 32,551] | 2.248, yes |
| 32 | merge polls past 100 µs | 8,414 [8,237, 8,737] | 15,534 [15,198, 17,116] | 1.846, yes |
| 32 | merge polls past 1 ms | 232 [222, 249] | 1.5 [0, 138] | 0.006, yes |
| 32 | merge polls past 10 ms | 45 [44, 47] | 0 [0, 18] | 0.000, yes |
| 32 | longest merge poll, µs | 19,179 [16,602, 37,459] | 2,434 [622, 41,052] | 0.127, no |
| 32 | merge jobs | 47 [44, 48] | 44.5 [44, 48] | 0.947, no |
| 32 | merge job, ms | 132.7 [129.6, 137.7] | 164.9 [162.4, 182.7] | 1.243, yes |
| 32 | longest merge job, ms | 260.1 [247.9, 280.5] | 312.1 [299.5, 413.2] | 1.200, yes |
| 32 | settle polls past 100 µs | 3,182 [3,070, 3,266] | 5,081 [4,764, 5,680] | 1.597, yes |
| 32 | settle polls past 1 ms | 104.5 [95, 114] | 0 [0, 0] | 0.000, yes |
| 32 | settle polls past 1 ms, one item's | 54.5 [47, 61] | 0 [0, 0] | 0.000, yes |
| 32 | longest settle poll, µs | 3,410 [3,226, 4,171] | 521.9 [518.9, 529.2] | 0.153, yes |
| 32 | longest settle item, µs | 4,201 [3,439, 7,321] | 3,870 [198, 6,244] | 0.921, no |
| 256 | inserts a second | 111,129 [104,456, 118,450] | 115,704 [101,038, 118,334] | 1.041, no |
| 256 | insert p50, ms | 1.611 [1.545, 1.714] | 1.772 [1.638, 1.908] | 1.100, no |
| 256 | insert p99, ms | 12.74 [12.27, 13.87] | 7.938 [7.468, 9.27] | 0.623, yes |
| 256 | insert p99.9, ms | 40.62 [37.98, 45.08] | 12.22 [11.69, 40.83] | 0.301, no |
| 256 | insert max, ms | 119.8 [71.56, 170.2] | 83.6 [59.89, 148.4] | 0.698, no |
| 256 | merge polls | 28,222 [25,565, 30,386] | 74,060 [56,542, 77,451] | 2.624, yes |
| 256 | merge polls past 100 µs | 19,371 [17,761, 20,507] | 43,110 [35,647, 45,432] | 2.225, yes |
| 256 | merge polls past 1 ms | 647.5 [582, 724] | 34 [18, 436] | 0.053, yes |
| 256 | merge polls past 10 ms | 99 [93, 106] | 2 [1, 121] | 0.020, no |
| 256 | longest merge poll, µs | 95,287 [23,125, 149,029] | 52,456 [44,847, 94,601] | 0.551, no |
| 256 | merge jobs | 96 [88, 104] | 99 [85, 102] | 1.031, no |
| 256 | merge job, ms | 199.2 [192.2, 206.4] | 293.9 [283.4, 334.9] | 1.476, yes |
| 256 | longest merge job, ms | 718.1 [669.9, 802.2] | 1,311 [1,177, 1,451] | 1.826, yes |
| 256 | settle polls past 100 µs | 9,072 [8,200, 9,304] | 15,848 [10,968, 17,086] | 1.747, yes |
| 256 | settle polls past 1 ms | 306.5 [253, 352] | 0.5 [0, 6] | 0.002, yes |
| 256 | settle polls past 1 ms, one item's | 146 [117, 196] | 0.5 [0, 6] | 0.003, yes |
| 256 | longest settle poll, µs | 4,053 [3,515, 4,990] | 946.6 [521.9, 1.832e+04] | 0.234, no |
| 256 | longest settle item, µs | 4,797 [3,543, 6,686] | 3,575 [1,337, 18,313] | 0.745, no |

### The settle phase, run by run

| Depth | Side | Round | Past 1 ms | Of them one item's | Longest poll, µs | Longest item, µs |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 32 | held | 1 | 97 | 49 | 3,368 | 4,225 |
| 32 | held | 2 | 100 | 48 | 3,384 | 3,701 |
| 32 | held | 3 | 104 | 55 | 3,288 | 4,385 |
| 32 | held | 4 | 95 | 47 | 3,226 | 3,571 |
| 32 | held | 5 | 114 | 56 | 3,451 | 7,321 |
| 32 | held | 6 | 105 | 54 | 3,844 | 4,305 |
| 32 | held | 7 | 110 | 59 | 3,436 | 3,439 |
| 32 | held | 8 | 110 | 61 | 4,171 | 4,178 |
| 32 | on | 1 | 0 | 0 | 527 | 4,022 |
| 32 | on | 2 | 0 | 0 | 519 | 4,302 |
| 32 | on | 3 | 0 | 0 | 522 | 3,717 |
| 32 | on | 4 | 0 | 0 | 525 | 222 |
| 32 | on | 5 | 0 | 0 | 529 | 6,244 |
| 32 | on | 6 | 0 | 0 | 521 | 4,405 |
| 32 | on | 7 | 0 | 0 | 522 | 3,517 |
| 32 | on | 8 | 0 | 0 | 521 | 198 |
| 256 | held | 1 | 253 | 119 | 4,273 | 4,280 |
| 256 | held | 2 | 289 | 117 | 3,661 | 5,629 |
| 256 | held | 3 | 299 | 139 | 3,515 | 6,686 |
| 256 | held | 4 | 315 | 153 | 3,542 | 3,543 |
| 256 | held | 5 | 273 | 138 | 3,834 | 3,896 |
| 256 | held | 6 | 352 | 196 | 4,990 | 6,325 |
| 256 | held | 7 | 314 | 170 | 4,962 | 4,964 |
| 256 | held | 8 | 321 | 172 | 4,632 | 4,630 |
| 256 | on | 1 | 6 | 6 | 18,315 | 18,313 |
| 256 | on | 2 | 5 | 5 | 15,729 | 15,518 |
| 256 | on | 3 | 0 | 0 | 531 | 3,637 |
| 256 | on | 4 | 1 | 1 | 1,339 | 1,337 |
| 256 | on | 5 | 1 | 1 | 1,679 | 3,416 |
| 256 | on | 6 | 0 | 0 | 540 | 2,662 |
| 256 | on | 7 | 0 | 0 | 554 | 6,145 |
| 256 | on | 8 | 0 | 0 | 522 | 3,512 |

### Long polls by the phases they ran in, summed over a side's runs

| Depth | Side | Phase | Past 100 µs | Past 1 ms | Past 1 ms, that phase alone | Past 1 ms, one item's | Longest, µs | Longest item, µs |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | held | apply | 362 | 362 | 0 | 362 | 11,837 | 13,843 |
| 32 | held | load | 430 | 381 | 309 | 381 | 11,837 | 13,843 |
| 32 | held | order | 177 | 0 | 0 | 0 | 373 | 704 |
| 32 | held | read | 361 | 361 | 361 | 361 | 37,459 | 37,472 |
| 32 | held | repoint | 366 | 366 | 0 | 366 | 4,171 | 7,321 |
| 32 | held | report | 3 | 0 | 0 | 0 | 166 | 704 |
| 32 | held | settle | 25,397 | 835 | 469 | 429 | 4,171 | 7,321 |
| 32 | held | sort | 362 | 362 | 0 | 362 | 11,837 | 13,843 |
| 32 | held | sync | 174 | 0 | 0 | 0 | 373 | 372 |
| 32 | held | write | 41,433 | 362 | 0 | 362 | 11,837 | 13,843 |
| 32 | on | apply | 9,050 | 0 | 0 | 0 | 626 | 4,306 |
| 32 | on | load | 3,912 | 19 | 19 | 19 | 11,343 | 10,929 |
| 32 | on | order | 117 | 0 | 0 | 0 | 292 | 740 |
| 32 | on | read | 29,616 | 131 | 131 | 131 | 41,052 | 41,041 |
| 32 | on | repoint | 3,769 | 0 | 0 | 0 | 533 | 3,981 |
| 32 | on | report | 4 | 0 | 0 | 0 | 236 | 740 |
| 32 | on | settle | 41,031 | 0 | 0 | 0 | 529 | 6,244 |
| 32 | on | sort | 692 | 0 | 0 | 0 | 540 | 125 |
| 32 | on | sync | 114 | 0 | 0 | 0 | 292 | 119 |
| 32 | on | write | 38,732 | 2 | 2 | 2 | 1,411 | 4,347 |
| 256 | held | apply | 767 | 767 | 0 | 767 | 25,282 | 25,280 |
| 256 | held | load | 1,373 | 1,197 | 1,190 | 1,197 | 63,190 | 65,537 |
| 256 | held | order | 451 | 0 | 0 | 0 | 385 | 887 |
| 256 | held | read | 765 | 765 | 765 | 765 | 149,029 | 149,037 |
| 256 | held | repoint | 769 | 769 | 0 | 768 | 4,990 | 6,686 |
| 256 | held | report | 25 | 0 | 0 | 0 | 361 | 887 |
| 256 | held | settle | 71,868 | 2,416 | 1,647 | 1,204 | 4,990 | 6,686 |
| 256 | held | sort | 767 | 767 | 0 | 767 | 25,282 | 25,280 |
| 256 | held | sync | 427 | 0 | 0 | 0 | 385 | 476 |
| 256 | held | write | 80,087 | 782 | 15 | 782 | 33,490 | 33,584 |
| 256 | on | apply | 23,384 | 32 | 32 | 32 | 26,253 | 26,116 |
| 256 | on | load | 11,302 | 159 | 159 | 159 | 57,158 | 57,157 |
| 256 | on | order | 405 | 0 | 0 | 0 | 389 | 392 |
| 256 | on | read | 69,928 | 641 | 641 | 641 | 94,601 | 94,452 |
| 256 | on | repoint | 9,177 | 1 | 1 | 1 | 1,366 | 3,855 |
| 256 | on | report | 56 | 0 | 0 | 0 | 280 | 392 |
| 256 | on | settle | 122,382 | 13 | 13 | 13 | 18,315 | 18,313 |
| 256 | on | sort | 2,152 | 8 | 8 | 8 | 2,695 | 2,492 |
| 256 | on | sync | 350 | 0 | 0 | 0 | 389 | 125 |
| 256 | on | write | 97,001 | 31 | 31 | 31 | 45,756 | 45,638 |

### Where the long-item polls were held, summed over a side's runs

| Depth | Side | Phase | From | To | Polls | Longest item, µs | User, µs | System, µs | Minor faults |
| ---: | --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 32 | held | repoint | poll start | poll end | 366 | 7,321 | 1,112,211 | 45,230 | 2,717 |
| 32 | held | settle | poll start | poll end | 366 | 7,321 | 1,112,211 | 45,230 | 2,717 |
| 32 | held | read | poll start | poll end | 361 | 37,472 | 5,231,065 | 494,450 | 199,101 |
| 32 | held | load | poll start | poll end | 312 | 13,843 | 949,559 | 44,131 | 6,820 |
| 32 | held | apply | index/run.rs:503 | poll end | 290 | 13,304 | 2,089,581 | 26,680 | 2,190 |
| 32 | held | sort | index/run.rs:503 | poll end | 290 | 13,304 | 2,089,581 | 26,680 | 2,190 |
| 32 | held | write | index/run.rs:503 | poll end | 290 | 13,304 | 2,089,581 | 26,680 | 2,190 |
| 32 | held | apply | poll start | poll end | 72 | 13,843 | 647,630 | 10,334 | 1,959 |
| 32 | on | read | compactor.rs:2463 | compactor.rs:2463 | 131 | 41,041 | 29,519 | 530,425 | 7,087 |
| 32 | on | load | poll start | index/mod.rs:776 | 12 | 10,791 | 3,532 | 35,136 | 639 |
| 32 | on | load | index/mod.rs:794 | index/mod.rs:794 | 5 | 10,929 | 2,263 | 18,630 | 198 |
| 32 | on | load | index/mod.rs:776 | index/mod.rs:776 | 2 | 2,521 | 327 | 3,780 | 2 |
| 32 | on | write | compactor.rs:1968 | compactor.rs:1968 | 2 | 1,365 | 918 | 1,605 | 48 |
| 256 | held | repoint | poll start | poll end | 768 | 6,686 | 2,438,286 | 119,460 | 13,983 |
| 256 | held | settle | poll start | poll end | 768 | 6,686 | 2,438,286 | 119,460 | 13,983 |
| 256 | held | read | poll start | poll end | 765 | 149,037 | 11,851,803 | 3,250,064 | 1,002,184 |
| 256 | held | apply | index/run.rs:503 | poll end | 760 | 25,280 | 5,982,573 | 166,071 | 20,144 |
| 256 | held | sort | index/run.rs:503 | poll end | 760 | 25,280 | 5,982,573 | 166,071 | 20,144 |
| 256 | held | write | index/run.rs:503 | poll end | 760 | 25,280 | 5,982,573 | 166,071 | 20,144 |
| 256 | held | load | poll start | poll end | 624 | 65,537 | 903,206 | 347,188 | 28,635 |
| 256 | held | load | index/run.rs:503 | poll end | 573 | 4,398 | 934,513 | 82,293 | 3,164 |
| 256 | on | read | compactor.rs:2463 | compactor.rs:2463 | 637 | 94,452 | 179,621 | 4,728,315 | 28,488 |
| 256 | on | load | poll start | index/mod.rs:776 | 101 | 57,157 | 31,432 | 572,267 | 6,917 |
| 256 | on | apply | compactor.rs:1905 | compactor.rs:1905 | 32 | 26,116 | 43,007 | 62,767 | 14,856 |
| 256 | on | write | compactor.rs:1968 | compactor.rs:1968 | 31 | 45,638 | 26,235 | 124,800 | 790 |
| 256 | on | load | index/mod.rs:794 | index/mod.rs:794 | 30 | 22,397 | 10,734 | 132,023 | 1,443 |
| 256 | on | load | index/mod.rs:776 | index/mod.rs:776 | 27 | 29,717 | 7,827 | 168,556 | 963 |
| 256 | on | settle | poll start | index/mod.rs:1236 | 8 | 18,313 | 4,022 | 50,792 | 570 |
| 256 | on | sort | compactor.rs:569 | compactor.rs:569 | 6 | 2,342 | 2,072 | 7,650 | 240 |