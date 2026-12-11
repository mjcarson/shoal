# I467's pages leg

From `../shoal-benchmarks/shoal-spike-scan/results/i467/after/x21/titan`.

## Archived covering pages, one in flight

| Layout | Round | Entries/s | SSD cost before, ns/B | after | SSD pace busy ms | index reads | mean place µs | longest place µs | take waits ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| day-mixed | 1 | 22,972 | 38.2 | 35.0 | 1,511 | 10,428 | 145 | 982 | 16,723 |
| day-mixed | 2 | 23,214 | 32.2 | 35.0 | 1,533 | 10,639 | 144 | 904 | 16,711 |
| day-mixed | 3 | 27,827 | 38.1 | 35.1 | 1,514 | 10,320 | 146 | 1,050 | 16,381 |
| day-mixed | 4 | 23,246 | 32.1 | 34.7 | 1,531 | 10,643 | 144 | 2,776 | 16,769 |
| day-ssd | 1 | 25,533 | 6.3 | 34.4 | 1,640 | 11,555 | 142 | 375 | 16,430 |
| day-ssd | 2 | 25,200 | 6.4 | 34.5 | 1,639 | 11,508 | 142 | 931 | 16,425 |
| day-ssd | 3 | 25,384 | 6.3 | 34.5 | 1,644 | 11,450 | 143 | 1,361 | 16,355 |
| day-ssd | 4 | 25,087 | 6.1 | 34.5 | 1,640 | 11,475 | 143 | 2,581 | 16,523 |

**Day-major mixed over SSD, at the median: 23,230 / 25,292 = 0.918** (the criterion: at least 0.8).

## Every stretch in order, each pace's cost at its end

### day-mixed

| Round | Stretch | Rate | SSD cost, ns/B | Disk cost, ns/B | SSD windows learned | SSD reads by kind |
| ---: | --- | ---: | ---: | ---: | ---: | --- |
| 1 | start |  | none | none | 0 |  |
| 1 | resident covering:16 | 10,501 | 61.0 | none | 23 | index 6112 (286 µs, 2 woken) |
| 1 | resident keys-ordered:1 | 289,702 | 61.0 | none | 0 |  |
| 1 | resident covering:1 | 9,451 | 65.8 | none | 21 | index 5185 (295 µs, 1 woken) |
| 1 | restart |  | none | none | 0 |  |
| 1 | check |  | 32.4 | 1434.2 | 1 | index 137 (8355 µs, 96 woken), map 386 (2557 µs, 81 woken) |
| 1 | archived covering:16 | 21,684 | 38.4 | 1434.2 | 38 | index 9884 (162 µs, 4 woken) |
| 1 | archived each:1 | 10 | 38.4 | 1331.6 | 0 | index 6 (9410 µs, 6 woken), map 16 (1849 µs, 3 woken) |
| 1 | archived each:16 | 9 | 38.2 | 1010.1 | 1 | index 30 (6900 µs, 19 woken), map 99 (2074 µs, 15 woken) |
| 1 | archived keys-ordered:1 | 484 | 38.2 | 1010.1 | 0 |  |
| 1 | archived keys-ordered:16 | 473 | 38.2 | 1010.1 | 0 |  |
| 1 | archived keys-placed:1 | 326 | 38.2 | 1010.1 | 0 |  |
| 1 | archived keys-placed:16 | 389 | 38.2 | 1010.1 | 0 |  |
| 1 | archived covering:1 | 22,972 | 35.0 | 1010.1 | 41 | index 10428 (145 µs, 1 woken) |
| 2 | start |  | none | none | 0 |  |
| 2 | resident keys-ordered:1 | 294,498 | none | none | 0 |  |
| 2 | resident covering:1 | 7,338 | 96.1 | none | 21 | index 5463 (306 µs, 1 woken) |
| 2 | resident covering:16 | 9,021 | 44.5 | none | 29 | index 7350 (181 µs, 3 woken) |
| 2 | restart |  | none | none | 0 |  |
| 2 | check |  | 32.2 | 1247.0 | 1 | index 135 (7770 µs, 90 woken), map 381 (2695 µs, 82 woken) |
| 2 | archived each:1 | 11 | 32.2 | 1286.0 | 0 | index 7 (6123 µs, 5 woken), map 15 (314 µs, 1 woken) |
| 2 | archived each:16 | 7 | 32.2 | 1686.3 | 0 | index 32 (7571 µs, 25 woken), map 99 (1571 µs, 12 woken) |
| 2 | archived keys-ordered:1 | 457 | 32.2 | 1686.3 | 0 |  |
| 2 | archived keys-ordered:16 | 390 | 32.2 | 1686.3 | 0 |  |
| 2 | archived keys-placed:1 | 426 | 32.2 | 1686.3 | 0 |  |
| 2 | archived keys-placed:16 | 488 | 32.2 | 1686.3 | 0 |  |
| 2 | archived covering:1 | 23,214 | 35.0 | 1686.3 | 42 | index 10639 (144 µs, 1 woken) |
| 2 | archived covering:16 | 21,470 | 39.1 | 1686.3 | 38 | index 9697 (165 µs, 4 woken) |
| 3 | start |  | none | none | 0 |  |
| 3 | resident covering:1 | 8,626 | 104.4 | none | 20 | index 5248 (341 µs, 3 woken) |
| 3 | resident covering:16 | 5,743 | 94.8 | none | 18 | index 4700 (324 µs, 14 woken) |
| 3 | resident keys-ordered:1 | 288,160 | 94.8 | none | 0 |  |
| 3 | restart |  | none | none | 0 |  |
| 3 | check |  | 38.1 | 1028.1 | 1 | index 111 (10084 µs, 92 woken), map 383 (2891 µs, 85 woken) |
| 3 | archived each:16 | 6 | 38.1 | 1896.1 | 0 | index 30 (8016 µs, 24 woken), map 108 (1929 µs, 19 woken) |
| 3 | archived keys-ordered:1 | 399 | 38.1 | 1896.1 | 0 |  |
| 3 | archived keys-ordered:16 | 449 | 38.1 | 1896.1 | 0 |  |
| 3 | archived keys-placed:1 | 379 | 38.1 | 1896.1 | 0 |  |
| 3 | archived keys-placed:16 | 447 | 38.1 | 1896.1 | 0 |  |
| 3 | archived covering:1 | 27,827 | 35.1 | 1896.1 | 40 | index 10320 (146 µs, 1 woken) |
| 3 | archived covering:16 | 25,632 | 39.5 | 1896.1 | 37 | index 9494 (168 µs, 4 woken) |
| 3 | archived each:1 | 8 | 39.4 | 1701.7 | 1 | index 1 (1010 µs, 1 woken), map 15 (4689 µs, 5 woken) |
| 4 | start |  | none | none | 0 |  |
| 4 | resident covering:16 | 5,533 | 189.3 | none | 20 | index 5279 (449 µs, 44 woken) |
| 4 | resident keys-ordered:1 | 285,256 | 189.3 | none | 0 |  |
| 4 | resident covering:1 | 2,665 | 115.6 | none | 12 | index 3203 (370 µs, 112 woken) |
| 4 | restart |  | none | none | 0 |  |
| 4 | check |  | 32.1 | 903.5 | 1 | index 135 (7980 µs, 90 woken), map 381 (2432 µs, 72 woken) |
| 4 | archived keys-ordered:1 | 494 | 32.1 | 903.5 | 0 |  |
| 4 | archived keys-ordered:16 | 416 | 32.1 | 903.5 | 0 |  |
| 4 | archived keys-placed:1 | 347 | 32.1 | 903.5 | 0 |  |
| 4 | archived keys-placed:16 | 411 | 32.1 | 903.5 | 0 |  |
| 4 | archived covering:1 | 23,246 | 34.7 | 903.5 | 41 | index 10643 (144 µs, 1 woken) |
| 4 | archived covering:16 | 21,374 | 38.4 | 903.5 | 38 | index 9686 (165 µs, 4 woken) |
| 4 | archived each:1 | 16 | 38.4 | 886.8 | 0 | index 11 (6526 µs, 7 woken), map 25 (2864 µs, 5 woken) |
| 4 | archived each:16 | 8 | 37.8 | 1733.1 | 1 | index 33 (7635 µs, 20 woken), map 103 (1349 µs, 12 woken) |

### day-ssd

| Round | Stretch | Rate | SSD cost, ns/B | Disk cost, ns/B | SSD windows learned | SSD reads by kind |
| ---: | --- | ---: | ---: | ---: | ---: | --- |
| 1 | start |  | none | none | 0 |  |
| 1 | resident covering:16 | 17,419 | 39.2 | none | 33 | index 8461 (205 µs, 4 woken) |
| 1 | resident keys-ordered:1 | 295,512 | 39.2 | none | 0 |  |
| 1 | resident covering:1 | 23,352 | 34.3 | none | 41 | index 10529 (142 µs, 1 woken) |
| 1 | restart |  | none | none | 0 |  |
| 1 | check |  | 6.2 | none | 33 | index 135 (145 µs), map 382 (119 µs), records 6400 (294 µs) |
| 1 | archived covering:16 | 23,459 | 37.7 | none | 42 | index 10697 (159 µs, 4 woken) |
| 1 | archived each:1 | 1,780 | 6.4 | none | 188 | index 801 (148 µs, 1 woken), map 2515 (145 µs), records 35600 (292 µs) |
| 1 | archived each:16 | 2,077 | 6.3 | none | 229 | index 943 (201 µs, 4 woken), map 3028 (126 µs), records 43000 (298 µs) |
| 1 | archived keys-ordered:1 | 29,744 | 6.3 | none | 0 |  |
| 1 | archived keys-ordered:16 | 61,029 | 6.3 | none | 0 |  |
| 1 | archived keys-placed:1 | 49,368 | 6.3 | none | 0 |  |
| 1 | archived keys-placed:16 | 61,364 | 6.3 | none | 0 |  |
| 1 | archived covering:1 | 25,533 | 34.4 | none | 45 | index 11555 (142 µs, 1 woken) |
| 2 | start |  | none | none | 0 |  |
| 2 | resident keys-ordered:1 | 199,298 | none | none | 0 |  |
| 2 | resident covering:1 | 23,381 | 34.7 | none | 41 | index 10589 (143 µs, 1 woken) |
| 2 | resident covering:16 | 21,456 | 38.5 | none | 38 | index 9708 (164 µs, 4 woken) |
| 2 | restart |  | none | none | 0 |  |
| 2 | check |  | 6.2 | none | 33 | index 135 (147 µs, 1 woken), map 384 (124 µs), records 6400 (293 µs) |
| 2 | archived each:1 | 2,061 | 6.6 | none | 219 | index 962 (138 µs, 1 woken), map 2946 (122 µs), records 41300 (293 µs) |
| 2 | archived each:16 | 2,061 | 6.4 | none | 227 | index 959 (199 µs, 4 woken), map 3014 (127 µs), records 42700 (300 µs) |
| 2 | archived keys-ordered:1 | 30,084 | 6.4 | none | 0 |  |
| 2 | archived keys-ordered:16 | 59,662 | 6.4 | none | 0 |  |
| 2 | archived keys-placed:1 | 48,899 | 6.4 | none | 0 |  |
| 2 | archived keys-placed:16 | 61,043 | 6.4 | none | 0 |  |
| 2 | archived covering:1 | 25,200 | 34.5 | none | 45 | index 11508 (142 µs, 1 woken) |
| 2 | archived covering:16 | 21,271 | 38.6 | none | 38 | index 9640 (166 µs, 4 woken) |
| 3 | start |  | none | none | 0 |  |
| 3 | resident covering:1 | 14,295 | 36.9 | none | 26 | index 6808 (172 µs, 4 woken) |
| 3 | resident covering:16 | 21,010 | 38.1 | none | 37 | index 9535 (162 µs, 4 woken) |
| 3 | resident keys-ordered:1 | 295,670 | 38.1 | none | 0 |  |
| 3 | restart |  | none | none | 0 |  |
| 3 | check |  | 6.1 | none | 33 | index 136 (147 µs, 1 woken), map 382 (120 µs), records 6400 (297 µs) |
| 3 | archived each:16 | 2,067 | 6.3 | none | 227 | index 995 (143 µs, 4 woken), map 3078 (124 µs), records 42900 (301 µs) |
| 3 | archived keys-ordered:1 | 30,074 | 6.3 | none | 0 |  |
| 3 | archived keys-ordered:16 | 59,889 | 6.3 | none | 0 |  |
| 3 | archived keys-placed:1 | 48,868 | 6.3 | none | 0 |  |
| 3 | archived keys-placed:16 | 61,402 | 6.3 | none | 0 |  |
| 3 | archived covering:1 | 25,384 | 34.5 | none | 45 | index 11450 (143 µs, 1 woken) |
| 3 | archived covering:16 | 21,347 | 38.3 | none | 38 | index 9806 (164 µs, 4 woken) |
| 3 | archived each:1 | 1,863 | 6.5 | none | 198 | index 850 (154 µs, 1 woken), map 2634 (123 µs), records 37300 (298 µs) |
| 4 | start |  | none | none | 0 |  |
| 4 | resident covering:16 | 17,045 | 38.3 | none | 32 | index 8252 (207 µs, 4 woken) |
| 4 | resident keys-ordered:1 | 285,418 | 38.3 | none | 0 |  |
| 4 | resident covering:1 | 23,159 | 34.6 | none | 41 | index 10451 (144 µs, 1 woken) |
| 4 | restart |  | none | none | 0 |  |
| 4 | check |  | 6.1 | none | 33 | index 136 (141 µs, 1 woken), map 381 (120 µs), records 6400 (294 µs) |
| 4 | archived keys-ordered:1 | 30,059 | 6.1 | none | 0 |  |
| 4 | archived keys-ordered:16 | 60,721 | 6.1 | none | 0 |  |
| 4 | archived keys-placed:1 | 48,724 | 6.1 | none | 0 |  |
| 4 | archived keys-placed:16 | 60,575 | 6.1 | none | 0 |  |
| 4 | archived covering:1 | 25,087 | 34.5 | none | 45 | index 11475 (143 µs, 1 woken) |
| 4 | archived covering:16 | 21,538 | 37.5 | none | 38 | index 9744 (164 µs, 4 woken) |
| 4 | archived each:1 | 1,904 | 6.6 | none | 202 | index 869 (151 µs, 1 woken), map 2678 (124 µs), records 38100 (288 µs) |
| 4 | archived each:16 | 2,068 | 6.3 | none | 226 | index 945 (184 µs, 3 woken), map 3004 (127 µs), records 42800 (301 µs, 13 woken) |

## Windows that raised a cost by half or more

| Layout | Round | Stretch | Device | At ms | Before ns/B | Shown | After | Busy ms | Reads by kind | Longest place µs |
| --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| day-mixed | 1 | resident covering:16 | ssd | 57 | none | 45.1 | 45.1 | 47.2 | index 256 | 2,657 index |
| day-mixed | 1 | check | ssd | 246,986 | none | 32.4 | 32.4 | 34.0 | index 29, map 227 | 350 map |
| day-mixed | 1 | check | disk | 533 | none | 460.6 | 460.6 | 483.0 | records 198 | 95,663 records |
| day-mixed | 2 | resident covering:1 | ssd | 143 | none | 68.3 | 68.3 | 71.6 | index 256 | 3,063 index |
| day-mixed | 2 | check | ssd | 245,391 | none | 32.2 | 32.2 | 33.7 | index 33, map 223 | 219 map |
| day-mixed | 2 | check | disk | 484 | none | 420.2 | 420.2 | 440.6 | records 201 | 88,936 records |
| day-mixed | 3 | resident covering:1 | ssd | 110 | none | 41.3 | 41.3 | 43.4 | index 256 | 2,850 index |
| day-mixed | 3 | check | ssd | 286,718 | none | 38.1 | 38.1 | 39.9 | index 15, map 241 | 6,001 index |
| day-mixed | 3 | check | disk | 799 | none | 642.3 | 642.3 | 673.5 | records 203 | 123,194 records |
| day-mixed | 4 | resident covering:16 | ssd | 29 | none | 21.2 | 21.2 | 22.2 | index 256 | 990 index |
| day-mixed | 4 | resident covering:16 | ssd | 17,514 | 87.1 | 284.7 | 136.5 | 298.5 | index 256 | 8,694 index |
| day-mixed | 4 | check | ssd | 237,835 | none | 32.1 | 32.1 | 33.7 | index 33, map 223 | 170 map |
| day-mixed | 4 | check | disk | 656 | none | 585.3 | 585.3 | 616.2 | records 204 | 106,085 records |
| day-ssd | 1 | resident covering:16 | ssd | 47 | none | 38.1 | 38.1 | 40.0 | index 256 | 4,648 index |
| day-ssd | 1 | resident covering:16 | ssd | 522 | 38.1 | 152.8 | 66.7 | 160.2 | index 256 | 8,289 index |
| day-ssd | 1 | check | ssd | 10 | none | 6.0 | 6.0 | 6.3 | index 5, map 13, records 191 | 467 records |
| day-ssd | 1 | archived covering:16 | ssd | 63 | 7.8 | 25.0 | 12.1 | 26.2 | index 256 | 293 index |
| day-ssd | 1 | archived covering:16 | ssd | 235 | 12.1 | 38.1 | 18.6 | 39.9 | index 256 | 249 index |
| day-ssd | 1 | archived covering:1 | ssd | 77 | 6.3 | 27.6 | 11.1 | 29.0 | index 204, map 1, records 38 | 368 records |
| day-ssd | 2 | resident covering:1 | ssd | 87 | none | 41.0 | 41.0 | 43.0 | index 256 | 3,258 index |
| day-ssd | 2 | check | ssd | 16 | none | 5.8 | 5.8 | 6.0 | index 4, map 13, records 192 | 795 records |
| day-ssd | 2 | archived covering:1 | ssd | 123 | 8.8 | 33.6 | 15.0 | 35.2 | index 256 | 176 index |
| day-ssd | 3 | resident covering:1 | ssd | 188 | none | 152.4 | 152.4 | 159.8 | index 256 | 8,058 index |
| day-ssd | 3 | check | ssd | 40 | none | 6.1 | 6.1 | 6.4 | index 4, map 13, records 182 | 491 records |
| day-ssd | 3 | archived covering:1 | ssd | 100 | 7.1 | 33.4 | 12.3 | 35.0 | index 256 | 168 index |
| day-ssd | 4 | resident covering:16 | ssd | 62 | none | 51.4 | 51.4 | 53.9 | index 256 | 6,067 index |
| day-ssd | 4 | resident covering:16 | ssd | 702 | 51.4 | 172.1 | 81.6 | 180.5 | index 256 | 14,824 index |
| day-ssd | 4 | check | ssd | 40 | none | 6.0 | 6.0 | 6.4 | index 4, map 13, records 200 | 597 records |
| day-ssd | 4 | archived covering:1 | ssd | 119 | 8.7 | 33.1 | 14.8 | 34.7 | index 256 | 176 index |
