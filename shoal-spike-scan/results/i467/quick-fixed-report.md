# I467's pages leg

From `../shoal-benchmarks/shoal-spike-scan/results/i467/quick-fixed/x21/titan`.

## Archived covering pages, one in flight

| Layout | Round | Entries/s | SSD cost before, ns/B | after | SSD pace busy ms | index reads | mean place µs | longest place µs | take waits ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| day-mixed | 1 | 340,654 | 27.4 | 29.7 | 52 | 265 | 197 | 924 | 196 |
| day-ssd | 1 | 305,957 | 5.4 | 5.4 | 62 | 234 | 264 | 0 | 0 |

**Day-major mixed over SSD, at the median: 340,654 / 305,957 = 1.113** (the criterion: at least 0.8).

## Every stretch in order, each pace's cost at its end

### day-mixed

| Round | Stretch | Rate | SSD cost, ns/B | Disk cost, ns/B | SSD windows learned | SSD reads by kind |
| ---: | --- | ---: | ---: | ---: | ---: | --- |
| 1 | start |  | none | none | 0 |  |
| 1 | resident covering:16 | 770,733 | 48.3 | none | 2 | index 611 (312 µs, 27 woken) |
| 1 | resident keys-ordered:1 | 294,135 | 48.3 | none | 0 |  |
| 1 | resident covering:1 | 192,110 | 45.5 | none | 2 | index 706 (154 µs, 14 woken) |
| 1 | restart |  | none | none | 0 |  |
| 1 | check |  | none | 823.8 | 0 | index 106 (10315 µs, 95 woken), map 148 (1697 µs, 21 woken) |
| 1 | archived covering:16 | 1,239,197 | 27.4 | 823.8 | 1 | index 287 (228 µs, 4 woken) |
| 1 | archived each:1 | 24 | 27.4 | 841.4 | 0 | index 4 (10398 µs, 3 woken), map 5 (145 µs) |
| 1 | archived each:16 | 38 | 27.4 | 303.6 | 0 | index 27 (9268 µs, 21 woken), map 42 (1786 µs, 7 woken) |
| 1 | archived keys-ordered:1 | 908 | 27.4 | 303.6 | 0 |  |
| 1 | archived keys-ordered:16 | 1,310 | 27.4 | 303.6 | 0 |  |
| 1 | archived keys-placed:1 | 605 | 27.4 | 303.6 | 0 |  |
| 1 | archived keys-placed:16 | 840 | 27.4 | 303.6 | 0 |  |
| 1 | archived covering:1 | 340,654 | 29.7 | 303.6 | 1 | index 265 (197 µs, 2 woken) |

### day-ssd

| Round | Stretch | Rate | SSD cost, ns/B | Disk cost, ns/B | SSD windows learned | SSD reads by kind |
| ---: | --- | ---: | ---: | ---: | ---: | --- |
| 1 | start |  | none | none | 0 |  |
| 1 | resident covering:16 | 619,777 | 24.5 | none | 1 | index 479 (232 µs, 4 woken) |
| 1 | resident keys-ordered:1 | 269,131 | 24.5 | none | 0 |  |
| 1 | resident covering:1 | 307,142 | 28.9 | none | 1 | index 278 (245 µs, 3 woken) |
| 1 | restart |  | none | none | 0 |  |
| 1 | check |  | 6.2 | none | 23 | index 192 (146 µs, 1 woken), map 152 (121 µs), records 3768 (311 µs) |
| 1 | archived covering:16 | 703,907 | 12.5 | none | 2 | index 388 (347 µs, 6 woken) |
| 1 | archived each:1 | 2,876 | 6.1 | none | 52 | index 238 (205 µs, 1 woken), map 339 (120 µs), records 8599 (289 µs) |
| 1 | archived each:16 | 3,311 | 5.4 | none | 64 | index 182 (442 µs, 4 woken), map 318 (125 µs), records 10587 (289 µs) |
| 1 | archived keys-ordered:1 | 19,686 | 5.4 | none | 0 |  |
| 1 | archived keys-ordered:16 | 53,838 | 5.4 | none | 0 |  |
| 1 | archived keys-placed:1 | 52,901 | 5.4 | none | 0 |  |
| 1 | archived keys-placed:16 | 69,833 | 5.4 | none | 0 |  |
| 1 | archived covering:1 | 305,957 | 5.4 | none | 0 | index 234 (264 µs, 3 woken) |

## Windows that raised a cost by half or more

| Layout | Round | Stretch | Device | At ms | Before ns/B | Shown | After | Busy ms | Reads by kind | Longest place µs |
| --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| day-mixed | 1 | resident covering:16 | ssd | 635 | none | 43.2 | 43.2 | 45.3 | index 256 | 1,496 index |
| day-mixed | 1 | check | disk | 630 | none | 564.0 | 564.0 | 591.4 | records 169 | 71,126 records |
| day-mixed | 1 | archived covering:16 | ssd | 12 | none | 27.4 | 27.4 | 28.7 | index 129, map 127 | 936 index |
| day-ssd | 1 | resident covering:16 | ssd | 28 | none | 24.5 | 24.5 | 25.6 | index 256 | 1,158 index |
| day-ssd | 1 | check | ssd | 44 | none | 7.1 | 7.1 | 7.4 | index 11, map 9, records 164 | 780 records |
| day-ssd | 1 | archived covering:16 | ssd | 66 | 7.8 | 26.7 | 12.5 | 28.0 | index 256 | 489 index |
