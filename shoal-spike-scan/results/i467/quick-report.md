# I467's pages leg

From `../shoal-benchmarks/shoal-spike-scan/results/i467/quick/x21/titan`.

## Archived covering pages, one in flight

| Layout | Round | Entries/s | SSD cost before, ns/B | after | SSD pace busy ms | index reads | mean place µs | longest place µs | take waits ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| day-mixed | 1 | 899 | 862.5 | 862.5 | 40 | 108 | 373 | 0 | 4,935 |
| day-ssd | 1 | 322,115 | 5.4 | 9.5 | 62 | 235 | 265 | 13,839 | 0 |

**Day-major mixed over SSD, at the median: 899 / 322,115 = 0.003** (the criterion: at least 0.8).

## Every stretch in order, each pace's cost at its end

### day-mixed

| Round | Stretch | Rate | SSD cost, ns/B | Disk cost, ns/B | SSD windows learned | SSD reads by kind |
| ---: | --- | ---: | ---: | ---: | ---: | --- |
| 1 | start |  | none | none | 0 |  |
| 1 | resident covering:16 | 723,248 | 45.3 | none | 4 | index 1027 (317 µs) |
| 1 | resident keys-ordered:1 | 278,484 | 45.3 | none | 0 |  |
| 1 | resident covering:1 | 176,047 | 41.5 | none | 3 | index 1016 (150 µs) |
| 1 | restart |  | none | none | 0 |  |
| 1 | check |  | 942.0 | 671.8 | 1 | index 189 (6264 µs), map 149 (1810 µs) |
| 1 | archived covering:16 | 637 | 942.0 | 671.8 | 0 | index 139 (927 µs) |
| 1 | archived each:1 | 29 | 942.0 | 690.9 | 0 | index 4 (10361 µs), map 5 (164 µs) |
| 1 | archived each:16 | 42 | 862.5 | 301.9 | 1 | index 35 (7257 µs), map 42 (1856 µs) |
| 1 | archived keys-ordered:1 | 976 | 862.5 | 301.9 | 0 |  |
| 1 | archived keys-ordered:16 | 1,263 | 862.5 | 301.9 | 0 |  |
| 1 | archived keys-placed:1 | 602 | 862.5 | 301.9 | 0 |  |
| 1 | archived keys-placed:16 | 835 | 862.5 | 301.9 | 0 |  |
| 1 | archived covering:1 | 899 | 862.5 | 301.9 | 0 | index 108 (373 µs) |

### day-ssd

| Round | Stretch | Rate | SSD cost, ns/B | Disk cost, ns/B | SSD windows learned | SSD reads by kind |
| ---: | --- | ---: | ---: | ---: | ---: | --- |
| 1 | start |  | none | none | 0 |  |
| 1 | resident covering:16 | 648,604 | 27.3 | none | 1 | index 486 (254 µs) |
| 1 | resident keys-ordered:1 | 283,818 | 27.3 | none | 0 |  |
| 1 | resident covering:1 | 286,569 | 34.7 | none | 1 | index 275 (247 µs) |
| 1 | restart |  | none | none | 0 |  |
| 1 | check |  | 6.1 | none | 23 | index 193 (134 µs), map 153 (121 µs), records 3775 (292 µs) |
| 1 | archived covering:16 | 909,991 | 15.5 | none | 2 | index 384 (328 µs) |
| 1 | archived each:1 | 2,587 | 7.1 | none | 47 | index 224 (205 µs), map 314 (123 µs), records 7769 (304 µs) |
| 1 | archived each:16 | 3,094 | 5.4 | none | 60 | index 174 (463 µs), map 322 (128 µs), records 9914 (294 µs) |
| 1 | archived keys-ordered:1 | 19,863 | 5.4 | none | 0 |  |
| 1 | archived keys-ordered:16 | 51,591 | 5.4 | none | 0 |  |
| 1 | archived keys-placed:1 | 49,447 | 5.4 | none | 0 |  |
| 1 | archived keys-placed:16 | 67,969 | 5.4 | none | 0 |  |
| 1 | archived covering:1 | 322,115 | 9.5 | none | 1 | index 235 (265 µs) |

## Windows that raised a cost by half or more

| Layout | Round | Stretch | Device | At ms | Before ns/B | Shown | After | Busy ms | Reads by kind | Longest place µs |
| --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| day-mixed | 1 | resident covering:16 | ssd | 21 | none | 18.0 | 18.0 | 18.9 | index 256 | 1,256 index |
| day-mixed | 1 | resident covering:16 | ssd | 2,169 | 18.0 | 57.8 | 27.9 | 60.6 | index 256 | 1,282 index |
| day-mixed | 1 | resident covering:16 | ssd | 2,809 | 27.9 | 84.9 | 42.2 | 89.1 | index 256 | 2,077 index |
| day-mixed | 1 | check | ssd | 133,852 | none | 942.0 | 942.0 | 987.7 | index 148, map 108 | 13,957 index |
| day-mixed | 1 | check | disk | 528 | none | 469.5 | 469.5 | 494.2 | records 174 | 76,771 records |
| day-ssd | 1 | resident covering:16 | ssd | 30 | none | 27.3 | 27.3 | 28.6 | index 256 | 1,603 index |
| day-ssd | 1 | check | ssd | 36 | none | 7.2 | 7.2 | 7.6 | index 12, map 9, records 164 | 776 records |
| day-ssd | 1 | archived covering:16 | ssd | 23 | 6.1 | 24.1 | 10.6 | 25.3 | index 107, map 2, records 98 | 13,907 index |
| day-ssd | 1 | archived covering:1 | ssd | 30 | 5.4 | 23.6 | 9.5 | 24.7 | index 44, records 145 | 13,839 index |
