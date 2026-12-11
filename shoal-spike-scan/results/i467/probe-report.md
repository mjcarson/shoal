# I467's pages leg

From `../shoal-benchmarks/shoal-spike-scan/results/i467/probe/x21/titan`.

## Archived covering pages, one in flight

| Layout | Round | Entries/s | SSD cost before, ns/B | after | SSD pace busy ms | index reads | mean place µs | longest place µs | take waits ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| day-mixed | 1 | 353,277 | none | 76.0 | 43 | 290 | 149 | 13,939 | 7 |

## Every stretch in order, each pace's cost at its end

### day-mixed

| Round | Stretch | Rate | SSD cost, ns/B | Disk cost, ns/B | SSD windows learned | SSD reads by kind |
| ---: | --- | ---: | ---: | ---: | ---: | --- |
| 1 | start |  | none | none | 0 |  |
| 1 | resident covering:16 | 566,177 | 42.5 | none | 3 | index 805 (296 µs) |
| 1 | resident keys-ordered:1 | 217,425 | 42.5 | none | 0 |  |
| 1 | resident covering:1 | 183,409 | 42.9 | none | 3 | index 961 (166 µs) |
| 1 | restart |  | none | none | 0 |  |
| 1 | archived each:1 | 83 | none | 516.4 | 0 | index 10 (2977 µs), map 16 (1046 µs) |
| 1 | archived covering:1 | 353,277 | 76.0 | 516.4 | 1 | index 290 (149 µs) |

## Windows that raised a cost by half or more

| Layout | Round | Stretch | Device | At ms | Before ns/B | Shown | After | Busy ms | Reads by kind | Longest place µs |
| --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| day-mixed | 1 | resident covering:16 | ssd | 36 | none | 21.2 | 21.2 | 22.3 | index 256 | 901 index |
| day-mixed | 1 | resident covering:16 | ssd | 2,306 | 21.2 | 70.5 | 33.6 | 74.0 | index 256 | 2,274 index |
| day-mixed | 1 | archived each:1 | disk | 574 | none | 516.4 | 516.4 | 543.6 | records 170 | 68,588 records |
| day-mixed | 1 | archived covering:1 | ssd | 77 | none | 76.0 | 76.0 | 79.7 | index 240, map 16 | 13,939 index |
