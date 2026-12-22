# O225's fix on titan: page_holds' before and after

`report.py` of `../shoal-benchmarks/shoal-spike-scan/results/o225/titan-fix/` (2026-12-22, 20:32 to 20:50 UTC), median [range] of four runs a side. `before` is `fc1fb7fc` (sha256 `f10ec112…`) and `after` is `4f3ef30f` (`caa3f4c0…`), both built for znver1 with one codegen unit. See [README.md](README.md#the-fix-before-and-after).

Runs: r1-after-1024-40,0.txt, r1-before-1024-40,0.txt, r2-after-1024-0,40.txt, r2-before-1024-0,40.txt, r3-after-1024-40,0.txt, r3-before-1024-40,0.txt, r4-after-1024-0,40.txt, r4-before-1024-0,40.txt

### The walk path

| Figure | after, 1024 KiB, poll budget 40 µs | before, 1024 KiB, poll budget 40 µs | after, 1024 KiB, timer alone | before, 1024 KiB, timer alone |
| --- | --- | --- | --- | --- |
| Shard's cpu | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] |
| Records in the partition | 85 [85, 85] | 85 [85, 85] | 85 [85, 85] | 85 [85, 85] |
| Pages beside the gets | 30 [30, 31] | 29 [29, 29] | 31 [18, 31] | 29 [29, 29] |
| A page's cost on its shard's cpu, µs | 229,805 [221,906, 231,351] | 239,685 [239,067, 239,907] | 223,520 [221,416, 381,196] | 239,676 [239,285, 240,101] |
| A page's cost a record, µs | 2,704 [2,611, 2,722] | 2,820 [2,813, 2,822] | 2,630 [2,605, 4,485] | 2,820 [2,815, 2,825] |
| Merge polls past 100 µs | 0 [0, 0] | 2,436 [2,436, 2,437] | 1,295 [750, 1,298] | 2,436 [2,436, 2,436] |
| Long merge polls held most by a look (look or validate) (walk-long-polls) | 0 [0, 0] | 2,436 [2,436, 2,436] | 1,295 [750, 1,298] | 2,436 [2,436, 2,436] |
| Longest merge poll, µs | 90 [85, 91] | 315 [298, 367] | 158 [158, 160] | 293 [288, 296] |
| Long merge polls' mean by the wall, µs | - | 222 [221, 223] | 108 [108, 108] | 222 [221, 223] |
| Their mean on the shard's cpu, µs | - | 221 [220, 222] | 107 [107, 107] | 221 [220, 222] |
| Their mean validate, µs | - | 202 [201, 202] | 0 [0, 0] | 202 [201, 202] |
| Their mean look apart from validate, µs | - | 19 [19, 19] | 108 [107, 108] | 20 [19, 20] |
| Validation's share of a look | - | 0.9 [0.9, 0.9] | 0 [0, 0] | 0.9 [0.9, 0.9] |
| Their faults, a run | - | 1 [1, 1] | 0 [0, 0] | 1 [0, 1] |
| Their involuntary switches, a run | - | 3 [2, 4] | 0.5 [0, 1] | 2 [1, 4] |
| Long merge polls with a get across their end | 0 [0, 0] | 2,352 [2,352, 2,353] | 1,254 [709, 1,257] | 2,352 [2,352, 2,352] |
| Task polls past 100 µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| Longest task poll, µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| Long task polls held most by a look (look or validate) | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| Every get beside, p99 µs | 163 [161, 165] | 491 [486, 492] | 171 [154, 178] | 490 [488, 492] |
| Every get beside, max µs | 3,792 [3,691, 3,843] | 4,136 [3,871, 4,307] | 3,822 [3,737, 3,845] | 4,036 [3,831, 8,314] |
| Gets alone, p99 µs | 128 [122, 131] | 126 [126, 128] | 126 [123, 127] | 125 [124, 126] |

- after, 1024 KiB, poll budget 40 µs, long merge polls held most by, run by run: none; none; none; none
- before, 1024 KiB, poll budget 40 µs, long merge polls held most by, run by run: validate 2436; validate 2436; validate 2436; heads 1, validate 2436
- after, 1024 KiB, timer alone, long merge polls held most by, run by run: look 1296; look 750; look 1294; look 1298
- before, 1024 KiB, timer alone, long merge polls held most by, run by run: validate 2436; validate 2436; validate 2436; validate 2436
- after, 1024 KiB, poll budget 40 µs, long task polls held most by, run by run: none; none; none; none
- before, 1024 KiB, poll budget 40 µs, long task polls held most by, run by run: none; none; none; none
- after, 1024 KiB, timer alone, long task polls held most by, run by run: none; none; none; none
- before, 1024 KiB, timer alone, long task polls held most by, run by run: none; none; none; none

### The client path

| Figure | after, 1024 KiB, poll budget 40 µs | before, 1024 KiB, poll budget 40 µs | after, 1024 KiB, timer alone | before, 1024 KiB, timer alone |
| --- | --- | --- | --- | --- |
| Shard's cpu | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] | 4 [4, 4] |
| Records in the partition | 85 [85, 85] | 85 [85, 85] | 85 [85, 85] | 85 [85, 85] |
| Pages beside the gets | 280 [258, 301] | 194 [86, 301] | 280 [258, 301] | 301 [258, 301] |
| A page's cost on its shard's cpu, µs | 26,549 [24,579, 28,560] | 42,908 [24,750, 85,574] | 26,566 [24,610, 28,475] | 24,715 [24,555, 28,606] |
| A page's cost a record, µs | 312 [289, 336] | 505 [291, 1,007] | 313 [290, 335] | 291 [289, 337] |
| Merge polls past 100 µs | 1.5 [1, 5] | 378 [168, 590] | 274 [252, 296] | 588 [504, 589] |
| Long merge polls held most by a look (look or validate) (walk-long-polls) | 0 [0, 0] | 376 [168, 588] | 0 [0, 1] | 584 [503, 587] |
| Longest merge poll, µs | 113 [101, 173] | 312 [250, 387] | 158 [140, 167] | 256 [255, 287] |
| Long merge polls' mean by the wall, µs | 112 [101, 124] | 200 [193, 209] | 130 [125, 134] | 196 [192, 201] |
| Their mean on the shard's cpu, µs | 111 [88, 123] | 198 [192, 207] | 128 [124, 133] | 194 [191, 200] |
| Their mean validate, µs | 0 [0, 0] | 149 [144, 156] | 0 [0, 0] | 146 [143, 151] |
| Their mean look apart from validate, µs | 0 [0, 0] | 10 [10, 10] | 54 [49, 57] | 10 [10, 10] |
| Validation's share of a look | - | 0.9 [0.9, 0.9] | 0 [0, 0] | 0.9 [0.9, 0.9] |
| Their faults, a run | 0 [0, 0] | 0 [0, 1] | 0 [0, 0] | 0 [0, 1] |
| Their involuntary switches, a run | 0 [0, 0] | 0.5 [0, 4] | 0 [0, 1] | 1 [0, 2] |
| Long merge polls with a get across their end | 1 [0, 4] | 342 [154, 527] | 256 [248, 266] | 514 [498, 532] |
| Task polls past 100 µs | 1 [1, 1] | 1 [0, 1] | 782 [689, 864] | 818 [726, 858] |
| Longest task poll, µs | 155 [102, 213] | 165 [95, 233] | 378 [166, 623] | 396 [259, 510] |
| Long task polls held most by a look (look or validate) | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| Long task polls' mean by the wall, µs | 155 [102, 213] | 218 [112, 233] | 110 [109, 111] | 111 [111, 112] |
| Every get beside, p99 µs | 167 [149, 187] | 145 [104, 192] | 232 [229, 237] | 244 [243, 244] |
| Every get beside, max µs | 1,661 [1,462, 2,841] | 2,287 [1,796, 2,647] | 1,928 [1,611, 3,902] | 2,130 [1,686, 3,950] |
| Gets alone, p99 µs | 123 [122, 124] | 128 [123, 131] | 126 [124, 127] | 127 [126, 128] |

- after, 1024 KiB, poll budget 40 µs, long merge polls held most by, run by run: fit 1; fit 1; fit 4; fit 1
- before, 1024 KiB, poll budget 40 µs, long merge polls held most by, run by run: validate 168; fit 2, validate 250; fit 2, validate 588; fit 2, validate 502
- after, 1024 KiB, timer alone, long merge polls held most by, run by run: fit 252; fit 295; fit 251, look 1; fit 296
- before, 1024 KiB, timer alone, long merge polls held most by, run by run: fit 1, validate 503; fit 1, validate 587; fit 8, validate 581; fit 2, validate 586
- after, 1024 KiB, poll budget 40 µs, long task polls held most by, run by run: chunk 1; chunk 1; chunk 1; chunk 1
- before, 1024 KiB, poll budget 40 µs, long task polls held most by, run by run: chunk 1; chunk 1; chunk 1; none
- after, 1024 KiB, timer alone, long task polls held most by, run by run: chunk 693; count 1, chunk 858; chunk 686; chunk 858
- before, 1024 KiB, timer alone, long task polls held most by, run by run: chunk 709; chunk 772; count 1, chunk 837; count 2, chunk 841
