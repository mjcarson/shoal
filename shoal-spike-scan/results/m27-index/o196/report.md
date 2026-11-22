# M27's first step: the record's tables

From `shoal-spike-scan/results/m27-index/o196/x21`, by `x21-report.py`, beside the spike's `shoal-spike-scan/results/x21`.

## Writes in process

A cluster of one in process, every write through a tablet group's apply. Medians over the rounds, the range in brackets. Inserts a second; latencies in microseconds.

### europa

#### insert100

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 53,339 [52,077, 54,622] | 533 [529, 545] | 2,117 [1,844, 2,181] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 7,588 [6,781, 7,870] | 13,326 [12,834, 14,694] | 1,889 [1,808, 2,018] | 4,733 [4,480, 4,909] | - | 0 [0, 0] | 0 [0, 0] | 65 [58, 112] |
| off | 8 | 52,808 [51,501, 53,454] | 532 [528, 542] | 2,235 [2,191, 2,324] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 7,533 [7,287, 7,788] | 12,401 [11,862, 12,695] | 1,910 [1,857, 1,941] | 4,689 [4,530, 4,768] | - | 0 [0, 0] | 0 [0, 0] | 58 [52, 108] |
| on | 8 | 51,417 [49,992, 52,259] | 542 [538, 549] | 2,404 [2,353, 2,482] | - | 1.00 [1.00, 1.00] | 46 [44, 46] | 8.0 [6.6, 9.2] | 38.3 [38.3, 38.3] | 10.5 [10.4, 10.5] | 0 [0, 1] | 98 [86, 110] | 7,544 [7,305, 7,839] | 12,038 [11,793, 12,815] | 2,141 [2,105, 2,196] | 4,798 [4,710, 5,079] | 1.06 [1.04, 1.09] | 6 [6, 6] | 1 [1, 1] | 65 [58, 115] |
| probe | 8 | 51,095 [50,247, 51,288] | 546 [543, 547] | 2,460 [2,343, 2,488] | - | 1.00 [1.00, 1.00] | 44 [44, 46] | 8.5 [7.4, 10.0] | 38.3 [38.3, 38.3] | 10.5 [10.5, 10.5] | 0 [0, 2] | 91 [43, 109] | 7,592 [7,286, 7,810] | 12,189 [11,937, 12,590] | 2,133 [2,086, 2,176] | 4,827 [4,669, 5,000] | 1.09 [1.04, 1.09] | 6 [6, 6] | 1 [1, 1] | 62 [60, 114] |

#### insert256

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 121,833 [115,267, 127,530] | 1,563 [1,486, 1,629] | 11,067 [8,602, 12,141] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 18,923 [18,316, 19,452] | 95,609 [89,532, 129,280] | 2,507 [2,426, 2,590] | 3,092 [2,990, 3,160] | - | 0 [0, 0] | 0 [0, 0] | 82 [63, 115] |
| off | 8 | 117,234 [108,308, 120,131] | 1,493 [1,448, 1,772] | 12,378 [12,050, 12,943] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 17,665 [15,681, 18,331] | 87,745 [71,815, 110,039] | 2,407 [2,186, 2,541] | 3,147 [3,078, 3,277] | - | 0 [0, 0] | 0 [0, 0] | 98 [62, 119] |
| on | 8 | 112,306 [107,278, 117,748] | 1,631 [1,544, 1,750] | 12,497 [11,805, 12,657] | - | 1.00 [1.00, 1.00] | 96 [90, 100] | 27.0 [21.3, 29.1] | 38.3 [38.2, 38.3] | 14.6 [13.5, 15.2] | 3 [1, 5] | 110 [106, 126] | 17,421 [16,011, 17,965] | 77,461 [75,146, 87,776] | 2,829 [2,609, 2,863] | 3,270 [3,180, 3,376] | 2.21 [1.60, 2.33] | 8 [7, 8] | 1 [1, 1] | 100 [62, 114] |
| probe | 8 | 112,733 [102,716, 115,254] | 1,637 [1,568, 1,917] | 12,345 [10,633, 12,755] | - | 1.00 [1.00, 1.00] | 94 [88, 96] | 27.2 [20.7, 31.5] | 38.3 [38.2, 38.3] | 14.3 [12.5, 15.4] | 2 [1, 4] | 108 [105, 118] | 17,104 [15,211, 17,375] | 76,676 [61,275, 99,296] | 2,781 [2,565, 2,857] | 3,255 [3,175, 3,495] | 2.33 [1.75, 2.38] | 8 [7, 8] | 1 [1, 1] | 89 [64, 117] |

#### rw50

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 38,227 [35,910, 39,231] | 595 [588, 612] | 2,089 [2,045, 2,204] | 535 [513, 561] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 5,451 [4,999, 5,560] | 12,532 [11,982, 13,064] | 1,843 [1,797, 1,857] | 5,390 [5,128, 5,681] | - | 0 [0, 0] | 0 [0, 0] | 80 [57, 122] |
| off | 4 | 38,563 [37,233, 39,384] | 587 [579, 597] | 2,407 [2,300, 2,449] | 598 [565, 651] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 5,758 [5,700, 5,809] | 11,875 [11,714, 12,129] | 1,829 [1,806, 1,856] | 5,350 [5,177, 5,533] | - | 0 [0, 0] | 0 [0, 0] | 60 [57, 64] |
| on | 4 | 36,971 [36,379, 38,752] | 603 [592, 615] | 2,486 [2,372, 2,548] | 635 [594, 649] | 1.00 [1.00, 1.00] | 32 [32, 32] | 14.2 [11.0, 14.6] | 38.3 [38.2, 38.3] | 10.1 [10.1, 10.2] | 0 [0, 1] | 98 [94, 101] | 5,662 [5,589, 5,692] | 11,926 [11,592, 12,085] | 2,081 [2,003, 2,138] | 5,464 [5,234, 5,684] | 1.00 [1.00, 1.00] | 5 [5, 5] | 1 [1, 1] | 58 [57, 110] |
| probe | 4 | 36,076 [35,245, 37,554] | 616 [600, 622] | 2,469 [2,329, 2,568] | 618 [589, 654] | 1.00 [1.00, 1.00] | 30 [28, 32] | 15.9 [12.3, 18.2] | 38.2 [38.2, 38.3] | 10.1 [10.1, 10.2] | 0 [0, 1] | 40 [39, 104] | 5,292 [4,477, 5,480] | 12,026 [11,848, 12,456] | 2,008 [1,788, 2,100] | 5,559 [5,315, 5,619] | 1.05 [1.00, 1.14] | 5 [5, 5] | 1 [1, 1] | 79 [55, 100] |

#### update100

| Side | Rounds | updates a second | update p50 | update p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 61,645 [61,316, 62,213] | 492 [490, 494] | 882 [835, 943] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 789 [756, 840] | 37,914 [37,084, 39,931] | 466 [456, 472] | 1,843 [1,837, 1,859] | - | 0 [0, 0] | 0 [0, 0] | 68 [64, 74] |
| off | 4 | 61,011 [59,479, 61,539] | 493 [491, 508] | 979 [966, 1,002] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 866 [760, 885] | 36,265 [35,871, 37,258] | 444 [404, 452] | 1,909 [1,859, 1,968] | - | 0 [0, 0] | 0 [0, 0] | 71 [66, 72] |
| on | 4 | 60,254 [59,624, 61,314] | 501 [494, 503] | 965 [962, 978] | - | 1.00 [1.00, 1.00] | 7 [7, 8] | 6.0 [5.4, 6.7] | 38.4 [38.4, 38.4] | 7.9 [7.9, 7.9] | 0 [0, 0] | 25 [22, 49] | 758 [734, 865] | 36,292 [35,886, 36,400] | 421 [408, 452] | 1,869 [1,856, 1,919] | 0.00 [0.00, 0.00] | 3 [3, 3] | 1 [1, 1] | 64 [59, 69] |
| probe | 4 | 59,558 [59,331, 60,074] | 504 [502, 508] | 987 [965, 1,011] | - | 1.00 [1.00, 1.00] | 7 [7, 7] | 6.0 [5.1, 6.6] | 38.4 [38.4, 38.4] | 7.9 [7.9, 7.9] | 0 [0, 0] | 23 [23, 25] | 745 [643, 783] | 36,906 [36,458, 38,281] | 431 [413, 439] | 1,930 [1,894, 1,989] | 0.00 [0.00, 0.00] | 3 [3, 3] | 1 [1, 1] | 64 [64, 65] |

### titan

#### insert100

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 3,263 [3,234, 3,270] | 10,613 [10,576, 10,674] | 16,818 [16,695, 16,859] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 583 [560, 589] | 31,127 [29,755, 32,870] | 2,013 [1,996, 2,094] | 2,922 [2,821, 3,473] | - | 0 [0, 0] | 0 [0, 0] | 93 [79, 129] |
| off | 8 | 3,268 [3,263, 3,274] | 10,592 [10,584, 10,617] | 16,794 [16,720, 16,859] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 560 [549, 577] | 34,257 [34,048, 34,547] | 2,076 [2,056, 2,114] | 2,821 [2,708, 2,939] | - | 0 [0, 0] | 0 [0, 0] | 96 [84, 111] |
| on | 8 | 3,264 [3,257, 3,273] | 10,600 [10,584, 10,617] | 16,794 [16,703, 16,908] | - | 1.00 [1.00, 1.00] | 2 [2, 2] | 27.7 [26.4, 35.2] | 38.2 [38.2, 38.2] | 5.4 [5.4, 5.4] | 0 [0, 0] | 36 [30, 63] | 560 [555, 570] | 34,352 [29,755, 34,812] | 2,171 [2,134, 2,189] | 2,888 [2,723, 2,972] | 0.00 [0.00, 0.00] | 1 [1, 1] | 1 [1, 1] | 82 [75, 131] |
| probe | 8 | 3,265 [3,234, 3,268] | 10,592 [10,568, 10,617] | 16,826 [16,777, 16,892] | - | 1.00 [1.00, 1.00] | 2 [2, 2] | 27.8 [24.2, 30.3] | 38.2 [38.2, 38.2] | 5.4 [5.4, 5.4] | 0 [0, 1] | 35 [31, 108] | 570 [520, 576] | 34,425 [30,822, 34,985] | 2,178 [2,165, 2,204] | 2,919 [2,835, 2,945] | 0.00 [0.00, 0.00] | 1 [1, 1] | 1 [1, 1] | 89 [78, 111] |

#### insert256

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 20,323 [19,773, 20,571] | 12,050 [11,690, 12,354] | 30,138 [28,951, 34,275] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 4,700 [4,370, 4,889] | 26,006 [25,498, 30,404] | 4,155 [3,891, 4,464] | 2,697 [2,568, 2,775] | - | 0 [0, 0] | 0 [0, 0] | 101 [89, 125] |
| off | 8 | 20,270 [20,069, 20,730] | 12,100 [11,534, 12,263] | 29,483 [26,804, 34,111] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 5,206 [4,656, 5,340] | 28,653 [27,749, 30,895] | 4,470 [3,863, 4,535] | 2,718 [2,544, 2,750] | - | 0 [0, 0] | 0 [0, 0] | 107 [78, 130] |
| on | 8 | 20,025 [19,896, 20,128] | 12,153 [11,854, 12,296] | 30,130 [29,196, 35,684] | - | 1.00 [1.00, 1.00] | 18 [18, 18] | 60.3 [45.4, 69.0] | 38.3 [38.3, 38.3] | 6.7 [6.5, 6.8] | 0 [0, 0] | 78 [62, 98] | 5,213 [4,785, 5,302] | 30,220 [29,101, 30,640] | 5,121 [4,634, 5,167] | 2,830 [2,685, 2,862] | 0.89 [0.89, 0.89] | 5 [5, 5] | 1 [1, 1] | 105 [86, 124] |
| probe | 8 | 19,986 [19,717, 20,119] | 12,194 [11,911, 12,280] | 30,786 [29,622, 35,717] | - | 1.00 [1.00, 1.00] | 18 [17, 18] | 57.5 [40.9, 59.8] | 38.3 [38.3, 38.3] | 6.3 [6.2, 6.7] | 0 [0, 1] | 90 [69, 114] | 5,154 [4,500, 5,264] | 30,760 [28,968, 31,885] | 4,967 [4,457, 5,142] | 2,833 [2,665, 2,868] | 0.89 [0.89, 0.94] | 5 [5, 5] | 1 [1, 1] | 105 [89, 143] |

#### rw50

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 3,185 [3,172, 3,190] | 10,154 [10,142, 10,174] | 16,957 [16,892, 17,105] | 521 [485, 541] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 1,292 [1,271, 1,303] | 31,360 [29,255, 31,683] | 5,277 [5,140, 5,307] | 4,041 [3,847, 4,160] | - | 0 [0, 0] | 0 [0, 0] | 97 [83, 111] |
| off | 4 | 3,180 [3,178, 3,182] | 10,170 [10,158, 10,174] | 17,367 [16,990, 17,777] | 532 [516, 544] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 1,310 [1,294, 1,319] | 27,060 [26,806, 28,059] | 5,076 [5,064, 5,142] | 4,098 [3,847, 4,226] | - | 0 [0, 0] | 0 [0, 0] | 101 [78, 121] |
| on | 4 | 3,172 [3,167, 3,189] | 10,170 [10,109, 10,199] | 17,023 [16,843, 17,334] | 565 [524, 616] | 1.00 [1.00, 1.00] | 4 [4, 4] | 29.3 [28.3, 45.7] | 38.2 [38.2, 38.2] | 5.5 [5.4, 5.5] | 0 [0, 0] | 39 [30, 60] | 1,292 [1,238, 1,309] | 28,815 [28,065, 29,257] | 5,405 [5,340, 5,492] | 4,076 [4,037, 4,187] | 0.00 [0.00, 0.00] | 3 [3, 3] | 1 [1, 1] | 104 [85, 111] |
| probe | 4 | 3,174 [3,168, 3,177] | 10,166 [10,125, 10,174] | 17,039 [16,826, 18,383] | 550 [520, 580] | 1.00 [1.00, 1.00] | 4 [4, 4] | 29.2 [28.4, 30.9] | 38.2 [38.2, 38.2] | 5.5 [5.4, 5.6] | 0 [0, 0] | 46 [43, 58] | 1,305 [1,296, 1,324] | 28,591 [27,948, 31,608] | 5,364 [5,283, 5,443] | 4,084 [3,843, 4,144] | 0.00 [0.00, 0.00] | 3 [3, 3] | 1 [1, 1] | 115 [95, 1,531] |

#### update100

| Side | Rounds | updates a second | update p50 | update p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 3,500 [3,496, 3,511] | 9,179 [9,175, 9,191] | 13,914 [13,828, 13,984] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 1,014 [967, 1,090] | - | 0 [0, 0] | 0 [0, 0] | 111 [104, 1,401] |
| off | 4 | 3,498 [3,485, 3,502] | 9,187 [9,183, 9,216] | 13,898 [13,853, 13,926] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 1,029 [964, 1,102] | - | 0 [0, 0] | 0 [0, 0] | 103 [85, 791] |
| on | 4 | 3,496 [3,490, 3,501] | 9,175 [9,167, 9,208] | 13,861 [13,812, 13,910] | - | 1.00 [1.00, 1.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 6.5 [6.5, 6.5] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 951 [912, 1,054] | - | 0 [0, 0] | 0 [0, 0] | 109 [102, 1,332] |
| probe | 4 | 3,495 [3,491, 3,511] | 9,183 [9,159, 9,200] | 13,885 [13,795, 13,976] | - | 1.00 [1.00, 1.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 6.5 [6.5, 6.5] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 1,000 [938, 1,023] | - | 0 [0, 0] | 0 [0, 0] | 91 [81, 150] |

### Rule 1, judged

- europa insert100 p99: on 2,404 µs against a bound of 2,328 (placed 2,117), past it at the median, ranges disjoint: **missed**; on 1.076 of off, ranges disjoint, and off 1.056 of placed, ranges disjoint
  - the index's part: on 2,404 µs against 2,459 (off 2,235), within it at the median, ranges disjoint: **missed**
- europa insert100: the index's longest poll over 8 rounds, 110 µs, against 100 µs or the control's longest stretch over them, whichever is longer (115): within it by 5 µs: **held**; past 100 µs, 3 of 139,215 index polls and 4 of 886,996 control stretches
  - round by round, against the same run's control: past it in 1 of 8 rounds (round 2 110 µs against 106); polls past 100 µs 0 a run, the control's longest 65 µs [58, 115]
- europa insert256: on 112,306 inserts a second, 0.922 of placed's 121,833, within 10% at the median, ranges overlapping: **held**; on 0.958 of off, ranges overlapping, and off 0.962 of placed, ranges overlapping
  - the index's part: on 112,306 inserts a second, 0.958 of off's 117,234, within 10% at the median, ranges overlapping: **held**
- europa insert256: the index's longest poll over 8 rounds, 126 µs, against 100 µs or the control's longest stretch over them, whichever is longer (114): past it by 13 µs: **missed**; past 100 µs, 22 of 523,567 index polls and 5 of 778,567 control stretches
  - round by round, against the same run's control: past it in 6 of 8 rounds (round 2 110 µs against 100, round 3 107 µs against 100, round 4 116 µs against 100, round 5 107 µs against 105, round 7 126 µs against 103, round 8 116 µs against 100); polls past 100 µs 3 a run, the control's longest 100 µs [62, 114]
- europa rw50 p99: on 2,486 µs against a bound of 2,298 (placed 2,089), past it at the median, ranges disjoint: **missed**; on 1.033 of off, ranges overlapping, and off 1.152 of placed, ranges disjoint
  - the index's part: on 2,486 µs against 2,648 (off 2,407), within it at the median, ranges overlapping: **held**
- europa rw50 get p99: on 635 µs against a bound of 635 (placed 535), within it at the median, ranges disjoint: **missed**; on 1.062 of off, ranges overlapping, and off 1.117 of placed, ranges disjoint
  - the index's part: on 635 µs against 698 (off 598), within it at the median, ranges overlapping: **held**
- europa rw50: the index's longest poll over 4 rounds, 101 µs, against 100 µs or the control's longest stretch over them, whichever is longer (110): within it by 9 µs: **held**; past 100 µs, 1 of 48,284 index polls and 1 of 440,223 control stretches
  - round by round, against the same run's control: past it in 1 of 4 rounds (round 1 101 µs against 100); polls past 100 µs 0 a run, the control's longest 58 µs [57, 110]
- europa update100 p99: on 965 µs against a bound of 982 (placed 882), within it at the median, ranges disjoint: **missed**; on 0.986 of off, ranges overlapping, and off 1.110 of placed, ranges disjoint
  - the index's part: on 965 µs against 1,079 (off 979), within it at the median, ranges overlapping: **held**
- europa update100: the index's longest poll over 4 rounds, 49 µs, against 100 µs or the control's longest stretch over them, whichever is longer (100): within it by 51 µs: **held**; past 100 µs, 0 of 2,843 index polls and 0 of 450,138 control stretches
  - round by round, against the same run's control: past it in 0 of 4 rounds, the nearest 51 µs under it; polls past 100 µs 0 a run, the control's longest 64 µs [59, 69]
- titan insert100 p99: on 16,794 µs against a bound of 18,500 (placed 16,818), within it at the median, ranges overlapping: **held**; on 1.000 of off, ranges overlapping, and off 0.999 of placed, ranges overlapping
  - the index's part: on 16,794 µs against 18,473 (off 16,794), within it at the median, ranges overlapping: **held**
- titan insert100: the index's longest poll over 8 rounds, 63 µs, against 100 µs or the control's longest stretch over them, whichever is longer (131): within it by 68 µs: **held**; past 100 µs, 0 of 4,026 index polls and 3 of 269,163 control stretches
  - round by round, against the same run's control: past it in 0 of 8 rounds, the nearest 42 µs under it; polls past 100 µs 0 a run, the control's longest 82 µs [75, 131]
- titan insert256: on 20,025 inserts a second, 0.985 of placed's 20,323, within 10% at the median, ranges overlapping: **held**; on 0.988 of off, ranges overlapping, and off 0.997 of placed, ranges overlapping
  - the index's part: on 20,025 inserts a second, 0.988 of off's 20,270, within 10% at the median, ranges overlapping: **held**
- titan insert256: the index's longest poll over 8 rounds, 98 µs, against 100 µs or the control's longest stretch over them, whichever is longer (124): within it by 26 µs: **held**; past 100 µs, 0 of 119,196 index polls and 8 of 377,275 control stretches
  - round by round, against the same run's control: past it in 0 of 8 rounds, the nearest 4 µs under it; polls past 100 µs 0 a run, the control's longest 105 µs [86, 124]
- titan rw50 p99: on 17,023 µs against a bound of 18,653 (placed 16,957), within it at the median, ranges overlapping: **held**; on 0.980 of off, ranges overlapping, and off 1.024 of placed, ranges overlapping
  - the index's part: on 17,023 µs against 19,104 (off 17,367), within it at the median, ranges overlapping: **held**
- titan rw50 get p99: on 565 µs against a bound of 621 (placed 521), within it at the median, ranges overlapping: **held**; on 1.062 of off, ranges overlapping, and off 1.021 of placed, ranges overlapping
  - the index's part: on 565 µs against 632 (off 532), within it at the median, ranges overlapping: **held**
- titan rw50: the index's longest poll over 4 rounds, 60 µs, against 100 µs or the control's longest stretch over them, whichever is longer (111): within it by 51 µs: **held**; past 100 µs, 0 of 3,919 index polls and 3 of 217,452 control stretches
  - round by round, against the same run's control: past it in 0 of 4 rounds, the nearest 48 µs under it; polls past 100 µs 0 a run, the control's longest 104 µs [85, 111]
- titan update100 p99: on 13,861 µs against a bound of 15,306 (placed 13,914), within it at the median, ranges overlapping: **held**; on 0.997 of off, ranges overlapping, and off 0.999 of placed, ranges overlapping
  - the index's part: on 13,861 µs against 15,287 (off 13,898), within it at the median, ranges overlapping: **held**
- titan update100: the index's longest poll over 4 rounds, 0 µs, against 100 µs or the control's longest stretch over them, whichever is longer (1,332): within it by 1,332 µs: **held**; past 100 µs, 0 of 0 index polls and 21 of 221,102 control stretches
  - round by round, against the same run's control: past it in 0 of 4 rounds, the nearest 102 µs under it; polls past 100 µs 0 a run, the control's longest 109 µs [102, 1,332]

### Against the spike

The indexed side (`on`) of each arm, F162's index beside X21's spike, with each run's `placed` and `off` for scale. Medians over the rounds, the range in brackets.

#### europa

| Arm | Figure | spike placed | spike on | F162 placed | F162 off | F162 on | F162 on against the spike's |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| insert100 | a second | 53,375 [51,871, 54,821] | 50,563 [47,609, 51,738] | 53,339 [52,077, 54,622] | 52,808 [51,501, 53,454] | 51,417 [49,992, 52,259] | 1.017 |
| insert100 | p99 µs | 2,120 [1,907, 2,275] | 2,361 [2,292, 2,468] | 2,117 [1,844, 2,181] | 2,235 [2,191, 2,324] | 2,404 [2,353, 2,482] | 1.018 |
| insert100 | commit polls past 100 µs | 0 [0, 0] | 39 [31, 44] | 0 [0, 0] | 0 [0, 0] | 0 [0, 1] | 0.000 |
| insert100 | longest commit poll µs | 0 [0, 0] | 547 [507, 586] | 0 [0, 0] | 0 [0, 0] | 98 [86, 110] | 0.179 |
| insert100 | job cpu ns a write | 1,922 [1,841, 2,064] | 2,844 [2,684, 2,876] | 1,889 [1,808, 2,018] | 1,910 [1,857, 1,941] | 2,141 [2,105, 2,196] | 0.753 |
| insert100 | rewrites an entry | - | 4.74 [4.37, 4.94] | - | - | 1.06 [1.04, 1.09] | 0.223 |
| insert100 | delta peak MiB | 0.0 [0.0, 0.0] | 11.2 [11.1, 11.3] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 10.5 [10.4, 10.5] | 0.935 |
| insert256 | a second | 119,573 [112,424, 127,561] | 109,733 [104,959, 110,629] | 121,833 [115,267, 127,530] | 117,234 [108,308, 120,131] | 112,306 [107,278, 117,748] | 1.023 |
| insert256 | p99 µs | 10,793 [9,216, 11,534] | 12,509 [12,149, 12,747] | 11,067 [8,602, 12,141] | 12,378 [12,050, 12,943] | 12,497 [11,805, 12,657] | 0.999 |
| insert256 | commit polls past 100 µs | 0 [0, 0] | 442 [356, 581] | 0 [0, 0] | 0 [0, 0] | 3 [1, 5] | 0.007 |
| insert256 | longest commit poll µs | 0 [0, 0] | 1,460 [1,347, 1,709] | 0 [0, 0] | 0 [0, 0] | 110 [106, 126] | 0.075 |
| insert256 | job cpu ns a write | 2,514 [2,441, 2,543] | 3,601 [3,520, 3,774] | 2,507 [2,426, 2,590] | 2,407 [2,186, 2,541] | 2,829 [2,609, 2,863] | 0.786 |
| insert256 | rewrites an entry | - | 6.17 [5.75, 6.68] | - | - | 2.21 [1.60, 2.33] | 0.357 |
| insert256 | delta peak MiB | 0.0 [0.0, 0.0] | 12.3 [11.9, 12.9] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 14.6 [13.5, 15.2] | 1.189 |
| rw50 | a second | 38,658 [34,852, 39,026] | 37,732 [37,120, 38,488] | 38,227 [35,910, 39,231] | 38,563 [37,233, 39,384] | 36,971 [36,379, 38,752] | 0.980 |
| rw50 | p99 µs | 2,018 [1,787, 2,082] | 2,353 [2,292, 2,490] | 2,089 [2,045, 2,204] | 2,407 [2,300, 2,449] | 2,486 [2,372, 2,548] | 1.057 |
| rw50 | commit polls past 100 µs | 0 [0, 0] | 29 [25, 31] | 0 [0, 0] | 0 [0, 0] | 0 [0, 1] | 0.000 |
| rw50 | longest commit poll µs | 0 [0, 0] | 438 [417, 448] | 0 [0, 0] | 0 [0, 0] | 98 [94, 101] | 0.224 |
| rw50 | job cpu ns a write | 1,864 [1,642, 1,884] | 2,753 [2,711, 2,820] | 1,843 [1,797, 1,857] | 1,829 [1,806, 1,856] | 2,081 [2,003, 2,138] | 0.756 |
| rw50 | rewrites an entry | - | 4.74 [4.74, 4.74] | - | - | 1.00 [1.00, 1.00] | 0.211 |
| rw50 | delta peak MiB | 0.0 [0.0, 0.0] | 10.8 [10.8, 10.9] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 10.1 [10.1, 10.2] | 0.934 |
| update100 | a second | 61,685 [61,105, 62,016] | 60,782 [60,649, 61,043] | 61,645 [61,316, 62,213] | 61,011 [59,479, 61,539] | 60,254 [59,624, 61,314] | 0.991 |
| update100 | p99 µs | 949 [931, 975] | 1,014 [1,007, 1,033] | 882 [835, 943] | 979 [966, 1,002] | 965 [962, 978] | 0.952 |
| update100 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| update100 | longest commit poll µs | 0 [0, 0] | 63 [55, 70] | 0 [0, 0] | 0 [0, 0] | 25 [22, 49] | 0.400 |
| update100 | job cpu ns a write | 461 [455, 475] | 508 [501, 517] | 466 [456, 472] | 444 [404, 452] | 421 [408, 452] | 0.828 |
| update100 | rewrites an entry | - | 1.14 [1.14, 1.14] | - | - | 0.00 [0.00, 0.00] | 0.000 |
| update100 | delta peak MiB | 0.0 [0.0, 0.0] | 8.2 [8.2, 8.2] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 7.9 [7.9, 7.9] | 0.960 |

#### titan

| Arm | Figure | spike placed | spike on | F162 placed | F162 off | F162 on | F162 on against the spike's |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| insert100 | a second | 3,261 [3,257, 3,270] | 3,259 [3,256, 3,266] | 3,263 [3,234, 3,270] | 3,268 [3,263, 3,274] | 3,264 [3,257, 3,273] | 1.001 |
| insert100 | p99 µs | 16,843 [16,720, 16,990] | 16,835 [16,703, 16,892] | 16,818 [16,695, 16,859] | 16,794 [16,720, 16,859] | 16,794 [16,703, 16,908] | 0.998 |
| insert100 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 1] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| insert100 | longest commit poll µs | 0 [0, 0] | 68 [57, 106] | 0 [0, 0] | 0 [0, 0] | 36 [30, 63] | 0.536 |
| insert100 | job cpu ns a write | 2,008 [1,998, 2,024] | 2,632 [2,604, 2,686] | 2,013 [1,996, 2,094] | 2,076 [2,056, 2,114] | 2,171 [2,134, 2,189] | 0.825 |
| insert100 | rewrites an entry | - | 0.00 [0.00, 0.00] | - | - | 0.00 [0.00, 0.00] | - |
| insert100 | delta peak MiB | 0.0 [0.0, 0.0] | 5.8 [5.8, 5.8] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 5.4 [5.4, 5.4] | 0.930 |
| insert256 | a second | 20,181 [19,848, 20,356] | 19,522 [19,066, 19,667] | 20,323 [19,773, 20,571] | 20,270 [20,069, 20,730] | 20,025 [19,896, 20,128] | 1.026 |
| insert256 | p99 µs | 30,736 [29,737, 34,636] | 39,240 [36,012, 42,533] | 30,138 [28,951, 34,275] | 29,483 [26,804, 34,111] | 30,130 [29,196, 35,684] | 0.768 |
| insert256 | commit polls past 100 µs | 0 [0, 0] | 958 [850, 1,246] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0.000 |
| insert256 | longest commit poll µs | 0 [0, 0] | 540 [368, 754] | 0 [0, 0] | 0 [0, 0] | 78 [62, 98] | 0.144 |
| insert256 | job cpu ns a write | 4,421 [4,092, 4,782] | 6,939 [6,664, 7,302] | 4,155 [3,891, 4,464] | 4,470 [3,863, 4,535] | 5,121 [4,634, 5,167] | 0.738 |
| insert256 | rewrites an entry | - | 3.36 [2.98, 4.52] | - | - | 0.89 [0.89, 0.89] | 0.265 |
| insert256 | delta peak MiB | 0.0 [0.0, 0.0] | 6.5 [6.4, 6.6] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 6.7 [6.5, 6.8] | 1.027 |
| rw50 | a second | 3,180 [3,164, 3,187] | 3,162 [3,154, 3,166] | 3,185 [3,172, 3,190] | 3,180 [3,178, 3,182] | 3,172 [3,167, 3,189] | 1.003 |
| rw50 | p99 µs | 17,097 [16,892, 17,203] | 17,457 [17,154, 18,858] | 16,957 [16,892, 17,105] | 17,367 [16,990, 17,777] | 17,023 [16,843, 17,334] | 0.975 |
| rw50 | commit polls past 100 µs | 0 [0, 0] | 98 [85, 108] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0.000 |
| rw50 | longest commit poll µs | 0 [0, 0] | 328 [193, 408] | 0 [0, 0] | 0 [0, 0] | 39 [30, 60] | 0.121 |
| rw50 | job cpu ns a write | 5,469 [5,454, 5,486] | 7,395 [7,341, 7,977] | 5,277 [5,140, 5,307] | 5,076 [5,064, 5,142] | 5,405 [5,340, 5,492] | 0.731 |
| rw50 | rewrites an entry | - | 2.50 [2.50, 2.50] | - | - | 0.00 [0.00, 0.00] | 0.000 |
| rw50 | delta peak MiB | 0.0 [0.0, 0.0] | 5.7 [5.7, 5.7] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 5.5 [5.4, 5.5] | 0.967 |
| update100 | a second | 3,503 [3,492, 3,517] | 3,509 [3,498, 3,512] | 3,500 [3,496, 3,511] | 3,498 [3,485, 3,502] | 3,496 [3,490, 3,501] | 0.996 |
| update100 | p99 µs | 13,930 [13,746, 13,959] | 13,881 [13,795, 13,918] | 13,914 [13,828, 13,984] | 13,898 [13,853, 13,926] | 13,861 [13,812, 13,910] | 0.999 |
| update100 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| update100 | longest commit poll µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| update100 | job cpu ns a write | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| update100 | rewrites an entry | - | - | - | - | - | - |
| update100 | delta peak MiB | 0.0 [0.0, 0.0] | 6.8 [6.8, 6.8] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 6.5 [6.5, 6.5] | 0.963 |

## An entry's cost at apply

insert100 with each apply's index work timed (two clock reads an entry, so these arms are not the writes legs' figures). The probe looks each insert's encoding up in memory alone.

| Host | Side | Rounds | ns an entry | probes absent | found | would read a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: |

## Ordered pages in process

Pages of 100 days of a sensor, its partitions archived after two restarts, or resident before them. Device time a partition is the whole device's busy milliseconds over the partitions read, and the paced rate what the product's share of 75 ms a second would let through at it.

### europa

### titan

