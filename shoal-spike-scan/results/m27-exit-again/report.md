# M27's exit again: the record's tables

From `../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again/x21`, by `x21-report.py`, beside the first run's `../shoal-benchmarks/shoal-spike-scan/results/m27-exit/x21,../shoal-benchmarks/shoal-spike-scan/results/m27-exit/pages-ssd/x21`.

## Writes in process

A cluster of one in process, every write through a tablet group's apply. Medians over the rounds, the range in brackets. Inserts a second; latencies in microseconds.

### europa

#### insert100

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 51,795 [50,376, 52,056] | 546 [543, 556] | 2,245 [1,981, 2,331] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 2 [1, 41] | 7,708 [7,071, 8,525] | 25,657 [22,685, 26,709] | 2,046 [1,988, 2,154] | 4,673 [4,585, 4,751] | - | 0 [0, 0] | 0 [0, 0] | 63 [52, 104] |
| off | 8 | 50,786 [49,098, 51,115] | 549 [544, 558] | 2,393 [2,245, 2,492] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 3 [2, 5] | 7,498 [6,946, 7,904] | 22,593 [21,972, 24,659] | 2,057 [2,009, 2,078] | 4,687 [4,613, 4,979] | - | 0 [0, 0] | 0 [0, 0] | 89 [60, 108] |
| on | 8 | 48,901 [47,405, 49,232] | 561 [557, 577] | 2,617 [2,443, 2,658] | - | 1.00 [1.00, 1.00] | 44 [40, 44] | 8.5 [7.6, 9.5] | 38.2 [38.2, 38.2] | -31.9 [-31.9, -31.9] | 2 [0, 4] | 110 [98, 141] | 7,652 [6,743, 7,982] | 27,199 [26,635, 28,412] | 2,490 [2,260, 2,524] | 4,931 [4,722, 5,001] | 1.09 [1.09, 1.20] | 6 [6, 6] | 1 [1, 1] | 56 [53, 105] |

#### insert256

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 125,506 [108,874, 135,055] | 1,562 [1,524, 1,859] | 10,396 [8,798, 11,624] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 5 [2, 5] | 20,260 [18,334, 21,884] | 14,194 [13,152, 14,720] | 2,206 [2,155, 2,287] | 3,101 [3,018, 3,313] | - | 0 [0, 0] | 0 [0, 0] | 69 [61, 110] |
| off | 8 | 119,274 [114,331, 123,964] | 1,558 [1,532, 1,698] | 12,472 [11,125, 12,829] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 3 [2, 6] | 18,222 [17,550, 18,831] | 13,347 [12,545, 14,217] | 2,151 [2,124, 2,199] | 3,120 [3,084, 3,230] | - | 0 [0, 0] | 0 [0, 0] | 106 [80, 128] |
| on | 8 | 106,682 [102,140, 109,934] | 1,641 [1,578, 1,737] | 13,525 [11,854, 13,722] | - | 1.00 [1.00, 1.00] | 90 [86, 94] | 26.3 [21.1, 28.5] | 38.3 [38.3, 38.3] | -85.3 [-85.6, -80.1] | 5 [3, 14] | 113 [108, 117] | 15,877 [14,785, 16,769] | 13,487 [13,027, 15,072] | 2,467 [2,372, 2,566] | 3,305 [3,261, 3,400] | 1.66 [1.57, 1.86] | 7 [7, 8] | 1 [1, 1] | 66 [63, 112] |

#### rw50

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 36,771 [35,969, 37,473] | 610 [607, 617] | 2,243 [2,154, 2,374] | 582 [552, 636] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 3 [2, 5] | 5,430 [5,306, 5,538] | 25,365 [23,382, 27,027] | 2,015 [1,984, 2,093] | 5,444 [5,379, 5,513] | - | 0 [0, 0] | 0 [0, 0] | 63 [58, 71] |
| off | 4 | 35,816 [35,625, 36,121] | 623 [618, 629] | 2,451 [2,165, 2,554] | 624 [550, 656] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 3 [1, 5] | 4,925 [4,498, 5,518] | 23,577 [22,774, 24,823] | 1,884 [1,795, 2,050] | 5,451 [5,155, 5,585] | - | 0 [0, 0] | 0 [0, 0] | 52 [50, 55] |
| on | 4 | 34,886 [34,635, 36,487] | 635 [614, 636] | 2,591 [2,335, 2,677] | 635 [580, 672] | 1.00 [1.00, 1.00] | 28 [28, 32] | 12.9 [9.2, 13.8] | 38.2 [38.2, 38.2] | -31.9 [-31.9, -31.9] | 0 [0, 1] | 92 [49, 100] | 4,422 [4,384, 5,628] | 27,717 [27,165, 27,883] | 2,099 [2,088, 2,425] | 5,437 [5,375, 5,520] | 1.14 [1.00, 1.14] | 5 [5, 5] | 1 [1, 1] | 85 [52, 117] |

#### update100

| Side | Rounds | updates a second | update p50 | update p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 59,705 [59,361, 60,413] | 504 [503, 506] | 952 [854, 977] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 1 [1, 1] | 781 [698, 827] | 45,134 [40,338, 49,343] | 524 [522, 529] | 1,910 [1,844, 1,939] | - | 0 [0, 0] | 0 [0, 0] | 69 [65, 93] |
| off | 4 | 57,989 [57,573, 58,566] | 514 [511, 516] | 1,062 [1,050, 1,089] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 1 [1, 2] | 848 [830, 857] | 50,499 [50,249, 50,726] | 605 [597, 613] | 1,969 [1,953, 2,047] | - | 0 [0, 0] | 0 [0, 0] | 70 [67, 73] |
| on | 4 | 57,392 [54,914, 57,747] | 520 [518, 535] | 1,124 [1,102, 1,195] | - | 1.00 [1.00, 1.00] | 8 [8, 8] | 4.9 [4.3, 6.5] | 38.4 [38.4, 38.4] | -7.6 [-7.6, -7.6] | 0 [0, 0] | 43 [35, 50] | 854 [836, 859] | 51,000 [48,167, 51,566] | 679 [675, 699] | 1,979 [1,953, 2,107] | 0.00 [0.00, 0.00] | 3 [3, 3] | 1 [1, 1] | 69 [68, 73] |

### titan

#### insert100

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 3,240 [3,234, 3,246] | 10,621 [10,568, 10,650] | 16,925 [16,794, 17,056] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 2 [1, 2] | 498 [484, 513] | 35,104 [32,673, 35,989] | 2,110 [2,048, 2,120] | 2,945 [2,779, 4,186] | - | 0 [0, 0] | 0 [0, 0] | 103 [84, 1,400] |
| off | 8 | 3,246 [3,242, 3,249] | 10,617 [10,609, 10,625] | 16,876 [16,794, 17,023] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 2 [1, 2] | 494 [483, 501] | 35,327 [35,175, 35,622] | 2,141 [2,118, 2,146] | 2,865 [2,792, 3,081] | - | 0 [0, 0] | 0 [0, 0] | 86 [77, 96] |
| on | 8 | 3,243 [3,234, 3,249] | 10,478 [10,396, 10,543] | 16,925 [16,859, 17,089] | - | 1.00 [1.00, 1.00] | 2 [2, 2] | 36.0 [32.9, 42.8] | 38.2 [38.2, 38.2] | 0.0 [0.0, 0.0] | 0 [0, 0] | 64 [44, 67] | 485 [473, 502] | 35,934 [34,962, 36,264] | 2,584 [2,576, 2,645] | 2,887 [2,794, 2,925] | 0.00 [0.00, 0.00] | 1 [1, 1] | 1 [1, 1] | 95 [80, 104] |

#### insert256

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 20,046 [19,880, 20,159] | 12,128 [12,059, 12,182] | 32,080 [30,671, 33,849] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 2 [2, 13] | 4,816 [4,695, 4,865] | 43,874 [43,510, 45,447] | 4,763 [4,610, 4,854] | 2,740 [2,716, 2,793] | - | 0 [0, 0] | 0 [0, 0] | 110 [81, 1,109] |
| off | 8 | 20,258 [19,915, 20,501] | 12,042 [11,952, 12,141] | 29,172 [27,705, 33,882] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 2 [2, 11] | 4,974 [4,883, 5,078] | 41,856 [39,101, 43,321] | 4,701 [4,421, 4,862] | 2,719 [2,688, 2,740] | - | 0 [0, 0] | 0 [0, 0] | 124 [92, 951] |
| on | 8 | 20,244 [19,931, 20,364] | 12,022 [11,919, 12,067] | 29,688 [27,804, 31,244] | - | 1.00 [1.00, 1.00] | 18 [18, 18] | 44.6 [43.7, 50.4] | 38.3 [38.3, 38.3] | -10.7 [-10.7, -10.7] | 0 [0, 2] | 96 [75, 129] | 4,762 [4,646, 4,894] | 41,722 [39,368, 43,931] | 5,271 [5,095, 5,389] | 2,794 [2,781, 2,835] | 0.89 [0.89, 0.89] | 5 [5, 5] | 1 [1, 1] | 105 [89, 771] |

#### rw50

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 3,195 [3,192, 3,197] | 10,166 [10,150, 10,183] | 17,039 [16,908, 17,285] | 565 [552, 590] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 2 [1, 8] | 1,280 [1,266, 1,293] | 26,311 [25,048, 27,392] | 4,990 [4,975, 5,015] | 4,047 [3,961, 4,118] | - | 0 [0, 0] | 0 [0, 0] | 570 [99, 1,231] |
| off | 4 | 3,200 [3,195, 3,203] | 10,125 [10,125, 10,134] | 17,080 [16,908, 17,695] | 549 [521, 582] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 2 [1, 2] | 1,252 [1,227, 1,269] | 25,873 [24,073, 28,427] | 4,976 [4,872, 5,051] | 3,998 [3,781, 4,068] | - | 0 [0, 0] | 0 [0, 0] | 100 [85, 110] |
| on | 4 | 3,196 [3,191, 3,203] | 9,957 [9,929, 9,994] | 17,146 [16,843, 17,727] | 588 [529, 609] | 1.00 [1.00, 1.00] | 4 [4, 4] | 29.6 [28.0, 29.7] | 38.3 [38.3, 38.3] | -5.2 [-5.2, -5.1] | 0 [0, 0] | 51 [45, 68] | 1,234 [1,209, 1,248] | 24,720 [24,695, 24,800] | 5,827 [5,816, 5,876] | 4,065 [4,027, 4,107] | 0.00 [0.00, 0.00] | 3 [3, 3] | 1 [1, 1] | 88 [74, 94] |

#### update100

| Side | Rounds | updates a second | update p50 | update p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 3,488 [3,481, 3,492] | 9,228 [9,216, 9,241] | 13,885 [13,804, 13,976] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 940 [756, 1,042] | - | 0 [0, 0] | 0 [0, 0] | 103 [90, 1,400] |
| off | 4 | 3,460 [3,459, 3,466] | 9,294 [9,273, 9,322] | 13,984 [13,951, 14,049] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 968 [859, 999] | - | 0 [0, 0] | 0 [0, 0] | 99 [89, 886] |
| on | 4 | 3,462 [3,458, 3,464] | 9,282 [9,265, 9,290] | 13,935 [13,844, 13,959] | - | 1.00 [1.00, 1.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | -5.2 [-5.2, -5.1] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 981 [970, 988] | - | 0 [0, 0] | 0 [0, 0] | 110 [81, 1,816] |

### Rule 1, judged

- europa insert100 p99: on 2,617 µs against a bound of 2,469 (placed 2,245), past it at the median, ranges disjoint: **missed**; on 1.094 of off, ranges overlapping, and off 1.066 of placed, ranges overlapping
  - the index's part: on 2,617 µs against 2,632 (off 2,393), within it at the median, ranges overlapping: **held**
- europa insert100: the index's longest poll over 8 rounds, 141 µs, against 100 µs or the longer control's longest stretch over them, whichever is longer (131; ALU 105, memory 131): past it by 9 µs: **missed**; past 100 µs, 18 of 244,011 index polls and 2 of 883,261 control stretches
  - round by round, against the same run's control: past it in 2 of 8 rounds (round 5 115 µs against 112, round 8 141 µs against 115); polls past 100 µs 2 a run, the ALU control's longest 56 µs [53, 105]
  - polls past 100 µs by the phase of their longest stretch: unmarked (a merge's following among it) 11, a commit's pages written 5, a merge's pages written 2
- europa insert256: on 106,682 inserts a second, 0.850 of placed's 125,506, past 10% at the median, ranges overlapping: **missed**; on 0.894 of off, ranges disjoint, and off 0.950 of placed, ranges overlapping
  - the index's part: on 106,682 inserts a second, 0.894 of off's 119,274, past 10% at the median, ranges disjoint: **missed**
- europa insert256: the index's longest poll over 8 rounds, 117 µs, against 100 µs or the longer control's longest stretch over them, whichever is longer (211; ALU 112, memory 211): within it by 93 µs: **held**; past 100 µs, 48 of 637,026 index polls and 9 of 785,261 control stretches
  - round by round, against the same run's control: past it in 0 of 8 rounds, the nearest 1 µs under it; polls past 100 µs 5 a run, the ALU control's longest 66 µs [63, 112]
  - polls past 100 µs by the phase of their longest stretch: unmarked (a merge's following among it) 33, a commit's pages written 6, a commit's maps dropped 1, a merge's pages written 8
- europa rw50 p99: on 2,591 µs against a bound of 2,467 (placed 2,243), past it at the median, ranges overlapping: **missed**; on 1.057 of off, ranges overlapping, and off 1.093 of placed, ranges overlapping
  - the index's part: on 2,591 µs against 2,697 (off 2,451), within it at the median, ranges overlapping: **held**
- europa rw50 get p99: on 635 µs against a bound of 682 (placed 582), within it at the median, ranges overlapping: **held**; on 1.017 of off, ranges overlapping, and off 1.072 of placed, ranges overlapping
  - the index's part: on 635 µs against 724 (off 624), within it at the median, ranges overlapping: **held**
- europa rw50: the index's longest poll over 4 rounds, 100 µs, against 100 µs or the longer control's longest stretch over them, whichever is longer (122; ALU 117, memory 122): within it by 22 µs: **held**; past 100 µs, 1 of 82,948 index polls and 2 of 438,714 control stretches
  - round by round, against the same run's control: past it in 0 of 4 rounds, the nearest 16 µs under it; polls past 100 µs 0 a run, the ALU control's longest 85 µs [52, 117]
  - polls past 100 µs by the phase of their longest stretch: a commit's maps dropped 1
- europa update100 p99: on 1,124 µs against a bound of 1,052 (placed 952), past it at the median, ranges disjoint: **missed**; on 1.059 of off, ranges disjoint, and off 1.115 of placed, ranges disjoint
  - the index's part: on 1,124 µs against 1,168 (off 1,062), within it at the median, ranges disjoint: **missed**
- europa update100: the index's longest poll over 4 rounds, 50 µs, against 100 µs or the longer control's longest stretch over them, whichever is longer (117; ALU 73, memory 117): within it by 68 µs: **held**; past 100 µs, 0 of 13,986 index polls and 0 of 448,293 control stretches
  - round by round, against the same run's control: past it in 0 of 4 rounds, the nearest 50 µs under it; polls past 100 µs 0 a run, the ALU control's longest 69 µs [68, 73]
- titan insert100 p99: on 16,925 µs against a bound of 18,617 (placed 16,925), within it at the median, ranges overlapping: **held**; on 1.003 of off, ranges overlapping, and off 0.997 of placed, ranges overlapping
  - the index's part: on 16,925 µs against 18,563 (off 16,876), within it at the median, ranges overlapping: **held**
- titan insert100: the index's longest poll over 8 rounds, 67 µs, against 100 µs or the longer control's longest stretch over them, whichever is longer (125; ALU 104, memory 125): within it by 58 µs: **held**; past 100 µs, 0 of 11,562 index polls and 2 of 268,549 control stretches
  - round by round, against the same run's control: past it in 0 of 8 rounds, the nearest 35 µs under it; polls past 100 µs 0 a run, the ALU control's longest 95 µs [80, 104]
- titan insert256: on 20,244 inserts a second, 1.010 of placed's 20,046, within 10% at the median, ranges overlapping: **held**; on 0.999 of off, ranges overlapping, and off 1.011 of placed, ranges overlapping
  - the index's part: on 20,244 inserts a second, 0.999 of off's 20,258, within 10% at the median, ranges overlapping: **held**
- titan insert256: the index's longest poll over 8 rounds, 129 µs, against 100 µs or the longer control's longest stretch over them, whichever is longer (771; ALU 771, memory 126): within it by 642 µs: **held**; past 100 µs, 7 of 182,365 index polls and 15 of 377,758 control stretches
  - round by round, against the same run's control: past it in 2 of 8 rounds (round 5 110 µs against 106, round 6 101 µs against 100); polls past 100 µs 0 a run, the ALU control's longest 105 µs [89, 771]
  - polls past 100 µs by the phase of their longest stretch: unmarked (a merge's following among it) 5, a commit's pages written 1, a merge's pages written 1
- titan rw50 p99: on 17,146 µs against a bound of 18,743 (placed 17,039), within it at the median, ranges overlapping: **held**; on 1.004 of off, ranges overlapping, and off 1.002 of placed, ranges overlapping
  - the index's part: on 17,146 µs against 18,788 (off 17,080), within it at the median, ranges overlapping: **held**
- titan rw50 get p99: on 588 µs against a bound of 665 (placed 565), within it at the median, ranges overlapping: **held**; on 1.072 of off, ranges overlapping, and off 0.972 of placed, ranges overlapping
  - the index's part: on 588 µs against 649 (off 549), within it at the median, ranges overlapping: **held**
- titan rw50: the index's longest poll over 4 rounds, 68 µs, against 100 µs or the longer control's longest stretch over them, whichever is longer (100; ALU 94, memory 93): within it by 32 µs: **held**; past 100 µs, 0 of 11,859 index polls and 0 of 219,581 control stretches
  - round by round, against the same run's control: past it in 0 of 4 rounds, the nearest 32 µs under it; polls past 100 µs 0 a run, the ALU control's longest 88 µs [74, 94]
- titan update100 p99: on 13,935 µs against a bound of 15,274 (placed 13,885), within it at the median, ranges overlapping: **held**; on 0.996 of off, ranges overlapping, and off 1.007 of placed, ranges overlapping
  - the index's part: on 13,935 µs against 15,382 (off 13,984), within it at the median, ranges overlapping: **held**
- titan update100: the index's longest poll over 4 rounds, 0 µs, against 100 µs or the longer control's longest stretch over them, whichever is longer (1,816; ALU 1,816, memory 92): within it by 1,816 µs: **held**; past 100 µs, 0 of 0 index polls and 14 of 220,671 control stretches
  - round by round, against the same run's control: past it in 0 of 4 rounds, the nearest 100 µs under it; polls past 100 µs 0 a run, the ALU control's longest 110 µs [81, 1,816]

## An entry's cost at apply

insert100 with each apply's index work timed (two clock reads an entry, so these arms are not the writes legs' figures). The probe looks each insert's encoding up in memory alone.

| Host | Side | Rounds | ns an entry | probes absent | found | would read a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| europa | on | 4 | 1,143 [1,135, 1,157] | - | - | - |
| titan | on | 4 | 2,372 [2,348, 2,403] | - | - | - |

## Ordered pages in process

Pages of 100 days of a sensor, its partitions archived after two restarts, or resident before them. Device time a partition is the whole device's busy milliseconds over the partitions read, and the paced rate what the product's share of 75 ms a second would let through at it.

### europa

#### day-major, ssd

| State | Arm | In flight | Rounds | pages a second | partitions a second | page p50 µs | page p99 µs | device reads a partition | device ms a partition | paced partitions a second | index pages a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | covering | 1 | 4 | 705.5 [623.9, 713.0] | 70,550 [62,388, 71,299] | 1,352 [1,345, 1,361] | 2,399 [2,050, 7,684] | 0.04 [0.04, 0.04] | 0.000 [0.000, 0.000] | 197,870 [177,918, 205,278] | 0.0 [0.0, 0.0] |
| resident | covering | 16 | 4 | 90.1 [70.3, 111.7] | 9,011 [7,028, 11,168] | 290 [282, 304] | 1,143,996 [767,033, 1,517,289] | 0.04 [0.04, 0.05] | 0.000 [0.000, 0.001] | 169,340 [135,556, 219,706] | 0.0 [0.0, 0.0] |
| resident | keys-ordered | 1 | 4 | 6,492.3 [4,759.1, 6,554.0] | 649,227 [475,912, 655,396] | 154 [153, 164] | 205 [200, 1,072] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.000] | 315,000 [315,000, 315,000] | 0.0 [0.0, 0.0] |
| archived | covering | 1 | 4 | 642.3 [635.3, 654.1] | 64,228 [63,532, 65,414] | 1,514 [1,489, 1,550] | 2,681 [2,376, 2,726] | 0.04 [0.04, 0.04] | 0.000 [0.000, 0.000] | 186,686 [184,786, 189,426] | 0.0 [0.0, 0.0] |
| archived | covering | 16 | 4 | 106.4 [88.7, 118.2] | 10,637 [8,874, 11,817] | 333 [299, 369] | 1,267,466 [1,017,119, 1,520,435] | 0.04 [0.04, 0.04] | 0.000 [0.000, 0.000] | 198,201 [166,689, 222,842] | 0.0 [0.0, 0.0] |
| archived | each | 1 | 4 | 84.0 [83.4, 84.9] | 8,403 [8,338, 8,486] | 11,813 [11,674, 11,895] | 14,815 [13,369, 15,688] | 1.11 [1.11, 1.11] | 0.004 [0.004, 0.004] | 19,588 [18,817, 20,804] | 0.0 [0.0, 0.0] |
| archived | each | 16 | 4 | 58.9 [55.6, 62.2] | 5,886 [5,559, 6,220] | 11,264 [6,300, 12,272] | 1,161,298 [1,049,625, 1,272,971] | 1.11 [1.11, 1.11] | 0.004 [0.004, 0.004] | 19,632 [18,969, 21,149] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 1 | 4 | 952.3 [931.8, 952.5] | 95,228 [93,181, 95,250] | 1,026 [1,017, 1,034] | 1,465 [1,442, 1,476] | 1.65 [1.65, 1.66] | 0.004 [0.004, 0.004] | 18,790 [17,970, 19,870] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 16 | 4 | 2,641.7 [2,621.6, 2,653.4] | 264,167 [262,155, 265,343] | 5,472 [5,243, 5,571] | 13,718 [13,459, 14,426] | 1.65 [1.64, 1.65] | 0.003 [0.003, 0.003] | 25,266 [24,508, 26,379] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 1 | 4 | 1,707.3 [1,682.6, 1,710.9] | 170,734 [168,264, 171,090] | 582 [580, 591] | 657 [652, 664] | 1.90 [1.90, 1.90] | 0.003 [0.003, 0.003] | 23,384 [23,283, 23,906] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 16 | 4 | 2,687.2 [2,685.0, 2,699.9] | 268,720 [268,502, 269,992] | 5,630 [5,546, 5,665] | 8,696 [8,495, 9,052] | 1.90 [1.90, 1.90] | 0.003 [0.003, 0.003] | 24,757 [23,747, 25,622] | 0.0 [0.0, 0.0] |

#### day-major, mixed

| State | Arm | In flight | Rounds | pages a second | partitions a second | page p50 µs | page p99 µs | device reads a partition | device ms a partition | paced partitions a second | index pages a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | covering | 1 | 4 | 1,910.5 [887.6, 2,112.6] | 191,055 [88,758, 211,262] | 398 [382, 969] | 2,003 [1,842, 3,056] | 0.00 [0.00, 0.00] | 0.005 [0.005, 0.011] | 14,927 [6,911, 16,377] | 0.0 [0.0, 0.0] |
| resident | covering | 16 | 4 | 89.1 [74.8, 142.3] | 8,911 [7,478, 14,225] | 608 [566, 632] | 1,144,259 [767,033, 1,521,484] | 0.00 [0.00, 0.00] | 0.108 [0.068, 0.129] | 693 [583, 1,109] | 0.0 [0.0, 0.0] |
| resident | keys-ordered | 1 | 4 | 7,015.1 [6,581.2, 7,244.2] | 701,510 [658,116, 724,422] | 139 [136, 145] | 238 [206, 382] | 0.00 [0.00, 0.00] | 0.001 [0.001, 0.001] | 54,504 [52,759, 56,073] | 0.0 [0.0, 0.0] |
| archived | covering | 1 | 4 | 639.3 [630.0, 665.9] | 63,929 [63,005, 66,592] | 1,493 [1,436, 1,529] | 2,625 [2,533, 2,705] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.000] | 3,995,700 [3,995,700, 3,995,700] | 0.0 [0.0, 0.0] |
| archived | covering | 16 | 4 | 67.1 [58.0, 96.1] | 6,714 [5,803, 9,612] | 313 [305, 326] | 1,395,655 [1,265,631, 1,772,093] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.000] | 467,400 [367,200, 468,000] | 0.0 [0.0, 0.0] |
| archived | each | 1 | 4 | 0.1 [0.1, 0.1] | 14 [8, 15] | 7,186,940 [6,887,047, 11,995,709] | 7,405,044 [6,941,573, 13,371,441] | 1.01 [1.00, 1.01] | 5.267 [5.120, 5.463] | 14 [14, 15] | 0.0 [0.0, 0.0] |
| archived | each | 16 | 4 | 0.1 [0.1, 0.1] | 9 [9, 9] | 62,763,565 [0, 66,471,330] | 62,763,565 [0, 66,471,330] | 1.01 [1.00, 1.01] | 9.359 [8.685, 10.955] | 8 [7, 9] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 1 | 4 | 4.2 [4.0, 4.6] | 424 [400, 463] | 232,587 [209,453, 248,119] | 303,563 [286,523, 367,002] | 1.00 [1.00, 1.01] | 2.350 [2.146, 2.489] | 32 [30, 35] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 16 | 4 | 4.4 [4.1, 4.8] | 439 [412, 479] | 3,100,639 [2,816,475, 3,282,043] | 9,093,251 [7,902,069, 9,797,894] | 1.00 [1.00, 1.01] | 2.275 [2.084, 2.421] | 33 [31, 36] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 1 | 4 | 3.2 [3.1, 3.4] | 320 [308, 338] | 309,592 [292,815, 322,699] | 470,811 [340,263, 585,105] | 1.02 [0.98, 1.02] | 3.116 [2.946, 3.235] | 24 [23, 25] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 16 | 4 | 3.6 [3.5, 4.1] | 365 [352, 407] | 4,171,235 [3,823,108, 4,647,289] | 6,987,710 [6,476,005, 7,797,211] | 1.00 [0.97, 1.00] | 2.738 [2.452, 2.837] | 27 [26, 31] | 0.0 [0.0, 0.0] |

#### day-major, disk

| State | Arm | In flight | Rounds | pages a second | partitions a second | page p50 µs | page p99 µs | device reads a partition | device ms a partition | paced partitions a second | index pages a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | covering | 1 | 4 | 8.2 [3.1, 10.8] | 819 [306, 1,084] | 132,186 [98,042, 223,216] | 251,265 [168,296, 893,387] | 0.06 [0.05, 0.08] | 0.099 [0.064, 0.363] | 764 [206, 1,170] | 0.0 [0.0, 0.0] |
| resident | covering | 16 | 4 | 7.7 [2.6, 9.7] | 771 [255, 971] | 1,443,889 [1,310,720, 4,714,398] | 7,610,565 [3,670,016, 13,614,711] | 0.06 [0.05, 0.06] | 0.147 [0.082, 0.161] | 511 [466, 911] | 0.0 [0.0, 0.0] |
| resident | keys-ordered | 1 | 4 | 6,324.2 [6,188.6, 6,463.0] | 632,422 [618,863, 646,304] | 155 [153, 156] | 240 [219, 277] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.002] | 48,118 [48,118, 48,118] | 0.0 [0.0, 0.0] |
| archived | covering | 1 | 4 | 3.9 [3.4, 4.3] | 388 [340, 428] | 263,389 [242,221, 294,388] | 444,203 [382,730, 588,775] | 0.06 [0.05, 0.06] | 0.154 [0.117, 0.171] | 494 [439, 638] | 0.0 [0.0, 0.0] |
| archived | covering | 16 | 4 | 5.3 [3.3, 6.0] | 534 [326, 601] | 2,588,934 [2,227,175, 4,798,284] | 7,384,072 [6,320,816, 13,044,285] | 0.05 [0.05, 0.06] | 0.093 [0.086, 0.148] | 808 [507, 877] | 0.0 [0.0, 0.0] |
| archived | each | 1 | 4 | 0.2 [0.1, 0.2] | 18 [14, 20] | 5,525,996 [5,284,823, 7,142,900] | 6,312,428 [5,460,984, 7,314,866] | 1.10 [1.09, 1.10] | 5.393 [5.120, 5.546] | 14 [14, 15] | 0.0 [0.0, 0.0] |
| archived | each | 16 | 4 | 0.1 [0.1, 0.1] | 12 [12, 14] | 59,777,221 [53,687,091, 67,612,180] | 62,495,130 [54,559,506, 68,484,596] | 1.10 [1.08, 1.11] | 6.088 [5.341, 6.118] | 12 [12, 14] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 1 | 4 | 3.6 [3.5, 4.1] | 359 [350, 409] | 265,355 [235,536, 277,610] | 462,684 [392,692, 555,745] | 1.57 [1.56, 1.59] | 2.771 [2.428, 2.839] | 27 [26, 31] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 16 | 4 | 3.7 [3.4, 3.7] | 365 [336, 372] | 3,780,116 [3,560,964, 3,980,394] | 11,454,644 [9,688,842, 15,250,489] | 1.54 [1.51, 1.56] | 2.731 [2.682, 2.970] | 27 [25, 28] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 1 | 4 | 2.8 [2.6, 3.0] | 275 [264, 298] | 354,419 [334,234, 374,866] | 546,308 [527,172, 831,521] | 1.78 [1.76, 1.79] | 3.615 [3.337, 3.759] | 21 [20, 22] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 16 | 4 | 3.7 [3.5, 3.9] | 373 [355, 390] | 4,182,770 [4,093,641, 4,320,133] | 7,522,484 [6,606,029, 8,283,750] | 1.70 [1.70, 1.71] | 2.676 [2.556, 2.806] | 28 [27, 29] | 0.0 [0.0, 0.0] |

#### sensor-major, mixed

| State | Arm | In flight | Rounds | pages a second | partitions a second | page p50 µs | page p99 µs | device reads a partition | device ms a partition | paced partitions a second | index pages a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | covering | 1 | 4 | 3,119.5 [2,737.6, 3,752.9] | 311,954 [273,762, 375,292] | 257 [245, 262] | 1,459 [560, 1,732] | 0.00 [0.00, 0.00] | 0.003 [0.003, 0.004] | 24,248 [21,288, 29,150] | 0.0 [0.0, 0.0] |
| resident | covering | 16 | 4 | 94.1 [83.6, 129.8] | 9,406 [8,358, 12,978] | 545 [520, 591] | 1,267,204 [1,019,216, 1,268,777] | 0.00 [0.00, 0.00] | 0.103 [0.074, 0.115] | 728 [650, 1,011] | 0.0 [0.0, 0.0] |
| resident | keys-ordered | 1 | 4 | 7,428.0 [6,904.3, 7,698.1] | 742,798 [690,427, 769,806] | 130 [127, 136] | 294 [197, 434] | 0.00 [0.00, 0.00] | 0.001 [0.001, 0.001] | 58,526 [56,368, 59,500] | 0.0 [0.0, 0.0] |
| archived | covering | 1 | 4 | 727.5 [711.3, 729.0] | 72,745 [71,126, 72,900] | 1,457 [1,450, 1,484] | 2,228 [2,222, 2,308] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.000] | 4,445,625 [3,769,655, 7,261,500] | 0.0 [0.0, 0.0] |
| archived | covering | 16 | 4 | 69.4 [51.1, 104.4] | 6,945 [5,114, 10,438] | 326 [318, 332] | 1,270,350 [1,268,777, 1,773,142] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.000] | 283,109 [171,418, 394,800] | 0.0 [0.0, 0.0] |
| archived | each | 1 | 4 | 2.8 [2.5, 2.9] | 282 [250, 291] | 363,332 [346,030, 407,896] | 433,848 [421,003, 460,325] | 0.35 [0.35, 0.36] | 0.272 [0.225, 0.299] | 278 [251, 333] | 0.0 [0.0, 0.0] |
| archived | each | 16 | 4 | 2.4 [2.2, 2.7] | 244 [216, 266] | 4,414,505 [4,164,944, 6,249,513] | 14,935,917 [12,406,751, 18,136,170] | 0.36 [0.34, 0.36] | 0.302 [0.250, 0.353] | 250 [212, 300] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 1 | 4 | 44.0 [42.1, 44.6] | 4,400 [4,208, 4,461] | 21,610 [21,398, 22,233] | 59,703 [55,378, 64,553] | 1.00 [1.00, 1.00] | 0.216 [0.214, 0.227] | 346 [330, 351] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 16 | 4 | 36.6 [35.6, 38.7] | 3,659 [3,563, 3,874] | 373,424 [356,254, 388,497] | 1,179,648 [1,064,305, 1,252,000] | 1.00 [1.00, 1.00] | 0.269 [0.255, 0.278] | 278 [270, 294] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 1 | 4 | 7.2 [6.6, 7.9] | 723 [656, 794] | 137,036 [125,436, 150,602] | 206,176 [181,797, 236,323] | 1.01 [1.01, 1.01] | 1.375 [1.252, 1.516] | 55 [49, 60] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 16 | 4 | 6.5 [5.8, 7.2] | 646 [575, 720] | 2,434,793 [2,197,815, 2,713,715] | 3,642,753 [3,351,249, 4,164,944] | 1.00 [1.00, 1.00] | 1.542 [1.385, 1.733] | 49 [43, 54] | 0.0 [0.0, 0.0] |

### titan

#### day-major, ssd

| State | Arm | In flight | Rounds | pages a second | partitions a second | page p50 µs | page p99 µs | device reads a partition | device ms a partition | paced partitions a second | index pages a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | covering | 1 | 4 | 83.4 [46.5, 85.3] | 8,340 [4,650, 8,529] | 10,760 [10,666, 16,482] | 23,437 [22,479, 113,377] | 0.07 [0.07, 0.07] | 0.006 [0.006, 0.008] | 12,044 [9,082, 13,083] | 0.0 [0.0, 0.0] |
| resident | covering | 16 | 4 | 37.2 [28.2, 60.9] | 3,721 [2,817, 6,086] | 281,870 [263,193, 767,558] | 1,051,722 [767,558, 1,379,926] | 0.07 [0.07, 0.07] | 0.008 [0.006, 0.012] | 9,941 [6,085, 12,200] | 0.0 [0.0, 0.0] |
| resident | keys-ordered | 1 | 4 | 2,881.5 [2,729.8, 2,924.7] | 288,146 [272,979, 292,475] | 338 [336, 343] | 466 [458, 1,512] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.001] | 57,273 [57,273, 57,273] | 0.0 [0.0, 0.0] |
| archived | covering | 1 | 4 | 92.2 [90.6, 93.9] | 9,224 [9,063, 9,388] | 9,847 [8,864, 10,273] | 21,053 [20,857, 21,430] | 0.07 [0.07, 0.07] | 0.006 [0.006, 0.006] | 12,417 [12,048, 13,062] | 0.0 [0.0, 0.0] |
| archived | covering | 16 | 4 | 45.4 [35.5, 56.1] | 4,536 [3,547, 5,612] | 59,359 [23,757, 262,275] | 1,019,740 [769,130, 1,287,651] | 0.07 [0.07, 0.07] | 0.006 [0.006, 0.007] | 11,901 [11,414, 12,367] | 0.0 [0.0, 0.0] |
| archived | each | 1 | 4 | 16.6 [16.2, 17.8] | 1,664 [1,624, 1,777] | 56,017 [55,476, 56,852] | 179,700 [67,371, 185,598] | 1.14 [1.14, 1.16] | 0.029 [0.027, 0.031] | 2,600 [2,403, 2,751] | 0.0 [0.0, 0.0] |
| archived | each | 16 | 4 | 16.4 [15.8, 16.9] | 1,640 [1,583, 1,686] | 935,330 [592,970, 1,278,214] | 2,177,368 [2,085,618, 2,355,102] | 1.14 [1.13, 1.14] | 0.029 [0.027, 0.030] | 2,630 [2,536, 2,731] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 1 | 4 | 304.3 [299.5, 305.0] | 30,431 [29,950, 30,496] | 3,293 [3,279, 3,318] | 4,942 [4,772, 5,034] | 1.68 [1.68, 1.68] | 0.018 [0.018, 0.019] | 4,087 [3,999, 4,208] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 16 | 4 | 604.0 [594.0, 606.6] | 60,396 [59,396, 60,664] | 26,649 [25,723, 27,099] | 51,003 [49,709, 52,265] | 1.68 [1.68, 1.69] | 0.012 [0.012, 0.012] | 6,037 [6,003, 6,120] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 1 | 4 | 499.7 [487.8, 508.4] | 49,973 [48,775, 50,842] | 1,953 [1,922, 1,965] | 2,739 [2,462, 3,111] | 1.96 [1.95, 1.96] | 0.011 [0.011, 0.011] | 6,870 [6,706, 7,046] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 16 | 4 | 632.4 [628.2, 633.4] | 63,238 [62,818, 63,342] | 24,756 [24,592, 24,936] | 37,978 [36,962, 40,927] | 1.94 [1.94, 1.94] | 0.010 [0.009, 0.010] | 7,843 [7,727, 7,963] | 0.0 [0.0, 0.0] |

#### day-major, mixed

| State | Arm | In flight | Rounds | pages a second | partitions a second | page p50 µs | page p99 µs | device reads a partition | device ms a partition | paced partitions a second | index pages a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | covering | 1 | 4 | 53.7 [38.4, 90.2] | 5,367 [3,836, 9,020] | 19,116 [11,239, 25,051] | 40,649 [24,068, 51,511] | 0.00 [0.00, 0.00] | 0.187 [0.106, 0.245] | 425 [306, 711] | 0.0 [0.0, 0.0] |
| resident | covering | 16 | 4 | 33.0 [29.8, 36.2] | 3,300 [2,982, 3,622] | 326,304 [71,238, 527,696] | 1,163,133 [1,027,604, 1,276,117] | 0.00 [0.00, 0.00] | 0.288 [0.263, 0.318] | 261 [236, 285] | 0.0 [0.0, 0.0] |
| resident | keys-ordered | 1 | 4 | 2,732.1 [2,587.6, 2,924.8] | 273,214 [258,761, 292,483] | 337 [315, 345] | 1,485 [695, 1,662] | 0.00 [0.00, 0.00] | 0.004 [0.003, 0.004] | 21,349 [20,400, 22,220] | 0.0 [0.0, 0.0] |
| archived | covering | 1 | 4 | 6.2 [5.3, 13.4] | 624 [535, 1,344] | 152,306 [65,569, 175,636] | 308,806 [181,142, 346,292] | 0.00 [0.00, 0.00] | 0.003 [0.000, 0.003] | 26,250 [22,683, 28,661] | 0.0 [0.0, 0.0] |
| archived | covering | 16 | 4 | 16.6 [5.0, 25.6] | 1,659 [499, 2,561] | 915,931 [630,194, 3,336,569] | 2,460,484 [1,876,951, 6,094,324] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.001] | 101,384 [92,143, 110,625] | 0.0 [0.0, 0.0] |
| archived | each | 1 | 4 | 0.1 [0.1, 0.1] | 11 [8, 13] | 9,160,360 [7,730,102, 12,331,254] | 9,290,383 [7,868,514, 12,440,306] | 1.00 [1.00, 1.00] | 6.686 [5.310, 11.960] | 11 [6, 14] | 0.0 [0.0, 0.0] |
| archived | each | 16 | 4 | 0.1 [0.1, 0.1] | 9 [7, 10] | 0 [0, 0] | 0 [0, 0] | 1.00 [1.00, 1.00] | 9.381 [8.441, 11.468] | 8 [7, 9] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 1 | 4 | 4.6 [3.7, 5.0] | 463 [366, 500] | 192,152 [181,010, 262,144] | 415,367 [344,982, 501,481] | 1.00 [1.00, 1.00] | 2.112 [1.951, 2.664] | 36 [28, 38] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 16 | 4 | 4.3 [3.3, 4.8] | 425 [329, 477] | 3,624,927 [3,210,740, 4,781,507] | 6,845,104 [4,928,307, 8,833,204] | 1.00 [1.00, 1.00] | 2.346 [2.085, 3.024] | 32 [25, 36] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 1 | 4 | 4.4 [3.2, 4.4] | 435 [322, 438] | 217,907 [214,958, 291,242] | 457,310 [416,023, 581,435] | 0.96 [0.70, 1.01] | 2.266 [2.253, 3.054] | 33 [25, 33] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 16 | 4 | 5.1 [3.9, 5.2] | 506 [386, 522] | 3,121,611 [2,971,664, 4,336,910] | 4,305,453 [3,858,760, 6,102,712] | 0.94 [0.70, 1.00] | 1.965 [1.903, 2.580] | 38 [29, 39] | 0.0 [0.0, 0.0] |

#### day-major, disk

| State | Arm | In flight | Rounds | pages a second | partitions a second | page p50 µs | page p99 µs | device reads a partition | device ms a partition | paced partitions a second | index pages a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | covering | 1 | 4 | 2.8 [1.8, 12.3] | 276 [182, 1,231] | 293,011 [95,486, 643,301] | 869,270 [157,942, 1,879,048] | 0.04 [0.04, 0.11] | 0.193 [0.051, 0.667] | 418 [112, 1,469] | 0.0 [0.0, 0.0] |
| resident | covering | 16 | 4 | 3.9 [1.0, 17.3] | 394 [100, 1,729] | 1,290,273 [1,071,645, 10,770,973] | 15,133,049 [1,946,157, 24,863,834] | 0.12 [0.04, 0.23] | 0.931 [0.027, 2.160] | 191 [35, 2,784] | 0.0 [0.0, 0.0] |
| resident | keys-ordered | 1 | 4 | 2,703.7 [2,338.7, 2,742.2] | 270,368 [233,867, 274,218] | 365 [360, 372] | 584 [512, 1,734] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.004] | 20,589 [20,589, 20,589] | 0.0 [0.0, 0.0] |
| archived | covering | 1 | 4 | 5.2 [3.5, 6.4] | 518 [346, 639] | 222,036 [159,777, 334,234] | 358,089 [267,649, 468,189] | 0.04 [0.04, 0.04] | 0.078 [0.067, 0.092] | 967 [818, 1,125] | 0.0 [0.0, 0.0] |
| archived | covering | 16 | 4 | 6.0 [4.2, 10.9] | 600 [419, 1,090] | 3,010,462 [1,429,209, 3,252,683] | 6,016,729 [2,715,812, 9,898,557] | 0.04 [0.04, 0.04] | 0.031 [0.021, 0.081] | 2,401 [927, 3,545] | 0.0 [0.0, 0.0] |
| archived | each | 1 | 4 | 0.2 [0.1, 0.3] | 18 [13, 27] | 5,440,012 [3,355,443, 8,199,864] | 6,394,216 [4,953,473, 8,329,888] | 1.08 [1.07, 1.10] | 6.372 [6.073, 6.970] | 12 [11, 12] | 0.0 [0.0, 0.0] |
| archived | each | 16 | 4 | 0.1 [0.1, 0.2] | 15 [12, 17] | 0 [0, 66,739,765] | 0 [0, 67,612,180] | 1.08 [1.07, 1.09] | 4.496 [3.513, 6.364] | 17 [12, 21] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 1 | 4 | 2.8 [2.4, 3.1] | 283 [238, 314] | 380,502 [339,214, 434,373] | 511,967 [459,014, 585,105] | 1.54 [1.53, 1.57] | 3.523 [3.155, 4.170] | 21 [18, 24] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 16 | 4 | 3.3 [2.7, 3.6] | 332 [267, 356] | 4,655,677 [4,250,927, 5,238,686] | 8,560,574 [7,738,491, 9,714,008] | 1.49 [1.48, 1.51] | 3.007 [2.800, 3.730] | 25 [20, 27] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 1 | 4 | 3.3 [2.9, 3.7] | 327 [294, 372] | 301,990 [263,586, 332,923] | 544,211 [456,655, 652,739] | 1.89 [1.88, 1.89] | 3.040 [2.671, 3.381] | 25 [22, 28] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 16 | 4 | 3.8 [3.1, 4.4] | 384 [311, 442] | 4,013,949 [3,573,547, 4,898,947] | 5,530,190 [5,108,662, 8,547,992] | 1.85 [1.84, 1.85] | 2.589 [2.251, 3.203] | 29 [23, 33] | 0.0 [0.0, 0.0] |

#### sensor-major, mixed

| State | Arm | In flight | Rounds | pages a second | partitions a second | page p50 µs | page p99 µs | device reads a partition | device ms a partition | paced partitions a second | index pages a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | covering | 1 | 4 | 70.8 [47.8, 94.9] | 7,082 [4,782, 9,492] | 12,947 [9,839, 19,792] | 35,471 [26,542, 53,969] | 0.00 [0.00, 0.00] | 0.134 [0.099, 0.198] | 560 [379, 755] | 0.0 [0.0, 0.0] |
| resident | covering | 16 | 4 | 35.2 [29.3, 41.7] | 3,520 [2,927, 4,166] | 202,179 [136,708, 513,802] | 1,031,012 [1,025,507, 1,527,775] | 0.00 [0.00, 0.00] | 0.273 [0.228, 0.323] | 278 [232, 329] | 0.0 [0.0, 0.0] |
| resident | keys-ordered | 1 | 4 | 2,999.0 [2,506.0, 3,079.7] | 299,896 [250,604, 307,967] | 307 [297, 323] | 1,115 [721, 2,214] | 0.00 [0.00, 0.00] | 0.003 [0.003, 0.004] | 23,323 [20,837, 24,621] | 0.0 [0.0, 0.0] |
| archived | covering | 1 | 4 | 43.2 [31.0, 46.4] | 4,315 [3,104, 4,640] | 18,244 [17,973, 22,413] | 86,966 [74,449, 120,783] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.000] | 278,214 [240,000, 316,429] | 0.0 [0.0, 0.0] |
| archived | covering | 16 | 4 | 35.5 [27.2, 39.8] | 3,555 [2,718, 3,975] | 266,797 [265,552, 519,569] | 1,038,877 [790,102, 1,329,594] | 0.00 [0.00, 0.00] | 0.001 [0.000, 0.002] | 61,725 [34,657, 199,327] | 0.0 [0.0, 0.0] |
| archived | each | 1 | 4 | 2.4 [2.3, 2.6] | 242 [230, 258] | 399,376 [382,992, 428,081] | 548,798 [462,160, 657,457] | 0.35 [0.34, 0.35] | 0.258 [0.238, 0.276] | 291 [272, 315] | 0.0 [0.0, 0.0] |
| archived | each | 16 | 4 | 2.0 [1.7, 2.8] | 203 [166, 280] | 7,035,945 [5,125,439, 8,682,209] | 14,571,012 [10,049,552, 15,200,158] | 0.35 [0.35, 0.35] | 0.371 [0.232, 0.465] | 202 [161, 323] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 1 | 4 | 25.1 [23.7, 26.3] | 2,513 [2,373, 2,628] | 39,584 [36,110, 43,188] | 65,257 [59,671, 67,371] | 0.99 [0.99, 0.99] | 0.370 [0.353, 0.393] | 203 [191, 213] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 16 | 4 | 30.9 [28.9, 32.7] | 3,089 [2,887, 3,268] | 517,997 [465,043, 553,648] | 976,224 [923,795, 1,020,789] | 1.00 [0.99, 1.00] | 0.315 [0.298, 0.337] | 238 [223, 252] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 1 | 4 | 13.9 [13.1, 20.8] | 1,393 [1,308, 2,085] | 71,008 [57,868, 75,170] | 132,973 [115,474, 166,461] | 0.91 [0.68, 1.00] | 0.698 [0.463, 0.743] | 108 [101, 162] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 16 | 4 | 18.0 [16.6, 25.3] | 1,796 [1,664, 2,528] | 871,891 [711,983, 956,301] | 1,308,623 [1,091,568, 1,387,266] | 0.91 [0.67, 1.00] | 0.550 [0.387, 0.591] | 137 [127, 194] | 0.0 [0.0, 0.0] |

### Rule 2, judged

- europa day-major mixed each@1: 14 partitions a second: slow, rule 2 met
- europa day-major disk each@1: 18 partitions a second: slow, rule 2 met
- titan day-major mixed each@1: 11 partitions a second: slow, rule 2 met
- titan day-major disk each@1: 18 partitions a second: slow, rule 2 met

## Beside the first run

This run's figures beside the first run's (`../shoal-benchmarks/shoal-spike-scan/results/m27-exit/x21,../shoal-benchmarks/shoal-spike-scan/results/m27-exit/pages-ssd/x21`), medians over the rounds, the range in brackets; latencies in microseconds.

### europa, the writes legs

| Arm | Figure | first off | first on | first on ÷ off | off | on | on ÷ off |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| insert100 | a second | 51,337 [49,708, 51,715] | 48,880 [48,162, 49,401] | 0.952 | 50,786 [49,098, 51,115] | 48,901 [47,405, 49,232] | 0.963 |
| insert100 | p99 µs | 2,420 [2,249, 2,507] | 2,599 [2,501, 2,658] | 1.074 | 2,393 [2,245, 2,492] | 2,617 [2,443, 2,658] | 1.094 |
| insert100 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 5] | - | 0 [0, 0] | 2 [0, 4] | - |
| insert100 | longest commit poll µs | 3 [1, 5] | 91 [49, 113] | 33.336 | 3 [2, 5] | 110 [98, 141] | 42.077 |
| insert100 | job cpu ns a write | 2,103 [2,043, 2,154] | 2,479 [2,363, 2,514] | 1.179 | 2,057 [2,009, 2,078] | 2,490 [2,260, 2,524] | 1.211 |
| insert100 | ALU control's longest stretch µs | 61 [56, 117] | 69 [52, 110] | 1.133 | 89 [60, 108] | 56 [53, 105] | 0.624 |
| insert100 | most runs | 0 [0, 0] | 6 [6, 6] | - | 0 [0, 0] | 6 [6, 6] | - |
| insert256 | a second | 119,865 [107,374, 123,740] | 108,746 [106,192, 109,691] | 0.907 | 119,274 [114,331, 123,964] | 106,682 [102,140, 109,934] | 0.894 |
| insert256 | p99 µs | 11,858 [10,879, 12,239] | 13,197 [11,592, 13,844] | 1.113 | 12,472 [11,125, 12,829] | 13,525 [11,854, 13,722] | 1.084 |
| insert256 | commit polls past 100 µs | 0 [0, 0] | 5 [2, 10] | - | 0 [0, 0] | 5 [3, 14] | - |
| insert256 | longest commit poll µs | 3 [1, 7] | 112 [106, 119] | 39.868 | 3 [2, 6] | 113 [108, 117] | 34.012 |
| insert256 | job cpu ns a write | 2,217 [2,159, 2,274] | 2,540 [2,456, 2,589] | 1.146 | 2,151 [2,124, 2,199] | 2,467 [2,372, 2,566] | 1.147 |
| insert256 | ALU control's longest stretch µs | 102 [56, 111] | 100 [59, 106] | 0.979 | 106 [80, 128] | 66 [63, 112] | 0.619 |
| insert256 | most runs | 0 [0, 0] | 7 [7, 8] | - | 0 [0, 0] | 7 [7, 8] | - |
| rw50 | a second | 36,923 [36,346, 37,512] | 35,825 [34,866, 36,153] | 0.970 | 35,816 [35,625, 36,121] | 34,886 [34,635, 36,487] | 0.974 |
| rw50 | p99 µs | 2,492 [2,394, 2,568] | 2,353 [2,243, 2,482] | 0.944 | 2,451 [2,165, 2,554] | 2,591 [2,335, 2,677] | 1.057 |
| rw50 | get p99 µs | 647 [614, 672] | 586 [566, 622] | 0.906 | 624 [550, 656] | 635 [580, 672] | 1.017 |
| rw50 | commit polls past 100 µs | 0 [0, 0] | 1 [0, 3] | - | 0 [0, 0] | 0 [0, 1] | - |
| rw50 | longest commit poll µs | 1 [1, 5] | 102 [88, 117] | 74.516 | 3 [1, 5] | 92 [49, 100] | 33.777 |
| rw50 | job cpu ns a write | 2,066 [2,028, 2,124] | 2,237 [2,101, 2,285] | 1.083 | 1,884 [1,795, 2,050] | 2,099 [2,088, 2,425] | 1.114 |
| rw50 | ALU control's longest stretch µs | 59 [55, 106] | 59 [56, 65] | 1.001 | 52 [50, 55] | 85 [52, 117] | 1.621 |
| rw50 | most runs | 0 [0, 0] | 5 [5, 5] | - | 0 [0, 0] | 5 [5, 5] | - |
| update100 | a second | 59,978 [58,989, 60,037] | 58,797 [58,364, 59,168] | 0.980 | 57,989 [57,573, 58,566] | 57,392 [54,914, 57,747] | 0.990 |
| update100 | p99 µs | 1,002 [982, 1,042] | 1,040 [1,017, 1,089] | 1.038 | 1,062 [1,050, 1,089] | 1,124 [1,102, 1,195] | 1.059 |
| update100 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | 0 [0, 0] | 0 [0, 0] | - |
| update100 | longest commit poll µs | 1 [1, 1] | 49 [45, 51] | 47.317 | 1 [1, 2] | 43 [35, 50] | 29.883 |
| update100 | job cpu ns a write | 454 [447, 480] | 513 [507, 520] | 1.130 | 605 [597, 613] | 679 [675, 699] | 1.122 |
| update100 | ALU control's longest stretch µs | 70 [69, 72] | 68 [66, 76] | 0.975 | 70 [67, 73] | 69 [68, 73] | 0.973 |
| update100 | most runs | 0 [0, 0] | 3 [3, 3] | - | 0 [0, 0] | 3 [3, 3] | - |

An entry's index work at apply on europa: 1,143 [1,135, 1,157] ns, the first run's 1,197 [1,168, 1,212].

### europa, the pages leg's archived pages, one in flight

| Layout | Arm | first partitions a second | partitions a second | ratio | first device ms a partition | device ms a partition | first device reads a page | device reads a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| day-major, ssd | covering | 54,370 [48,091, 57,608] | 64,228 [63,532, 65,414] | 1.18 | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | 4.2 [4.2, 4.2] | 4.2 [4.2, 4.2] |
| day-major, ssd | each | 2,765 [2,725, 2,799] | 8,403 [8,338, 8,486] | 3.04 | 0.008 [0.008, 0.009] | 0.004 [0.004, 0.004] | 108.4 [108.3, 108.9] | 110.9 [110.8, 111.0] |
| day-major, ssd | keys-ordered | 88,094 [86,308, 96,094] | 95,228 [93,181, 95,250] | 1.08 | 0.004 [0.004, 0.004] | 0.004 [0.004, 0.004] | 165.2 [164.9, 165.7] | 165.3 [165.0, 165.6] |
| day-major, ssd | keys-placed | 172,042 [170,672, 172,571] | 170,734 [168,264, 171,090] | 0.99 | 0.003 [0.003, 0.003] | 0.003 [0.003, 0.003] | 189.1 [189.0, 189.3] | 190.0 [189.9, 190.0] |
| day-major, mixed | covering | 290,170 [271,478, 295,010] | 63,929 [63,005, 66,592] | 0.22 | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] |
| day-major, mixed | each | 13 [9, 15] | 14 [8, 15] | 1.07 | 5.402 [5.143, 5.433] | 5.267 [5.120, 5.463] | 100.2 [100.0, 100.8] | 100.6 [100.0, 101.0] |
| day-major, mixed | keys-ordered | 398 [384, 439] | 424 [400, 463] | 1.07 | 2.503 [2.264, 2.588] | 2.350 [2.146, 2.489] | 100.3 [100.2, 100.4] | 100.4 [100.3, 100.6] |
| day-major, mixed | keys-placed | 323 [319, 345] | 320 [308, 338] | 0.99 | 3.081 [2.890, 3.124] | 3.116 [2.946, 3.235] | 101.8 [101.0, 102.0] | 101.9 [97.8, 102.1] |
| day-major, disk | covering | 123 [111, 189] | 388 [340, 428] | 3.15 | 0.310 [0.276, 0.412] | 0.154 [0.117, 0.171] | 7.2 [5.3, 7.9] | 5.8 [5.1, 6.1] |
| day-major, disk | each | 14 [14, 16] | 18 [14, 20] | 1.22 | 5.338 [4.577, 5.495] | 5.393 [5.120, 5.546] | 108.3 [107.5, 110.8] | 109.6 [109.0, 110.2] |
| day-major, disk | keys-ordered | 352 [339, 361] | 359 [350, 409] | 1.02 | 2.826 [2.755, 2.937] | 2.771 [2.428, 2.839] | 156.6 [156.3, 157.9] | 156.6 [155.8, 158.7] |
| day-major, disk | keys-placed | 278 [253, 287] | 275 [264, 298] | 0.99 | 3.579 [3.457, 3.932] | 3.615 [3.337, 3.759] | 178.5 [178.1, 178.9] | 178.2 [176.3, 179.4] |
| sensor-major, mixed | covering | 345,687 [309,455, 385,520] | 72,745 [71,126, 72,900] | 0.21 | 0.000 [0.000, 0.000] | 0.000 [0.000, 0.000] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] |
| sensor-major, mixed | each | 89 [68, 112] | 282 [250, 291] | 3.17 | 0.742 [0.677, 0.914] | 0.272 [0.225, 0.299] | 100.3 [100.2, 100.4] | 35.5 [35.3, 35.7] |
| sensor-major, mixed | keys-ordered | 4,542 [4,189, 5,124] | 4,400 [4,208, 4,461] | 0.97 | 0.210 [0.184, 0.227] | 0.216 [0.214, 0.227] | 99.5 [99.4, 99.7] | 99.6 [99.5, 99.7] |
| sensor-major, mixed | keys-placed | 720 [686, 896] | 723 [656, 794] | 1.00 | 1.381 [1.108, 1.450] | 1.375 [1.252, 1.516] | 101.0 [100.7, 101.0] | 101.0 [100.8, 101.2] |

### titan, the writes legs

| Arm | Figure | first off | first on | first on ÷ off | off | on | on ÷ off |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| insert100 | a second | 3,246 [3,241, 3,253] | 3,239 [3,205, 3,242] | 0.998 | 3,246 [3,242, 3,249] | 3,243 [3,234, 3,249] | 0.999 |
| insert100 | p99 µs | 16,892 [16,794, 17,105] | 17,023 [16,941, 17,252] | 1.008 | 16,876 [16,794, 17,023] | 16,925 [16,859, 17,089] | 1.003 |
| insert100 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | 0 [0, 0] | 0 [0, 0] | - |
| insert100 | longest commit poll µs | 1 [1, 2] | 56 [45, 84] | 39.925 | 2 [1, 2] | 64 [44, 67] | 40.808 |
| insert100 | job cpu ns a write | 2,114 [2,110, 2,121] | 2,565 [2,551, 2,582] | 1.213 | 2,141 [2,118, 2,146] | 2,584 [2,576, 2,645] | 1.207 |
| insert100 | ALU control's longest stretch µs | 97 [76, 114] | 96 [86, 114] | 0.989 | 86 [77, 96] | 95 [80, 104] | 1.103 |
| insert100 | most runs | 0 [0, 0] | 1 [1, 1] | - | 0 [0, 0] | 1 [1, 1] | - |
| insert256 | a second | 20,085 [19,839, 20,265] | 20,195 [19,878, 20,374] | 1.005 | 20,258 [19,915, 20,501] | 20,244 [19,931, 20,364] | 0.999 |
| insert256 | p99 µs | 31,105 [29,032, 34,603] | 30,253 [28,475, 32,489] | 0.973 | 29,172 [27,705, 33,882] | 29,688 [27,804, 31,244] | 1.018 |
| insert256 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 1] | - | 0 [0, 0] | 0 [0, 2] | - |
| insert256 | longest commit poll µs | 2 [2, 8] | 97 [82, 107] | 49.976 | 2 [2, 11] | 96 [75, 129] | 53.973 |
| insert256 | job cpu ns a write | 4,734 [4,675, 4,796] | 5,144 [5,074, 5,347] | 1.087 | 4,701 [4,421, 4,862] | 5,271 [5,095, 5,389] | 1.121 |
| insert256 | ALU control's longest stretch µs | 99 [79, 109] | 97 [83, 108] | 0.972 | 124 [92, 951] | 105 [89, 771] | 0.844 |
| insert256 | most runs | 0 [0, 0] | 5 [5, 5] | - | 0 [0, 0] | 5 [5, 5] | - |
| rw50 | a second | 3,198 [3,193, 3,202] | 3,197 [3,189, 3,207] | 1.000 | 3,200 [3,195, 3,203] | 3,196 [3,191, 3,203] | 0.999 |
| rw50 | p99 µs | 17,031 [16,974, 17,465] | 16,998 [16,794, 17,089] | 0.998 | 17,080 [16,908, 17,695] | 17,146 [16,843, 17,727] | 1.004 |
| rw50 | get p99 µs | 518 [511, 537] | 551 [545, 577] | 1.063 | 549 [521, 582] | 588 [529, 609] | 1.072 |
| rw50 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | 0 [0, 0] | 0 [0, 0] | - |
| rw50 | longest commit poll µs | 1 [1, 2] | 60 [56, 65] | 41.329 | 2 [1, 2] | 51 [45, 68] | 33.635 |
| rw50 | job cpu ns a write | 4,846 [4,815, 4,875] | 5,805 [5,775, 5,825] | 1.198 | 4,976 [4,872, 5,051] | 5,827 [5,816, 5,876] | 1.171 |
| rw50 | ALU control's longest stretch µs | 105 [101, 112] | 84 [81, 118] | 0.798 | 100 [85, 110] | 88 [74, 94] | 0.880 |
| rw50 | most runs | 0 [0, 0] | 3 [3, 3] | - | 0 [0, 0] | 3 [3, 3] | - |
| update100 | a second | 3,488 [3,475, 3,499] | 3,482 [3,469, 3,484] | 0.998 | 3,460 [3,459, 3,466] | 3,462 [3,458, 3,464] | 1.001 |
| update100 | p99 µs | 13,898 [13,697, 13,959] | 13,828 [13,787, 13,910] | 0.995 | 13,984 [13,951, 14,049] | 13,935 [13,844, 13,959] | 0.996 |
| update100 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | 0 [0, 0] | 0 [0, 0] | - |
| update100 | longest commit poll µs | 0 [0, 0] | 0 [0, 0] | - | 0 [0, 0] | 0 [0, 0] | - |
| update100 | job cpu ns a write | 0 [0, 0] | 0 [0, 0] | - | 0 [0, 0] | 0 [0, 0] | - |
| update100 | ALU control's longest stretch µs | 103 [85, 109] | 98 [84, 113] | 0.949 | 99 [89, 886] | 110 [81, 1,816] | 1.104 |
| update100 | most runs | 0 [0, 0] | 0 [0, 0] | - | 0 [0, 0] | 0 [0, 0] | - |

An entry's index work at apply on titan: 2,372 [2,348, 2,403] ns, the first run's 2,471 [2,433, 2,484].

### titan, the pages leg's archived pages, one in flight

| Layout | Arm | first partitions a second | partitions a second | ratio | first device ms a partition | device ms a partition | first device reads a page | device reads a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| day-major, ssd | covering | 5,742 [4,598, 6,019] | 9,224 [9,063, 9,388] | 1.61 | 0.008 [0.008, 0.008] | 0.006 [0.006, 0.006] | 8.8 [8.7, 8.8] | 6.7 [6.5, 6.7] |
| day-major, ssd | each | 476 [473, 484] | 1,664 [1,624, 1,777] | 3.50 | 0.106 [0.099, 0.110] | 0.029 [0.027, 0.031] | 113.7 [113.1, 114.0] | 113.8 [113.7, 116.0] |
| day-major, ssd | keys-ordered | 31,007 [30,923, 31,119] | 30,431 [29,950, 30,496] | 0.98 | 0.018 [0.018, 0.018] | 0.018 [0.018, 0.019] | 168.3 [167.9, 168.6] | 168.2 [168.1, 168.4] |
| day-major, ssd | keys-placed | 49,509 [48,936, 50,694] | 49,973 [48,775, 50,842] | 1.01 | 0.011 [0.011, 0.011] | 0.011 [0.011, 0.011] | 196.0 [195.9, 196.0] | 195.5 [195.4, 195.5] |
| day-major, mixed | covering | 47,713 [46,696, 49,258] | 624 [535, 1,344] | 0.01 | 0.000 [0.000, 0.000] | 0.003 [0.000, 0.003] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] |
| day-major, mixed | each | 11 [9, 15] | 11 [8, 13] | 1.02 | 5.560 [4.960, 5.855] | 6.686 [5.310, 11.960] | 100.0 [100.0, 100.0] | 100.0 [100.0, 100.0] |
| day-major, mixed | keys-ordered | 503 [487, 633] | 463 [366, 500] | 0.92 | 1.948 [1.542, 2.021] | 2.112 [1.951, 2.664] | 100.0 [100.0, 100.0] | 100.0 [100.0, 100.0] |
| day-major, mixed | keys-placed | 456 [420, 553] | 435 [322, 438] | 0.95 | 2.170 [1.785, 2.348] | 2.266 [2.253, 3.054] | 92.5 [62.5, 101.2] | 95.9 [70.2, 101.1] |
| day-major, disk | covering | 83 [38, 188] | 518 [346, 639] | 6.24 | 0.240 [0.119, 0.665] | 0.078 [0.067, 0.092] | 10.4 [4.8, 20.1] | 4.2 [3.7, 4.4] |
| day-major, disk | each | 12 [10, 14] | 18 [13, 27] | 1.53 | 6.007 [4.937, 6.910] | 6.372 [6.073, 6.970] | 113.4 [105.3, 122.7] | 108.0 [106.8, 110.0] |
| day-major, disk | keys-ordered | 322 [291, 355] | 283 [238, 314] | 0.88 | 3.087 [2.789, 3.404] | 3.523 [3.155, 4.170] | 153.1 [152.1, 156.8] | 153.6 [152.7, 156.6] |
| day-major, disk | keys-placed | 322 [290, 340] | 327 [294, 372] | 1.02 | 3.097 [2.919, 3.428] | 3.040 [2.671, 3.381] | 188.7 [188.4, 189.5] | 188.8 [188.4, 189.1] |
| sensor-major, mixed | covering | 64,014 [61,869, 65,903] | 4,315 [3,104, 4,640] | 0.07 | 0.000 [0.000, 0.015] | 0.000 [0.000, 0.000] | 0.0 [0.0, 1.4] | 0.0 [0.0, 0.0] |
| sensor-major, mixed | each | 72 [22, 90] | 242 [230, 258] | 3.38 | 0.659 [0.591, 39.600] | 0.258 [0.238, 0.276] | 100.0 [100.0, 3,770.4] | 34.6 [34.2, 35.0] |
| sensor-major, mixed | keys-ordered | 2,511 [1,386, 2,767] | 2,513 [2,373, 2,628] | 1.00 | 0.371 [0.335, 0.693] | 0.370 [0.353, 0.393] | 99.3 [99.3, 108.8] | 99.3 [99.2, 99.3] |
| sensor-major, mixed | keys-placed | 1,277 [879, 1,921] | 1,393 [1,308, 2,085] | 1.09 | 0.764 [0.506, 1.116] | 0.698 [0.463, 0.743] | 87.0 [57.4, 100.4] | 91.2 [67.6, 100.3] |

