# M27's first step: the record's tables

From `shoal-spike-scan/results/m27-exit/x21`, by `x21-report.py`, beside the spike's `shoal-spike-scan/results/x21`.

## Writes in process

A cluster of one in process, every write through a tablet group's apply. Medians over the rounds, the range in brackets. Inserts a second; latencies in microseconds.

### europa

#### insert100

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 51,905 [49,657, 52,896] | 542 [537, 558] | 2,205 [2,132, 2,357] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 2 [1, 6] | 8,266 [7,645, 9,162] | 25,109 [23,603, 27,132] | 2,107 [1,978, 2,169] | 4,625 [4,567, 4,817] | - | 0 [0, 0] | 0 [0, 0] | 85 [54, 106] |
| off | 8 | 51,337 [49,708, 51,715] | 542 [535, 550] | 2,420 [2,249, 2,507] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 3 [1, 5] | 8,096 [7,464, 8,287] | 24,630 [23,646, 26,334] | 2,103 [2,043, 2,154] | 4,737 [4,706, 4,916] | - | 0 [0, 0] | 0 [0, 0] | 61 [56, 117] |
| on | 8 | 48,880 [48,162, 49,401] | 559 [553, 566] | 2,599 [2,501, 2,658] | - | 1.00 [1.00, 1.00] | 44 [42, 44] | 7.0 [6.3, 8.5] | 38.3 [38.3, 38.3] | -32.1 [-32.1, -32.1] | 0 [0, 5] | 91 [49, 113] | 7,918 [7,189, 8,187] | 25,803 [24,247, 27,649] | 2,479 [2,363, 2,514] | 4,872 [4,724, 5,025] | 1.10 [1.09, 1.14] | 6 [6, 6] | 1 [1, 1] | 69 [52, 110] |

#### insert256

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 126,003 [117,909, 129,998] | 1,563 [1,517, 1,641] | 11,035 [8,815, 11,633] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 3 [2, 6] | 20,194 [18,739, 21,011] | 30,590 [14,041, 105,719] | 2,224 [2,171, 2,459] | 3,080 [3,002, 3,092] | - | 0 [0, 0] | 0 [0, 0] | 73 [64, 112] |
| off | 8 | 119,865 [107,374, 123,740] | 1,555 [1,493, 1,862] | 11,858 [10,879, 12,239] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 3 [1, 7] | 18,502 [17,419, 19,278] | 13,355 [12,429, 43,803] | 2,217 [2,159, 2,274] | 3,145 [3,066, 3,274] | - | 0 [0, 0] | 0 [0, 0] | 102 [56, 111] |
| on | 8 | 108,746 [106,192, 109,691] | 1,620 [1,596, 1,698] | 13,197 [11,592, 13,844] | - | 1.00 [1.00, 1.00] | 91 [89, 94] | 21.5 [17.2, 24.4] | 38.3 [38.3, 38.3] | -85.9 [-86.0, -85.9] | 5 [2, 10] | 112 [106, 119] | 17,026 [15,836, 17,308] | 12,875 [12,210, 55,272] | 2,540 [2,456, 2,589] | 3,283 [3,233, 3,305] | 1.61 [1.57, 1.69] | 7 [7, 8] | 1 [1, 1] | 100 [59, 106] |

#### rw50

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 37,355 [33,608, 37,737] | 611 [600, 637] | 2,029 [1,522, 2,173] | 530 [444, 591] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 2 [1, 2] | 5,692 [4,620, 5,792] | 23,864 [23,578, 25,973] | 2,025 [1,833, 2,059] | 5,315 [5,231, 5,622] | - | 0 [0, 0] | 0 [0, 0] | 60 [49, 100] |
| off | 4 | 36,923 [36,346, 37,512] | 603 [601, 605] | 2,492 [2,394, 2,568] | 647 [614, 672] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 1 [1, 5] | 5,830 [5,753, 5,983] | 24,938 [23,317, 25,441] | 2,066 [2,028, 2,124] | 5,378 [5,170, 5,450] | - | 0 [0, 0] | 0 [0, 0] | 59 [55, 106] |
| on | 4 | 35,825 [34,866, 36,153] | 622 [621, 637] | 2,353 [2,243, 2,482] | 586 [566, 622] | 1.00 [1.00, 1.00] | 30 [28, 30] | 12.6 [10.9, 15.0] | 38.2 [38.2, 38.3] | -32.1 [-32.1, -32.1] | 1 [0, 3] | 102 [88, 117] | 5,022 [4,754, 5,351] | 26,876 [26,512, 26,909] | 2,237 [2,101, 2,285] | 5,395 [5,238, 5,647] | 1.09 [1.07, 1.14] | 5 [5, 5] | 1 [1, 1] | 59 [56, 65] |

#### update100

| Side | Rounds | updates a second | update p50 | update p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 60,330 [59,098, 60,603] | 502 [500, 508] | 924 [876, 961] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 1 [1, 1] | 846 [802, 901] | 43,160 [39,841, 51,682] | 517 [506, 525] | 1,852 [1,849, 1,980] | - | 0 [0, 0] | 0 [0, 0] | 66 [61, 72] |
| off | 4 | 59,978 [58,989, 60,037] | 502 [501, 506] | 1,002 [982, 1,042] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 1 [1, 1] | 792 [786, 806] | 42,999 [42,468, 43,530] | 454 [447, 480] | 1,911 [1,833, 1,927] | - | 0 [0, 0] | 0 [0, 0] | 70 [69, 72] |
| on | 4 | 58,797 [58,364, 59,168] | 512 [509, 514] | 1,040 [1,017, 1,089] | - | 1.00 [1.00, 1.00] | 7 [7, 7] | 5.0 [4.5, 5.2] | 38.4 [38.4, 38.4] | -7.6 [-7.6, -7.6] | 0 [0, 0] | 49 [45, 51] | 801 [783, 817] | 43,062 [42,321, 44,215] | 513 [507, 520] | 1,884 [1,850, 1,911] | 0.00 [0.00, 0.00] | 3 [3, 3] | 1 [1, 1] | 68 [66, 76] |

### titan

#### insert100

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 3,243 [3,226, 3,248] | 10,629 [10,609, 10,641] | 16,933 [16,777, 17,154] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 2 [1, 12] | 489 [431, 513] | 34,420 [30,742, 35,464] | 2,092 [2,089, 2,253] | 3,115 [2,954, 4,070] | - | 0 [0, 0] | 0 [0, 0] | 99 [79, 121] |
| off | 8 | 3,246 [3,241, 3,253] | 10,621 [10,609, 10,625] | 16,892 [16,794, 17,105] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 1 [1, 2] | 498 [474, 507] | 34,383 [34,231, 34,843] | 2,114 [2,110, 2,121] | 2,962 [2,729, 3,062] | - | 0 [0, 0] | 0 [0, 0] | 97 [76, 114] |
| on | 8 | 3,239 [3,205, 3,242] | 10,482 [10,412, 10,576] | 17,023 [16,941, 17,252] | - | 1.00 [1.00, 1.00] | 2 [2, 2] | 33.3 [29.8, 43.8] | 38.2 [38.2, 38.2] | 0.0 [0.0, 0.0] | 0 [0, 0] | 56 [45, 84] | 484 [468, 492] | 34,717 [34,416, 35,740] | 2,565 [2,551, 2,582] | 3,051 [2,957, 3,101] | 0.00 [0.00, 0.00] | 1 [1, 1] | 1 [1, 1] | 96 [86, 114] |

#### insert256

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 20,068 [19,892, 20,345] | 12,059 [11,633, 12,141] | 32,719 [30,654, 35,684] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 2 [2, 2] | 4,800 [4,724, 4,870] | 43,634 [42,860, 44,138] | 4,720 [4,505, 4,781] | 2,755 [2,699, 2,782] | - | 0 [0, 0] | 0 [0, 0] | 97 [85, 162] |
| off | 8 | 20,085 [19,839, 20,265] | 12,087 [12,034, 12,132] | 31,105 [29,032, 34,603] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 2 [2, 8] | 5,060 [4,980, 5,091] | 42,165 [41,367, 42,843] | 4,734 [4,675, 4,796] | 2,749 [2,714, 2,803] | - | 0 [0, 0] | 0 [0, 0] | 99 [79, 109] |
| on | 8 | 20,195 [19,878, 20,374] | 12,001 [11,903, 12,050] | 30,253 [28,475, 32,489] | - | 1.00 [1.00, 1.00] | 18 [18, 18] | 48.5 [43.6, 52.0] | 38.3 [38.3, 38.3] | -10.7 [-10.8, -10.7] | 0 [0, 1] | 97 [82, 107] | 4,872 [4,770, 4,916] | 42,456 [40,188, 43,506] | 5,144 [5,074, 5,347] | 2,829 [2,774, 2,845] | 0.89 [0.89, 0.89] | 5 [5, 5] | 1 [1, 1] | 97 [83, 108] |

#### rw50

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 3,199 [3,195, 3,202] | 10,166 [10,142, 10,174] | 16,990 [16,826, 17,154] | 495 [488, 530] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 1 [1, 2] | 1,260 [1,249, 1,282] | 26,729 [26,370, 27,641] | 4,976 [4,971, 4,985] | 4,087 [3,860, 4,173] | - | 0 [0, 0] | 0 [0, 0] | 94 [71, 100] |
| off | 4 | 3,198 [3,193, 3,202] | 10,146 [10,125, 10,166] | 17,031 [16,974, 17,465] | 518 [511, 537] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 1 [1, 2] | 1,280 [1,269, 1,282] | 23,221 [22,802, 23,346] | 4,846 [4,815, 4,875] | 4,085 [3,811, 4,181] | - | 0 [0, 0] | 0 [0, 0] | 105 [101, 112] |
| on | 4 | 3,197 [3,189, 3,207] | 9,961 [9,929, 9,986] | 16,998 [16,794, 17,089] | 551 [545, 577] | 1.00 [1.00, 1.00] | 4 [4, 4] | 29.3 [28.7, 32.0] | 38.2 [38.2, 38.2] | -5.2 [-5.2, -5.1] | 0 [0, 0] | 60 [56, 65] | 1,244 [1,222, 1,265] | 25,085 [24,727, 25,456] | 5,805 [5,775, 5,825] | 3,989 [3,882, 4,132] | 0.00 [0.00, 0.00] | 3 [3, 3] | 1 [1, 1] | 84 [81, 118] |

#### update100

| Side | Rounds | updates a second | update p50 | update p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 3,494 [3,469, 3,502] | 9,220 [9,191, 9,265] | 13,963 [13,910, 14,033] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 982 [822, 1,000] | - | 0 [0, 0] | 0 [0, 0] | 84 [80, 114] |
| off | 4 | 3,488 [3,475, 3,499] | 9,224 [9,200, 9,257] | 13,898 [13,697, 13,959] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 764 [745, 765] | - | 0 [0, 0] | 0 [0, 0] | 103 [85, 109] |
| on | 4 | 3,482 [3,469, 3,484] | 9,232 [9,224, 9,290] | 13,828 [13,787, 13,910] | - | 1.00 [1.00, 1.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | -5.2 [-5.3, -5.2] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 925 [794, 1,044] | - | 0 [0, 0] | 0 [0, 0] | 98 [84, 113] |

### Rule 1, judged

- europa insert100 p99: on 2,599 µs against a bound of 2,425 (placed 2,205), past it at the median, ranges disjoint: **missed**; on 1.074 of off, ranges overlapping, and off 1.098 of placed, ranges overlapping
  - the index's part: on 2,599 µs against 2,662 (off 2,420), within it at the median, ranges overlapping: **held**
- europa insert100: the index's longest poll over 8 rounds, 113 µs, against 100 µs or the longer control's longest stretch over them, whichever is longer (150; ALU 110, memory 150): within it by 38 µs: **held**; past 100 µs, 10 of 245,537 index polls and 3 of 884,033 control stretches
  - round by round, against the same run's control: past it in 0 of 8 rounds, the nearest 5 µs under it; polls past 100 µs 0 a run, the ALU control's longest 69 µs [52, 110]
  - polls past 100 µs by the phase of their longest stretch: a commit's pages written 3, a merge chosen and its run file made 6, a merge's pages written 1
- europa insert256: on 108,746 inserts a second, 0.863 of placed's 126,003, past 10% at the median, ranges disjoint: **missed**; on 0.907 of off, ranges overlapping, and off 0.951 of placed, ranges overlapping
  - the index's part: on 108,746 inserts a second, 0.907 of off's 119,865, within 10% at the median, ranges overlapping: **held**
- europa insert256: the index's longest poll over 8 rounds, 119 µs, against 100 µs or the longer control's longest stretch over them, whichever is longer (129; ALU 106, memory 129): within it by 10 µs: **held**; past 100 µs, 44 of 635,761 index polls and 5 of 784,808 control stretches
  - round by round, against the same run's control: past it in 0 of 8 rounds, the nearest 2 µs under it; polls past 100 µs 5 a run, the ALU control's longest 100 µs [59, 106]
  - polls past 100 µs by the phase of their longest stretch: a commit's pages written 7, a commit's maps dropped 2, a merge chosen and its run file made 32, a merge's pages written 3
- europa rw50 p99: on 2,353 µs against a bound of 2,232 (placed 2,029), past it at the median, ranges disjoint: **missed**; on 0.944 of off, ranges overlapping, and off 1.228 of placed, ranges disjoint
  - the index's part: on 2,353 µs against 2,742 (off 2,492), within it at the median, ranges overlapping: **held**
- europa rw50 get p99: on 586 µs against a bound of 630 (placed 530), within it at the median, ranges overlapping: **held**; on 0.906 of off, ranges overlapping, and off 1.222 of placed, ranges disjoint
  - the index's part: on 586 µs against 747 (off 647), within it at the median, ranges overlapping: **held**
- europa rw50: the index's longest poll over 4 rounds, 117 µs, against 100 µs or the longer control's longest stretch over them, whichever is longer (124; ALU 65, memory 124): within it by 6 µs: **held**; past 100 µs, 5 of 84,720 index polls and 0 of 439,529 control stretches
  - round by round, against the same run's control: past it in 0 of 4 rounds, the nearest 6 µs under it; polls past 100 µs 1 a run, the ALU control's longest 59 µs [56, 65]
  - polls past 100 µs by the phase of their longest stretch: a merge chosen and its run file made 5
- europa update100 p99: on 1,040 µs against a bound of 1,024 (placed 924), past it at the median, ranges disjoint: **missed**; on 1.038 of off, ranges overlapping, and off 1.085 of placed, ranges disjoint
  - the index's part: on 1,040 µs against 1,103 (off 1,002), within it at the median, ranges overlapping: **held**
- europa update100: the index's longest poll over 4 rounds, 51 µs, against 100 µs or the longer control's longest stretch over them, whichever is longer (116; ALU 76, memory 116): within it by 65 µs: **held**; past 100 µs, 0 of 12,531 index polls and 0 of 449,297 control stretches
  - round by round, against the same run's control: past it in 0 of 4 rounds, the nearest 49 µs under it; polls past 100 µs 0 a run, the ALU control's longest 68 µs [66, 76]
- titan insert100 p99: on 17,023 µs against a bound of 18,626 (placed 16,933), within it at the median, ranges overlapping: **held**; on 1.008 of off, ranges overlapping, and off 0.998 of placed, ranges overlapping
  - the index's part: on 17,023 µs against 18,581 (off 16,892), within it at the median, ranges overlapping: **held**
- titan insert100: the index's longest poll over 8 rounds, 84 µs, against 100 µs or the longer control's longest stretch over them, whichever is longer (114; ALU 114, memory 93): within it by 30 µs: **held**; past 100 µs, 0 of 11,501 index polls and 3 of 265,460 control stretches
  - round by round, against the same run's control: past it in 0 of 8 rounds, the nearest 16 µs under it; polls past 100 µs 0 a run, the ALU control's longest 96 µs [86, 114]
- titan insert256: on 20,195 inserts a second, 1.006 of placed's 20,068, within 10% at the median, ranges overlapping: **held**; on 1.005 of off, ranges overlapping, and off 1.001 of placed, ranges overlapping
  - the index's part: on 20,195 inserts a second, 1.005 of off's 20,085, within 10% at the median, ranges overlapping: **held**
- titan insert256: the index's longest poll over 8 rounds, 107 µs, against 100 µs or the longer control's longest stretch over them, whichever is longer (128; ALU 108, memory 128): within it by 21 µs: **held**; past 100 µs, 2 of 184,081 index polls and 3 of 378,337 control stretches
  - round by round, against the same run's control: past it in 0 of 8 rounds, the nearest 2 µs under it; polls past 100 µs 0 a run, the ALU control's longest 97 µs [83, 108]
  - polls past 100 µs by the phase of their longest stretch: a merge chosen and its run file made 2
- titan rw50 p99: on 16,998 µs against a bound of 18,689 (placed 16,990), within it at the median, ranges overlapping: **held**; on 0.998 of off, ranges overlapping, and off 1.002 of placed, ranges overlapping
  - the index's part: on 16,998 µs against 18,734 (off 17,031), within it at the median, ranges overlapping: **held**
- titan rw50 get p99: on 551 µs against a bound of 595 (placed 495), within it at the median, ranges disjoint: **missed**; on 1.063 of off, ranges disjoint, and off 1.048 of placed, ranges overlapping
  - the index's part: on 551 µs against 618 (off 518), within it at the median, ranges disjoint: **missed**
- titan rw50: the index's longest poll over 4 rounds, 65 µs, against 100 µs or the longer control's longest stretch over them, whichever is longer (118; ALU 118, memory 109): within it by 53 µs: **held**; past 100 µs, 0 of 11,798 index polls and 1 of 219,293 control stretches
  - round by round, against the same run's control: past it in 0 of 4 rounds, the nearest 35 µs under it; polls past 100 µs 0 a run, the ALU control's longest 84 µs [81, 118]
- titan update100 p99: on 13,828 µs against a bound of 15,360 (placed 13,963), within it at the median, ranges overlapping: **held**; on 0.995 of off, ranges overlapping, and off 0.995 of placed, ranges overlapping
  - the index's part: on 13,828 µs against 15,287 (off 13,898), within it at the median, ranges overlapping: **held**
- titan update100: the index's longest poll over 4 rounds, 0 µs, against 100 µs or the longer control's longest stretch over them, whichever is longer (113; ALU 113, memory 101): within it by 113 µs: **held**; past 100 µs, 0 of 0 index polls and 2 of 220,837 control stretches
  - round by round, against the same run's control: past it in 0 of 4 rounds, the nearest 100 µs under it; polls past 100 µs 0 a run, the ALU control's longest 98 µs [84, 113]

### Against the spike

The indexed side (`on`) of each arm, F162's index beside X21's spike, with each run's `placed` and `off` for scale. Medians over the rounds, the range in brackets.

#### europa

| Arm | Figure | spike placed | spike on | F162 placed | F162 off | F162 on | F162 on against the spike's |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| insert100 | a second | 53,375 [51,871, 54,821] | 50,563 [47,609, 51,738] | 51,905 [49,657, 52,896] | 51,337 [49,708, 51,715] | 48,880 [48,162, 49,401] | 0.967 |
| insert100 | p99 µs | 2,120 [1,907, 2,275] | 2,361 [2,292, 2,468] | 2,205 [2,132, 2,357] | 2,420 [2,249, 2,507] | 2,599 [2,501, 2,658] | 1.101 |
| insert100 | commit polls past 100 µs | 0 [0, 0] | 39 [31, 44] | 0 [0, 0] | 0 [0, 0] | 0 [0, 5] | 0.000 |
| insert100 | longest commit poll µs | 0 [0, 0] | 547 [507, 586] | 2 [1, 6] | 3 [1, 5] | 91 [49, 113] | 0.166 |
| insert100 | job cpu ns a write | 1,922 [1,841, 2,064] | 2,844 [2,684, 2,876] | 2,107 [1,978, 2,169] | 2,103 [2,043, 2,154] | 2,479 [2,363, 2,514] | 0.872 |
| insert100 | rewrites an entry | - | 4.74 [4.37, 4.94] | - | - | 1.10 [1.09, 1.14] | 0.233 |
| insert100 | delta peak MiB | 0.0 [0.0, 0.0] | 11.2 [11.1, 11.3] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | -32.1 [-32.1, -32.1] | -2.865 |
| insert256 | a second | 119,573 [112,424, 127,561] | 109,733 [104,959, 110,629] | 126,003 [117,909, 129,998] | 119,865 [107,374, 123,740] | 108,746 [106,192, 109,691] | 0.991 |
| insert256 | p99 µs | 10,793 [9,216, 11,534] | 12,509 [12,149, 12,747] | 11,035 [8,815, 11,633] | 11,858 [10,879, 12,239] | 13,197 [11,592, 13,844] | 1.055 |
| insert256 | commit polls past 100 µs | 0 [0, 0] | 442 [356, 581] | 0 [0, 0] | 0 [0, 0] | 5 [2, 10] | 0.011 |
| insert256 | longest commit poll µs | 0 [0, 0] | 1,460 [1,347, 1,709] | 3 [2, 6] | 3 [1, 7] | 112 [106, 119] | 0.076 |
| insert256 | job cpu ns a write | 2,514 [2,441, 2,543] | 3,601 [3,520, 3,774] | 2,224 [2,171, 2,459] | 2,217 [2,159, 2,274] | 2,540 [2,456, 2,589] | 0.706 |
| insert256 | rewrites an entry | - | 6.17 [5.75, 6.68] | - | - | 1.61 [1.57, 1.69] | 0.261 |
| insert256 | delta peak MiB | 0.0 [0.0, 0.0] | 12.3 [11.9, 12.9] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | -85.9 [-86.0, -85.9] | -7.000 |
| rw50 | a second | 38,658 [34,852, 39,026] | 37,732 [37,120, 38,488] | 37,355 [33,608, 37,737] | 36,923 [36,346, 37,512] | 35,825 [34,866, 36,153] | 0.949 |
| rw50 | p99 µs | 2,018 [1,787, 2,082] | 2,353 [2,292, 2,490] | 2,029 [1,522, 2,173] | 2,492 [2,394, 2,568] | 2,353 [2,243, 2,482] | 1.000 |
| rw50 | commit polls past 100 µs | 0 [0, 0] | 29 [25, 31] | 0 [0, 0] | 0 [0, 0] | 1 [0, 3] | 0.034 |
| rw50 | longest commit poll µs | 0 [0, 0] | 438 [417, 448] | 2 [1, 2] | 1 [1, 5] | 102 [88, 117] | 0.232 |
| rw50 | job cpu ns a write | 1,864 [1,642, 1,884] | 2,753 [2,711, 2,820] | 2,025 [1,833, 2,059] | 2,066 [2,028, 2,124] | 2,237 [2,101, 2,285] | 0.813 |
| rw50 | rewrites an entry | - | 4.74 [4.74, 4.74] | - | - | 1.09 [1.07, 1.14] | 0.229 |
| rw50 | delta peak MiB | 0.0 [0.0, 0.0] | 10.8 [10.8, 10.9] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | -32.1 [-32.1, -32.1] | -2.959 |
| update100 | a second | 61,685 [61,105, 62,016] | 60,782 [60,649, 61,043] | 60,330 [59,098, 60,603] | 59,978 [58,989, 60,037] | 58,797 [58,364, 59,168] | 0.967 |
| update100 | p99 µs | 949 [931, 975] | 1,014 [1,007, 1,033] | 924 [876, 961] | 1,002 [982, 1,042] | 1,040 [1,017, 1,089] | 1.026 |
| update100 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| update100 | longest commit poll µs | 0 [0, 0] | 63 [55, 70] | 1 [1, 1] | 1 [1, 1] | 49 [45, 51] | 0.777 |
| update100 | job cpu ns a write | 461 [455, 475] | 508 [501, 517] | 517 [506, 525] | 454 [447, 480] | 513 [507, 520] | 1.011 |
| update100 | rewrites an entry | - | 1.14 [1.14, 1.14] | - | - | 0.00 [0.00, 0.00] | 0.000 |
| update100 | delta peak MiB | 0.0 [0.0, 0.0] | 8.2 [8.2, 8.2] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | -7.6 [-7.6, -7.6] | -0.928 |

#### titan

| Arm | Figure | spike placed | spike on | F162 placed | F162 off | F162 on | F162 on against the spike's |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| insert100 | a second | 3,261 [3,257, 3,270] | 3,259 [3,256, 3,266] | 3,243 [3,226, 3,248] | 3,246 [3,241, 3,253] | 3,239 [3,205, 3,242] | 0.994 |
| insert100 | p99 µs | 16,843 [16,720, 16,990] | 16,835 [16,703, 16,892] | 16,933 [16,777, 17,154] | 16,892 [16,794, 17,105] | 17,023 [16,941, 17,252] | 1.011 |
| insert100 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 1] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| insert100 | longest commit poll µs | 0 [0, 0] | 68 [57, 106] | 2 [1, 12] | 1 [1, 2] | 56 [45, 84] | 0.822 |
| insert100 | job cpu ns a write | 2,008 [1,998, 2,024] | 2,632 [2,604, 2,686] | 2,092 [2,089, 2,253] | 2,114 [2,110, 2,121] | 2,565 [2,551, 2,582] | 0.975 |
| insert100 | rewrites an entry | - | 0.00 [0.00, 0.00] | - | - | 0.00 [0.00, 0.00] | - |
| insert100 | delta peak MiB | 0.0 [0.0, 0.0] | 5.8 [5.8, 5.8] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.000 |
| insert256 | a second | 20,181 [19,848, 20,356] | 19,522 [19,066, 19,667] | 20,068 [19,892, 20,345] | 20,085 [19,839, 20,265] | 20,195 [19,878, 20,374] | 1.034 |
| insert256 | p99 µs | 30,736 [29,737, 34,636] | 39,240 [36,012, 42,533] | 32,719 [30,654, 35,684] | 31,105 [29,032, 34,603] | 30,253 [28,475, 32,489] | 0.771 |
| insert256 | commit polls past 100 µs | 0 [0, 0] | 958 [850, 1,246] | 0 [0, 0] | 0 [0, 0] | 0 [0, 1] | 0.000 |
| insert256 | longest commit poll µs | 0 [0, 0] | 540 [368, 754] | 2 [2, 2] | 2 [2, 8] | 97 [82, 107] | 0.180 |
| insert256 | job cpu ns a write | 4,421 [4,092, 4,782] | 6,939 [6,664, 7,302] | 4,720 [4,505, 4,781] | 4,734 [4,675, 4,796] | 5,144 [5,074, 5,347] | 0.741 |
| insert256 | rewrites an entry | - | 3.36 [2.98, 4.52] | - | - | 0.89 [0.89, 0.89] | 0.265 |
| insert256 | delta peak MiB | 0.0 [0.0, 0.0] | 6.5 [6.4, 6.6] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | -10.7 [-10.8, -10.7] | -1.652 |
| rw50 | a second | 3,180 [3,164, 3,187] | 3,162 [3,154, 3,166] | 3,199 [3,195, 3,202] | 3,198 [3,193, 3,202] | 3,197 [3,189, 3,207] | 1.011 |
| rw50 | p99 µs | 17,097 [16,892, 17,203] | 17,457 [17,154, 18,858] | 16,990 [16,826, 17,154] | 17,031 [16,974, 17,465] | 16,998 [16,794, 17,089] | 0.974 |
| rw50 | commit polls past 100 µs | 0 [0, 0] | 98 [85, 108] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0.000 |
| rw50 | longest commit poll µs | 0 [0, 0] | 328 [193, 408] | 1 [1, 2] | 1 [1, 2] | 60 [56, 65] | 0.184 |
| rw50 | job cpu ns a write | 5,469 [5,454, 5,486] | 7,395 [7,341, 7,977] | 4,976 [4,971, 4,985] | 4,846 [4,815, 4,875] | 5,805 [5,775, 5,825] | 0.785 |
| rw50 | rewrites an entry | - | 2.50 [2.50, 2.50] | - | - | 0.00 [0.00, 0.00] | 0.000 |
| rw50 | delta peak MiB | 0.0 [0.0, 0.0] | 5.7 [5.7, 5.7] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | -5.2 [-5.2, -5.1] | -0.916 |
| update100 | a second | 3,503 [3,492, 3,517] | 3,509 [3,498, 3,512] | 3,494 [3,469, 3,502] | 3,488 [3,475, 3,499] | 3,482 [3,469, 3,484] | 0.992 |
| update100 | p99 µs | 13,930 [13,746, 13,959] | 13,881 [13,795, 13,918] | 13,963 [13,910, 14,033] | 13,898 [13,697, 13,959] | 13,828 [13,787, 13,910] | 0.996 |
| update100 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| update100 | longest commit poll µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| update100 | job cpu ns a write | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| update100 | rewrites an entry | - | - | - | - | - | - |
| update100 | delta peak MiB | 0.0 [0.0, 0.0] | 6.8 [6.8, 6.8] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | -5.2 [-5.3, -5.2] | -0.767 |

## An entry's cost at apply

insert100 with each apply's index work timed (two clock reads an entry, so these arms are not the writes legs' figures). The probe looks each insert's encoding up in memory alone.

| Host | Side | Rounds | ns an entry | probes absent | found | would read a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| europa | on | 4 | 1,197 [1,168, 1,212] | - | - | - |
| titan | on | 4 | 2,471 [2,433, 2,484] | - | - | - |

## Ordered pages in process

Pages of 100 days of a sensor, its partitions archived after two restarts, or resident before them. Device time a partition is the whole device's busy milliseconds over the partitions read, and the paced rate what the product's share of 75 ms a second would let through at it.

### europa

#### day-major, ssd

| State | Arm | In flight | Rounds | pages a second | partitions a second | page p50 µs | page p99 µs | device reads a partition | device ms a partition | paced partitions a second | index pages a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | covering | 1 | 4 | 3,287.0 [2,642.1, 3,473.5] | 328,700 [264,210, 347,348] | 276 [250, 399] | 523 [483, 571] | 0.07 [0.06, 0.09] | 0.001 [0.000, 0.001] | 136,111 [93,714, 157,292] | 0.0 [0.0, 0.0] |
| resident | covering | 16 | 4 | 4,015.1 [2,628.5, 4,502.7] | 401,510 [262,854, 450,272] | 1,397 [1,289, 2,451] | 33,997 [33,473, 66,322] | 0.06 [0.06, 0.10] | 0.000 [0.000, 0.001] | 158,691 [129,537, 188,025] | 0.0 [0.0, 0.0] |
| resident | keys-ordered | 1 | 4 | 6,554.9 [5,651.4, 6,856.3] | 655,485 [565,142, 685,632] | 142 [135, 146] | 238 [232, 251] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.000] | 2,677,500 [2,677,500, 2,677,500] | 0.0 [0.0, 0.0] |
| archived | covering | 1 | 4 | 322.5 [211.8, 428.7] | 32,255 [21,182, 42,869] | 2,634 [1,994, 4,944] | 6,961 [5,710, 8,413] | 0.07 [0.06, 0.10] | 0.001 [0.001, 0.001] | 120,194 [77,886, 135,680] | 0.0 [0.0, 0.0] |
| archived | covering | 16 | 4 | 318.8 [213.3, 427.7] | 31,878 [21,330, 42,771] | 22,553 [16,957, 34,275] | 659,685 [527,434, 803,734] | 0.07 [0.06, 0.10] | 0.001 [0.001, 0.001] | 131,054 [86,090, 142,434] | 0.0 [0.0, 0.0] |
| archived | each | 1 | 4 | 26.6 [26.0, 26.9] | 2,659 [2,604, 2,693] | 36,618 [35,291, 37,782] | 66,519 [65,503, 69,403] | 1.11 [1.10, 1.14] | 0.009 [0.008, 0.009] | 8,318 [8,134, 9,455] | 0.0 [0.0, 0.0] |
| archived | each | 16 | 4 | 24.5 [23.8, 24.9] | 2,445 [2,380, 2,494] | 323,748 [318,767, 325,321] | 4,105,175 [3,537,895, 5,377,098] | 1.11 [1.10, 1.14] | 0.011 [0.010, 0.011] | 7,046 [6,784, 7,635] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 1 | 4 | 856.0 [845.0, 863.7] | 85,596 [84,502, 86,365] | 1,004 [1,003, 1,024] | 1,850 [1,674, 2,259] | 1.65 [1.65, 1.66] | 0.004 [0.004, 0.004] | 18,230 [16,866, 19,544] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 16 | 4 | 2,639.7 [2,423.2, 2,660.2] | 263,972 [242,325, 266,023] | 5,372 [5,247, 5,485] | 14,594 [13,689, 55,575] | 1.65 [1.64, 1.65] | 0.003 [0.003, 0.003] | 25,290 [24,734, 26,444] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 1 | 4 | 1,720.6 [1,696.1, 1,725.9] | 172,064 [169,614, 172,588] | 577 [575, 583] | 654 [652, 682] | 1.89 [1.89, 1.89] | 0.003 [0.003, 0.003] | 23,804 [22,983, 24,176] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 16 | 4 | 2,703.5 [2,687.5, 2,706.8] | 270,350 [268,754, 270,679] | 5,706 [5,632, 5,734] | 8,663 [8,454, 8,946] | 1.89 [1.89, 1.89] | 0.003 [0.003, 0.003] | 25,178 [24,734, 26,576] | 0.0 [0.0, 0.0] |

#### day-major, mixed

| State | Arm | In flight | Rounds | pages a second | partitions a second | page p50 µs | page p99 µs | device reads a partition | device ms a partition | paced partitions a second | index pages a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | covering | 1 | 4 | 2,465.6 [2,335.2, 2,616.3] | 246,558 [233,523, 261,629] | 388 [376, 399] | 729 [646, 794] | 0.00 [0.00, 0.00] | 0.004 [0.004, 0.004] | 19,221 [18,210, 20,425] | 0.0 [0.0, 0.0] |
| resident | covering | 16 | 4 | 9,347.1 [9,098.6, 9,570.2] | 934,712 [909,860, 957,019] | 1,083 [896, 1,106] | 16,118 [15,696, 16,531] | 0.00 [0.00, 0.00] | 0.001 [0.001, 0.001] | 74,524 [72,247, 75,749] | 0.0 [0.0, 0.0] |
| resident | keys-ordered | 1 | 4 | 7,044.5 [5,365.5, 7,225.8] | 704,449 [536,551, 722,581] | 135 [126, 137] | 260 [234, 315] | 0.00 [0.00, 0.00] | 0.001 [0.001, 0.002] | 54,783 [42,840, 56,073] | 0.0 [0.0, 0.0] |
| archived | covering | 1 | 4 | 2,901.7 [2,714.8, 2,950.1] | 290,170 [271,478, 295,010] | 338 [329, 362] | 591 [502, 672] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.000] | 16,288,800 [13,380,938, 20,114,318] | 0.0 [0.0, 0.0] |
| archived | covering | 16 | 4 | 3,183.6 [2,953.4, 3,256.9] | 318,360 [295,343, 325,690] | 1,695 [1,634, 2,284] | 35,013 [34,767, 63,930] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.000] | 22,117,841 [22,117,841, 22,117,841] | 0.0 [0.0, 0.0] |
| archived | each | 1 | 4 | 0.1 [0.1, 0.1] | 13 [9, 15] | 6,394,216 [6,186,598, 7,214,203] | 11,454,644 [8,178,893, 14,361,297] | 1.00 [1.00, 1.01] | 5.402 [5.143, 5.433] | 14 [14, 15] | 0.0 [0.0, 0.0] |
| archived | each | 16 | 4 | 0.1 [0.1, 0.1] | 11 [10, 12] | 31,759,270 [0, 67,813,507] | 33,638,318 [0, 67,847,062] | 1.00 [1.00, 1.00] | 10.137 [8.466, 11.503] | 7 [7, 9] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 1 | 4 | 4.0 [3.8, 4.4] | 398 [384, 439] | 247,071 [212,599, 250,216] | 360,710 [308,281, 722,469] | 1.00 [1.00, 1.00] | 2.503 [2.264, 2.588] | 30 [29, 33] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 16 | 4 | 4.0 [3.8, 4.3] | 398 [377, 434] | 3,733,979 [3,093,299, 3,823,108] | 10,464,788 [6,765,412, 12,650,021] | 1.00 [1.00, 1.00] | 2.510 [2.297, 2.646] | 30 [28, 33] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 1 | 4 | 3.2 [3.2, 3.4] | 323 [319, 345] | 303,825 [284,688, 313,000] | 522,322 [382,206, 580,911] | 1.02 [1.01, 1.02] | 3.081 [2.890, 3.124] | 24 [24, 26] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 16 | 4 | 3.7 [3.6, 3.9] | 373 [361, 395] | 4,214,227 [3,932,160, 4,328,522] | 6,689,915 [6,153,044, 7,180,648] | 1.00 [1.00, 1.00] | 2.678 [2.530, 2.764] | 28 [27, 30] | 0.0 [0.0, 0.0] |

#### day-major, disk

| State | Arm | In flight | Rounds | pages a second | partitions a second | page p50 µs | page p99 µs | device reads a partition | device ms a partition | paced partitions a second | index pages a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | covering | 1 | 4 | 207.7 [143.0, 356.2] | 20,766 [14,298, 35,617] | 1,647 [1,293, 3,197] | 28,017 [17,465, 44,270] | 0.05 [0.04, 0.06] | 0.048 [0.025, 0.067] | 1,662 [1,121, 2,977] | 0.0 [0.0, 0.0] |
| resident | covering | 16 | 4 | 710.5 [502.6, 965.7] | 71,049 [50,258, 96,573] | 6,005 [3,537, 6,779] | 274,203 [260,833, 513,278] | 0.05 [0.04, 0.05] | 0.012 [0.008, 0.016] | 6,475 [4,638, 9,270] | 0.0 [0.0, 0.0] |
| resident | keys-ordered | 1 | 4 | 7,245.5 [7,129.4, 7,329.2] | 724,550 [712,936, 732,918] | 136 [136, 138] | 228 [205, 244] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.001] | 53,531 [53,531, 53,531] | 0.0 [0.0, 0.0] |
| archived | covering | 1 | 4 | 1.2 [1.1, 1.9] | 123 [111, 189] | 759,169 [495,452, 860,357] | 1,331,692 [1,090,519, 1,428,161] | 0.07 [0.05, 0.08] | 0.310 [0.276, 0.412] | 245 [182, 272] | 0.0 [0.0, 0.0] |
| archived | covering | 16 | 4 | 1.4 [1.2, 1.8] | 143 [116, 184] | 7,056,916 [5,549,064, 8,585,740] | 27,917,287 [26,642,219, 30,802,969] | 0.06 [0.05, 0.07] | 0.167 [0.127, 0.203] | 463 [369, 589] | 0.0 [0.0, 0.0] |
| archived | each | 1 | 4 | 0.1 [0.1, 0.2] | 14 [14, 16] | 6,939,476 [5,746,196, 7,511,998] | 9,579,790 [7,491,027, 9,747,562] | 1.08 [1.07, 1.11] | 5.338 [4.577, 5.495] | 14 [14, 16] | 0.0 [0.0, 0.0] |
| archived | each | 16 | 4 | 0.1 [0.1, 0.1] | 12 [10, 14] | 63,468,208 [0, 68,383,932] | 66,420,998 [0, 68,383,932] | 1.13 [1.11, 1.16] | 7.559 [7.399, 8.401] | 10 [9, 10] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 1 | 4 | 3.5 [3.4, 3.6] | 352 [339, 361] | 276,300 [263,062, 282,067] | 560,726 [476,578, 578,814] | 1.57 [1.56, 1.58] | 2.826 [2.755, 2.937] | 27 [26, 27] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 16 | 4 | 3.4 [3.1, 3.7] | 342 [312, 368] | 4,005,560 [3,139,437, 4,655,677] | 10,523,509 [9,319,743, 11,458,839] | 1.54 [1.54, 1.55] | 2.914 [2.709, 3.198] | 26 [23, 28] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 1 | 4 | 2.8 [2.5, 2.9] | 278 [253, 287] | 356,123 [336,593, 391,119] | 663,486 [606,077, 763,888] | 1.78 [1.78, 1.79] | 3.579 [3.457, 3.932] | 21 [19, 22] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 16 | 4 | 3.5 [3.4, 3.8] | 349 [341, 379] | 4,525,654 [4,294,967, 4,592,763] | 7,121,928 [6,463,422, 7,793,017] | 1.70 [1.69, 1.71] | 2.859 [2.629, 2.925] | 26 [26, 29] | 0.0 [0.0, 0.0] |

#### sensor-major, mixed

| State | Arm | In flight | Rounds | pages a second | partitions a second | page p50 µs | page p99 µs | device reads a partition | device ms a partition | paced partitions a second | index pages a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | covering | 1 | 4 | 3,769.2 [3,759.1, 3,800.7] | 376,916 [375,909, 380,073] | 250 [248, 253] | 497 [430, 528] | 0.00 [0.00, 0.00] | 0.003 [0.003, 0.003] | 29,495 [29,096, 29,679] | 0.0 [0.0, 0.0] |
| resident | covering | 16 | 4 | 15,563.0 [14,229.9, 16,774.1] | 1,556,298 [1,422,993, 1,677,409] | 634 [631, 653] | 7,555 [7,037, 8,225] | 0.00 [0.00, 0.00] | 0.001 [0.001, 0.001] | 122,502 [112,173, 133,214] | 0.0 [0.0, 0.0] |
| resident | keys-ordered | 1 | 4 | 7,047.5 [6,795.5, 8,325.0] | 704,747 [679,546, 832,500] | 129 [117, 132] | 304 [207, 646] | 0.00 [0.00, 0.00] | 0.001 [0.001, 0.001] | 55,855 [52,500, 63,373] | 0.0 [0.0, 0.0] |
| archived | covering | 1 | 4 | 3,456.9 [3,094.5, 3,855.2] | 345,687 [309,455, 385,520] | 272 [236, 308] | 482 [451, 566] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.000] | 18,634,067 [17,022,750, 20,245,385] | 0.0 [0.0, 0.0] |
| archived | covering | 16 | 4 | 4,331.0 [3,661.5, 5,189.2] | 433,103 [366,152, 518,916] | 1,337 [1,262, 1,478] | 33,571 [33,030, 34,144] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.000] | 20,004,423 [19,028,162, 23,567,411] | 0.0 [0.0, 0.0] |
| archived | each | 1 | 4 | 0.9 [0.7, 1.1] | 89 [68, 112] | 1,115,423 [780,141, 1,212,154] | 2,095,055 [1,702,887, 2,740,978] | 1.00 [1.00, 1.00] | 0.742 [0.677, 0.914] | 101 [82, 111] | 0.0 [0.0, 0.0] |
| archived | each | 16 | 4 | 1.2 [1.0, 1.5] | 124 [99, 149] | 7,916,749 [7,214,203, 11,752,440] | 26,206,011 [23,991,419, 28,823,257] | 1.00 [1.00, 1.00] | 0.308 [0.275, 0.363] | 243 [207, 273] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 1 | 4 | 45.4 [41.9, 51.2] | 4,542 [4,189, 5,124] | 21,275 [19,464, 22,872] | 51,954 [47,186, 57,049] | 0.99 [0.99, 1.00] | 0.210 [0.184, 0.227] | 357 [331, 407] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 16 | 4 | 36.6 [36.2, 41.0] | 3,655 [3,617, 4,103] | 348,389 [310,903, 409,993] | 1,197,474 [1,171,259, 1,265,631] | 1.00 [1.00, 1.00] | 0.270 [0.241, 0.273] | 278 [274, 312] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 1 | 4 | 7.2 [6.9, 9.0] | 720 [686, 896] | 136,315 [109,314, 144,966] | 188,482 [180,748, 232,784] | 1.01 [1.01, 1.01] | 1.381 [1.108, 1.450] | 54 [52, 68] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 16 | 4 | 6.4 [6.0, 7.9] | 639 [597, 794] | 2,436,891 [2,022,703, 2,589,983] | 3,866,100 [3,141,534, 4,164,944] | 1.00 [1.00, 1.00] | 1.559 [1.254, 1.668] | 48 [45, 60] | 0.0 [0.0, 0.0] |

### titan

#### day-major, ssd

| State | Arm | In flight | Rounds | pages a second | partitions a second | page p50 µs | page p99 µs | device reads a partition | device ms a partition | paced partitions a second | index pages a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | covering | 1 | 4 | 140.4 [130.6, 163.6] | 14,040 [13,062, 16,360] | 7,287 [5,685, 7,819] | 8,851 [8,200, 9,650] | 0.46 [0.40, 0.48] | 0.036 [0.032, 0.039] | 2,114 [1,928, 2,336] | 0.0 [0.0, 0.0] |
| resident | covering | 16 | 4 | 439.6 [412.6, 486.1] | 43,959 [41,257, 48,614] | 9,576 [8,385, 10,052] | 648,937 [522,977, 773,325] | 0.45 [0.40, 0.48] | 0.012 [0.011, 0.013] | 6,160 [5,727, 6,785] | 0.0 [0.0, 0.0] |
| resident | keys-ordered | 1 | 4 | 3,270.7 [3,218.6, 3,401.6] | 327,067 [321,856, 340,156] | 293 [288, 299] | 473 [465, 509] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.001] | 86,371 [86,371, 86,371] | 0.0 [0.0, 0.0] |
| archived | covering | 1 | 4 | 9.8 [9.4, 13.1] | 982 [939, 1,314] | 102,924 [64,651, 114,033] | 121,012 [112,067, 133,300] | 0.45 [0.38, 0.48] | 0.040 [0.033, 0.042] | 1,901 [1,794, 2,291] | 0.0 [0.0, 0.0] |
| archived | covering | 16 | 4 | 9.7 [8.0, 12.6] | 968 [800, 1,262] | 473,956 [351,535, 542,114] | 11,664,359 [8,459,911, 13,832,815] | 0.45 [0.39, 0.48] | 0.041 [0.034, 0.046] | 1,827 [1,644, 2,203] | 0.0 [0.0, 0.0] |
| archived | each | 1 | 4 | 3.3 [3.2, 3.6] | 328 [325, 360] | 302,645 [277,610, 308,281] | 465,043 [417,333, 633,340] | 1.50 [1.45, 1.63] | 0.146 [0.132, 0.157] | 515 [477, 570] | 0.0 [0.0, 0.0] |
| archived | each | 16 | 4 | 3.4 [3.2, 3.4] | 340 [325, 343] | 1,273,496 [1,244,660, 1,317,011] | 23,588,766 [23,051,895, 23,655,875] | 1.52 [1.47, 1.55] | 0.138 [0.127, 0.144] | 545 [520, 590] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 1 | 4 | 310.6 [308.5, 311.8] | 31,063 [30,854, 31,180] | 3,204 [3,197, 3,213] | 4,868 [4,592, 4,973] | 1.68 [1.68, 1.69] | 0.018 [0.018, 0.019] | 4,068 [4,051, 4,182] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 16 | 4 | 622.8 [613.5, 624.0] | 62,275 [61,355, 62,403] | 25,633 [25,428, 26,231] | 48,185 [47,907, 49,185] | 1.68 [1.68, 1.69] | 0.012 [0.012, 0.012] | 6,182 [6,089, 6,360] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 1 | 4 | 503.9 [491.4, 506.6] | 50,385 [49,145, 50,663] | 1,951 [1,935, 1,983] | 2,383 [2,353, 2,695] | 1.96 [1.96, 1.96] | 0.011 [0.011, 0.011] | 6,787 [6,640, 6,848] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 16 | 4 | 630.8 [629.7, 638.5] | 63,084 [62,969, 63,854] | 24,822 [24,609, 24,887] | 37,962 [35,717, 38,076] | 1.95 [1.95, 1.95] | 0.010 [0.009, 0.010] | 7,739 [7,694, 7,981] | 0.0 [0.0, 0.0] |

#### day-major, mixed

| State | Arm | In flight | Rounds | pages a second | partitions a second | page p50 µs | page p99 µs | device reads a partition | device ms a partition | paced partitions a second | index pages a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | covering | 1 | 4 | 427.8 [373.2, 568.3] | 42,778 [37,324, 56,832] | 1,877 [1,620, 2,154] | 9,425 [5,616, 10,772] | 0.00 [0.00, 0.00] | 0.022 [0.017, 0.025] | 3,421 [2,964, 4,490] | 0.0 [0.0, 0.0] |
| resident | covering | 16 | 4 | 1,048.1 [965.4, 1,296.2] | 104,809 [96,544, 129,623] | 4,516 [3,983, 4,825] | 209,322 [139,592, 269,222] | 0.00 [0.00, 0.00] | 0.009 [0.007, 0.010] | 8,377 [7,722, 10,511] | 0.0 [0.0, 0.0] |
| resident | keys-ordered | 1 | 4 | 3,043.0 [1,649.0, 3,298.6] | 304,303 [164,902, 329,860] | 293 [284, 333] | 884 [610, 2,968] | 0.00 [0.00, 0.00] | 0.003 [0.003, 0.006] | 24,103 [13,371, 26,642] | 0.0 [0.0, 0.0] |
| archived | covering | 1 | 4 | 477.1 [467.0, 492.6] | 47,713 [46,696, 49,258] | 1,897 [1,838, 2,026] | 3,158 [3,121, 3,224] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.000] | 1,915,024 [1,707,321, 2,122,727] | 0.0 [0.0, 0.0] |
| archived | covering | 16 | 4 | 1,333.0 [1,277.3, 1,365.7] | 133,302 [127,725, 136,570] | 2,597 [2,527, 2,648] | 136,053 [135,397, 136,839] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.000] | 7,551,346 [5,509,286, 7,668,333] | 0.0 [0.0, 0.0] |
| archived | each | 1 | 4 | 0.1 [0.1, 0.1] | 11 [9, 15] | 7,992,246 [5,687,476, 10,670,309] | 11,140,071 [9,512,681, 12,574,523] | 1.00 [1.00, 1.00] | 5.560 [4.960, 5.855] | 13 [13, 15] | 0.0 [0.0, 0.0] |
| archived | each | 16 | 4 | 0.1 [0.1, 0.1] | 10 [9, 11] | 53,921,972 [43,419,435, 65,095,598] | 62,142,808 [48,687,481, 65,364,034] | 1.00 [1.00, 1.01] | 8.670 [7.939, 9.869] | 9 [8, 9] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 1 | 4 | 5.0 [4.9, 6.3] | 503 [487, 633] | 187,105 [155,451, 204,341] | 301,335 [188,482, 344,719] | 1.00 [1.00, 1.00] | 1.948 [1.542, 2.021] | 38 [37, 49] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 16 | 4 | 4.8 [4.3, 5.8] | 477 [427, 584] | 3,314,549 [2,671,772, 3,680,502] | 5,492,441 [4,387,242, 7,411,335] | 1.00 [1.00, 1.00] | 2.088 [1.701, 2.331] | 36 [32, 44] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 1 | 4 | 4.6 [4.2, 5.5] | 456 [420, 553] | 208,863 [174,326, 229,376] | 438,043 [321,913, 476,316] | 0.93 [0.63, 1.01] | 2.170 [1.785, 2.348] | 35 [32, 42] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 16 | 4 | 5.5 [5.0, 8.1] | 549 [498, 808] | 2,882,535 [1,912,603, 3,229,614] | 4,126,147 [3,735,028, 4,777,312] | 0.92 [0.62, 1.00] | 1.817 [1.228, 1.994] | 41 [38, 61] | 0.0 [0.0, 0.0] |

#### day-major, disk

| State | Arm | In flight | Rounds | pages a second | partitions a second | page p50 µs | page p99 µs | device reads a partition | device ms a partition | paced partitions a second | index pages a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | covering | 1 | 4 | 252.9 [5.4, 526.8] | 25,287 [544, 52,679] | 3,700 [1,858, 155,058] | 11,665 [3,838, 587,203] | 0.09 [0.04, 0.28] | 0.030 [0.012, 1.755] | 2,520 [43, 6,095] | 0.0 [0.0, 0.0] |
| resident | covering | 16 | 4 | 493.5 [234.0, 1,072.9] | 49,351 [23,396, 107,294] | 7,406 [3,985, 12,526] | 646,971 [146,276, 1,278,214] | 0.09 [0.04, 0.14] | 0.015 [0.007, 0.034] | 4,877 [2,189, 11,392] | 0.0 [0.0, 0.0] |
| resident | keys-ordered | 1 | 4 | 3,118.8 [3,098.4, 3,180.1] | 311,883 [309,840, 318,006] | 315 [307, 318] | 493 [487, 583] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.003] | 24,471 [24,471, 24,471] | 0.0 [0.0, 0.0] |
| archived | covering | 1 | 4 | 0.8 [0.4, 1.9] | 83 [38, 188] | 1,292,370 [449,053, 2,340,422] | 1,706,557 [898,105, 3,896,508] | 0.10 [0.05, 0.20] | 0.240 [0.119, 0.665] | 314 [113, 629] | 0.0 [0.0, 0.0] |
| archived | covering | 16 | 4 | 0.9 [0.4, 1.6] | 94 [38, 157] | 9,359,589 [6,664,749, 24,729,616] | 34,468,790 [23,957,864, 63,250,104] | 0.09 [0.05, 0.21] | 0.117 [0.081, 0.256] | 640 [293, 930] | 0.0 [0.0, 0.0] |
| archived | each | 1 | 4 | 0.1 [0.1, 0.1] | 12 [10, 14] | 8,793,358 [7,444,890, 11,442,061] | 9,852,420 [7,868,514, 13,144,949] | 1.13 [1.05, 1.23] | 6.007 [4.937, 6.910] | 13 [11, 15] | 0.0 [0.0, 0.0] |
| archived | each | 16 | 4 | 0.1 [0.1, 0.1] | 11 [9, 12] | 43,251,663 [25,685,918, 47,076,868] | 56,606,327 [55,566,139, 67,947,725] | 1.14 [1.08, 1.26] | 7.117 [5.168, 8.753] | 11 [9, 15] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 1 | 4 | 3.2 [2.9, 3.6] | 322 [291, 355] | 324,665 [304,349, 365,691] | 462,553 [382,730, 571,474] | 1.53 [1.52, 1.57] | 3.087 [2.789, 3.404] | 24 [22, 27] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 16 | 4 | 3.5 [3.1, 4.0] | 351 [310, 402] | 4,390,388 [3,862,954, 5,133,828] | 7,161,774 [6,878,659, 9,655,288] | 1.50 [1.48, 1.51] | 2.863 [2.476, 3.218] | 26 [23, 30] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 1 | 4 | 3.2 [2.9, 3.4] | 322 [290, 340] | 303,956 [282,853, 339,214] | 645,136 [525,861, 673,186] | 1.89 [1.88, 1.89] | 3.097 [2.919, 3.428] | 24 [22, 26] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 16 | 4 | 3.5 [3.1, 3.9] | 354 [311, 389] | 4,305,453 [3,951,034, 4,869,587] | 6,853,493 [6,421,479, 7,495,221] | 1.84 [1.84, 1.84] | 2.844 [2.560, 3.204] | 27 [23, 29] | 0.0 [0.0, 0.0] |

#### sensor-major, mixed

| State | Arm | In flight | Rounds | pages a second | partitions a second | page p50 µs | page p99 µs | device reads a partition | device ms a partition | paced partitions a second | index pages a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| resident | covering | 1 | 4 | 405.2 [398.9, 484.7] | 40,518 [39,888, 48,474] | 1,978 [1,937, 2,044] | 9,871 [5,489, 10,535] | 0.00 [0.00, 0.00] | 0.023 [0.020, 0.023] | 3,225 [3,200, 3,826] | 0.0 [0.0, 0.0] |
| resident | covering | 16 | 4 | 1,079.1 [906.6, 1,302.1] | 107,911 [90,663, 130,207] | 4,846 [4,534, 5,644] | 146,866 [141,033, 269,484] | 0.00 [0.00, 0.00] | 0.009 [0.007, 0.010] | 8,641 [7,294, 10,513] | 0.0 [0.0, 0.0] |
| resident | keys-ordered | 1 | 4 | 3,287.1 [3,040.7, 3,499.3] | 328,705 [304,073, 349,931] | 274 [265, 281] | 1,027 [614, 1,648] | 0.00 [0.00, 0.00] | 0.003 [0.003, 0.003] | 25,553 [24,013, 28,037] | 0.0 [0.0, 0.0] |
| archived | covering | 1 | 4 | 640.1 [618.7, 659.0] | 64,014 [61,869, 65,903] | 1,565 [1,552, 1,648] | 2,295 [2,019, 2,413] | 0.00 [0.00, 0.01] | 0.000 [0.000, 0.015] | 2,561,504 [4,942, 2,928,409] | 0.0 [0.0, 0.0] |
| archived | covering | 16 | 4 | 1,944.3 [1,873.8, 2,056.7] | 194,433 [187,384, 205,672] | 2,304 [2,023, 2,398] | 69,599 [68,682, 74,121] | 0.00 [0.00, 0.00] | 0.000 [0.000, 0.005] | 5,388,602 [14,641, 11,306,538] | 0.0 [0.0, 0.0] |
| archived | each | 1 | 4 | 0.7 [0.2, 0.9] | 72 [22, 90] | 1,427,636 [932,184, 4,613,734] | 2,518,680 [1,815,085, 5,737,808] | 1.00 [1.00, 37.70] | 0.659 [0.591, 39.600] | 114 [2, 127] | 0.0 [0.0, 0.0] |
| archived | each | 16 | 4 | 0.7 [0.2, 0.8] | 72 [23, 82] | 15,233,712 [7,826,571, 50,532,975] | 38,839,255 [34,225,521, 67,880,616] | 1.00 [1.00, 35.34] | 0.588 [0.453, 36.338] | 128 [2, 166] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 1 | 4 | 25.1 [13.9, 27.7] | 2,511 [1,386, 2,767] | 39,485 [34,669, 73,466] | 60,277 [54,362, 131,596] | 0.99 [0.99, 1.09] | 0.371 [0.335, 0.693] | 202 [108, 224] | 0.0 [0.0, 0.0] |
| archived | keys-ordered | 16 | 4 | 32.6 [29.4, 35.8] | 3,258 [2,936, 3,578] | 485,491 [451,150, 547,881] | 924,058 [837,288, 982,516] | 1.00 [1.00, 1.00] | 0.299 [0.271, 0.332] | 251 [226, 277] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 1 | 4 | 12.8 [8.8, 19.2] | 1,277 [879, 1,921] | 77,922 [65,700, 111,411] | 145,883 [117,637, 278,135] | 0.87 [0.57, 1.00] | 0.764 [0.506, 1.116] | 98 [67, 148] | 0.0 [0.0, 0.0] |
| archived | keys-placed | 16 | 4 | 14.5 [13.0, 22.7] | 1,450 [1,296, 2,269] | 1,082,393 [737,149, 1,312,817] | 1,664,614 [1,459,618, 1,973,420] | 0.80 [0.57, 1.00] | 0.678 [0.434, 0.763] | 111 [98, 173] | 0.0 [0.0, 0.0] |

### Rule 2, judged

- europa day-major mixed each@1: 13 partitions a second: slow, rule 2 met
- europa day-major disk each@1: 14 partitions a second: slow, rule 2 met
- titan day-major mixed each@1: 11 partitions a second: slow, rule 2 met
- titan day-major disk each@1: 12 partitions a second: slow, rule 2 met

