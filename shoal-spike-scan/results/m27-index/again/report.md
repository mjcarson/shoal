# M27's first step: the record's tables

From `shoal-spike-scan/results/m27-index/again/x21`, by `x21-report.py`, beside the spike's `shoal-spike-scan/results/x21`.

## Writes in process

A cluster of one in process, every write through a tablet group's apply. Medians over the rounds, the range in brackets. Inserts a second; latencies in microseconds.

### europa

#### insert100

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 52,690 [51,460, 54,515] | 533 [528, 541] | 2,111 [2,000, 2,271] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 8,380 [7,369, 8,808] | 12,941 [12,450, 14,087] | 1,876 [1,760, 2,037] | 4,719 [4,408, 4,864] | - | 0 [0, 0] | 0 [0, 0] | 68 [60, 107] |
| off | 8 | 52,333 [51,458, 53,403] | 533 [525, 538] | 2,299 [2,163, 2,392] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 8,040 [7,247, 8,332] | 12,026 [11,854, 12,962] | 1,889 [1,830, 1,916] | 4,721 [4,537, 4,772] | - | 0 [0, 0] | 0 [0, 0] | 62 [55, 101] |
| on | 8 | 52,210 [49,629, 52,666] | 539 [532, 551] | 2,335 [2,279, 2,372] | - | 1.00 [1.00, 1.00] | 46 [44, 46] | 8.5 [7.3, 10.9] | 38.3 [38.3, 38.3] | 10.5 [10.3, 10.5] | 0 [0, 2] | 94 [46, 109] | 7,807 [7,505, 8,211] | 12,028 [11,472, 12,835] | 2,080 [2,051, 2,161] | 4,745 [4,668, 4,900] | 1.04 [0.96, 1.09] | 6 [6, 6] | 1 [1, 1] | 77 [56, 105] |
| probe | 8 | 51,661 [50,869, 52,352] | 543 [538, 549] | 2,357 [2,261, 2,435] | - | 1.00 [1.00, 1.00] | 46 [44, 46] | 7.9 [7.3, 9.9] | 38.3 [38.3, 38.3] | 10.5 [10.3, 10.5] | 0 [0, 2] | 77 [46, 114] | 7,996 [7,201, 8,438] | 12,248 [11,759, 13,175] | 2,124 [2,068, 2,181] | 4,788 [4,690, 4,845] | 1.06 [1.04, 1.09] | 6 [6, 6] | 1 [1, 1] | 72 [57, 105] |

#### insert256

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 117,126 [108,353, 129,769] | 1,522 [1,496, 1,792] | 11,620 [8,286, 12,190] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 19,126 [17,427, 20,273] | 88,059 [73,268, 128,229] | 2,637 [2,447, 2,687] | 3,149 [3,006, 3,258] | - | 0 [0, 0] | 0 [0, 0] | 102 [63, 372] |
| off | 8 | 114,424 [108,414, 116,043] | 1,537 [1,487, 1,657] | 12,464 [11,125, 13,091] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 17,188 [16,295, 17,616] | 83,771 [78,876, 92,846] | 2,578 [2,486, 2,646] | 3,130 [3,049, 3,189] | - | 0 [0, 0] | 0 [0, 0] | 89 [64, 110] |
| on | 8 | 109,578 [107,741, 114,166] | 1,619 [1,517, 1,672] | 12,636 [12,190, 12,952] | - | 1.00 [1.00, 1.00] | 93 [91, 96] | 27.8 [25.4, 29.4] | 38.3 [38.3, 38.3] | 14.4 [13.2, 14.6] | 2 [0, 7] | 113 [99, 450] | 17,288 [15,768, 17,408] | 79,373 [73,086, 89,981] | 2,893 [2,827, 2,948] | 3,289 [3,237, 3,349] | 1.89 [1.59, 2.33] | 8 [8, 8] | 1 [1, 1] | 109 [66, 120] |
| probe | 8 | 108,391 [103,822, 110,284] | 1,638 [1,573, 1,766] | 12,665 [11,002, 13,058] | - | 1.00 [1.00, 1.00] | 92 [88, 93] | 28.0 [25.5, 31.1] | 38.3 [38.3, 38.3] | 13.9 [13.5, 14.6] | 3 [1, 8] | 112 [107, 247] | 16,940 [15,409, 17,392] | 78,332 [67,990, 82,423] | 2,878 [2,703, 2,994] | 3,245 [3,202, 3,313] | 1.89 [1.60, 2.43] | 8 [7, 8] | 1 [1, 1] | 92 [62, 110] |

#### rw50

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 37,329 [34,916, 39,241] | 599 [584, 620] | 2,011 [1,879, 2,249] | 524 [453, 590] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 5,588 [4,359, 6,040] | 12,748 [12,494, 13,119] | 1,858 [1,616, 1,909] | 5,430 [5,348, 5,641] | - | 0 [0, 0] | 0 [0, 0] | 60 [56, 102] |
| off | 4 | 37,968 [37,480, 38,578] | 592 [591, 593] | 2,353 [2,138, 2,443] | 603 [539, 649] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 5,852 [5,584, 5,984] | 12,048 [11,855, 12,346] | 1,824 [1,785, 1,854] | 5,372 [5,286, 5,425] | - | 0 [0, 0] | 0 [0, 0] | 100 [68, 106] |
| on | 4 | 37,608 [36,111, 38,005] | 601 [595, 613] | 2,414 [2,382, 2,513] | 626 [604, 636] | 1.00 [1.00, 1.00] | 32 [31, 32] | 13.8 [13.0, 14.1] | 38.3 [38.2, 38.3] | 10.1 [10.1, 10.2] | 0 [0, 1] | 95 [50, 115] | 5,735 [5,574, 5,892] | 11,887 [11,539, 12,011] | 2,041 [2,027, 2,075] | 5,398 [5,375, 5,573] | 1.00 [1.00, 1.03] | 5 [5, 5] | 1 [1, 1] | 64 [57, 115] |
| probe | 4 | 35,670 [34,787, 37,875] | 617 [600, 629] | 2,360 [1,904, 2,558] | 591 [537, 665] | 1.00 [1.00, 1.00] | 29 [28, 32] | 15.4 [12.2, 23.2] | 38.2 [38.2, 38.3] | 10.1 [10.0, 10.3] | 0 [0, 0] | 91 [43, 95] | 5,042 [4,572, 5,819] | 11,539 [11,480, 12,028] | 1,937 [1,797, 2,048] | 5,611 [5,233, 5,705] | 1.11 [1.00, 1.14] | 5 [5, 5] | 1 [1, 1] | 89 [59, 112] |

#### update100

| Side | Rounds | updates a second | update p50 | update p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 60,931 [60,418, 62,232] | 494 [492, 497] | 930 [818, 1,001] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 914 [869, 943] | 38,689 [37,982, 42,270] | 472 [464, 478] | 1,925 [1,844, 1,943] | - | 0 [0, 0] | 0 [0, 0] | 65 [61, 66] |
| off | 4 | 61,074 [59,448, 61,414] | 493 [491, 509] | 967 [961, 996] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 877 [836, 969] | 37,868 [37,421, 39,314] | 433 [405, 447] | 1,876 [1,850, 1,971] | - | 0 [0, 0] | 0 [0, 0] | 67 [60, 68] |
| on | 4 | 59,103 [58,336, 60,582] | 508 [501, 513] | 1,004 [938, 1,044] | - | 1.00 [1.00, 1.00] | 7 [7, 8] | 6.1 [4.9, 8.1] | 38.4 [38.4, 38.4] | 7.9 [7.9, 7.9] | 0 [0, 0] | 26 [25, 29] | 796 [759, 867] | 38,325 [37,108, 39,506] | 422 [408, 480] | 1,977 [1,875, 2,045] | 0.00 [0.00, 0.00] | 3 [3, 3] | 1 [1, 1] | 72 [67, 92] |
| probe | 4 | 60,106 [59,696, 60,788] | 502 [499, 504] | 968 [937, 992] | - | 1.00 [1.00, 1.00] | 7 [7, 7] | 5.9 [5.3, 6.7] | 38.4 [38.4, 38.4] | 7.9 [7.9, 7.9] | 0 [0, 0] | 44 [25, 44] | 782 [778, 798] | 37,583 [37,197, 39,307] | 414 [408, 438] | 1,864 [1,822, 1,899] | 0.00 [0.00, 0.00] | 3 [3, 3] | 1 [1, 1] | 66 [60, 71] |

### titan

#### insert100

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 3,262 [3,245, 3,273] | 10,596 [10,576, 10,625] | 16,818 [16,712, 16,941] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 556 [524, 569] | 30,842 [30,272, 32,455] | 2,000 [1,990, 2,019] | 3,070 [2,746, 3,892] | - | 0 [0, 0] | 0 [0, 0] | 93 [79, 122] |
| off | 8 | 3,259 [3,255, 3,263] | 10,600 [10,584, 10,617] | 16,794 [16,736, 16,908] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 553 [529, 568] | 34,027 [33,476, 37,788] | 2,081 [2,066, 2,274] | 3,005 [2,882, 3,079] | - | 0 [0, 0] | 0 [0, 0] | 90 [74, 104] |
| on | 8 | 3,260 [3,257, 3,261] | 10,609 [10,592, 10,617] | 16,851 [16,744, 16,892] | - | 1.00 [1.00, 1.00] | 2 [2, 2] | 27.2 [23.6, 29.8] | 38.2 [38.2, 38.2] | 5.4 [5.4, 5.4] | 0 [0, 0] | 46 [33, 82] | 556 [539, 573] | 34,290 [33,974, 35,522] | 2,192 [2,179, 2,202] | 3,051 [2,950, 3,108] | 0.00 [0.00, 0.00] | 1 [1, 1] | 1 [1, 1] | 94 [78, 119] |
| probe | 8 | 3,260 [3,255, 3,268] | 10,600 [10,600, 10,609] | 16,781 [16,687, 16,941] | - | 1.00 [1.00, 1.00] | 2 [2, 2] | 27.1 [24.4, 30.2] | 38.2 [38.2, 38.2] | 5.4 [5.4, 5.4] | 0 [0, 0] | 41 [33, 66] | 550 [542, 563] | 34,009 [31,595, 34,917] | 2,186 [2,175, 2,204] | 3,005 [2,795, 3,067] | 0.00 [0.00, 0.00] | 1 [1, 1] | 1 [1, 1] | 82 [78, 96] |

#### insert256

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 20,096 [19,825, 20,216] | 12,136 [12,034, 12,190] | 30,826 [29,688, 33,374] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 4,746 [4,644, 4,910] | 30,188 [29,671, 30,693] | 4,331 [4,302, 4,532] | 2,753 [2,740, 2,783] | - | 0 [0, 0] | 0 [0, 0] | 105 [81, 128] |
| off | 8 | 20,320 [19,941, 20,554] | 12,059 [11,903, 12,288] | 29,876 [28,164, 32,096] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 5,142 [4,806, 5,201] | 30,236 [28,465, 31,316] | 4,527 [4,260, 4,686] | 2,712 [2,590, 2,777] | - | 0 [0, 0] | 0 [0, 0] | 105 [90, 139] |
| on | 8 | 20,009 [19,894, 20,138] | 12,128 [11,936, 12,190] | 32,178 [31,015, 34,636] | - | 1.00 [1.00, 1.00] | 18 [17, 18] | 57.3 [53.0, 65.2] | 38.3 [38.3, 38.3] | 6.5 [6.2, 6.7] | 0 [0, 2] | 88 [77, 107] | 4,916 [4,622, 5,223] | 32,458 [31,713, 38,366] | 4,894 [4,570, 5,266] | 2,798 [2,674, 2,895] | 0.89 [0.89, 0.94] | 5 [5, 5] | 1 [1, 1] | 102 [93, 203] |
| probe | 8 | 19,798 [19,758, 19,960] | 12,239 [12,034, 12,272] | 33,300 [30,884, 36,536] | - | 1.00 [1.00, 1.00] | 18 [17, 18] | 60.7 [47.0, 72.8] | 38.3 [38.3, 38.3] | 6.4 [6.2, 6.6] | 0 [0, 0] | 81 [63, 92] | 4,982 [4,561, 5,144] | 32,027 [30,239, 33,841] | 5,073 [4,573, 5,239] | 2,855 [2,696, 2,878] | 0.89 [0.89, 0.94] | 5 [5, 5] | 1 [1, 1] | 109 [93, 112] |

#### rw50

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 3,155 [3,143, 3,173] | 10,203 [10,183, 10,215] | 17,015 [16,876, 17,023] | 547 [540, 556] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 1,282 [1,268, 1,293] | 33,473 [33,237, 37,619] | 5,405 [5,402, 5,452] | 3,960 [3,910, 4,221] | - | 0 [0, 0] | 0 [0, 0] | 97 [80, 119] |
| off | 4 | 3,166 [3,162, 3,182] | 10,154 [10,125, 10,183] | 17,080 [16,925, 17,449] | 537 [528, 577] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 1,298 [1,275, 1,306] | 29,200 [27,666, 30,448] | 5,167 [5,154, 5,225] | 3,873 [3,840, 3,927] | - | 0 [0, 0] | 0 [0, 0] | 118 [80, 494] |
| on | 4 | 3,155 [3,140, 3,155] | 10,203 [10,183, 10,215] | 17,302 [16,876, 18,825] | 572 [547, 594] | 1.00 [1.00, 1.00] | 4 [4, 4] | 30.1 [28.9, 31.1] | 38.2 [38.2, 38.2] | 5.5 [5.3, 5.6] | 0 [0, 0] | 41 [38, 50] | 1,308 [1,286, 1,318] | 31,816 [30,472, 33,423] | 5,514 [5,494, 5,543] | 4,013 [3,923, 4,206] | 0.00 [0.00, 0.00] | 3 [3, 3] | 1 [1, 1] | 105 [82, 649] |
| probe | 4 | 3,165 [3,162, 3,176] | 10,158 [10,158, 10,199] | 16,908 [16,761, 17,089] | 585 [567, 594] | 1.00 [1.00, 1.00] | 4 [4, 4] | 29.9 [28.1, 42.1] | 38.2 [38.2, 38.2] | 5.5 [5.4, 5.5] | 0 [0, 0] | 46 [43, 51] | 1,300 [1,289, 1,320] | 30,039 [29,256, 30,397] | 5,482 [5,449, 5,528] | 3,992 [3,899, 4,155] | 0.00 [0.00, 0.00] | 3 [3, 3] | 1 [1, 1] | 96 [87, 110] |

#### update100

| Side | Rounds | updates a second | update p50 | update p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 3,492 [3,487, 3,503] | 9,196 [9,175, 9,216] | 13,898 [13,804, 13,959] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 847 [763, 988] | - | 0 [0, 0] | 0 [0, 0] | 106 [83, 141] |
| off | 4 | 3,495 [3,493, 3,499] | 9,183 [9,167, 9,208] | 13,894 [13,820, 14,008] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 825 [775, 837] | - | 0 [0, 0] | 0 [0, 0] | 87 [80, 93] |
| on | 4 | 3,493 [3,488, 3,499] | 9,200 [9,167, 9,208] | 13,820 [13,779, 13,877] | - | 1.00 [1.00, 1.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 6.5 [6.5, 6.7] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 822 [772, 845] | - | 0 [0, 0] | 0 [0, 0] | 108 [98, 113] |
| probe | 4 | 3,487 [3,482, 3,511] | 9,196 [9,159, 9,216] | 13,853 [13,820, 13,926] | - | 1.00 [1.00, 1.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 6.5 [6.4, 6.6] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 799 [760, 937] | - | 0 [0, 0] | 0 [0, 0] | 99 [85, 105] |

### Rule 1, judged

- europa insert100 p99: on 2,335 µs against a bound of 2,322 (placed 2,111), past it at the median, ranges disjoint: **missed**; on 1.016 of off, ranges overlapping, and off 1.089 of placed, ranges overlapping
  - the index's part: on 2,335 µs against 2,529 (off 2,299), within it at the median, ranges overlapping: **held**
- europa insert100: the index's longest poll over 8 rounds, 109 µs, against 100 µs or the control's longest stretch over them, whichever is longer (105): past it by 4 µs: **missed**; past 100 µs, 5 of 124,796 index polls and 4 of 887,436 control stretches
  - round by round, against the same run's control: past it in 3 of 8 rounds (round 1 106 µs against 100, round 2 106 µs against 100, round 7 109 µs against 100); polls past 100 µs 0 a run, the control's longest 77 µs [56, 105]
- europa insert256: on 109,578 inserts a second, 0.936 of placed's 117,126, within 10% at the median, ranges overlapping: **held**; on 0.958 of off, ranges overlapping, and off 0.977 of placed, ranges overlapping
  - the index's part: on 109,578 inserts a second, 0.958 of off's 114,424, within 10% at the median, ranges overlapping: **held**
- europa insert256: the index's longest poll over 8 rounds, 450 µs, against 100 µs or the control's longest stretch over them, whichever is longer (120): past it by 330 µs: **missed**; past 100 µs, 24 of 427,225 index polls and 9 of 776,510 control stretches
  - round by round, against the same run's control: past it in 5 of 8 rounds (round 3 297 µs against 108, round 4 265 µs against 113, round 5 450 µs against 120, round 7 117 µs against 100, round 8 102 µs against 100); polls past 100 µs 2 a run, the control's longest 109 µs [66, 120]
- europa rw50 p99: on 2,414 µs against a bound of 2,212 (placed 2,011), past it at the median, ranges disjoint: **missed**; on 1.026 of off, ranges overlapping, and off 1.170 of placed, ranges overlapping
  - the index's part: on 2,414 µs against 2,588 (off 2,353), within it at the median, ranges overlapping: **held**
- europa rw50 get p99: on 626 µs against a bound of 624 (placed 524), past it at the median, ranges disjoint: **missed**; on 1.038 of off, ranges overlapping, and off 1.152 of placed, ranges overlapping
  - the index's part: on 626 µs against 703 (off 603), within it at the median, ranges overlapping: **held**
- europa rw50: the index's longest poll over 4 rounds, 115 µs, against 100 µs or the control's longest stretch over them, whichever is longer (115): within it by 0 µs: **held**; past 100 µs, 2 of 43,705 index polls and 2 of 440,372 control stretches
  - round by round, against the same run's control: past it in 2 of 4 rounds (round 2 115 µs against 100, round 4 107 µs against 100); polls past 100 µs 0 a run, the control's longest 64 µs [57, 115]
- europa update100 p99: on 1,004 µs against a bound of 1,030 (placed 930), within it at the median, ranges overlapping: **held**; on 1.038 of off, ranges overlapping, and off 1.040 of placed, ranges overlapping
  - the index's part: on 1,004 µs against 1,067 (off 967), within it at the median, ranges overlapping: **held**
- europa update100: the index's longest poll over 4 rounds, 29 µs, against 100 µs or the control's longest stretch over them, whichever is longer (100): within it by 71 µs: **held**; past 100 µs, 0 of 2,745 index polls and 0 of 449,926 control stretches
  - round by round, against the same run's control: past it in 0 of 4 rounds, the nearest 71 µs under it; polls past 100 µs 0 a run, the control's longest 72 µs [67, 92]
- titan insert100 p99: on 16,851 µs against a bound of 18,500 (placed 16,818), within it at the median, ranges overlapping: **held**; on 1.003 of off, ranges overlapping, and off 0.999 of placed, ranges overlapping
  - the index's part: on 16,851 µs against 18,473 (off 16,794), within it at the median, ranges overlapping: **held**
- titan insert100: the index's longest poll over 8 rounds, 82 µs, against 100 µs or the control's longest stretch over them, whichever is longer (119): within it by 37 µs: **held**; past 100 µs, 0 of 3,766 index polls and 5 of 268,825 control stretches
  - round by round, against the same run's control: past it in 0 of 8 rounds, the nearest 20 µs under it; polls past 100 µs 0 a run, the control's longest 94 µs [78, 119]
- titan insert256: on 20,009 inserts a second, 0.996 of placed's 20,096, within 10% at the median, ranges overlapping: **held**; on 0.985 of off, ranges overlapping, and off 1.011 of placed, ranges overlapping
  - the index's part: on 20,009 inserts a second, 0.985 of off's 20,320, within 10% at the median, ranges overlapping: **held**
- titan insert256: the index's longest poll over 8 rounds, 107 µs, against 100 µs or the control's longest stretch over them, whichever is longer (203): within it by 96 µs: **held**; past 100 µs, 2 of 99,710 index polls and 8 of 372,577 control stretches
  - round by round, against the same run's control: past it in 1 of 8 rounds (round 7 107 µs against 103); polls past 100 µs 0 a run, the control's longest 102 µs [93, 203]
- titan rw50 p99: on 17,302 µs against a bound of 18,716 (placed 17,015), within it at the median, ranges overlapping: **held**; on 1.013 of off, ranges overlapping, and off 1.004 of placed, ranges overlapping
  - the index's part: on 17,302 µs against 18,788 (off 17,080), within it at the median, ranges overlapping: **held**
- titan rw50 get p99: on 572 µs against a bound of 647 (placed 547), within it at the median, ranges overlapping: **held**; on 1.064 of off, ranges overlapping, and off 0.983 of placed, ranges overlapping
  - the index's part: on 572 µs against 637 (off 537), within it at the median, ranges overlapping: **held**
- titan rw50: the index's longest poll over 4 rounds, 50 µs, against 100 µs or the control's longest stretch over them, whichever is longer (649): within it by 599 µs: **held**; past 100 µs, 0 of 3,692 index polls and 14 of 217,166 control stretches
  - round by round, against the same run's control: past it in 0 of 4 rounds, the nearest 50 µs under it; polls past 100 µs 0 a run, the control's longest 105 µs [82, 649]
- titan update100 p99: on 13,820 µs against a bound of 15,287 (placed 13,898), within it at the median, ranges overlapping: **held**; on 0.995 of off, ranges overlapping, and off 1.000 of placed, ranges overlapping
  - the index's part: on 13,820 µs against 15,283 (off 13,894), within it at the median, ranges overlapping: **held**
- titan update100: the index's longest poll over 4 rounds, 0 µs, against 100 µs or the control's longest stretch over them, whichever is longer (113): within it by 113 µs: **held**; past 100 µs, 0 of 0 index polls and 3 of 221,110 control stretches
  - round by round, against the same run's control: past it in 0 of 4 rounds, the nearest 100 µs under it; polls past 100 µs 0 a run, the control's longest 108 µs [98, 113]

### Against the spike

The indexed side (`on`) of each arm, F162's index beside X21's spike, with each run's `placed` and `off` for scale. Medians over the rounds, the range in brackets.

#### europa

| Arm | Figure | spike placed | spike on | F162 placed | F162 off | F162 on | F162 on against the spike's |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| insert100 | a second | 53,375 [51,871, 54,821] | 50,563 [47,609, 51,738] | 52,690 [51,460, 54,515] | 52,333 [51,458, 53,403] | 52,210 [49,629, 52,666] | 1.033 |
| insert100 | p99 µs | 2,120 [1,907, 2,275] | 2,361 [2,292, 2,468] | 2,111 [2,000, 2,271] | 2,299 [2,163, 2,392] | 2,335 [2,279, 2,372] | 0.989 |
| insert100 | commit polls past 100 µs | 0 [0, 0] | 39 [31, 44] | 0 [0, 0] | 0 [0, 0] | 0 [0, 2] | 0.000 |
| insert100 | longest commit poll µs | 0 [0, 0] | 547 [507, 586] | 0 [0, 0] | 0 [0, 0] | 94 [46, 109] | 0.172 |
| insert100 | job cpu ns a write | 1,922 [1,841, 2,064] | 2,844 [2,684, 2,876] | 1,876 [1,760, 2,037] | 1,889 [1,830, 1,916] | 2,080 [2,051, 2,161] | 0.731 |
| insert100 | rewrites an entry | - | 4.74 [4.37, 4.94] | - | - | 1.04 [0.96, 1.09] | 0.220 |
| insert100 | delta peak MiB | 0.0 [0.0, 0.0] | 11.2 [11.1, 11.3] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 10.5 [10.3, 10.5] | 0.934 |
| insert256 | a second | 119,573 [112,424, 127,561] | 109,733 [104,959, 110,629] | 117,126 [108,353, 129,769] | 114,424 [108,414, 116,043] | 109,578 [107,741, 114,166] | 0.999 |
| insert256 | p99 µs | 10,793 [9,216, 11,534] | 12,509 [12,149, 12,747] | 11,620 [8,286, 12,190] | 12,464 [11,125, 13,091] | 12,636 [12,190, 12,952] | 1.010 |
| insert256 | commit polls past 100 µs | 0 [0, 0] | 442 [356, 581] | 0 [0, 0] | 0 [0, 0] | 2 [0, 7] | 0.006 |
| insert256 | longest commit poll µs | 0 [0, 0] | 1,460 [1,347, 1,709] | 0 [0, 0] | 0 [0, 0] | 113 [99, 450] | 0.077 |
| insert256 | job cpu ns a write | 2,514 [2,441, 2,543] | 3,601 [3,520, 3,774] | 2,637 [2,447, 2,687] | 2,578 [2,486, 2,646] | 2,893 [2,827, 2,948] | 0.803 |
| insert256 | rewrites an entry | - | 6.17 [5.75, 6.68] | - | - | 1.89 [1.59, 2.33] | 0.307 |
| insert256 | delta peak MiB | 0.0 [0.0, 0.0] | 12.3 [11.9, 12.9] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 14.4 [13.2, 14.6] | 1.174 |
| rw50 | a second | 38,658 [34,852, 39,026] | 37,732 [37,120, 38,488] | 37,329 [34,916, 39,241] | 37,968 [37,480, 38,578] | 37,608 [36,111, 38,005] | 0.997 |
| rw50 | p99 µs | 2,018 [1,787, 2,082] | 2,353 [2,292, 2,490] | 2,011 [1,879, 2,249] | 2,353 [2,138, 2,443] | 2,414 [2,382, 2,513] | 1.026 |
| rw50 | commit polls past 100 µs | 0 [0, 0] | 29 [25, 31] | 0 [0, 0] | 0 [0, 0] | 0 [0, 1] | 0.017 |
| rw50 | longest commit poll µs | 0 [0, 0] | 438 [417, 448] | 0 [0, 0] | 0 [0, 0] | 95 [50, 115] | 0.218 |
| rw50 | job cpu ns a write | 1,864 [1,642, 1,884] | 2,753 [2,711, 2,820] | 1,858 [1,616, 1,909] | 1,824 [1,785, 1,854] | 2,041 [2,027, 2,075] | 0.741 |
| rw50 | rewrites an entry | - | 4.74 [4.74, 4.74] | - | - | 1.00 [1.00, 1.03] | 0.211 |
| rw50 | delta peak MiB | 0.0 [0.0, 0.0] | 10.8 [10.8, 10.9] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 10.1 [10.1, 10.2] | 0.932 |
| update100 | a second | 61,685 [61,105, 62,016] | 60,782 [60,649, 61,043] | 60,931 [60,418, 62,232] | 61,074 [59,448, 61,414] | 59,103 [58,336, 60,582] | 0.972 |
| update100 | p99 µs | 949 [931, 975] | 1,014 [1,007, 1,033] | 930 [818, 1,001] | 967 [961, 996] | 1,004 [938, 1,044] | 0.990 |
| update100 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| update100 | longest commit poll µs | 0 [0, 0] | 63 [55, 70] | 0 [0, 0] | 0 [0, 0] | 26 [25, 29] | 0.417 |
| update100 | job cpu ns a write | 461 [455, 475] | 508 [501, 517] | 472 [464, 478] | 433 [405, 447] | 422 [408, 480] | 0.830 |
| update100 | rewrites an entry | - | 1.14 [1.14, 1.14] | - | - | 0.00 [0.00, 0.00] | 0.000 |
| update100 | delta peak MiB | 0.0 [0.0, 0.0] | 8.2 [8.2, 8.2] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 7.9 [7.9, 7.9] | 0.960 |

#### titan

| Arm | Figure | spike placed | spike on | F162 placed | F162 off | F162 on | F162 on against the spike's |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| insert100 | a second | 3,261 [3,257, 3,270] | 3,259 [3,256, 3,266] | 3,262 [3,245, 3,273] | 3,259 [3,255, 3,263] | 3,260 [3,257, 3,261] | 1.000 |
| insert100 | p99 µs | 16,843 [16,720, 16,990] | 16,835 [16,703, 16,892] | 16,818 [16,712, 16,941] | 16,794 [16,736, 16,908] | 16,851 [16,744, 16,892] | 1.001 |
| insert100 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 1] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| insert100 | longest commit poll µs | 0 [0, 0] | 68 [57, 106] | 0 [0, 0] | 0 [0, 0] | 46 [33, 82] | 0.678 |
| insert100 | job cpu ns a write | 2,008 [1,998, 2,024] | 2,632 [2,604, 2,686] | 2,000 [1,990, 2,019] | 2,081 [2,066, 2,274] | 2,192 [2,179, 2,202] | 0.833 |
| insert100 | rewrites an entry | - | 0.00 [0.00, 0.00] | - | - | 0.00 [0.00, 0.00] | - |
| insert100 | delta peak MiB | 0.0 [0.0, 0.0] | 5.8 [5.8, 5.8] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 5.4 [5.4, 5.4] | 0.930 |
| insert256 | a second | 20,181 [19,848, 20,356] | 19,522 [19,066, 19,667] | 20,096 [19,825, 20,216] | 20,320 [19,941, 20,554] | 20,009 [19,894, 20,138] | 1.025 |
| insert256 | p99 µs | 30,736 [29,737, 34,636] | 39,240 [36,012, 42,533] | 30,826 [29,688, 33,374] | 29,876 [28,164, 32,096] | 32,178 [31,015, 34,636] | 0.820 |
| insert256 | commit polls past 100 µs | 0 [0, 0] | 958 [850, 1,246] | 0 [0, 0] | 0 [0, 0] | 0 [0, 2] | 0.000 |
| insert256 | longest commit poll µs | 0 [0, 0] | 540 [368, 754] | 0 [0, 0] | 0 [0, 0] | 88 [77, 107] | 0.163 |
| insert256 | job cpu ns a write | 4,421 [4,092, 4,782] | 6,939 [6,664, 7,302] | 4,331 [4,302, 4,532] | 4,527 [4,260, 4,686] | 4,894 [4,570, 5,266] | 0.705 |
| insert256 | rewrites an entry | - | 3.36 [2.98, 4.52] | - | - | 0.89 [0.89, 0.94] | 0.265 |
| insert256 | delta peak MiB | 0.0 [0.0, 0.0] | 6.5 [6.4, 6.6] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 6.5 [6.2, 6.7] | 0.994 |
| rw50 | a second | 3,180 [3,164, 3,187] | 3,162 [3,154, 3,166] | 3,155 [3,143, 3,173] | 3,166 [3,162, 3,182] | 3,155 [3,140, 3,155] | 0.998 |
| rw50 | p99 µs | 17,097 [16,892, 17,203] | 17,457 [17,154, 18,858] | 17,015 [16,876, 17,023] | 17,080 [16,925, 17,449] | 17,302 [16,876, 18,825] | 0.991 |
| rw50 | commit polls past 100 µs | 0 [0, 0] | 98 [85, 108] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0.000 |
| rw50 | longest commit poll µs | 0 [0, 0] | 328 [193, 408] | 0 [0, 0] | 0 [0, 0] | 41 [38, 50] | 0.127 |
| rw50 | job cpu ns a write | 5,469 [5,454, 5,486] | 7,395 [7,341, 7,977] | 5,405 [5,402, 5,452] | 5,167 [5,154, 5,225] | 5,514 [5,494, 5,543] | 0.746 |
| rw50 | rewrites an entry | - | 2.50 [2.50, 2.50] | - | - | 0.00 [0.00, 0.00] | 0.000 |
| rw50 | delta peak MiB | 0.0 [0.0, 0.0] | 5.7 [5.7, 5.7] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 5.5 [5.3, 5.6] | 0.964 |
| update100 | a second | 3,503 [3,492, 3,517] | 3,509 [3,498, 3,512] | 3,492 [3,487, 3,503] | 3,495 [3,493, 3,499] | 3,493 [3,488, 3,499] | 0.995 |
| update100 | p99 µs | 13,930 [13,746, 13,959] | 13,881 [13,795, 13,918] | 13,898 [13,804, 13,959] | 13,894 [13,820, 14,008] | 13,820 [13,779, 13,877] | 0.996 |
| update100 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| update100 | longest commit poll µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| update100 | job cpu ns a write | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| update100 | rewrites an entry | - | - | - | - | - | - |
| update100 | delta peak MiB | 0.0 [0.0, 0.0] | 6.8 [6.8, 6.8] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 6.5 [6.5, 6.7] | 0.965 |

## An entry's cost at apply

insert100 with each apply's index work timed (two clock reads an entry, so these arms are not the writes legs' figures). The probe looks each insert's encoding up in memory alone.

| Host | Side | Rounds | ns an entry | probes absent | found | would read a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: |

## Ordered pages in process

Pages of 100 days of a sensor, its partitions archived after two restarts, or resident before them. Device time a partition is the whole device's busy milliseconds over the partitions read, and the paced rate what the product's share of 75 ms a second would let through at it.

### europa

### titan

