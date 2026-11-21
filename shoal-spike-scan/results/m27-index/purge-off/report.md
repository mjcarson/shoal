# M27's first step: the record's tables

From `shoal-spike-scan/results/m27-index/purge-off/x21`, by `x21-report.py`, beside the spike's `shoal-spike-scan/results/x21`.

## Writes in process

A cluster of one in process, every write through a tablet group's apply. Medians over the rounds, the range in brackets. Inserts a second; latencies in microseconds.

### europa

#### insert100

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 53,661 [52,535, 55,137] | 529 [522, 536] | 2,092 [1,972, 2,167] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 8,058 [7,350, 8,754] | 12,060 [11,463, 106,956] | 1,850 [1,728, 1,941] | 4,602 [4,339, 4,780] | - | 0 [0, 0] | 0 [0, 0] | 63 [56, 114] |
| off | 8 | 53,512 [52,648, 53,861] | 524 [522, 530] | 2,217 [2,128, 2,314] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 8,118 [7,775, 8,322] | 11,590 [10,855, 52,581] | 1,835 [1,787, 1,965] | 4,583 [4,542, 4,726] | - | 0 [0, 0] | 0 [0, 0] | 64 [57, 106] |
| on | 8 | 51,503 [50,910, 52,845] | 540 [534, 546] | 2,348 [2,218, 2,415] | - | 1.00 [1.00, 1.00] | 46 [44, 48] | 7.7 [6.4, 9.1] | 38.3 [38.3, 38.3] | 10.5 [10.3, 10.5] | 1 [0, 1] | 106 [51, 114] | 7,942 [7,777, 8,407] | 11,545 [11,002, 45,898] | 2,122 [2,074, 2,157] | 4,783 [4,613, 4,858] | 1.04 [0.94, 1.09] | 6 [6, 6] | 1 [1, 1] | 62 [55, 104] |
| probe | 8 | 51,380 [50,894, 52,225] | 539 [538, 545] | 2,371 [2,294, 2,462] | - | 1.00 [1.00, 1.00] | 45 [44, 46] | 8.2 [6.9, 11.0] | 38.3 [38.3, 38.3] | 10.5 [10.3, 10.5] | 0 [0, 1] | 98 [80, 115] | 8,040 [7,814, 8,162] | 11,647 [11,252, 18,369] | 2,101 [2,047, 2,152] | 4,764 [4,612, 4,906] | 1.07 [1.04, 1.09] | 6 [6, 6] | 1 [1, 1] | 80 [58, 134] |

#### insert256

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 131,444 [110,489, 138,031] | 1,533 [1,489, 1,807] | 10,719 [8,503, 13,410] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 21,579 [18,221, 23,779] | 35,186 [13,166, 106,052] | 2,260 [2,139, 2,993] | 3,081 [3,009, 3,257] | - | 0 [0, 0] | 0 [0, 0] | 104 [71, 111] |
| off | 8 | 124,148 [107,454, 127,664] | 1,534 [1,449, 1,642] | 11,801 [10,101, 14,213] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 19,346 [16,753, 20,312] | 12,807 [12,340, 146,249] | 2,142 [2,088, 2,988] | 3,133 [3,106, 3,241] | - | 0 [0, 0] | 0 [0, 0] | 83 [62, 121] |
| on | 8 | 117,669 [110,666, 122,025] | 1,623 [1,543, 1,718] | 11,882 [11,076, 12,706] | - | 1.00 [1.00, 1.00] | 98 [93, 103] | 27.7 [21.7, 31.0] | 38.3 [38.2, 38.3] | 14.8 [13.8, 15.8] | 5 [1, 6] | 111 [106, 114] | 18,272 [16,878, 18,880] | 12,958 [12,234, 50,376] | 2,518 [2,404, 2,745] | 3,234 [3,182, 3,323] | 2.24 [1.76, 2.33] | 8 [8, 8] | 1 [1, 1] | 86 [65, 125] |
| probe | 8 | 114,596 [112,750, 116,874] | 1,629 [1,567, 1,719] | 12,206 [10,691, 12,337] | - | 1.00 [1.00, 1.00] | 98 [96, 99] | 27.5 [24.6, 32.6] | 38.3 [38.3, 38.3] | 14.3 [13.8, 15.7] | 4 [0, 6] | 107 [99, 115] | 17,553 [17,289, 17,826] | 12,486 [11,627, 37,720] | 2,531 [2,521, 2,586] | 3,309 [3,225, 3,342] | 2.29 [2.12, 2.31] | 8 [8, 8] | 1 [1, 1] | 106 [63, 114] |

#### rw50

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 36,776 [31,489, 39,802] | 600 [580, 658] | 2,193 [1,990, 2,253] | 592 [472, 645] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 5,802 [4,141, 6,054] | 11,647 [11,313, 12,940] | 1,870 [1,591, 1,903] | 5,427 [5,294, 5,960] | - | 0 [0, 0] | 0 [0, 0] | 108 [64, 115] |
| off | 4 | 38,050 [36,856, 39,552] | 589 [578, 599] | 2,311 [2,286, 2,345] | 599 [559, 609] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 5,822 [5,798, 6,103] | 11,578 [11,397, 11,941] | 1,821 [1,777, 1,861] | 5,330 [5,216, 5,644] | - | 0 [0, 0] | 0 [0, 0] | 59 [58, 63] |
| on | 4 | 38,368 [36,950, 38,730] | 593 [588, 606] | 2,373 [2,257, 2,419] | 598 [562, 622] | 1.00 [1.00, 1.00] | 32 [32, 32] | 11.1 [10.7, 13.2] | 38.3 [38.2, 38.3] | 10.1 [10.1, 10.2] | 0 [0, 1] | 97 [87, 103] | 5,890 [5,719, 5,969] | 11,465 [11,320, 11,563] | 2,001 [1,979, 2,075] | 5,324 [5,206, 5,567] | 1.00 [1.00, 1.00] | 5 [5, 5] | 1 [1, 1] | 60 [56, 106] |
| probe | 4 | 37,449 [32,707, 38,571] | 600 [592, 643] | 2,383 [2,148, 2,431] | 602 [591, 620] | 1.00 [1.00, 1.00] | 32 [28, 32] | 12.8 [11.4, 26.2] | 38.2 [38.2, 38.3] | 10.2 [10.1, 10.4] | 0 [0, 2] | 76 [33, 112] | 5,750 [4,597, 5,815] | 11,619 [11,353, 12,193] | 1,996 [1,912, 2,080] | 5,591 [5,229, 5,828] | 1.00 [1.00, 1.14] | 5 [5, 5] | 1 [1, 1] | 60 [51, 107] |

#### update100

| Side | Rounds | updates a second | update p50 | update p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 61,303 [60,970, 62,123] | 491 [488, 493] | 941 [869, 986] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 845 [765, 908] | 36,689 [33,828, 37,856] | 451 [439, 455] | 1,922 [1,844, 1,984] | - | 0 [0, 0] | 0 [0, 0] | 81 [66, 109] |
| off | 4 | 61,121 [60,773, 61,344] | 493 [491, 496] | 975 [950, 978] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 816 [739, 913] | 34,166 [32,861, 35,689] | 424 [393, 431] | 1,902 [1,885, 1,958] | - | 0 [0, 0] | 0 [0, 0] | 68 [64, 71] |
| on | 4 | 59,814 [58,838, 60,628] | 503 [500, 508] | 1,002 [945, 1,034] | - | 1.00 [1.00, 1.00] | 7 [7, 8] | 6.7 [5.0, 7.1] | 38.4 [38.4, 38.4] | 7.9 [7.9, 7.9] | 0 [0, 0] | 25 [25, 32] | 806 [776, 892] | 34,920 [34,167, 35,461] | 405 [401, 451] | 1,936 [1,851, 1,985] | 0.00 [0.00, 0.00] | 3 [3, 3] | 1 [1, 1] | 68 [64, 72] |
| probe | 4 | 60,546 [60,403, 60,668] | 499 [499, 501] | 948 [934, 963] | - | 1.00 [1.00, 1.00] | 7 [7, 7] | 5.8 [5.5, 6.1] | 38.4 [38.4, 38.4] | 7.9 [7.9, 7.9] | 0 [0, 0] | 26 [25, 30] | 772 [764, 805] | 35,009 [33,516, 35,860] | 397 [391, 425] | 1,893 [1,863, 1,904] | 0.00 [0.00, 0.00] | 3 [3, 3] | 1 [1, 1] | 66 [63, 76] |

### titan

#### insert100

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 3,262 [3,251, 3,271] | 10,592 [10,535, 10,609] | 16,794 [16,744, 16,908] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 538 [518, 581] | 30,997 [30,531, 31,397] | 1,985 [1,979, 2,009] | 2,947 [2,735, 3,982] | - | 0 [0, 0] | 0 [0, 0] | 94 [82, 99] |
| off | 8 | 3,264 [3,255, 3,271] | 10,600 [10,584, 10,609] | 16,757 [16,671, 16,925] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 556 [545, 562] | 34,214 [33,904, 35,840] | 2,065 [2,051, 2,135] | 2,980 [2,754, 3,192] | - | 0 [0, 0] | 0 [0, 0] | 94 [78, 138] |
| on | 8 | 3,261 [3,257, 3,269] | 10,600 [10,592, 10,617] | 16,826 [16,663, 16,925] | - | 1.00 [1.00, 1.00] | 2 [2, 2] | 25.8 [24.8, 34.0] | 38.2 [38.2, 38.2] | 5.4 [5.4, 5.4] | 0 [0, 0] | 36 [30, 54] | 549 [542, 560] | 33,971 [33,727, 35,573] | 2,166 [2,156, 2,230] | 3,020 [2,810, 3,041] | 0.00 [0.00, 0.00] | 1 [1, 1] | 1 [1, 1] | 87 [79, 108] |
| probe | 8 | 3,263 [3,255, 3,267] | 10,600 [10,576, 10,609] | 16,802 [16,703, 16,826] | - | 1.00 [1.00, 1.00] | 2 [2, 2] | 27.6 [25.6, 32.1] | 38.2 [38.2, 38.2] | 5.4 [5.4, 5.4] | 0 [0, 0] | 45 [34, 53] | 556 [543, 566] | 34,057 [33,657, 34,361] | 2,165 [2,150, 2,180] | 3,004 [2,814, 3,143] | 0.00 [0.00, 0.00] | 1 [1, 1] | 1 [1, 1] | 85 [77, 135] |

#### insert256

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 8 | 20,128 [19,958, 20,627] | 12,124 [11,428, 12,288] | 30,327 [28,475, 33,309] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 4,782 [4,506, 4,879] | 26,201 [25,783, 27,955] | 4,209 [4,005, 4,403] | 2,717 [2,577, 2,768] | - | 0 [0, 0] | 0 [0, 0] | 101 [85, 148] |
| off | 8 | 20,325 [19,875, 20,794] | 12,136 [11,624, 12,263] | 29,606 [26,673, 33,128] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 5,221 [4,728, 5,314] | 28,555 [26,598, 31,383] | 4,521 [3,988, 4,630] | 2,724 [2,543, 2,821] | - | 0 [0, 0] | 0 [0, 0] | 106 [100, 121] |
| on | 8 | 19,874 [19,782, 20,086] | 12,190 [12,075, 12,313] | 32,530 [28,475, 35,226] | - | 1.00 [1.00, 1.00] | 18 [18, 18] | 56.4 [43.2, 63.6] | 38.3 [38.3, 38.3] | 6.6 [6.2, 6.7] | 0 [0, 1] | 91 [77, 115] | 5,168 [5,068, 5,276] | 30,681 [29,479, 31,408] | 5,103 [4,947, 5,123] | 2,856 [2,828, 2,879] | 0.89 [0.89, 0.89] | 5 [5, 5] | 1 [1, 1] | 105 [89, 169] |
| probe | 8 | 19,878 [19,733, 19,967] | 12,231 [12,173, 12,313] | 31,465 [29,802, 36,045] | - | 1.00 [1.00, 1.00] | 18 [18, 18] | 56.8 [39.1, 68.7] | 38.3 [38.3, 38.3] | 6.6 [6.2, 6.7] | 0 [0, 1] | 102 [76, 125] | 5,168 [5,004, 5,263] | 30,593 [29,464, 31,429] | 5,123 [4,954, 5,149] | 2,857 [2,823, 2,876] | 0.89 [0.89, 0.89] | 5 [5, 5] | 1 [1, 1] | 101 [83, 110] |

#### rw50

| Side | Rounds | inserts a second | insert p50 | insert p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 3,171 [3,159, 3,183] | 10,195 [10,174, 10,207] | 17,048 [16,941, 17,531] | 537 [488, 553] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 1,282 [1,275, 1,291] | 31,451 [30,645, 32,404] | 5,215 [5,175, 5,267] | 3,941 [3,919, 4,067] | - | 0 [0, 0] | 0 [0, 0] | 109 [93, 415] |
| off | 4 | 3,172 [3,139, 3,177] | 10,170 [10,158, 10,256] | 17,220 [16,908, 17,564] | 531 [515, 556] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 1,294 [1,280, 1,315] | 27,603 [26,905, 28,163] | 5,086 [5,046, 5,124] | 3,949 [3,916, 3,981] | - | 0 [0, 0] | 0 [0, 0] | 83 [81, 137] |
| on | 4 | 3,166 [3,160, 3,169] | 10,203 [10,174, 10,215] | 17,179 [16,974, 17,383] | 545 [516, 551] | 1.00 [1.00, 1.00] | 4 [4, 4] | 29.3 [27.5, 30.4] | 38.2 [38.2, 38.2] | 5.5 [5.4, 5.6] | 0 [0, 0] | 40 [35, 48] | 1,292 [1,253, 1,310] | 28,080 [27,837, 29,088] | 5,352 [5,210, 5,591] | 3,940 [3,869, 4,019] | 0.00 [0.00, 0.00] | 3 [3, 3] | 1 [1, 1] | 94 [86, 128] |
| probe | 4 | 3,163 [3,152, 3,178] | 10,187 [10,158, 10,207] | 17,039 [16,777, 17,940] | 552 [537, 575] | 1.00 [1.00, 1.00] | 4 [4, 4] | 30.1 [28.7, 31.2] | 38.2 [38.2, 38.2] | 5.5 [5.5, 5.5] | 0 [0, 0] | 54 [41, 66] | 1,282 [1,266, 1,296] | 28,488 [27,446, 30,340] | 5,324 [5,240, 5,460] | 4,060 [3,990, 4,093] | 0.00 [0.00, 0.00] | 3 [3, 3] | 1 [1, 1] | 94 [89, 143] |

#### update100

| Side | Rounds | updates a second | update p50 | update p99 | get p99 | entries a write | commits | commit ms, longest | run bytes an entry | delta peak MiB | commit polls past 100 µs | longest commit poll µs | job polls past 100 µs | longest job poll µs | job cpu ns a write | disk bytes written a write | rewrites an entry | most runs | most open generations | control's longest stretch µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| placed | 4 | 3,493 [3,483, 3,503] | 9,191 [9,167, 9,232] | 13,816 [13,795, 13,885] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 899 [855, 1,017] | - | 0 [0, 0] | 0 [0, 0] | 89 [87, 100] |
| off | 4 | 3,497 [3,489, 3,506] | 9,183 [9,175, 9,200] | 13,857 [13,722, 13,902] | - | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 879 [800, 918] | - | 0 [0, 0] | 0 [0, 0] | 97 [85, 110] |
| on | 4 | 3,492 [3,487, 3,495] | 9,191 [9,183, 9,224] | 13,844 [13,738, 13,894] | - | 1.00 [1.00, 1.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 6.5 [6.4, 6.6] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 866 [793, 896] | - | 0 [0, 0] | 0 [0, 0] | 89 [83, 107] |
| probe | 4 | 3,492 [3,486, 3,501] | 9,200 [9,183, 9,216] | 13,832 [13,763, 13,943] | - | 1.00 [1.00, 1.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 6.5 [6.4, 6.5] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 911 [854, 938] | - | 0 [0, 0] | 0 [0, 0] | 83 [75, 105] |

### Rule 1, judged

- europa insert100 p99: on 2,348 µs against a bound of 2,301 (placed 2,092), past it at the median, ranges disjoint: **missed**; on 1.059 of off, ranges overlapping, and off 1.060 of placed, ranges overlapping
  - the index's part: on 2,348 µs against 2,439 (off 2,217), within it at the median, ranges overlapping: **held**
- europa insert100: the index's longest poll over 8 rounds, 114 µs, against 100 µs or the control's longest stretch over them, whichever is longer (104): past it by 10 µs: **missed**; past 100 µs, 6 of 126,635 index polls and 1 of 887,184 control stretches
  - round by round, against the same run's control: past it in 6 of 8 rounds (round 1 112 µs against 100, round 3 106 µs against 100, round 4 114 µs against 104, round 5 111 µs against 100, round 6 107 µs against 100, round 8 105 µs against 100); polls past 100 µs 1 a run, the control's longest 62 µs [55, 104]
- europa insert256: on 117,669 inserts a second, 0.895 of placed's 131,444, past 10% at the median, ranges overlapping: **missed**; on 0.948 of off, ranges overlapping, and off 0.944 of placed, ranges overlapping
  - the index's part: on 117,669 inserts a second, 0.948 of off's 124,148, within 10% at the median, ranges overlapping: **held**
- europa insert256: the index's longest poll over 8 rounds, 114 µs, against 100 µs or the control's longest stretch over them, whichever is longer (125): within it by 11 µs: **held**; past 100 µs, 35 of 490,234 index polls and 4 of 781,292 control stretches
  - round by round, against the same run's control: past it in 6 of 8 rounds (round 1 112 µs against 101, round 3 112 µs against 100, round 4 113 µs against 107, round 6 106 µs against 100, round 7 111 µs against 100, round 8 107 µs against 100); polls past 100 µs 5 a run, the control's longest 86 µs [65, 125]
- europa rw50 p99: on 2,373 µs against a bound of 2,413 (placed 2,193), within it at the median, ranges disjoint: **missed**; on 1.027 of off, ranges overlapping, and off 1.054 of placed, ranges disjoint
  - the index's part: on 2,373 µs against 2,542 (off 2,311), within it at the median, ranges overlapping: **held**
- europa rw50 get p99: on 598 µs against a bound of 692 (placed 592), within it at the median, ranges overlapping: **held**; on 0.999 of off, ranges overlapping, and off 1.012 of placed, ranges overlapping
  - the index's part: on 598 µs against 699 (off 599), within it at the median, ranges overlapping: **held**
- europa rw50: the index's longest poll over 4 rounds, 103 µs, against 100 µs or the control's longest stretch over them, whichever is longer (106): within it by 3 µs: **held**; past 100 µs, 1 of 43,697 index polls and 1 of 440,261 control stretches
  - round by round, against the same run's control: past it in 1 of 4 rounds (round 3 103 µs against 100); polls past 100 µs 0 a run, the control's longest 60 µs [56, 106]
- europa update100 p99: on 1,002 µs against a bound of 1,041 (placed 941), within it at the median, ranges overlapping: **held**; on 1.028 of off, ranges overlapping, and off 1.036 of placed, ranges overlapping
  - the index's part: on 1,002 µs against 1,075 (off 975), within it at the median, ranges overlapping: **held**
- europa update100: the index's longest poll over 4 rounds, 32 µs, against 100 µs or the control's longest stretch over them, whichever is longer (100): within it by 68 µs: **held**; past 100 µs, 0 of 2,746 index polls and 0 of 450,042 control stretches
  - round by round, against the same run's control: past it in 0 of 4 rounds, the nearest 68 µs under it; polls past 100 µs 0 a run, the control's longest 68 µs [64, 72]
- titan insert100 p99: on 16,826 µs against a bound of 18,473 (placed 16,794), within it at the median, ranges overlapping: **held**; on 1.004 of off, ranges overlapping, and off 0.998 of placed, ranges overlapping
  - the index's part: on 16,826 µs against 18,432 (off 16,757), within it at the median, ranges overlapping: **held**
- titan insert100: the index's longest poll over 8 rounds, 54 µs, against 100 µs or the control's longest stretch over them, whichever is longer (108): within it by 53 µs: **held**; past 100 µs, 0 of 3,691 index polls and 2 of 269,210 control stretches
  - round by round, against the same run's control: past it in 0 of 8 rounds, the nearest 46 µs under it; polls past 100 µs 0 a run, the control's longest 87 µs [79, 108]
- titan insert256: on 19,874 inserts a second, 0.987 of placed's 20,128, within 10% at the median, ranges overlapping: **held**; on 0.978 of off, ranges overlapping, and off 1.010 of placed, ranges overlapping
  - the index's part: on 19,874 inserts a second, 0.978 of off's 20,325, within 10% at the median, ranges overlapping: **held**
- titan insert256: the index's longest poll over 8 rounds, 115 µs, against 100 µs or the control's longest stretch over them, whichever is longer (169): within it by 53 µs: **held**; past 100 µs, 2 of 98,763 index polls and 7 of 380,989 control stretches
  - round by round, against the same run's control: past it in 2 of 8 rounds (round 7 115 µs against 100, round 8 102 µs against 100); polls past 100 µs 0 a run, the control's longest 105 µs [89, 169]
- titan rw50 p99: on 17,179 µs against a bound of 18,752 (placed 17,048), within it at the median, ranges overlapping: **held**; on 0.998 of off, ranges overlapping, and off 1.010 of placed, ranges overlapping
  - the index's part: on 17,179 µs against 18,942 (off 17,220), within it at the median, ranges overlapping: **held**
- titan rw50 get p99: on 545 µs against a bound of 637 (placed 537), within it at the median, ranges overlapping: **held**; on 1.027 of off, ranges overlapping, and off 0.989 of placed, ranges overlapping
  - the index's part: on 545 µs against 631 (off 531), within it at the median, ranges overlapping: **held**
- titan rw50: the index's longest poll over 4 rounds, 48 µs, against 100 µs or the control's longest stretch over them, whichever is longer (128): within it by 80 µs: **held**; past 100 µs, 0 of 3,589 index polls and 2 of 217,436 control stretches
  - round by round, against the same run's control: past it in 0 of 4 rounds, the nearest 52 µs under it; polls past 100 µs 0 a run, the control's longest 94 µs [86, 128]
- titan update100 p99: on 13,844 µs against a bound of 15,197 (placed 13,816), within it at the median, ranges overlapping: **held**; on 0.999 of off, ranges overlapping, and off 1.003 of placed, ranges overlapping
  - the index's part: on 13,844 µs against 15,242 (off 13,857), within it at the median, ranges overlapping: **held**
- titan update100: the index's longest poll over 4 rounds, 0 µs, against 100 µs or the control's longest stretch over them, whichever is longer (107): within it by 107 µs: **held**; past 100 µs, 0 of 0 index polls and 1 of 221,122 control stretches
  - round by round, against the same run's control: past it in 0 of 4 rounds, the nearest 100 µs under it; polls past 100 µs 0 a run, the control's longest 89 µs [83, 107]

### Against the spike

The indexed side (`on`) of each arm, F162's index beside X21's spike, with each run's `placed` and `off` for scale. Medians over the rounds, the range in brackets.

#### europa

| Arm | Figure | spike placed | spike on | F162 placed | F162 off | F162 on | F162 on against the spike's |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| insert100 | a second | 53,375 [51,871, 54,821] | 50,563 [47,609, 51,738] | 53,661 [52,535, 55,137] | 53,512 [52,648, 53,861] | 51,503 [50,910, 52,845] | 1.019 |
| insert100 | p99 µs | 2,120 [1,907, 2,275] | 2,361 [2,292, 2,468] | 2,092 [1,972, 2,167] | 2,217 [2,128, 2,314] | 2,348 [2,218, 2,415] | 0.994 |
| insert100 | commit polls past 100 µs | 0 [0, 0] | 39 [31, 44] | 0 [0, 0] | 0 [0, 0] | 1 [0, 1] | 0.026 |
| insert100 | longest commit poll µs | 0 [0, 0] | 547 [507, 586] | 0 [0, 0] | 0 [0, 0] | 106 [51, 114] | 0.194 |
| insert100 | job cpu ns a write | 1,922 [1,841, 2,064] | 2,844 [2,684, 2,876] | 1,850 [1,728, 1,941] | 1,835 [1,787, 1,965] | 2,122 [2,074, 2,157] | 0.746 |
| insert100 | rewrites an entry | - | 4.74 [4.37, 4.94] | - | - | 1.04 [0.94, 1.09] | 0.220 |
| insert100 | delta peak MiB | 0.0 [0.0, 0.0] | 11.2 [11.1, 11.3] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 10.5 [10.3, 10.5] | 0.936 |
| insert256 | a second | 119,573 [112,424, 127,561] | 109,733 [104,959, 110,629] | 131,444 [110,489, 138,031] | 124,148 [107,454, 127,664] | 117,669 [110,666, 122,025] | 1.072 |
| insert256 | p99 µs | 10,793 [9,216, 11,534] | 12,509 [12,149, 12,747] | 10,719 [8,503, 13,410] | 11,801 [10,101, 14,213] | 11,882 [11,076, 12,706] | 0.950 |
| insert256 | commit polls past 100 µs | 0 [0, 0] | 442 [356, 581] | 0 [0, 0] | 0 [0, 0] | 5 [1, 6] | 0.011 |
| insert256 | longest commit poll µs | 0 [0, 0] | 1,460 [1,347, 1,709] | 0 [0, 0] | 0 [0, 0] | 111 [106, 114] | 0.076 |
| insert256 | job cpu ns a write | 2,514 [2,441, 2,543] | 3,601 [3,520, 3,774] | 2,260 [2,139, 2,993] | 2,142 [2,088, 2,988] | 2,518 [2,404, 2,745] | 0.699 |
| insert256 | rewrites an entry | - | 6.17 [5.75, 6.68] | - | - | 2.24 [1.76, 2.33] | 0.363 |
| insert256 | delta peak MiB | 0.0 [0.0, 0.0] | 12.3 [11.9, 12.9] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 14.8 [13.8, 15.8] | 1.203 |
| rw50 | a second | 38,658 [34,852, 39,026] | 37,732 [37,120, 38,488] | 36,776 [31,489, 39,802] | 38,050 [36,856, 39,552] | 38,368 [36,950, 38,730] | 1.017 |
| rw50 | p99 µs | 2,018 [1,787, 2,082] | 2,353 [2,292, 2,490] | 2,193 [1,990, 2,253] | 2,311 [2,286, 2,345] | 2,373 [2,257, 2,419] | 1.008 |
| rw50 | commit polls past 100 µs | 0 [0, 0] | 29 [25, 31] | 0 [0, 0] | 0 [0, 0] | 0 [0, 1] | 0.000 |
| rw50 | longest commit poll µs | 0 [0, 0] | 438 [417, 448] | 0 [0, 0] | 0 [0, 0] | 97 [87, 103] | 0.222 |
| rw50 | job cpu ns a write | 1,864 [1,642, 1,884] | 2,753 [2,711, 2,820] | 1,870 [1,591, 1,903] | 1,821 [1,777, 1,861] | 2,001 [1,979, 2,075] | 0.727 |
| rw50 | rewrites an entry | - | 4.74 [4.74, 4.74] | - | - | 1.00 [1.00, 1.00] | 0.211 |
| rw50 | delta peak MiB | 0.0 [0.0, 0.0] | 10.8 [10.8, 10.9] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 10.1 [10.1, 10.2] | 0.932 |
| update100 | a second | 61,685 [61,105, 62,016] | 60,782 [60,649, 61,043] | 61,303 [60,970, 62,123] | 61,121 [60,773, 61,344] | 59,814 [58,838, 60,628] | 0.984 |
| update100 | p99 µs | 949 [931, 975] | 1,014 [1,007, 1,033] | 941 [869, 986] | 975 [950, 978] | 1,002 [945, 1,034] | 0.989 |
| update100 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| update100 | longest commit poll µs | 0 [0, 0] | 63 [55, 70] | 0 [0, 0] | 0 [0, 0] | 25 [25, 32] | 0.402 |
| update100 | job cpu ns a write | 461 [455, 475] | 508 [501, 517] | 451 [439, 455] | 424 [393, 431] | 405 [401, 451] | 0.797 |
| update100 | rewrites an entry | - | 1.14 [1.14, 1.14] | - | - | 0.00 [0.00, 0.00] | 0.000 |
| update100 | delta peak MiB | 0.0 [0.0, 0.0] | 8.2 [8.2, 8.2] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 7.9 [7.9, 7.9] | 0.960 |

#### titan

| Arm | Figure | spike placed | spike on | F162 placed | F162 off | F162 on | F162 on against the spike's |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| insert100 | a second | 3,261 [3,257, 3,270] | 3,259 [3,256, 3,266] | 3,262 [3,251, 3,271] | 3,264 [3,255, 3,271] | 3,261 [3,257, 3,269] | 1.001 |
| insert100 | p99 µs | 16,843 [16,720, 16,990] | 16,835 [16,703, 16,892] | 16,794 [16,744, 16,908] | 16,757 [16,671, 16,925] | 16,826 [16,663, 16,925] | 1.000 |
| insert100 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 1] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| insert100 | longest commit poll µs | 0 [0, 0] | 68 [57, 106] | 0 [0, 0] | 0 [0, 0] | 36 [30, 54] | 0.528 |
| insert100 | job cpu ns a write | 2,008 [1,998, 2,024] | 2,632 [2,604, 2,686] | 1,985 [1,979, 2,009] | 2,065 [2,051, 2,135] | 2,166 [2,156, 2,230] | 0.823 |
| insert100 | rewrites an entry | - | 0.00 [0.00, 0.00] | - | - | 0.00 [0.00, 0.00] | - |
| insert100 | delta peak MiB | 0.0 [0.0, 0.0] | 5.8 [5.8, 5.8] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 5.4 [5.4, 5.4] | 0.930 |
| insert256 | a second | 20,181 [19,848, 20,356] | 19,522 [19,066, 19,667] | 20,128 [19,958, 20,627] | 20,325 [19,875, 20,794] | 19,874 [19,782, 20,086] | 1.018 |
| insert256 | p99 µs | 30,736 [29,737, 34,636] | 39,240 [36,012, 42,533] | 30,327 [28,475, 33,309] | 29,606 [26,673, 33,128] | 32,530 [28,475, 35,226] | 0.829 |
| insert256 | commit polls past 100 µs | 0 [0, 0] | 958 [850, 1,246] | 0 [0, 0] | 0 [0, 0] | 0 [0, 1] | 0.000 |
| insert256 | longest commit poll µs | 0 [0, 0] | 540 [368, 754] | 0 [0, 0] | 0 [0, 0] | 91 [77, 115] | 0.169 |
| insert256 | job cpu ns a write | 4,421 [4,092, 4,782] | 6,939 [6,664, 7,302] | 4,209 [4,005, 4,403] | 4,521 [3,988, 4,630] | 5,103 [4,947, 5,123] | 0.735 |
| insert256 | rewrites an entry | - | 3.36 [2.98, 4.52] | - | - | 0.89 [0.89, 0.89] | 0.265 |
| insert256 | delta peak MiB | 0.0 [0.0, 0.0] | 6.5 [6.4, 6.6] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 6.6 [6.2, 6.7] | 1.015 |
| rw50 | a second | 3,180 [3,164, 3,187] | 3,162 [3,154, 3,166] | 3,171 [3,159, 3,183] | 3,172 [3,139, 3,177] | 3,166 [3,160, 3,169] | 1.001 |
| rw50 | p99 µs | 17,097 [16,892, 17,203] | 17,457 [17,154, 18,858] | 17,048 [16,941, 17,531] | 17,220 [16,908, 17,564] | 17,179 [16,974, 17,383] | 0.984 |
| rw50 | commit polls past 100 µs | 0 [0, 0] | 98 [85, 108] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0.000 |
| rw50 | longest commit poll µs | 0 [0, 0] | 328 [193, 408] | 0 [0, 0] | 0 [0, 0] | 40 [35, 48] | 0.121 |
| rw50 | job cpu ns a write | 5,469 [5,454, 5,486] | 7,395 [7,341, 7,977] | 5,215 [5,175, 5,267] | 5,086 [5,046, 5,124] | 5,352 [5,210, 5,591] | 0.724 |
| rw50 | rewrites an entry | - | 2.50 [2.50, 2.50] | - | - | 0.00 [0.00, 0.00] | 0.000 |
| rw50 | delta peak MiB | 0.0 [0.0, 0.0] | 5.7 [5.7, 5.7] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 5.5 [5.4, 5.6] | 0.967 |
| update100 | a second | 3,503 [3,492, 3,517] | 3,509 [3,498, 3,512] | 3,493 [3,483, 3,503] | 3,497 [3,489, 3,506] | 3,492 [3,487, 3,495] | 0.995 |
| update100 | p99 µs | 13,930 [13,746, 13,959] | 13,881 [13,795, 13,918] | 13,816 [13,795, 13,885] | 13,857 [13,722, 13,902] | 13,844 [13,738, 13,894] | 0.997 |
| update100 | commit polls past 100 µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| update100 | longest commit poll µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| update100 | job cpu ns a write | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | - |
| update100 | rewrites an entry | - | - | - | - | - | - |
| update100 | delta peak MiB | 0.0 [0.0, 0.0] | 6.8 [6.8, 6.8] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 6.5 [6.4, 6.6] | 0.965 |

## An entry's cost at apply

insert100 with each apply's index work timed (two clock reads an entry, so these arms are not the writes legs' figures). The probe looks each insert's encoding up in memory alone.

| Host | Side | Rounds | ns an entry | probes absent | found | would read a page |
| --- | --- | ---: | ---: | ---: | ---: | ---: |

## Ordered pages in process

Pages of 100 days of a sensor, its partitions archived after two restarts, or resident before them. Device time a partition is the whole device's busy milliseconds over the partitions read, and the paced rate what the product's share of 75 ms a second would let through at it.

### europa

### titan

