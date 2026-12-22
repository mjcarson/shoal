# O224 in process: page_holds at budgets of 20 to 80 µs

Written by `python3 -I shoal-spike-scan/results/o224/report.py ../shoal-benchmarks/shoal-spike-scan/results/o224/page-holds-sweep`
from two runs at `22e9d4c6` (2026-12-22, set up as [page-holds.md](page-holds.md)'s), the budgets in opposite
orders: 0, 20, 40, 60, 80 µs, then 80 down to 0. Each cell is the median of the two runs with their range.

Runs: s-0,20,40,60,80.txt, s-80,60,40,20,0.txt

## client

| Figure | timer alone | poll budget 20 µs | poll budget 40 µs | poll budget 60 µs | poll budget 80 µs |
| --- | --- | --- | --- | --- | --- |
| Pages beside the gets | 752 [731, 774] | 752 [731, 774] | 731 [731, 731] | 752 [731, 774] | 752 [731, 774] |
| A page's cost on its shard's cpu, µs | 10,401 [10,135, 10,668] | 10,418 [10,138, 10,698] | 10,675 [10,673, 10,676] | 10,381 [10,115, 10,646] | 10,412 [10,118, 10,706] |
| Merge polls past 100 µs | 696 [678, 713] | 384 [178, 589] | 568 [565, 570] | 206 [166, 246] | 196 [154, 239] |
| Task polls past 100 µs | 156 [103, 210] | 0 [0, 0] | 0 [0, 0] | 0.5 [0, 1] | 1 [0, 2] |
| Longest merge poll, µs | 170 [151, 190] | 156 [144, 169] | 146 [135, 156] | 142 [141, 142] | 150 [148, 153] |
| Longest task poll, µs | 151 [148, 154] | 64 [64, 65] | 68 [67, 68] | 110 [81, 140] | 100 [95, 104] |
| Long merge polls recorded | 662 [638, 687] | 336 [165, 507] | 481 [460, 502] | 190 [154, 225] | 178 [139, 216] |
| Long task polls recorded | 148 [95, 201] | 0 [0, 0] | 0 [0, 0] | 0.5 [0, 1] | 1 [0, 2] |
| Long polls with a get across their end (scan-long-polls-with-a-get) | 780 [723, 837] | 319 [135, 503] | 480 [459, 501] | 178 [152, 204] | 162 [140, 184] |
| A merge's waiting get had waited, median µs | 105 [105, 105] | 104 [104, 104] | 104 [103, 104] | 105 [105, 105] | 104 [104, 105] |
| A merge's waiting get had waited, p99 µs | 132 [126, 137] | 128 [126, 129] | 130 [129, 131] | 122 [117, 126] | 118 [117, 119] |
| A task's waiting get had waited, median µs | 104 [103, 104] | - | - | 140 | 104 |
| Gets across a long poll's end | 769 [718, 820] | 319 [135, 503] | 480 [459, 501] | 178 [152, 204] | 162 [140, 184] |
| Their p50, µs | 190 [159, 221] | 148 [147, 149] | 151 [151, 151] | 150 [149, 150] | 148 [147, 149] |
| Their p99, µs | 267 [259, 275] | 182 [180, 185] | 197 [196, 198] | 218 [212, 223] | 228 [226, 230] |
| Every other get beside | 275,918 [275,550, 276,285] | 277,470 [276,519, 278,422] | 276,672 [275,719, 277,624] | 276,572 [276,106, 277,039] | 278,179 [276,610, 279,748] |
| Every other get's p50, µs | 25 [25, 25] | 25 [25, 25] | 25 [25, 25] | 25 [25, 25] | 25 [25, 25] |
| Every other get's p99, µs | 60 [57, 62] | 67 [65, 69] | 74 [74, 75] | 72 [71, 72] | 69 [69, 69] |
| Every other get's max, µs | 755 [715, 795] | 648 [626, 669] | 604 [562, 646] | 876 [681, 1,070] | 646 [625, 667] |
| Every get beside, p99 µs | 70 [69, 70] | 69 [69, 69] | 97 [97, 97] | 74 [73, 75] | 70 [70, 70] |
| Every get beside, max µs | 755 [715, 795] | 648 [626, 669] | 604 [562, 646] | 876 [681, 1,070] | 646 [625, 667] |
| Gets beside past 1 ms | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0.5 [0, 1] | 0 [0, 0] |

Long merges held most by, run by run: timer alone: fit 649, look 38, fit 620, look 18; poll budget 20 µs: fit 164, look 1, fit 495, look 12; poll budget 40 µs: fit 457, look 3, fit 488, look 14; poll budget 60 µs: fit 153, look 1, fit 219, look 6; poll budget 80 µs: fit 139, fit 216

Long tasks held most by, run by run: timer alone: count 2, chunk 199, chunk 95; poll budget 20 µs: none, none; poll budget 40 µs: none, none; poll budget 60 µs: none, chunk 1; poll budget 80 µs: chunk 2, none

## walk

| Figure | timer alone | poll budget 20 µs | poll budget 40 µs | poll budget 60 µs | poll budget 80 µs |
| --- | --- | --- | --- | --- | --- |
| Pages beside the gets | 31 [31, 31] | 31 [31, 31] | 31 [31, 31] | 31 [31, 31] | 31 [31, 31] |
| A page's cost on its shard's cpu, µs | 256,710 [256,462, 256,957] | 256,360 [256,067, 256,653] | 256,498 [256,348, 256,648] | 256,522 [256,319, 256,726] | 256,750 [256,637, 256,864] |
| Merge polls past 100 µs | 1,302 [1,302, 1,302] | 0.5 [0, 1] | 0 [0, 0] | 773 [762, 784] | 1,270 [1,269, 1,271] |
| Task polls past 100 µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| Longest merge poll, µs | 154 [151, 156] | 98 [94, 102] | 89 [82, 96] | 137 [137, 137] | 152 [150, 155] |
| Longest task poll, µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| Long merge polls recorded | 1,302 [1,302, 1,302] | 0.5 [0, 1] | 0 [0, 0] | 773 [762, 784] | 1,270 [1,269, 1,271] |
| Long task polls recorded | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| Long polls with a get across their end (scan-long-polls-with-a-get) | 1,260 [1,260, 1,260] | 0.5 [0, 1] | 0 [0, 0] | 734 [724, 745] | 1,229 [1,228, 1,230] |
| A merge's waiting get had waited, median µs | 114 [113, 114] | 102 | - | 116 [115, 116] | 116 [115, 116] |
| A merge's waiting get had waited, p99 µs | 136 [135, 136] | 102 | - | 124 [124, 125] | 134 [134, 135] |
| Gets across a long poll's end | 652 [650, 654] | 0.5 [0, 1] | 0 [0, 0] | 734 [724, 745] | 636 [635, 636] |
| Their p50, µs | 258 [257, 260] | 150 | - | 201 [200, 202] | 262 [262, 262] |
| Their p99, µs | 292 [285, 299] | 150 | - | 222 [221, 222] | 294 [291, 297] |
| Every other get beside | 296,350 [295,713, 296,988] | 295,878 [294,297, 297,459] | 295,777 [295,455, 296,099] | 295,500 [295,369, 295,632] | 296,106 [295,342, 296,869] |
| Every other get's p50, µs | 25 [25, 25] | 25 [25, 25] | 25 [25, 25] | 25 [25, 25] | 25 [25, 25] |
| Every other get's p99, µs | 38 [38, 39] | 54 [53, 54] | 54 [53, 54] | 43 [43, 43] | 40 [39, 42] |
| Every other get's max, µs | 332 [327, 338] | 310 [309, 312] | 322 [311, 334] | 306 [298, 315] | 321 [318, 324] |
| Every get beside, p99 µs | 48 [47, 48] | 54 [53, 54] | 54 [53, 54] | 52 [51, 52] | 50 [49, 50] |
| Every get beside, max µs | 332 [327, 338] | 310 [309, 312] | 322 [311, 334] | 306 [298, 315] | 332 [324, 341] |
| Gets beside past 1 ms | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |

Long merges held most by, run by run: timer alone: look 1302, look 1302; poll budget 20 µs: look 1, none; poll budget 40 µs: none, none; poll budget 60 µs: look 762, look 784; poll budget 80 µs: look 1269, look 1271

Long tasks held most by, run by run: timer alone: none, none; poll budget 20 µs: none, none; poll budget 40 µs: none, none; poll budget 60 µs: none, none; poll budget 80 µs: none, none