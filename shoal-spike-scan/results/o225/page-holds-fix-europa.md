# O225's fix on europa: page_holds' before and after

`report.py` of `../shoal-benchmarks/shoal-spike-scan/results/o225/europa-fix/` (2026-12-22, 20:41 to 20:52 UTC), median [range] of four runs a side. `before` is `fc1fb7fc` (sha256 `d12da419…`) and `after` is `4f3ef30f` (`72801ffa…`), both native builds with one codegen unit. See [README.md](README.md#the-fix-before-and-after).

Runs: r1-after-1024-40,0.txt, r1-before-1024-40,0.txt, r2-after-1024-0,40.txt, r2-before-1024-0,40.txt, r3-after-1024-40,0.txt, r3-before-1024-40,0.txt, r4-after-1024-0,40.txt, r4-before-1024-0,40.txt

### The walk path

| Figure | after, 1024 KiB, poll budget 40 µs | before, 1024 KiB, poll budget 40 µs | after, 1024 KiB, timer alone | before, 1024 KiB, timer alone |
| --- | --- | --- | --- | --- |
| Shard's cpu | 8 [8, 8] | 8 [8, 8] | 8 [8, 8] | 8 [8, 8] |
| Records in the partition | 85 [85, 85] | 85 [85, 85] | 85 [85, 85] | 85 [85, 85] |
| Pages beside the gets | 31 [31, 31] | 31 [31, 31] | 31 [31, 31] | 31 [31, 31] |
| A page's cost on its shard's cpu, µs | 256,468 [255,501, 256,610] | 256,250 [255,664, 256,675] | 256,502 [255,601, 256,564] | 256,077 [255,641, 256,483] |
| A page's cost a record, µs | 3,017 [3,006, 3,019] | 3,015 [3,008, 3,020] | 3,018 [3,007, 3,018] | 3,013 [3,008, 3,017] |
| Merge polls past 100 µs | 0.5 [0, 2] | 1.5 [1, 5] | 720 [696, 744] | 1,297 [1,293, 1,299] |
| Long merge polls held most by a look (look or validate) (walk-long-polls) | 0 [0, 1] | 1.5 [1, 5] | 712 [685, 738] | 1,297 [1,292, 1,299] |
| Longest merge poll, µs | 98 [94, 103] | 116 [106, 185] | 156 [147, 164] | 192 [183, 226] |
| Long merge polls' mean by the wall, µs | 103 | 116 [105, 140] | 115 [114, 115] | 136 [135, 137] |
| Their mean on the shard's cpu, µs | 102 | 114 [104, 139] | 114 [113, 115] | 136 [135, 137] |
| Their mean validate, µs | 0 | 103 [88, 131] | 0 [0, 0] | 124 [123, 125] |
| Their mean look apart from validate, µs | 103 | 7.5 [7, 8] | 115 [114, 115] | 12 [12, 12] |
| Validation's share of a look | 0 | 0.9 [0.9, 0.9] | 0 [0, 0] | 0.9 [0.9, 0.9] |
| Their faults, a run | 0 | 0 [0, 1] | 0.5 [0, 1] | 2 [0, 3] |
| Their involuntary switches, a run | 0 | 0 [0, 0] | 0.5 [0, 2] | 0 [0, 0] |
| Long merge polls with a get across their end | 0 [0, 1] | 1.5 [1, 5] | 690 [665, 717] | 1,255 [1,251, 1,257] |
| Task polls past 100 µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| Longest task poll, µs | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| Long task polls held most by a look (look or validate) | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| Every get beside, p99 µs | 47 [46, 47] | 51 [50, 53] | 45 [44, 45] | 47 [46, 49] |
| Every get beside, max µs | 315 [313, 319] | 292 [280, 317] | 324 [299, 364] | 406 [361, 3,757] |
| Gets alone, p99 µs | 34 [34, 34] | 34 [34, 35] | 34 [34, 34] | 34 [34, 34] |

- after, 1024 KiB, poll budget 40 µs, long merge polls held most by, run by run: look 1; none; none; none
- before, 1024 KiB, poll budget 40 µs, long merge polls held most by, run by run: validate 5; validate 1; validate 1; validate 2
- after, 1024 KiB, timer alone, long merge polls held most by, run by run: look 738; look 731; look 685; look 694
- before, 1024 KiB, timer alone, long merge polls held most by, run by run: validate 1295; validate 1299; validate 1292; validate 1299
- after, 1024 KiB, poll budget 40 µs, long task polls held most by, run by run: none; none; none; none
- before, 1024 KiB, poll budget 40 µs, long task polls held most by, run by run: none; none; none; none
- after, 1024 KiB, timer alone, long task polls held most by, run by run: none; none; none; none
- before, 1024 KiB, timer alone, long task polls held most by, run by run: none; none; none; none

### The client path

| Figure | after, 1024 KiB, poll budget 40 µs | before, 1024 KiB, poll budget 40 µs | after, 1024 KiB, timer alone | before, 1024 KiB, timer alone |
| --- | --- | --- | --- | --- |
| Shard's cpu | 8 [8, 8] | 8 [8, 8] | 8 [8, 8] | 8 [8, 8] |
| Records in the partition | 85 [85, 85] | 85 [85, 85] | 85 [85, 85] | 85 [85, 85] |
| Pages beside the gets | 731 [731, 731] | 731 [731, 774] | 774 [731, 774] | 752 [731, 774] |
| A page's cost on its shard's cpu, µs | 10,590 [10,587, 10,684] | 10,620 [10,050, 10,666] | 10,079 [10,035, 10,695] | 10,378 [10,070, 10,673] |
| A page's cost a record, µs | 125 [125, 126] | 125 [118, 125] | 119 [118, 126] | 122 [118, 126] |
| Merge polls past 100 µs | 0 [0, 0] | 0 [0, 1] | 0 [0, 0] | 735 [714, 756] |
| Long merge polls held most by a look (look or validate) (walk-long-polls) | 0 [0, 0] | 0 [0, 1] | 0 [0, 0] | 735 [714, 756] |
| Longest merge poll, µs | 60 [56, 60] | 90 [87, 103] | 74 [70, 82] | 158 [151, 162] |
| Long merge polls' mean by the wall, µs | - | 103 | - | 110 [110, 111] |
| Their mean on the shard's cpu, µs | - | 102 | - | 109 [109, 110] |
| Their mean validate, µs | - | 52 | - | 75 [75, 76] |
| Their mean look apart from validate, µs | - | 0 | - | 6.5 [6, 7] |
| Validation's share of a look | - | 1 | - | 0.9 [0.9, 0.9] |
| Their faults, a run | - | 0 | - | 0 [0, 0] |
| Their involuntary switches, a run | - | 0 | - | 0 [0, 1] |
| Long merge polls with a get across their end | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 714 [704, 720] |
| Task polls past 100 µs | 0.5 [0, 1] | 0.5 [0, 1] | 82 [36, 104] | 20 [9, 30] |
| Longest task poll, µs | 82 [61, 101] | 102 [86, 108] | 170 [137, 176] | 127 [123, 149] |
| Long task polls held most by a look (look or validate) | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] |
| Long task polls' mean by the wall, µs | 101 [101, 101] | 107 [106, 108] | 104 [104, 106] | 107 [106, 109] |
| Every get beside, p99 µs | 76 [76, 76] | 96 [95, 96] | 66 [61, 68] | 69 [68, 69] |
| Every get beside, max µs | 668 [593, 693] | 627 [594, 724] | 742 [649, 884] | 672 [589, 3,267] |
| Gets alone, p99 µs | 34 [34, 34] | 34 [34, 34] | 34 [34, 34] | 34 [34, 34] |

- after, 1024 KiB, poll budget 40 µs, long merge polls held most by, run by run: none; none; none; none
- before, 1024 KiB, poll budget 40 µs, long merge polls held most by, run by run: none; none; validate 1; none
- after, 1024 KiB, timer alone, long merge polls held most by, run by run: none; none; none; none
- before, 1024 KiB, timer alone, long merge polls held most by, run by run: validate 756; validate 714; validate 714; validate 756
- after, 1024 KiB, poll budget 40 µs, long task polls held most by, run by run: none; none; chunk 1; chunk 1
- before, 1024 KiB, poll budget 40 µs, long task polls held most by, run by run: chunk 1; none; none; chunk 1
- after, 1024 KiB, timer alone, long task polls held most by, run by run: chunk 95; chunk 32; chunk 78; chunk 74
- before, 1024 KiB, timer alone, long task polls held most by, run by run: chunk 28; chunk 11; chunk 8; chunk 25
