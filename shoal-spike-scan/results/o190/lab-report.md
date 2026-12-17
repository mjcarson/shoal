o190-beside-the-cell on the lab: 4 rounds (1, 2, 3, 4); side A shares a recently read row whole, side B captures it as its fields

Each arm's environment: o190-r1-A: ran A; o190-r1-B: ran B; o190-r2-A: ran A; o190-r2-B: ran B; o190-r3-A: ran A; o190-r3-B: ran B; o190-r4-A: ran A; o190-r4-B: ran B

| Figure | Side A | Side B | B / A | Disjoint |
| --- | ---: | ---: | ---: | --- |
| Zen1 hosts' loop ns an entry | 1,459 [1,375, 1,539] | 1,701 [1,684, 1,725] | 1.166 | yes |
| cell insert p99 during / before | 1.07 [1.03, 1.12] | 0.93 [0.783, 1.1] | 0.865 | no |
| cell insert p99 during / mean of before and after | 1.05 [1.01, 1.1] | 0.978 [0.837, 1.1] | 0.935 | no |
| cell insert p99 ms after | 33.9 [31.9, 35.6] | 32.4 [31.6, 38.9] | 0.956 | no |
| cell insert p99 ms before | 32.1 [31.2, 34.1] | 37.2 [31.4, 44.7] | 1.158 | no |
| cell insert p99 ms during | 35 [33.6, 35.4] | 34.1 [33.7, 35] | 0.976 | no |
| cell insert p99 share of W7's budget | 0.977 [0.938, 1.01] | 0.845 [0.712, 0.998] | 0.865 | no |
| cell inserts a second during | 1,651 [1,595, 1,680] | 1,651 [1,633, 1,695] | 1.000 | no |
| cell inserts during the window | 87,499 [84,021, 87,764] | 123,023 [113,591, 138,811] | 1.406 | yes |
| cell read p99 during / before | 1.11 [1.05, 1.25] | 1.01 [0.828, 1.18] | 0.904 | no |
| cell read p99 during / mean of before and after | 1.09 [0.99, 1.21] | 1.04 [0.953, 1.1] | 0.952 | no |
| cell read p99 ms after | 3.93 [3.54, 4.24] | 3.79 [3.33, 4] | 0.963 | no |
| cell read p99 ms before | 3.58 [3.35, 4.09] | 3.92 [3.31, 5.22] | 1.095 | no |
| cell read p99 ms during | 4.12 [3.83, 4.44] | 4.03 [3.66, 4.33] | 0.977 | no |
| cell read p99 share of W7's budget | 1.01 [0.959, 1.14] | 0.916 [0.753, 1.07] | 0.904 | no |
| cell reads a second during | 1,652 [1,596, 1,684] | 1,651 [1,631, 1,697] | 0.999 | no |
| cell reads during the window | 87,547 [84,182, 87,755] | 122,982 [113,712, 138,622] | 1.405 | yes |
| entries a second, the listings | 249,084 [241,630, 263,668] | 177,029 [155,345, 198,495] | 0.711 | yes |
| entries from memory, every member | 1 [1, 1] | 1 [1, 1] | 1.000 | no |
| europa's bytes walked an entry | 16,720 [16,720, 16,720] | 336 [336, 336] | 0.020 | yes |
| europa's entries from memory | 1 [1, 1] | 1 [1, 1] | 1.000 | no |
| europa's get pass failed | 0 [0, 0] | 0 [0, 0] | - | no |
| europa's get pass gets | 262,144 [262,144, 262,144] | 262,144 [262,144, 262,144] | 1.000 | no |
| europa's get pass not found | 0 [0, 0] | 0 [0, 0] | - | no |
| europa's get pass other bytes | 0 [0, 0] | 0 [0, 0] | - | no |
| europa's get pass s | 4.22 [3.62, 6.11] | 5.56 [3.71, 6.34] | 1.319 | no |
| europa's loop ns an entry | 601 [571, 631] | 675 [661, 738] | 1.124 | yes |
| every listing listed every object once (1 yes) | 1 [1, 1] | 1 [1, 1] | 1.000 | no |
| evicted_at_floor since the restart | 0 [0, 0] | 0 [0, 0] | - | no |
| evicted_by_budget since the restart | 0 [0, 0] | 0 [0, 0] | - | no |
| evicted_by_resident since the restart | 0 [0, 0] | 0 [0, 0] | - | no |
| hyperion's bytes walked an entry | 16,720 [16,720, 16,720] | 336 [336, 336] | 0.020 | yes |
| hyperion's entries from memory | 1 [1, 1] | 1 [1, 1] | 1.000 | no |
| hyperion's get pass failed | 0 [0, 0] | 0 [0, 0] | - | no |
| hyperion's get pass gets | 262,144 [262,144, 262,144] | 262,144 [262,144, 262,144] | 1.000 | no |
| hyperion's get pass not found | 0 [0, 0] | 0 [0, 0] | - | no |
| hyperion's get pass other bytes | 0 [0, 0] | 0 [0, 0] | - | no |
| hyperion's get pass s | 38.3 [37.4, 39.6] | 38 [37.6, 39.1] | 0.993 | no |
| listing window s | 52.6 [49.7, 54.2] | 74.1 [66, 84.4] | 1.408 | yes |
| longest scan step us since the restart | 1,868 [313, 3,831] | 1,503 [700, 2,809] | 0.804 | no |
| merge polls past 100 us in the arm | 366 [354, 401] | 188 [178, 198] | 0.513 | yes |
| scan steps past 1 ms since the restart | 1 [0, 7] | 0.5 [0, 2] | 0.500 | no |
| scan steps past 100 us since the restart | 85 [60, 218] | 59 [44, 77] | 0.694 | no |
| seconds a whole listing | 1.05 [0.994, 1.08] | 1.48 [1.32, 1.69] | 1.408 | yes |
| titan's bytes walked an entry | 16,720 [16,720, 16,720] | 336 [336, 336] | 0.020 | yes |
| titan's entries from memory | 1 [1, 1] | 1 [1, 1] | 1.000 | no |
| titan's get pass failed | 0 [0, 0] | 0 [0, 0] | - | no |
| titan's get pass gets | 262,144 [262,144, 262,144] | 262,144 [262,144, 262,144] | 1.000 | no |
| titan's get pass not found | 0 [0, 0] | 0 [0, 0] | - | no |
| titan's get pass other bytes | 0 [0, 0] | 0 [0, 0] | - | no |
| titan's get pass s | 38 [37.7, 38.3] | 38.3 [37.4, 38.5] | 1.008 | no |
| whole listings in the window | 50 [50, 50] | 50 [50, 50] | 1.000 | no |

side A, W7's read clause: median share 1.013, missed at the median, 2 of 4 rounds within
side A, W7's insert clause: median share 0.977, held at the median, 3 of 4 rounds within
side B, W7's read clause: median share 0.916, held at the median, 2 of 4 rounds within
side B, W7's insert clause: median share 0.845, held at the median, 4 of 4 rounds within
