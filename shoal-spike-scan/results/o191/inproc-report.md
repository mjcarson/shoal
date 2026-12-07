## what_a_scattered_listing_reads, reading on held against on

| Inline | Figure | Held | On | On / held | Disjoint |
| ---: | --- | ---: | ---: | ---: | --- |
| 16 KiB | archived entries a read | 2.832 [2.832, 2.832] | 43.92 [43.92, 43.92] | 15.509 | yes |
| 16 KiB | device bytes an entry | 511.2 [511.2, 511.2] | 347.2 [347.2, 347.2] | 0.679 | yes |
| 16 KiB | entries a second | 37,491 [36,426, 38,018] | 188,387 [174,701, 206,433] | 5.025 | yes |
| 16 KiB | kept share of the archived | 0 [0, 0] | 0.9495 [0.9495, 0.9495] | - | yes |
| 1 KiB | archived entries a read | 2.832 [2.832, 2.832] | 43.92 [43.92, 43.92] | 15.509 | yes |
| 1 KiB | device bytes an entry | 511.2 [511.2, 511.2] | 347.2 [347.2, 347.2] | 0.679 | yes |
| 1 KiB | entries a second | 37,729 [36,561, 38,151] | 191,176 [174,880, 205,267] | 5.067 | yes |
| 1 KiB | kept share of the archived | 0 [0, 0] | 0.9495 [0.9495, 0.9495] | - | yes |

## what_a_merge_costs, reading on held against on

| State | Item | Rows | Way | Figure | Held | On | On / held | Disjoint |
| --- | ---: | ---: | --- | --- | ---: | ---: | ---: | --- |
| resident | 64 B | 200,000 | a sum of every row's kind | reads a walk | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | 200,000 | a sum of every row's kind | shard cpu ns a row | 705.1 [702.4, 717.1] | 706.7 [702.8, 710.8] | 1.002 | no |
| resident | 64 B | 200,000 | a sum of every row's kind | shard kernel ns a row | 75 [50, 100] | 50 [50, 50] | 0.667 | no |
| resident | 64 B | 200,000 | a sum of every row's kind | wall s | 0.1431 [0.1426, 0.1457] | 0.1435 [0.1427, 0.1443] | 1.003 | no |
| resident | 64 B | 200,000 | a sum of every row's kind | read on a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | 200,000 | a sum of every row's kind | kept a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | reads a walk | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | shard cpu ns a row | 557 [556.3, 566.6] | 557.6 [556.2, 560.4] | 1.001 | no |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | shard kernel ns a row | 50 [50, 50] | 75 [0, 100] | 1.500 | no |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | wall s | 0.1136 [0.1135, 0.1158] | 0.1138 [0.1135, 0.1143] | 1.001 | no |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | read on a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | 200,000 | filtered, one kind in a hundred | kept a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | 200,000 | projected to its title | reads a walk | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | 200,000 | projected to its title | shard cpu ns a row | 720.3 [719, 745.4] | 719.3 [718.8, 719.7] | 0.999 | no |
| resident | 64 B | 200,000 | projected to its title | shard kernel ns a row | 125 [100, 150] | 125 [50, 200] | 1.000 | no |
| resident | 64 B | 200,000 | projected to its title | wall s | 0.1535 [0.1532, 0.1588] | 0.1532 [0.1532, 0.1533] | 0.998 | no |
| resident | 64 B | 200,000 | projected to its title | read on a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | 200,000 | projected to its title | kept a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | 200,000 | rows | reads a walk | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | 200,000 | rows | shard cpu ns a row | 850.6 [849.3, 860.8] | 849.6 [849.3, 851.5] | 0.999 | no |
| resident | 64 B | 200,000 | rows | shard kernel ns a row | 125 [100, 150] | 125 [100, 150] | 1.000 | no |
| resident | 64 B | 200,000 | rows | wall s | 0.182 [0.1816, 0.1847] | 0.1818 [0.1817, 0.1822] | 0.999 | no |
| resident | 64 B | 200,000 | rows | read on a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 64 B | 200,000 | rows | kept a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 200,000 | a sum of every row's kind | reads a walk | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 200,000 | a sum of every row's kind | shard cpu ns a row | 880.7 [880.4, 892.4] | 883.1 [879.2, 889.4] | 1.003 | no |
| resident | 1000 B | 200,000 | a sum of every row's kind | shard kernel ns a row | 75 [50, 100] | 100 [0, 100] | 1.333 | no |
| resident | 1000 B | 200,000 | a sum of every row's kind | wall s | 0.1824 [0.1819, 0.1835] | 0.1822 [0.1817, 0.1831] | 0.999 | no |
| resident | 1000 B | 200,000 | a sum of every row's kind | read on a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 200,000 | a sum of every row's kind | kept a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | reads a walk | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | shard cpu ns a row | 639.3 [634.6, 643.5] | 634.7 [633.8, 639.7] | 0.993 | no |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | shard kernel ns a row | 100 [50, 100] | 100 [50, 150] | 1.000 | no |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | wall s | 0.1322 [0.131, 0.1328] | 0.1317 [0.1312, 0.1321] | 0.996 | no |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | read on a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 200,000 | filtered, one kind in a hundred | kept a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 200,000 | projected to its title | reads a walk | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 200,000 | projected to its title | shard cpu ns a row | 775.7 [773.3, 796.4] | 773.8 [770.6, 775.6] | 0.998 | no |
| resident | 1000 B | 200,000 | projected to its title | shard kernel ns a row | 125 [100, 150] | 150 [100, 150] | 1.200 | no |
| resident | 1000 B | 200,000 | projected to its title | wall s | 0.1642 [0.1633, 0.1681] | 0.1634 [0.1628, 0.1639] | 0.995 | no |
| resident | 1000 B | 200,000 | projected to its title | read on a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 200,000 | projected to its title | kept a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 200,000 | rows | reads a walk | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 200,000 | rows | shard cpu ns a row | 1,206 [1,203, 1,219] | 1,203 [1,202, 1,206] | 0.997 | no |
| resident | 1000 B | 200,000 | rows | shard kernel ns a row | 250 [250, 300] | 250 [200, 300] | 1.000 | no |
| resident | 1000 B | 200,000 | rows | wall s | 0.2631 [0.2612, 0.2649] | 0.262 [0.2609, 0.2626] | 0.996 | no |
| resident | 1000 B | 200,000 | rows | read on a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 200,000 | rows | kept a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 50,000 | a sum of every row's kind | reads a walk | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 50,000 | a sum of every row's kind | shard cpu ns a row | 1,489 [1,470, 1,494] | 1,488 [1,481, 1,492] | 1.000 | no |
| resident | 1000 B | 50,000 | a sum of every row's kind | shard kernel ns a row | 200 [200, 200] | 300 [200, 400] | 1.500 | no |
| resident | 1000 B | 50,000 | a sum of every row's kind | wall s | 0.07577 [0.07458, 0.07605] | 0.07573 [0.07542, 0.07597] | 0.999 | no |
| resident | 1000 B | 50,000 | a sum of every row's kind | read on a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 50,000 | a sum of every row's kind | kept a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | reads a walk | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | shard cpu ns a row | 1,157 [1,151, 1,207] | 1,153 [1,153, 1,162] | 0.996 | no |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | shard kernel ns a row | 200 [200, 400] | 200 [200, 200] | 1.000 | no |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | wall s | 0.05998 [0.05895, 0.06192] | 0.05908 [0.05904, 0.05951] | 0.985 | no |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | read on a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 50,000 | filtered, one kind in a hundred | kept a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 50,000 | projected to its title | reads a walk | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 50,000 | projected to its title | shard cpu ns a row | 1,377 [1,374, 1,379] | 1,377 [1,372, 1,382] | 1.000 | no |
| resident | 1000 B | 50,000 | projected to its title | shard kernel ns a row | 400 [200, 400] | 200 [200, 400] | 0.500 | no |
| resident | 1000 B | 50,000 | projected to its title | wall s | 0.07096 [0.07082, 0.07139] | 0.07096 [0.0708, 0.07123] | 1.000 | no |
| resident | 1000 B | 50,000 | projected to its title | read on a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 50,000 | projected to its title | kept a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 50,000 | rows | reads a walk | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 50,000 | rows | shard cpu ns a row | 1,804 [1,794, 1,825] | 1,800 [1,796, 1,806] | 0.998 | no |
| resident | 1000 B | 50,000 | rows | shard kernel ns a row | 400 [400, 600] | 300 [200, 400] | 0.750 | no |
| resident | 1000 B | 50,000 | rows | wall s | 0.09708 [0.09652, 0.1005] | 0.09769 [0.09624, 0.09979] | 1.006 | no |
| resident | 1000 B | 50,000 | rows | read on a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | 1000 B | 50,000 | rows | kept a scan | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | 64 B | 200,000 | a sum of every row's kind | reads a walk | 4 [4, 4] | 0.09093 [0.09093, 0.09093] | 0.023 | yes |
| archived | 64 B | 200,000 | a sum of every row's kind | shard cpu ns a row | 1,725 [1,719, 1,727] | 1,067 [1,061, 1,075] | 0.619 | yes |
| archived | 64 B | 200,000 | a sum of every row's kind | shard kernel ns a row | 625 [600, 650] | 75 [50, 100] | 0.120 | yes |
| archived | 64 B | 200,000 | a sum of every row's kind | wall s | 2.038 [2.012, 2.057] | 0.4393 [0.4023, 0.4688] | 0.216 | yes |
| archived | 64 B | 200,000 | a sum of every row's kind | read on a scan | 0 [0, 0] | 197,215 [197,215, 197,215] | - | yes |
| archived | 64 B | 200,000 | a sum of every row's kind | kept a scan | 0 [0, 0] | 197,215 [197,215, 197,215] | - | yes |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | reads a walk | 4 [4, 4] | 0.2774 [0.2774, 0.2774] | 0.069 | yes |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | shard cpu ns a row | 1,734 [1,732, 1,736] | 1,120 [1,113, 1,125] | 0.646 | yes |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | shard kernel ns a row | 650 [550, 650] | 125 [100, 150] | 0.192 | yes |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | wall s | 2.04 [2.022, 2.059] | 0.5023 [0.4811, 0.5277] | 0.246 | yes |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | read on a scan | 0 [0, 0] | 191,825 [191,825, 191,825] | - | yes |
| archived | 64 B | 200,000 | filtered, one kind in a hundred | kept a scan | 0 [0, 0] | 191,825 [191,825, 191,825] | - | yes |
| archived | 64 B | 200,000 | projected to its title | reads a walk | 3.978 [3.978, 3.978] | 0.264 [0.264, 0.264] | 0.066 | yes |
| archived | 64 B | 200,000 | projected to its title | shard cpu ns a row | 1,936 [1,935, 1,937] | 1,220 [1,207, 1,247] | 0.630 | yes |
| archived | 64 B | 200,000 | projected to its title | shard kernel ns a row | 700 [600, 750] | 150 [100, 200] | 0.214 | yes |
| archived | 64 B | 200,000 | projected to its title | wall s | 2.143 [2.122, 2.163] | 0.5062 [0.4828, 0.5388] | 0.236 | yes |
| archived | 64 B | 200,000 | projected to its title | read on a scan | 0 [0, 0] | 191,718 [191,718, 191,718] | - | yes |
| archived | 64 B | 200,000 | projected to its title | kept a scan | 0 [0, 0] | 191,718 [191,718, 191,718] | - | yes |
| archived | 64 B | 200,000 | rows | reads a walk | 3.978 [3.978, 3.978] | 0.264 [0.264, 0.264] | 0.066 | yes |
| archived | 64 B | 200,000 | rows | shard cpu ns a row | 1,932 [1,928, 1,933] | 1,218 [1,217, 1,230] | 0.631 | yes |
| archived | 64 B | 200,000 | rows | shard kernel ns a row | 675 [650, 750] | 150 [100, 200] | 0.222 | yes |
| archived | 64 B | 200,000 | rows | wall s | 2.124 [2.121, 2.159] | 0.5059 [0.4857, 0.5257] | 0.238 | yes |
| archived | 64 B | 200,000 | rows | read on a scan | 0 [0, 0] | 191,718 [191,718, 191,718] | - | yes |
| archived | 64 B | 200,000 | rows | kept a scan | 0 [0, 0] | 191,718 [191,718, 191,718] | - | yes |
| archived | 1000 B | 200,000 | a sum of every row's kind | reads a walk | 19.44 [19.44, 19.44] | 1.491 [1.491, 1.491] | 0.077 | yes |
| archived | 1000 B | 200,000 | a sum of every row's kind | shard cpu ns a row | 4,424 [4,395, 4,433] | 2,048 [2,042, 2,054] | 0.463 | yes |
| archived | 1000 B | 200,000 | a sum of every row's kind | shard kernel ns a row | 2,275 [2,150, 2,350] | 400 [350, 450] | 0.176 | yes |
| archived | 1000 B | 200,000 | a sum of every row's kind | wall s | 7.576 [7.488, 7.651] | 2.336 [2.297, 2.373] | 0.308 | yes |
| archived | 1000 B | 200,000 | a sum of every row's kind | read on a scan | 0 [0, 0] | 186,829 [186,829, 186,829] | - | yes |
| archived | 1000 B | 200,000 | a sum of every row's kind | kept a scan | 0 [0, 0] | 186,829 [186,829, 186,829] | - | yes |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | reads a walk | 19.44 [19.44, 19.44] | 1.503 [1.503, 1.503] | 0.077 | yes |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | shard cpu ns a row | 4,459 [4,425, 4,475] | 2,068 [2,063, 2,074] | 0.464 | yes |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | shard kernel ns a row | 2,275 [2,200, 2,400] | 400 [400, 450] | 0.176 | yes |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | wall s | 7.584 [7.49, 7.683] | 2.338 [2.301, 2.375] | 0.308 | yes |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | read on a scan | 0 [0, 0] | 186,657 [186,657, 186,657] | - | yes |
| archived | 1000 B | 200,000 | filtered, one kind in a hundred | kept a scan | 0 [0, 0] | 186,657 [186,657, 186,657] | - | yes |
| archived | 1000 B | 200,000 | projected to its title | reads a walk | 19.03 [19.03, 19.03] | 1.762 [1.762, 1.762] | 0.093 | yes |
| archived | 1000 B | 200,000 | projected to its title | shard cpu ns a row | 4,602 [4,580, 4,617] | 2,143 [2,133, 2,147] | 0.466 | yes |
| archived | 1000 B | 200,000 | projected to its title | shard kernel ns a row | 2,300 [2,250, 2,300] | 475 [450, 550] | 0.207 | yes |
| archived | 1000 B | 200,000 | projected to its title | wall s | 7.657 [7.577, 7.734] | 2.39 [2.35, 2.427] | 0.312 | yes |
| archived | 1000 B | 200,000 | projected to its title | read on a scan | 0 [0, 0] | 184,886 [184,886, 184,886] | - | yes |
| archived | 1000 B | 200,000 | projected to its title | kept a scan | 0 [0, 0] | 184,886 [184,886, 184,886] | - | yes |
| archived | 1000 B | 200,000 | rows | reads a walk | 18.99 [18.99, 18.99] | 1.802 [1.802, 1.802] | 0.095 | yes |
| archived | 1000 B | 200,000 | rows | shard cpu ns a row | 4,939 [4,890, 6,918] | 2,415 [2,371, 2,503] | 0.489 | yes |
| archived | 1000 B | 200,000 | rows | shard kernel ns a row | 2,575 [2,350, 3,100] | 675 [600, 800] | 0.262 | yes |
| archived | 1000 B | 200,000 | rows | wall s | 7.759 [7.673, 9.625] | 2.397 [2.359, 2.434] | 0.309 | yes |
| archived | 1000 B | 200,000 | rows | read on a scan | 0 [0, 0] | 184,717 [184,717, 184,717] | - | yes |
| archived | 1000 B | 200,000 | rows | kept a scan | 0 [0, 0] | 184,717 [184,717, 184,717] | - | yes |
| archived | 1000 B | 50,000 | a sum of every row's kind | reads a walk | 5.104 [5.104, 5.104] | 0.1122 [0.1122, 0.1122] | 0.022 | yes |
| archived | 1000 B | 50,000 | a sum of every row's kind | shard cpu ns a row | 6,232 [6,229, 6,238] | 2,279 [2,277, 2,290] | 0.366 | yes |
| archived | 1000 B | 50,000 | a sum of every row's kind | shard kernel ns a row | 3,000 [2,800, 3,000] | 400 [400, 400] | 0.133 | yes |
| archived | 1000 B | 50,000 | a sum of every row's kind | wall s | 2.211 [2.145, 2.28] | 0.5136 [0.4777, 0.5508] | 0.232 | yes |
| archived | 1000 B | 50,000 | a sum of every row's kind | read on a scan | 0 [0, 0] | 48,974 [48,974, 48,974] | - | yes |
| archived | 1000 B | 50,000 | a sum of every row's kind | kept a scan | 0 [0, 0] | 48,974 [48,974, 48,974] | - | yes |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | reads a walk | 5.104 [5.104, 5.104] | 0.1122 [0.1122, 0.1122] | 0.022 | yes |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | shard cpu ns a row | 6,269 [6,267, 6,279] | 2,329 [2,322, 2,349] | 0.371 | yes |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | shard kernel ns a row | 2,800 [2,800, 3,000] | 600 [400, 600] | 0.214 | yes |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | wall s | 2.223 [2.136, 2.279] | 0.5155 [0.4884, 0.542] | 0.232 | yes |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | read on a scan | 0 [0, 0] | 48,974 [48,974, 48,974] | - | yes |
| archived | 1000 B | 50,000 | filtered, one kind in a hundred | kept a scan | 0 [0, 0] | 48,974 [48,974, 48,974] | - | yes |
| archived | 1000 B | 50,000 | projected to its title | reads a walk | 5.081 [5.081, 5.081] | 0.1584 [0.1584, 0.1584] | 0.031 | yes |
| archived | 1000 B | 50,000 | projected to its title | shard cpu ns a row | 6,503 [6,495, 6,509] | 2,556 [2,510, 2,561] | 0.393 | yes |
| archived | 1000 B | 50,000 | projected to its title | shard kernel ns a row | 2,800 [2,600, 3,000] | 400 [400, 600] | 0.143 | yes |
| archived | 1000 B | 50,000 | projected to its title | wall s | 2.259 [2.209, 2.304] | 0.5226 [0.5004, 0.5428] | 0.231 | yes |
| archived | 1000 B | 50,000 | projected to its title | read on a scan | 0 [0, 0] | 48,595 [48,595, 48,595] | - | yes |
| archived | 1000 B | 50,000 | projected to its title | kept a scan | 0 [0, 0] | 48,595 [48,595, 48,595] | - | yes |
| archived | 1000 B | 50,000 | rows | reads a walk | 5.075 [5.075, 5.075] | 0.1838 [0.1838, 0.1838] | 0.036 | yes |
| archived | 1000 B | 50,000 | rows | shard cpu ns a row | 6,778 [6,752, 6,810] | 2,769 [2,729, 2,796] | 0.409 | yes |
| archived | 1000 B | 50,000 | rows | shard kernel ns a row | 2,900 [2,800, 3,400] | 700 [400, 800] | 0.241 | yes |
| archived | 1000 B | 50,000 | rows | wall s | 2.266 [2.206, 2.319] | 0.5308 [0.5153, 0.5468] | 0.234 | yes |
| archived | 1000 B | 50,000 | rows | read on a scan | 0 [0, 0] | 48,496 [48,496, 48,496] | - | yes |
| archived | 1000 B | 50,000 | rows | kept a scan | 0 [0, 0] | 48,496 [48,496, 48,496] | - | yes |

