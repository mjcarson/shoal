side side A: dbdf32d3 perf(scans): O219 owed purges paid in steps before evicting, and the fifth cell's predictions; node d5cf87ef79cc7b13; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: dbdf32d3 perf(scans): O219 owed purges paid in steps before evicting, and the fifth cell's predictions; node d5cf87ef79cc7b13; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| both arms bursts past 100 us europa | 57.5 [47.0, 59.0] | 6.0 [1.0, 7.0] | 0.104 | yes |
| both arms bursts past 100 us hyperion | 238.0 [203.0, 254.0] | 272.0 [232.0, 324.0] | 1.143 | no |
| both arms bursts past 100 us titan | 235.5 [223.0, 251.0] | 284.5 [249.0, 296.0] | 1.208 | no |
| both arms bursts past 500 us europa | 9.0 [7.0, 11.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms bursts past 500 us hyperion | 53.5 [51.0, 62.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms bursts past 500 us titan | 51.5 [48.0, 56.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms longest burst us europa | 1241.0 [927.0, 1483.0] | 147.0 [107.0, 168.0] | 0.118 | yes |
| both arms longest burst us hyperion | 5687.0 [4018.0, 7628.0] | 399.5 [317.0, 425.0] | 0.070 | yes |
| both arms longest burst us titan | 4104.0 [3037.0, 6402.0] | 308.5 [277.0, 422.0] | 0.075 | yes |
| both arms longest return us europa | 169.5 [119.0, 174.0] | 142.0 [102.0, 159.0] | 0.838 | no |
| both arms longest return us hyperion | 476.0 [360.0, 620.0] | 384.5 [300.0, 409.0] | 0.808 | no |
| both arms longest return us titan | 530.0 [340.0, 631.0] | 299.0 [266.0, 405.0] | 0.564 | no |
| both arms runs of returns past 100 us europa | 52.5 [42.0, 53.0] | 0.0 [0.0, 2.0] | 0.000 | yes |
| both arms runs of returns past 100 us hyperion | 181.0 [155.0, 186.0] | 0.5 [0.0, 3.0] | 0.003 | yes |
| both arms runs of returns past 100 us titan | 174.5 [142.0, 186.0] | 1.0 [0.0, 2.0] | 0.006 | yes |
| insert100 MiB returned/s europa | 2.9 [2.4, 3.4] | 2.4 [2.2, 2.6] | 0.807 | no |
| insert100 MiB returned/s hyperion | 5.7 [5.5, 5.9] | 4.3 [4.0, 4.9] | 0.752 | yes |
| insert100 MiB returned/s titan | 5.7 [5.2, 6.3] | 4.3 [4.2, 4.6] | 0.754 | yes |
| insert100 TLB sent/s europa | 16.0 [13.2, 24.9] | 15.2 [14.6, 49.9] | 0.955 | no |
| insert100 TLB sent/s hyperion | 96.8 [90.7, 102.4] | 87.0 [83.8, 90.5] | 0.898 | yes |
| insert100 TLB sent/s titan | 116.3 [112.2, 148.7] | 111.1 [103.0, 138.5] | 0.955 | no |
| insert100 bursts past 100 us europa | 33.5 [28.0, 34.0] | 5.0 [1.0, 7.0] | 0.149 | yes |
| insert100 bursts past 100 us hyperion | 134.0 [120.0, 142.0] | 207.5 [161.0, 252.0] | 1.549 | yes |
| insert100 bursts past 100 us titan | 135.5 [112.0, 153.0] | 207.0 [179.0, 225.0] | 1.528 | yes |
| insert100 bursts past 500 us europa | 9.0 [7.0, 11.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 bursts past 500 us hyperion | 45.5 [44.0, 48.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 bursts past 500 us titan | 44.5 [41.0, 52.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 faults/s europa | 555.8 [496.9, 612.8] | 493.3 [471.4, 526.5] | 0.888 | no |
| insert100 faults/s hyperion | 889.7 [827.6, 935.5] | 591.8 [526.1, 676.5] | 0.665 | yes |
| insert100 faults/s titan | 842.3 [810.1, 911.3] | 610.5 [483.4, 631.8] | 0.725 | yes |
| insert100 longest burst us europa | 1241.0 [927.0, 1483.0] | 145.5 [107.0, 168.0] | 0.117 | yes |
| insert100 longest burst us hyperion | 5687.0 [4018.0, 7628.0] | 399.5 [317.0, 425.0] | 0.070 | yes |
| insert100 longest burst us titan | 4104.0 [3037.0, 6402.0] | 296.0 [275.0, 310.0] | 0.072 | yes |
| insert100 longest return us europa | 126.5 [98.0, 166.0] | 131.5 [102.0, 159.0] | 1.040 | no |
| insert100 longest return us hyperion | 437.5 [360.0, 620.0] | 384.5 [300.0, 409.0] | 0.879 | no |
| insert100 longest return us titan | 530.0 [310.0, 631.0] | 286.5 [266.0, 300.0] | 0.541 | yes |
| insert100 returns/s europa | 8.1 [7.7, 9.6] | 8.0 [7.7, 8.1] | 0.984 | no |
| insert100 returns/s hyperion | 24.1 [23.2, 24.7] | 17.7 [15.5, 19.1] | 0.736 | yes |
| insert100 returns/s titan | 22.3 [19.2, 23.9] | 17.0 [16.7, 17.5] | 0.760 | yes |
| insert100 runs of returns past 100 us europa | 31.5 [26.0, 33.0] | 0.0 [0.0, 2.0] | 0.000 | yes |
| insert100 runs of returns past 100 us hyperion | 123.0 [110.0, 127.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 runs of returns past 100 us titan | 120.0 [97.0, 132.0] | 0.0 [0.0, 1.0] | 0.000 | yes |
| rw50 MiB returned/s europa | 7.4 [6.8, 9.1] | 6.7 [6.2, 7.1] | 0.906 | no |
| rw50 MiB returned/s hyperion | 7.2 [6.7, 7.6] | 6.4 [6.1, 6.7] | 0.892 | no |
| rw50 MiB returned/s titan | 6.8 [6.2, 7.5] | 6.7 [5.6, 7.0] | 0.973 | no |
| rw50 TLB sent/s europa | 12.1 [10.8, 12.6] | 14.4 [12.5, 19.0] | 1.184 | no |
| rw50 TLB sent/s hyperion | 82.7 [80.5, 84.2] | 79.7 [73.7, 84.6] | 0.963 | no |
| rw50 TLB sent/s titan | 106.5 [101.6, 110.6] | 100.2 [92.9, 112.6] | 0.941 | no |
| rw50 bursts past 100 us europa | 23.5 [19.0, 26.0] | 0.0 [0.0, 2.0] | 0.000 | yes |
| rw50 bursts past 100 us hyperion | 104.0 [83.0, 112.0] | 71.5 [51.0, 78.0] | 0.688 | yes |
| rw50 bursts past 100 us titan | 105.5 [87.0, 111.0] | 71.5 [70.0, 83.0] | 0.678 | yes |
| rw50 bursts past 500 us europa | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no |
| rw50 bursts past 500 us hyperion | 8.0 [7.0, 14.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 bursts past 500 us titan | 6.5 [4.0, 8.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 faults/s europa | 577.1 [516.5, 605.6] | 511.4 [490.4, 544.3] | 0.886 | no |
| rw50 faults/s hyperion | 670.9 [599.8, 717.7] | 593.6 [573.5, 630.8] | 0.885 | no |
| rw50 faults/s titan | 663.6 [621.5, 680.6] | 604.4 [579.2, 640.7] | 0.911 | no |
| rw50 longest burst us europa | 289.0 [253.0, 307.0] | 93.5 [86.0, 160.0] | 0.324 | yes |
| rw50 longest burst us hyperion | 1085.0 [800.0, 1283.0] | 266.5 [214.0, 339.0] | 0.246 | yes |
| rw50 longest burst us titan | 950.0 [796.0, 1062.0] | 288.0 [238.0, 422.0] | 0.303 | yes |
| rw50 longest return us europa | 142.5 [103.0, 174.0] | 78.0 [74.0, 154.0] | 0.547 | no |
| rw50 longest return us hyperion | 328.0 [269.0, 510.0] | 249.5 [203.0, 321.0] | 0.761 | no |
| rw50 longest return us titan | 384.5 [340.0, 420.0] | 271.0 [229.0, 405.0] | 0.705 | no |
| rw50 returns/s europa | 5.1 [4.6, 6.2] | 7.9 [7.5, 8.5] | 1.543 | yes |
| rw50 returns/s hyperion | 8.4 [7.9, 9.4] | 9.2 [8.3, 9.9] | 1.093 | no |
| rw50 returns/s titan | 7.3 [6.7, 7.9] | 9.5 [8.4, 10.2] | 1.288 | yes |
| rw50 runs of returns past 100 us europa | 20.0 [16.0, 22.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 runs of returns past 100 us hyperion | 57.5 [45.0, 60.0] | 0.5 [0.0, 3.0] | 0.009 | yes |
| rw50 runs of returns past 100 us titan | 53.5 [45.0, 56.0] | 0.5 [0.0, 2.0] | 0.009 | yes |
