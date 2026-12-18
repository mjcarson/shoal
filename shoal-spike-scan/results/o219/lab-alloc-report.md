side side A: 7a3c3559 docs(scans): O219's lab predictions and its traced cell, before any round; node e07d18087c4f4313; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 7a3c3559 docs(scans): O219's lab predictions and its traced cell, before any round; node e07d18087c4f4313; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| both arms bursts past 100 us europa | 45.0 [38.0, 49.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms bursts past 100 us hyperion | 253.0 [244.0, 261.0] | 33.5 [28.0, 42.0] | 0.132 | yes |
| both arms bursts past 100 us titan | 237.5 [229.0, 258.0] | 37.5 [34.0, 48.0] | 0.158 | yes |
| both arms bursts past 500 us europa | 9.0 [4.0, 10.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms bursts past 500 us hyperion | 54.0 [44.0, 59.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms bursts past 500 us titan | 47.0 [42.0, 52.0] | 1.0 [1.0, 1.0] | 0.021 | yes |
| both arms longest burst us europa | 1087.0 [788.0, 1287.0] | 79.0 [77.0, 97.0] | 0.073 | yes |
| both arms longest burst us hyperion | 4083.5 [3835.0, 4819.0] | 250.5 [248.0, 316.0] | 0.061 | yes |
| both arms longest burst us titan | 4497.5 [3530.0, 6513.0] | 739.5 [507.0, 1188.0] | 0.164 | yes |
| both arms longest return us europa | 168.5 [148.0, 171.0] | 73.0 [61.0, 91.0] | 0.433 | yes |
| both arms longest return us hyperion | 571.0 [343.0, 690.0] | 233.5 [212.0, 271.0] | 0.409 | yes |
| both arms longest return us titan | 414.0 [345.0, 441.0] | 726.5 [496.0, 1170.0] | 1.755 | yes |
| both arms runs of returns past 100 us europa | 41.5 [35.0, 42.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms runs of returns past 100 us hyperion | 181.0 [179.0, 185.0] | 7.0 [4.0, 11.0] | 0.039 | yes |
| both arms runs of returns past 100 us titan | 173.0 [161.0, 178.0] | 7.0 [4.0, 15.0] | 0.040 | yes |
| insert100 MiB returned/s europa | 2.6 [2.2, 3.0] | 2.7 [2.3, 3.1] | 1.048 | no |
| insert100 MiB returned/s hyperion | 5.6 [5.4, 6.0] | 3.3 [3.1, 3.4] | 0.585 | yes |
| insert100 MiB returned/s titan | 5.8 [5.7, 5.8] | 3.4 [3.2, 3.8] | 0.595 | yes |
| insert100 TLB sent/s europa | 15.2 [14.9, 24.0] | 30.9 [27.4, 34.6] | 2.034 | yes |
| insert100 TLB sent/s hyperion | 92.8 [80.6, 94.2] | 104.5 [96.9, 114.2] | 1.126 | yes |
| insert100 TLB sent/s titan | 116.8 [106.4, 136.5] | 129.3 [125.4, 146.6] | 1.107 | no |
| insert100 bursts past 100 us europa | 27.5 [26.0, 30.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 bursts past 100 us hyperion | 147.0 [143.0, 148.0] | 23.5 [21.0, 32.0] | 0.160 | yes |
| insert100 bursts past 100 us titan | 136.0 [132.0, 141.0] | 28.0 [20.0, 38.0] | 0.206 | yes |
| insert100 bursts past 500 us europa | 9.0 [4.0, 10.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 bursts past 500 us hyperion | 45.5 [38.0, 51.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 bursts past 500 us titan | 40.5 [35.0, 46.0] | 1.0 [1.0, 1.0] | 0.025 | yes |
| insert100 faults/s europa | 622.2 [546.7, 650.2] | 631.5 [551.6, 743.3] | 1.015 | no |
| insert100 faults/s hyperion | 877.8 [845.7, 891.3] | 645.8 [612.0, 714.2] | 0.736 | yes |
| insert100 faults/s titan | 876.4 [844.3, 929.5] | 646.8 [576.0, 712.5] | 0.738 | yes |
| insert100 longest burst us europa | 1087.0 [788.0, 1287.0] | 70.0 [67.0, 77.0] | 0.064 | yes |
| insert100 longest burst us hyperion | 4083.5 [3835.0, 4819.0] | 250.5 [248.0, 316.0] | 0.061 | yes |
| insert100 longest burst us titan | 4497.5 [3530.0, 6513.0] | 739.5 [507.0, 1188.0] | 0.164 | yes |
| insert100 longest return us europa | 148.0 [94.0, 169.0] | 60.0 [52.0, 63.0] | 0.405 | yes |
| insert100 longest return us hyperion | 529.5 [343.0, 690.0] | 233.5 [212.0, 271.0] | 0.441 | yes |
| insert100 longest return us titan | 414.0 [345.0, 441.0] | 726.5 [496.0, 1170.0] | 1.755 | yes |
| insert100 returns/s europa | 7.1 [6.3, 7.6] | 22.4 [19.5, 25.5] | 3.176 | yes |
| insert100 returns/s hyperion | 23.1 [21.6, 24.1] | 40.5 [38.8, 42.0] | 1.751 | yes |
| insert100 returns/s titan | 22.0 [20.8, 22.3] | 42.6 [40.2, 45.7] | 1.932 | yes |
| insert100 runs of returns past 100 us europa | 26.5 [24.0, 27.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 runs of returns past 100 us hyperion | 130.5 [129.0, 133.0] | 5.0 [1.0, 10.0] | 0.038 | yes |
| insert100 runs of returns past 100 us titan | 119.0 [115.0, 126.0] | 6.5 [2.0, 14.0] | 0.055 | yes |
| rw50 MiB returned/s europa | 7.4 [6.6, 9.1] | 7.2 [6.6, 7.4] | 0.967 | no |
| rw50 MiB returned/s hyperion | 7.2 [6.2, 7.7] | 3.7 [3.3, 4.1] | 0.513 | yes |
| rw50 MiB returned/s titan | 7.1 [6.7, 7.6] | 4.4 [4.1, 4.5] | 0.630 | yes |
| rw50 TLB sent/s europa | 14.9 [13.5, 18.4] | 23.0 [20.9, 24.2] | 1.548 | yes |
| rw50 TLB sent/s hyperion | 77.8 [73.3, 79.4] | 93.6 [91.5, 96.5] | 1.203 | yes |
| rw50 TLB sent/s titan | 106.6 [99.1, 118.7] | 117.1 [113.2, 126.1] | 1.099 | no |
| rw50 bursts past 100 us europa | 18.5 [10.0, 19.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 bursts past 100 us hyperion | 107.5 [97.0, 114.0] | 8.5 [7.0, 13.0] | 0.079 | yes |
| rw50 bursts past 100 us titan | 101.0 [97.0, 118.0] | 9.5 [8.0, 16.0] | 0.094 | yes |
| rw50 bursts past 500 us europa | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no |
| rw50 bursts past 500 us hyperion | 7.5 [6.0, 10.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 bursts past 500 us titan | 6.5 [6.0, 7.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 faults/s europa | 537.3 [520.9, 587.0] | 617.6 [563.3, 640.3] | 1.149 | no |
| rw50 faults/s hyperion | 630.8 [610.5, 718.1] | 417.7 [381.2, 481.1] | 0.662 | yes |
| rw50 faults/s titan | 664.8 [634.5, 684.2] | 484.6 [465.8, 504.1] | 0.729 | yes |
| rw50 longest burst us europa | 286.0 [271.0, 289.0] | 79.0 [68.0, 97.0] | 0.276 | yes |
| rw50 longest burst us hyperion | 1016.5 [885.0, 1457.0] | 162.5 [141.0, 206.0] | 0.160 | yes |
| rw50 longest burst us titan | 1147.0 [957.0, 1270.0] | 142.0 [122.0, 150.0] | 0.124 | yes |
| rw50 longest return us europa | 132.0 [95.0, 171.0] | 73.0 [61.0, 91.0] | 0.553 | yes |
| rw50 longest return us hyperion | 347.5 [226.0, 524.0] | 148.0 [119.0, 171.0] | 0.426 | yes |
| rw50 longest return us titan | 318.5 [269.0, 321.0] | 125.5 [115.0, 128.0] | 0.394 | yes |
| rw50 returns/s europa | 4.7 [4.3, 5.3] | 19.2 [19.1, 20.8] | 4.064 | yes |
| rw50 returns/s hyperion | 7.6 [7.3, 9.2] | 28.5 [25.9, 34.7] | 3.751 | yes |
| rw50 returns/s titan | 7.5 [7.2, 8.9] | 34.9 [34.3, 38.4] | 4.669 | yes |
| rw50 runs of returns past 100 us europa | 14.5 [11.0, 16.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 runs of returns past 100 us hyperion | 49.5 [48.0, 56.0] | 2.0 [1.0, 3.0] | 0.040 | yes |
| rw50 runs of returns past 100 us titan | 52.5 [44.0, 57.0] | 1.0 [0.0, 2.0] | 0.019 | yes |
