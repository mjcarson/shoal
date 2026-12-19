side side A: 63329833 docs(scans): O219 priced per call and per unit, in process, and the second cell's predictions; node 8930c0b09855bbf1; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 63329833 docs(scans): O219 priced per call and per unit, in process, and the second cell's predictions; node 8930c0b09855bbf1; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| both arms bursts past 100 us europa | 109.0 [103.0, 123.0] | 9.5 [9.0, 10.0] | 0.087 | yes |
| both arms bursts past 100 us hyperion | 193.5 [182.0, 200.0] | 60.0 [50.0, 70.0] | 0.310 | yes |
| both arms bursts past 100 us titan | 162.5 [147.0, 175.0] | 62.5 [58.0, 83.0] | 0.385 | yes |
| both arms bursts past 500 us europa | 41.0 [36.0, 46.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms bursts past 500 us hyperion | 67.0 [59.0, 69.0] | 0.5 [0.0, 1.0] | 0.007 | yes |
| both arms bursts past 500 us titan | 58.0 [48.0, 61.0] | 0.0 [0.0, 1.0] | 0.000 | yes |
| both arms longest burst us europa | 1343.5 [1084.0, 2211.0] | 136.0 [128.0, 168.0] | 0.101 | yes |
| both arms longest burst us hyperion | 3283.0 [2723.0, 3714.0] | 502.0 [326.0, 740.0] | 0.153 | yes |
| both arms longest burst us titan | 3031.5 [2465.0, 4859.0] | 439.5 [256.0, 757.0] | 0.145 | yes |
| both arms longest return us europa | 208.5 [170.0, 310.0] | 122.5 [114.0, 132.0] | 0.588 | yes |
| both arms longest return us hyperion | 567.5 [456.0, 682.0] | 483.5 [316.0, 717.0] | 0.852 | no |
| both arms longest return us titan | 599.5 [469.0, 615.0] | 429.0 [241.0, 738.0] | 0.716 | no |
| both arms runs of returns past 100 us europa | 106.0 [99.0, 122.0] | 6.0 [4.0, 7.0] | 0.057 | yes |
| both arms runs of returns past 100 us hyperion | 175.0 [162.0, 186.0] | 0.5 [0.0, 3.0] | 0.003 | yes |
| both arms runs of returns past 100 us titan | 150.5 [130.0, 162.0] | 0.5 [0.0, 1.0] | 0.003 | yes |
| insert100 MiB returned/s europa | 6.6 [5.5, 7.1] | 4.9 [4.5, 6.0] | 0.735 | no |
| insert100 MiB returned/s hyperion | 4.0 [3.9, 4.2] | 3.0 [2.4, 3.5] | 0.746 | yes |
| insert100 MiB returned/s titan | 4.0 [3.6, 4.5] | 3.2 [2.8, 3.4] | 0.787 | yes |
| insert100 TLB sent/s europa | 22.9 [18.5, 26.8] | 22.4 [18.0, 24.1] | 0.976 | no |
| insert100 TLB sent/s hyperion | 88.9 [80.4, 94.0] | 97.3 [89.2, 99.7] | 1.094 | no |
| insert100 TLB sent/s titan | 110.3 [103.2, 143.3] | 133.0 [113.9, 141.9] | 1.206 | no |
| insert100 bursts past 100 us europa | 56.5 [45.0, 59.0] | 7.5 [5.0, 8.0] | 0.133 | yes |
| insert100 bursts past 100 us hyperion | 112.0 [105.0, 120.0] | 31.0 [25.0, 42.0] | 0.277 | yes |
| insert100 bursts past 100 us titan | 95.0 [81.0, 107.0] | 33.0 [29.0, 39.0] | 0.347 | yes |
| insert100 bursts past 500 us europa | 23.5 [14.0, 25.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 bursts past 500 us hyperion | 42.0 [39.0, 46.0] | 0.5 [0.0, 1.0] | 0.012 | yes |
| insert100 bursts past 500 us titan | 41.0 [34.0, 45.0] | 0.0 [0.0, 1.0] | 0.000 | yes |
| insert100 faults/s europa | 618.9 [597.2, 723.5] | 681.6 [547.0, 732.3] | 1.101 | no |
| insert100 faults/s hyperion | 582.8 [558.1, 604.5] | 483.1 [390.8, 548.1] | 0.829 | yes |
| insert100 faults/s titan | 551.0 [512.9, 627.3] | 459.8 [451.0, 526.7] | 0.834 | no |
| insert100 longest burst us europa | 1251.5 [1084.0, 1362.0] | 129.0 [122.0, 168.0] | 0.103 | yes |
| insert100 longest burst us hyperion | 3283.0 [2723.0, 3714.0] | 457.5 [326.0, 740.0] | 0.139 | yes |
| insert100 longest burst us titan | 3031.5 [2465.0, 4859.0] | 439.5 [256.0, 757.0] | 0.145 | yes |
| insert100 longest return us europa | 208.5 [170.0, 310.0] | 117.5 [113.0, 132.0] | 0.564 | yes |
| insert100 longest return us hyperion | 567.5 [456.0, 682.0] | 442.5 [316.0, 717.0] | 0.780 | no |
| insert100 longest return us titan | 599.5 [469.0, 615.0] | 429.0 [241.0, 738.0] | 0.716 | no |
| insert100 returns/s europa | 13.9 [11.0, 14.5] | 14.9 [8.7, 16.5] | 1.070 | no |
| insert100 returns/s hyperion | 18.6 [17.4, 20.9] | 29.4 [27.1, 32.1] | 1.580 | yes |
| insert100 returns/s titan | 17.1 [14.4, 19.8] | 30.6 [26.6, 31.1] | 1.785 | yes |
| insert100 runs of returns past 100 us europa | 53.5 [44.0, 58.0] | 3.5 [3.0, 5.0] | 0.065 | yes |
| insert100 runs of returns past 100 us hyperion | 103.5 [95.0, 117.0] | 0.5 [0.0, 1.0] | 0.005 | yes |
| insert100 runs of returns past 100 us titan | 89.5 [76.0, 100.0] | 0.0 [0.0, 1.0] | 0.000 | yes |
| rw50 MiB returned/s europa | 6.3 [5.9, 7.0] | 4.7 [4.2, 5.5] | 0.741 | yes |
| rw50 MiB returned/s hyperion | 5.1 [4.5, 5.2] | 3.7 [3.5, 5.0] | 0.717 | no |
| rw50 MiB returned/s titan | 4.6 [4.0, 5.1] | 4.0 [3.2, 5.2] | 0.877 | no |
| rw50 TLB sent/s europa | 29.8 [27.3, 48.9] | 33.3 [20.8, 52.2] | 1.118 | no |
| rw50 TLB sent/s hyperion | 82.5 [75.5, 93.0] | 89.8 [77.9, 95.9] | 1.089 | no |
| rw50 TLB sent/s titan | 114.1 [95.3, 128.9] | 114.2 [99.7, 121.2] | 1.001 | no |
| rw50 bursts past 100 us europa | 59.0 [45.0, 64.0] | 2.5 [1.0, 4.0] | 0.042 | yes |
| rw50 bursts past 100 us hyperion | 81.0 [73.0, 85.0] | 26.5 [25.0, 33.0] | 0.327 | yes |
| rw50 bursts past 100 us titan | 68.5 [57.0, 75.0] | 32.5 [23.0, 44.0] | 0.474 | yes |
| rw50 bursts past 500 us europa | 21.0 [14.0, 22.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 bursts past 500 us hyperion | 23.5 [20.0, 26.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 bursts past 500 us titan | 16.0 [14.0, 18.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 faults/s europa | 530.4 [527.2, 592.1] | 521.8 [453.6, 566.2] | 0.984 | no |
| rw50 faults/s hyperion | 565.0 [562.1, 587.9] | 472.3 [441.4, 583.7] | 0.836 | no |
| rw50 faults/s titan | 493.8 [474.6, 537.2] | 416.4 [396.4, 512.9] | 0.843 | no |
| rw50 longest burst us europa | 1279.5 [907.0, 2211.0] | 132.0 [109.0, 137.0] | 0.103 | yes |
| rw50 longest burst us hyperion | 2034.0 [1737.0, 2285.0] | 292.5 [186.0, 454.0] | 0.144 | yes |
| rw50 longest burst us titan | 1645.0 [1460.0, 1949.0] | 229.5 [191.0, 263.0] | 0.140 | yes |
| rw50 longest return us europa | 137.0 [113.0, 187.0] | 115.0 [89.0, 124.0] | 0.839 | no |
| rw50 longest return us hyperion | 488.0 [281.0, 529.0] | 283.0 [179.0, 439.0] | 0.580 | no |
| rw50 longest return us titan | 364.0 [324.0, 439.0] | 219.0 [177.0, 255.0] | 0.602 | yes |
| rw50 returns/s europa | 21.5 [18.5, 23.0] | 19.1 [17.7, 25.8] | 0.888 | no |
| rw50 returns/s hyperion | 13.8 [10.4, 14.7] | 20.5 [13.5, 25.3] | 1.482 | no |
| rw50 returns/s titan | 9.8 [8.8, 12.4] | 20.7 [13.1, 23.7] | 2.099 | yes |
| rw50 runs of returns past 100 us europa | 58.5 [43.0, 64.0] | 1.5 [1.0, 4.0] | 0.026 | yes |
| rw50 runs of returns past 100 us hyperion | 70.0 [62.0, 77.0] | 0.0 [0.0, 2.0] | 0.000 | yes |
| rw50 runs of returns past 100 us titan | 60.5 [49.0, 68.0] | 0.0 [0.0, 1.0] | 0.000 | yes |