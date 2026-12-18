side side A: 7a3c3559 docs(scans): O219's lab predictions and its traced cell, before any round; node e07d18087c4f4313; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 7a3c3559 docs(scans): O219's lab predictions and its traced cell, before any round; node e07d18087c4f4313; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| both arms bursts past 100 us europa | 106.0 [86.0, 110.0] | 1.0 [0.0, 2.0] | 0.009 | yes |
| both arms bursts past 100 us hyperion | 190.5 [161.0, 198.0] | 35.5 [27.0, 57.0] | 0.186 | yes |
| both arms bursts past 100 us titan | 179.0 [176.0, 196.0] | 43.0 [37.0, 58.0] | 0.240 | yes |
| both arms bursts past 500 us europa | 41.5 [34.0, 44.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms bursts past 500 us hyperion | 56.5 [55.0, 63.0] | 0.0 [0.0, 1.0] | 0.000 | yes |
| both arms bursts past 500 us titan | 57.0 [55.0, 60.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms longest burst us europa | 1805.0 [1574.0, 2382.0] | 124.5 [87.0, 145.0] | 0.069 | yes |
| both arms longest burst us hyperion | 2964.0 [2770.0, 3019.0] | 419.0 [287.0, 756.0] | 0.141 | yes |
| both arms longest burst us titan | 2825.0 [2435.0, 3322.0] | 277.5 [194.0, 296.0] | 0.098 | yes |
| both arms longest return us europa | 217.0 [194.0, 381.0] | 114.5 [80.0, 137.0] | 0.528 | yes |
| both arms longest return us hyperion | 482.0 [409.0, 638.0] | 399.0 [262.0, 735.0] | 0.828 | no |
| both arms longest return us titan | 727.0 [467.0, 829.0] | 262.0 [185.0, 281.0] | 0.360 | yes |
| both arms runs of returns past 100 us europa | 103.0 [80.0, 107.0] | 0.5 [0.0, 1.0] | 0.005 | yes |
| both arms runs of returns past 100 us hyperion | 172.0 [146.0, 180.0] | 5.0 [3.0, 10.0] | 0.029 | yes |
| both arms runs of returns past 100 us titan | 160.0 [158.0, 178.0] | 6.5 [6.0, 9.0] | 0.041 | yes |
| insert100 MiB returned/s europa | 6.4 [5.5, 7.1] | 4.7 [3.7, 5.3] | 0.743 | yes |
| insert100 MiB returned/s hyperion | 4.0 [3.9, 4.6] | 3.0 [2.4, 3.5] | 0.746 | yes |
| insert100 MiB returned/s titan | 4.3 [4.0, 4.5] | 3.2 [2.9, 3.6] | 0.737 | yes |
| insert100 TLB sent/s europa | 25.4 [20.0, 27.5] | 33.5 [29.0, 40.0] | 1.323 | yes |
| insert100 TLB sent/s hyperion | 84.5 [83.1, 87.7] | 104.5 [99.3, 109.6] | 1.237 | yes |
| insert100 TLB sent/s titan | 119.3 [115.0, 141.3] | 135.4 [128.1, 143.5] | 1.135 | no |
| insert100 bursts past 100 us europa | 55.0 [43.0, 56.0] | 0.5 [0.0, 1.0] | 0.009 | yes |
| insert100 bursts past 100 us hyperion | 109.0 [83.0, 115.0] | 25.0 [17.0, 42.0] | 0.229 | yes |
| insert100 bursts past 100 us titan | 111.0 [110.0, 116.0] | 35.0 [27.0, 52.0] | 0.315 | yes |
| insert100 bursts past 500 us europa | 20.0 [16.0, 23.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 bursts past 500 us hyperion | 38.5 [34.0, 40.0] | 0.0 [0.0, 1.0] | 0.000 | yes |
| insert100 bursts past 500 us titan | 37.0 [35.0, 44.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 faults/s europa | 704.8 [684.3, 728.1] | 697.7 [683.4, 811.0] | 0.990 | no |
| insert100 faults/s hyperion | 578.4 [525.0, 603.0] | 522.9 [464.8, 536.5] | 0.904 | no |
| insert100 faults/s titan | 606.1 [598.4, 617.3] | 523.3 [490.2, 589.7] | 0.863 | yes |
| insert100 longest burst us europa | 1217.0 [1159.0, 1322.0] | 94.5 [77.0, 114.0] | 0.078 | yes |
| insert100 longest burst us hyperion | 2871.0 [2770.0, 3019.0] | 419.0 [287.0, 756.0] | 0.146 | yes |
| insert100 longest burst us titan | 2825.0 [2435.0, 3322.0] | 277.5 [194.0, 296.0] | 0.098 | yes |
| insert100 longest return us europa | 217.0 [194.0, 381.0] | 84.0 [66.0, 94.0] | 0.387 | yes |
| insert100 longest return us hyperion | 482.0 [409.0, 638.0] | 399.0 [262.0, 735.0] | 0.828 | no |
| insert100 longest return us titan | 617.0 [467.0, 829.0] | 262.0 [185.0, 281.0] | 0.425 | yes |
| insert100 returns/s europa | 13.6 [10.8, 15.1] | 25.8 [22.1, 32.9] | 1.896 | yes |
| insert100 returns/s hyperion | 18.2 [15.6, 19.3] | 41.3 [35.0, 47.7] | 2.264 | yes |
| insert100 returns/s titan | 18.9 [17.3, 20.1] | 43.2 [39.3, 46.5] | 2.285 | yes |
| insert100 runs of returns past 100 us europa | 53.0 [41.0, 55.0] | 0.5 [0.0, 1.0] | 0.009 | yes |
| insert100 runs of returns past 100 us hyperion | 102.0 [76.0, 108.0] | 2.0 [1.0, 7.0] | 0.020 | yes |
| insert100 runs of returns past 100 us titan | 102.5 [101.0, 107.0] | 5.0 [3.0, 9.0] | 0.049 | yes |
| rw50 MiB returned/s europa | 6.4 [5.6, 6.9] | 5.5 [4.4, 6.2] | 0.863 | no |
| rw50 MiB returned/s hyperion | 5.3 [5.0, 5.8] | 4.0 [3.9, 4.1] | 0.767 | yes |
| rw50 MiB returned/s titan | 4.7 [4.2, 5.4] | 3.9 [3.4, 4.2] | 0.825 | no |
| rw50 TLB sent/s europa | 29.5 [26.7, 41.6] | 43.5 [40.1, 47.9] | 1.475 | no |
| rw50 TLB sent/s hyperion | 85.4 [79.0, 87.7] | 101.1 [97.1, 104.4] | 1.184 | yes |
| rw50 TLB sent/s titan | 113.4 [97.6, 136.2] | 131.0 [122.0, 132.1] | 1.155 | no |
| rw50 bursts past 100 us europa | 50.0 [43.0, 56.0] | 0.5 [0.0, 1.0] | 0.010 | yes |
| rw50 bursts past 100 us hyperion | 81.0 [78.0, 84.0] | 11.5 [8.0, 15.0] | 0.142 | yes |
| rw50 bursts past 100 us titan | 66.0 [65.0, 85.0] | 8.0 [5.0, 11.0] | 0.121 | yes |
| rw50 bursts past 500 us europa | 20.5 [18.0, 23.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 bursts past 500 us hyperion | 20.0 [17.0, 23.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 bursts past 500 us titan | 19.0 [13.0, 25.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 faults/s europa | 584.9 [520.3, 602.7] | 639.6 [533.0, 693.4] | 1.094 | no |
| rw50 faults/s hyperion | 527.1 [508.5, 585.4] | 523.4 [498.1, 535.9] | 0.993 | no |
| rw50 faults/s titan | 509.3 [448.8, 575.2] | 449.8 [367.2, 459.0] | 0.883 | no |
| rw50 longest burst us europa | 1805.0 [1574.0, 2382.0] | 119.0 [87.0, 145.0] | 0.066 | yes |
| rw50 longest burst us hyperion | 2458.0 [2042.0, 2959.0] | 152.0 [116.0, 183.0] | 0.062 | yes |
| rw50 longest burst us titan | 2183.5 [2131.0, 2503.0] | 135.5 [125.0, 139.0] | 0.062 | yes |
| rw50 longest return us europa | 155.5 [105.0, 192.0] | 112.0 [80.0, 137.0] | 0.720 | no |
| rw50 longest return us hyperion | 386.5 [300.0, 490.0] | 125.0 [104.0, 177.0] | 0.323 | yes |
| rw50 longest return us titan | 382.5 [308.0, 826.0] | 106.5 [87.0, 131.0] | 0.278 | yes |
| rw50 returns/s europa | 19.0 [17.5, 20.9] | 39.3 [35.0, 43.9] | 2.071 | yes |
| rw50 returns/s hyperion | 12.2 [12.1, 13.1] | 40.6 [38.5, 43.3] | 3.327 | yes |
| rw50 returns/s titan | 11.3 [8.5, 15.9] | 41.6 [35.2, 42.4] | 3.666 | yes |
| rw50 runs of returns past 100 us europa | 48.5 [39.0, 55.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 runs of returns past 100 us hyperion | 71.0 [68.0, 72.0] | 2.5 [1.0, 5.0] | 0.035 | yes |
| rw50 runs of returns past 100 us titan | 56.0 [55.0, 76.0] | 1.5 [0.0, 3.0] | 0.027 | yes |
