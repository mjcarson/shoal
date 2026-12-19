side side A: 63329833 docs(scans): O219 priced per call and per unit, in process, and the second cell's predictions; node 8930c0b09855bbf1; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 63329833 docs(scans): O219 priced per call and per unit, in process, and the second cell's predictions; node 8930c0b09855bbf1; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| both arms bursts past 100 us europa | 48.0 [45.0, 51.0] | 3.0 [1.0, 6.0] | 0.062 | yes |
| both arms bursts past 100 us hyperion | 250.0 [220.0, 262.0] | 79.0 [72.0, 96.0] | 0.316 | yes |
| both arms bursts past 100 us titan | 245.5 [233.0, 263.0] | 74.0 [68.0, 87.0] | 0.301 | yes |
| both arms bursts past 500 us europa | 11.0 [8.0, 14.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms bursts past 500 us hyperion | 53.5 [49.0, 58.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms bursts past 500 us titan | 53.5 [51.0, 59.0] | 0.0 [0.0, 1.0] | 0.000 | yes |
| both arms longest burst us europa | 1213.5 [885.0, 1670.0] | 116.0 [101.0, 165.0] | 0.096 | yes |
| both arms longest burst us hyperion | 4567.5 [3955.0, 6079.0] | 299.5 [281.0, 422.0] | 0.066 | yes |
| both arms longest burst us titan | 4657.5 [4250.0, 4849.0] | 372.0 [263.0, 702.0] | 0.080 | yes |
| both arms longest return us europa | 168.5 [150.0, 192.0] | 111.0 [97.0, 160.0] | 0.659 | no |
| both arms longest return us hyperion | 465.0 [434.0, 663.0] | 286.5 [254.0, 403.0] | 0.616 | yes |
| both arms longest return us titan | 492.5 [401.0, 656.0] | 366.5 [255.0, 693.0] | 0.744 | no |
| both arms runs of returns past 100 us europa | 45.0 [43.0, 47.0] | 1.5 [0.0, 2.0] | 0.033 | yes |
| both arms runs of returns past 100 us hyperion | 176.0 [169.0, 187.0] | 3.0 [0.0, 5.0] | 0.017 | yes |
| both arms runs of returns past 100 us titan | 176.5 [161.0, 183.0] | 1.5 [0.0, 3.0] | 0.008 | yes |
| insert100 MiB returned/s europa | 3.0 [2.6, 3.3] | 2.7 [1.4, 2.8] | 0.912 | no |
| insert100 MiB returned/s hyperion | 5.9 [5.4, 5.9] | 3.3 [3.2, 3.4] | 0.559 | yes |
| insert100 MiB returned/s titan | 5.9 [5.8, 6.2] | 3.6 [3.1, 3.6] | 0.605 | yes |
| insert100 TLB sent/s europa | 13.4 [12.3, 20.8] | 15.4 [13.1, 17.9] | 1.150 | no |
| insert100 TLB sent/s hyperion | 91.3 [89.6, 97.6] | 97.7 [92.4, 100.4] | 1.069 | no |
| insert100 TLB sent/s titan | 127.0 [110.4, 142.8] | 122.6 [114.4, 127.0] | 0.965 | no |
| insert100 bursts past 100 us europa | 31.5 [26.0, 36.0] | 1.5 [1.0, 5.0] | 0.048 | yes |
| insert100 bursts past 100 us hyperion | 140.0 [122.0, 154.0] | 31.5 [26.0, 37.0] | 0.225 | yes |
| insert100 bursts past 100 us titan | 140.5 [126.0, 147.0] | 32.0 [24.0, 40.0] | 0.228 | yes |
| insert100 bursts past 500 us europa | 11.0 [8.0, 14.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 bursts past 500 us hyperion | 46.0 [42.0, 47.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 bursts past 500 us titan | 47.0 [44.0, 49.0] | 0.0 [0.0, 1.0] | 0.000 | yes |
| insert100 faults/s europa | 483.0 [447.2, 631.7] | 552.5 [397.2, 602.3] | 1.144 | no |
| insert100 faults/s hyperion | 889.3 [830.5, 927.4] | 604.7 [591.5, 645.7] | 0.680 | yes |
| insert100 faults/s titan | 892.0 [860.6, 967.5] | 583.5 [533.3, 638.4] | 0.654 | yes |
| insert100 longest burst us europa | 1213.5 [885.0, 1670.0] | 115.5 [101.0, 165.0] | 0.095 | yes |
| insert100 longest burst us hyperion | 4567.5 [3955.0, 6079.0] | 299.5 [257.0, 422.0] | 0.066 | yes |
| insert100 longest burst us titan | 4657.5 [4250.0, 4849.0] | 372.0 [240.0, 702.0] | 0.080 | yes |
| insert100 longest return us europa | 168.5 [150.0, 192.0] | 111.0 [97.0, 160.0] | 0.659 | no |
| insert100 longest return us hyperion | 465.0 [379.0, 663.0] | 286.5 [248.0, 403.0] | 0.616 | no |
| insert100 longest return us titan | 492.5 [401.0, 656.0] | 366.5 [234.0, 693.0] | 0.744 | no |
| insert100 returns/s europa | 8.3 [7.8, 9.4] | 9.2 [5.1, 10.3] | 1.114 | no |
| insert100 returns/s hyperion | 23.1 [22.7, 23.8] | 25.8 [24.8, 26.7] | 1.115 | yes |
| insert100 returns/s titan | 23.0 [22.3, 24.0] | 26.7 [23.5, 29.1] | 1.160 | no |
| insert100 runs of returns past 100 us europa | 30.0 [26.0, 34.0] | 0.0 [0.0, 1.0] | 0.000 | yes |
| insert100 runs of returns past 100 us hyperion | 119.5 [113.0, 138.0] | 0.5 [0.0, 1.0] | 0.004 | yes |
| insert100 runs of returns past 100 us titan | 125.0 [112.0, 129.0] | 1.5 [0.0, 2.0] | 0.012 | yes |
| rw50 MiB returned/s europa | 6.8 [6.3, 8.7] | 6.7 [6.5, 8.2] | 0.984 | no |
| rw50 MiB returned/s hyperion | 7.5 [7.0, 8.1] | 5.1 [4.2, 5.5] | 0.688 | yes |
| rw50 MiB returned/s titan | 6.9 [6.5, 8.4] | 4.5 [3.3, 5.8] | 0.656 | yes |
| rw50 TLB sent/s europa | 13.3 [10.1, 55.6] | 12.4 [10.3, 14.3] | 0.932 | no |
| rw50 TLB sent/s hyperion | 78.1 [73.3, 83.2] | 78.8 [70.9, 91.5] | 1.009 | no |
| rw50 TLB sent/s titan | 107.5 [97.2, 114.4] | 105.6 [100.3, 106.0] | 0.982 | no |
| rw50 bursts past 100 us europa | 17.0 [12.0, 21.0] | 1.0 [0.0, 2.0] | 0.059 | yes |
| rw50 bursts past 100 us hyperion | 105.0 [92.0, 124.0] | 47.5 [41.0, 64.0] | 0.452 | yes |
| rw50 bursts past 100 us titan | 105.5 [99.0, 123.0] | 45.5 [36.0, 48.0] | 0.431 | yes |
| rw50 bursts past 500 us europa | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no |
| rw50 bursts past 500 us hyperion | 9.0 [4.0, 11.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 bursts past 500 us titan | 7.5 [5.0, 10.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 faults/s europa | 565.2 [534.8, 596.2] | 497.1 [454.7, 527.9] | 0.880 | yes |
| rw50 faults/s hyperion | 694.0 [664.3, 726.3] | 551.0 [507.6, 564.9] | 0.794 | yes |
| rw50 faults/s titan | 689.4 [661.0, 718.3] | 522.5 [452.3, 549.0] | 0.758 | yes |
| rw50 longest burst us europa | 254.0 [227.0, 268.0] | 107.0 [94.0, 115.0] | 0.421 | yes |
| rw50 longest burst us hyperion | 1094.5 [700.0, 1245.0] | 290.5 [267.0, 315.0] | 0.265 | yes |
| rw50 longest burst us titan | 1089.5 [963.0, 1225.0] | 251.0 [178.0, 273.0] | 0.230 | yes |
| rw50 longest return us europa | 109.5 [85.0, 155.0] | 87.0 [78.0, 98.0] | 0.795 | no |
| rw50 longest return us hyperion | 387.0 [303.0, 434.0] | 271.0 [254.0, 305.0] | 0.700 | no |
| rw50 longest return us titan | 397.5 [317.0, 476.0] | 233.5 [168.0, 263.0] | 0.587 | yes |
| rw50 returns/s europa | 4.9 [4.5, 5.6] | 7.3 [7.0, 8.7] | 1.486 | yes |
| rw50 returns/s hyperion | 8.5 [7.8, 9.5] | 12.4 [11.4, 13.7] | 1.454 | yes |
| rw50 returns/s titan | 7.6 [7.5, 10.9] | 12.9 [10.4, 13.6] | 1.699 | no |
| rw50 runs of returns past 100 us europa | 14.5 [11.0, 20.0] | 1.0 [0.0, 2.0] | 0.069 | yes |
| rw50 runs of returns past 100 us hyperion | 55.0 [49.0, 59.0] | 2.5 [0.0, 4.0] | 0.045 | yes |
| rw50 runs of returns past 100 us titan | 51.5 [48.0, 55.0] | 0.0 [0.0, 1.0] | 0.000 | yes |