side side A: dbdf32d3 perf(scans): O219 owed purges paid in steps before evicting, and the fifth cell's predictions; node d5cf87ef79cc7b13; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: dbdf32d3 perf(scans): O219 owed purges paid in steps before evicting, and the fifth cell's predictions; node d5cf87ef79cc7b13; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| both arms bursts past 100 us europa | 106.5 [90.0, 117.0] | 10.0 [7.0, 12.0] | 0.094 | yes |
| both arms bursts past 100 us hyperion | 197.5 [176.0, 201.0] | 111.5 [106.0, 115.0] | 0.565 | yes |
| both arms bursts past 100 us titan | 174.5 [157.0, 197.0] | 105.0 [97.0, 118.0] | 0.602 | yes |
| both arms bursts past 500 us europa | 45.0 [35.0, 48.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms bursts past 500 us hyperion | 58.5 [57.0, 64.0] | 0.0 [0.0, 1.0] | 0.000 | yes |
| both arms bursts past 500 us titan | 56.5 [50.0, 59.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms longest burst us europa | 1780.5 [1312.0, 2626.0] | 144.5 [129.0, 158.0] | 0.081 | yes |
| both arms longest burst us hyperion | 2350.0 [2083.0, 2857.0] | 406.0 [319.0, 605.0] | 0.173 | yes |
| both arms longest burst us titan | 3123.5 [2857.0, 4324.0] | 416.0 [356.0, 474.0] | 0.133 | yes |
| both arms longest return us europa | 252.0 [188.0, 307.0] | 129.0 [116.0, 152.0] | 0.512 | yes |
| both arms longest return us hyperion | 563.5 [542.0, 606.0] | 397.0 [309.0, 588.0] | 0.705 | no |
| both arms longest return us titan | 530.5 [451.0, 628.0] | 408.0 [338.0, 464.0] | 0.769 | no |
| both arms runs of returns past 100 us europa | 103.0 [89.0, 115.0] | 2.5 [1.0, 5.0] | 0.024 | yes |
| both arms runs of returns past 100 us hyperion | 181.0 [158.0, 187.0] | 0.0 [0.0, 1.0] | 0.000 | yes |
| both arms runs of returns past 100 us titan | 161.0 [142.0, 181.0] | 1.5 [0.0, 2.0] | 0.009 | yes |
| insert100 MiB returned/s europa | 7.5 [6.1, 8.3] | 5.5 [4.8, 6.4] | 0.732 | no |
| insert100 MiB returned/s hyperion | 3.8 [3.8, 3.9] | 3.4 [2.8, 3.4] | 0.883 | yes |
| insert100 MiB returned/s titan | 4.1 [4.1, 4.3] | 3.7 [3.0, 4.4] | 0.899 | no |
| insert100 TLB sent/s europa | 24.4 [22.9, 482.3] | 22.2 [18.6, 25.0] | 0.910 | no |
| insert100 TLB sent/s hyperion | 87.8 [83.7, 89.1] | 86.4 [74.5, 87.7] | 0.985 | no |
| insert100 TLB sent/s titan | 117.3 [106.0, 129.0] | 114.9 [106.8, 124.7] | 0.979 | no |
| insert100 bursts past 100 us europa | 55.5 [47.0, 62.0] | 5.0 [3.0, 10.0] | 0.090 | yes |
| insert100 bursts past 100 us hyperion | 108.0 [93.0, 121.0] | 58.5 [57.0, 67.0] | 0.542 | yes |
| insert100 bursts past 100 us titan | 109.5 [98.0, 120.0] | 64.0 [58.0, 69.0] | 0.584 | yes |
| insert100 bursts past 500 us europa | 21.0 [20.0, 23.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 bursts past 500 us hyperion | 38.5 [33.0, 43.0] | 0.0 [0.0, 1.0] | 0.000 | yes |
| insert100 bursts past 500 us titan | 38.0 [30.0, 41.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 faults/s europa | 714.3 [621.4, 749.4] | 714.0 [646.6, 757.6] | 1.000 | no |
| insert100 faults/s hyperion | 590.5 [557.6, 621.8] | 436.1 [414.8, 485.6] | 0.738 | yes |
| insert100 faults/s titan | 603.2 [590.8, 633.6] | 476.7 [440.5, 490.4] | 0.790 | yes |
| insert100 longest burst us europa | 1502.5 [1221.0, 1629.0] | 130.5 [127.0, 157.0] | 0.087 | yes |
| insert100 longest burst us hyperion | 2350.0 [2083.0, 2629.0] | 406.0 [317.0, 605.0] | 0.173 | yes |
| insert100 longest burst us titan | 3123.5 [2857.0, 4324.0] | 373.0 [323.0, 474.0] | 0.119 | yes |
| insert100 longest return us europa | 251.0 [188.0, 307.0] | 126.0 [116.0, 152.0] | 0.502 | yes |
| insert100 longest return us hyperion | 466.0 [342.0, 606.0] | 397.0 [309.0, 588.0] | 0.852 | no |
| insert100 longest return us titan | 510.5 [405.0, 628.0] | 360.0 [320.0, 464.0] | 0.705 | no |
| insert100 returns/s europa | 14.4 [13.8, 15.6] | 14.4 [11.1, 15.3] | 1.001 | no |
| insert100 returns/s hyperion | 18.6 [17.1, 18.9] | 15.2 [13.9, 17.1] | 0.818 | no |
| insert100 returns/s titan | 18.9 [17.8, 19.6] | 16.1 [15.0, 17.0] | 0.848 | yes |
| insert100 runs of returns past 100 us europa | 54.5 [45.0, 59.0] | 1.5 [0.0, 2.0] | 0.028 | yes |
| insert100 runs of returns past 100 us hyperion | 103.0 [90.0, 117.0] | 0.0 [0.0, 1.0] | 0.000 | yes |
| insert100 runs of returns past 100 us titan | 104.5 [89.0, 114.0] | 1.0 [0.0, 1.0] | 0.010 | yes |
| rw50 MiB returned/s europa | 6.1 [5.1, 9.7] | 5.4 [4.2, 6.1] | 0.878 | no |
| rw50 MiB returned/s hyperion | 5.2 [4.8, 5.6] | 4.8 [4.3, 5.1] | 0.925 | no |
| rw50 MiB returned/s titan | 4.2 [4.1, 5.0] | 4.2 [3.7, 4.6] | 0.982 | no |
| rw50 TLB sent/s europa | 27.2 [24.2, 31.4] | 27.7 [23.1, 31.9] | 1.021 | no |
| rw50 TLB sent/s hyperion | 76.6 [75.2, 84.3] | 76.5 [75.3, 83.7] | 0.999 | no |
| rw50 TLB sent/s titan | 117.3 [96.3, 152.4] | 109.0 [100.1, 112.5] | 0.929 | no |
| rw50 bursts past 100 us europa | 47.0 [36.0, 70.0] | 4.0 [2.0, 6.0] | 0.085 | yes |
| rw50 bursts past 100 us hyperion | 85.0 [79.0, 93.0] | 50.0 [45.0, 58.0] | 0.588 | yes |
| rw50 bursts past 100 us titan | 65.0 [59.0, 77.0] | 40.0 [34.0, 56.0] | 0.615 | yes |
| rw50 bursts past 500 us europa | 23.5 [15.0, 26.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 bursts past 500 us hyperion | 21.0 [17.0, 26.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 bursts past 500 us titan | 18.5 [15.0, 23.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 faults/s europa | 584.2 [509.1, 644.3] | 554.3 [535.2, 580.1] | 0.949 | no |
| rw50 faults/s hyperion | 553.4 [542.3, 555.5] | 528.6 [483.9, 547.7] | 0.955 | no |
| rw50 faults/s titan | 484.8 [471.8, 538.9] | 478.3 [427.0, 500.1] | 0.987 | no |
| rw50 longest burst us europa | 1622.0 [1056.0, 2626.0] | 120.5 [107.0, 158.0] | 0.074 | yes |
| rw50 longest burst us hyperion | 2147.0 [1379.0, 2857.0] | 318.0 [316.0, 343.0] | 0.148 | yes |
| rw50 longest burst us titan | 1734.5 [1479.0, 2252.0] | 353.5 [209.0, 442.0] | 0.204 | yes |
| rw50 longest return us europa | 127.5 [95.0, 265.0] | 113.0 [101.0, 131.0] | 0.886 | no |
| rw50 longest return us hyperion | 479.0 [329.0, 574.0] | 306.0 [300.0, 325.0] | 0.639 | yes |
| rw50 longest return us titan | 431.5 [384.0, 491.0] | 334.0 [190.0, 434.0] | 0.774 | no |
| rw50 returns/s europa | 20.0 [16.3, 25.0] | 21.7 [17.3, 26.0] | 1.085 | no |
| rw50 returns/s hyperion | 12.7 [12.2, 14.7] | 13.7 [11.8, 15.9] | 1.081 | no |
| rw50 returns/s titan | 10.4 [10.3, 13.1] | 12.1 [9.4, 12.6] | 1.164 | no |
| rw50 runs of returns past 100 us europa | 47.5 [34.0, 68.0] | 1.5 [0.0, 3.0] | 0.032 | yes |
| rw50 runs of returns past 100 us hyperion | 72.5 [68.0, 81.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 runs of returns past 100 us titan | 56.0 [53.0, 68.0] | 0.5 [0.0, 1.0] | 0.009 | yes |
