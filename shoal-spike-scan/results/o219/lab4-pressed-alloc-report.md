side side A: 0b79ade5 perf(scans): O219 owed purges returned before evicting, and the fourth cell's predictions; node 0d150129037f6e14; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 0b79ade5 perf(scans): O219 owed purges returned before evicting, and the fourth cell's predictions; node 0d150129037f6e14; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| both arms bursts past 100 us europa | 111.0 [96.0, 119.0] | 33.5 [33.0, 45.0] | 0.302 | yes |
| both arms bursts past 100 us hyperion | 185.5 [179.0, 206.0] | 105.5 [99.0, 123.0] | 0.569 | yes |
| both arms bursts past 100 us titan | 150.5 [147.0, 169.0] | 94.5 [80.0, 128.0] | 0.628 | yes |
| both arms bursts past 500 us europa | 40.0 [34.0, 51.0] | 16.5 [11.0, 17.0] | 0.412 | yes |
| both arms bursts past 500 us hyperion | 61.0 [53.0, 69.0] | 15.0 [12.0, 19.0] | 0.246 | yes |
| both arms bursts past 500 us titan | 51.0 [39.0, 58.0] | 12.5 [7.0, 14.0] | 0.245 | yes |
| both arms longest burst us europa | 1530.5 [1410.0, 1757.0] | 1818.0 [1241.0, 2135.0] | 1.188 | no |
| both arms longest burst us hyperion | 2415.5 [2187.0, 3148.0] | 3184.5 [2854.0, 3654.0] | 1.318 | no |
| both arms longest burst us titan | 2691.5 [1806.0, 3590.0] | 3762.5 [2789.0, 5694.0] | 1.398 | no |
| both arms longest return us europa | 175.5 [146.0, 210.0] | 174.5 [161.0, 207.0] | 0.994 | no |
| both arms longest return us hyperion | 548.5 [546.0, 834.0] | 392.0 [270.0, 573.0] | 0.715 | no |
| both arms longest return us titan | 654.5 [474.0, 798.0] | 510.5 [365.0, 586.0] | 0.780 | no |
| both arms runs of returns past 100 us europa | 107.5 [92.0, 115.0] | 31.0 [28.0, 43.0] | 0.288 | yes |
| both arms runs of returns past 100 us hyperion | 170.5 [159.0, 185.0] | 17.0 [14.0, 23.0] | 0.100 | yes |
| both arms runs of returns past 100 us titan | 133.5 [127.0, 152.0] | 16.0 [8.0, 19.0] | 0.120 | yes |
| insert100 MiB returned/s europa | 7.1 [4.8, 7.2] | 6.1 [4.9, 6.7] | 0.862 | no |
| insert100 MiB returned/s hyperion | 4.0 [3.9, 4.2] | 3.4 [3.1, 3.7] | 0.852 | yes |
| insert100 MiB returned/s titan | 4.1 [3.9, 4.2] | 3.4 [3.2, 4.1] | 0.830 | no |
| insert100 TLB sent/s europa | 25.6 [19.5, 35.0] | 22.5 [20.6, 24.4] | 0.878 | no |
| insert100 TLB sent/s hyperion | 89.8 [85.2, 97.2] | 87.8 [86.0, 97.3] | 0.979 | no |
| insert100 TLB sent/s titan | 108.2 [104.8, 109.0] | 118.5 [102.4, 135.6] | 1.095 | no |
| insert100 bursts past 100 us europa | 54.5 [47.0, 62.0] | 28.0 [26.0, 36.0] | 0.514 | yes |
| insert100 bursts past 100 us hyperion | 106.0 [103.0, 118.0] | 57.0 [56.0, 59.0] | 0.538 | yes |
| insert100 bursts past 100 us titan | 92.0 [82.0, 100.0] | 58.5 [39.0, 73.0] | 0.636 | yes |
| insert100 bursts past 500 us europa | 18.0 [14.0, 26.0] | 12.5 [11.0, 16.0] | 0.694 | no |
| insert100 bursts past 500 us hyperion | 39.0 [35.0, 45.0] | 14.0 [10.0, 17.0] | 0.359 | yes |
| insert100 bursts past 500 us titan | 35.0 [29.0, 39.0] | 10.5 [7.0, 12.0] | 0.300 | yes |
| insert100 faults/s europa | 764.5 [655.5, 789.8] | 692.0 [634.0, 773.9] | 0.905 | no |
| insert100 faults/s hyperion | 565.4 [543.5, 578.3] | 448.1 [432.9, 461.6] | 0.793 | yes |
| insert100 faults/s titan | 519.7 [469.5, 587.4] | 463.4 [448.2, 477.1] | 0.892 | no |
| insert100 longest burst us europa | 1406.5 [1219.0, 1644.0] | 1818.0 [1241.0, 2135.0] | 1.293 | no |
| insert100 longest burst us hyperion | 2291.0 [2040.0, 3148.0] | 3184.5 [2854.0, 3654.0] | 1.390 | no |
| insert100 longest burst us titan | 2691.5 [1782.0, 3590.0] | 3762.5 [2789.0, 5694.0] | 1.398 | no |
| insert100 longest return us europa | 175.5 [146.0, 210.0] | 174.5 [131.0, 207.0] | 0.994 | no |
| insert100 longest return us hyperion | 513.5 [359.0, 594.0] | 383.0 [270.0, 573.0] | 0.746 | no |
| insert100 longest return us titan | 654.5 [474.0, 798.0] | 464.5 [360.0, 586.0] | 0.710 | no |
| insert100 returns/s europa | 14.7 [11.2, 17.0] | 13.1 [11.4, 15.7] | 0.892 | no |
| insert100 returns/s hyperion | 19.1 [18.0, 19.8] | 15.9 [14.6, 16.6] | 0.832 | yes |
| insert100 returns/s titan | 15.9 [13.5, 17.4] | 14.9 [14.3, 16.7] | 0.935 | no |
| insert100 runs of returns past 100 us europa | 52.5 [45.0, 60.0] | 24.5 [24.0, 36.0] | 0.467 | yes |
| insert100 runs of returns past 100 us hyperion | 102.5 [94.0, 109.0] | 15.5 [12.0, 20.0] | 0.151 | yes |
| insert100 runs of returns past 100 us titan | 82.5 [77.0, 92.0] | 13.0 [8.0, 15.0] | 0.158 | yes |
| rw50 MiB returned/s europa | 6.2 [5.7, 7.6] | 5.3 [5.0, 6.2] | 0.843 | no |
| rw50 MiB returned/s hyperion | 5.5 [4.9, 6.1] | 4.5 [4.0, 5.8] | 0.831 | no |
| rw50 MiB returned/s titan | 4.8 [4.0, 5.8] | 4.1 [4.0, 4.8] | 0.857 | no |
| rw50 TLB sent/s europa | 32.4 [29.9, 47.4] | 37.0 [32.3, 43.7] | 1.143 | no |
| rw50 TLB sent/s hyperion | 83.0 [80.6, 86.6] | 83.8 [75.7, 92.5] | 1.009 | no |
| rw50 TLB sent/s titan | 102.8 [89.8, 110.5] | 105.8 [94.5, 128.2] | 1.030 | no |
| rw50 bursts past 100 us europa | 56.0 [49.0, 58.0] | 7.0 [4.0, 9.0] | 0.125 | yes |
| rw50 bursts past 100 us hyperion | 80.5 [74.0, 88.0] | 48.5 [40.0, 67.0] | 0.602 | yes |
| rw50 bursts past 100 us titan | 63.5 [55.0, 69.0] | 42.5 [24.0, 59.0] | 0.669 | no |
| rw50 bursts past 500 us europa | 22.5 [19.0, 25.0] | 2.0 [0.0, 5.0] | 0.089 | yes |
| rw50 bursts past 500 us hyperion | 21.0 [17.0, 27.0] | 2.0 [0.0, 2.0] | 0.095 | yes |
| rw50 bursts past 500 us titan | 16.0 [10.0, 19.0] | 1.5 [0.0, 3.0] | 0.094 | yes |
| rw50 faults/s europa | 595.6 [490.7, 654.9] | 569.8 [524.7, 580.3] | 0.957 | no |
| rw50 faults/s hyperion | 580.1 [500.7, 635.8] | 521.4 [481.8, 614.2] | 0.899 | no |
| rw50 faults/s titan | 482.4 [478.6, 530.6] | 473.1 [427.3, 537.9] | 0.981 | no |
| rw50 longest burst us europa | 1335.5 [1078.0, 1757.0] | 919.5 [430.0, 1576.0] | 0.689 | no |
| rw50 longest burst us hyperion | 2113.5 [1463.0, 2539.0] | 1665.0 [375.0, 2473.0] | 0.788 | no |
| rw50 longest burst us titan | 1689.5 [1111.0, 2020.0] | 1203.0 [372.0, 1597.0] | 0.712 | no |
| rw50 longest return us europa | 114.0 [84.0, 137.0] | 125.0 [94.0, 161.0] | 1.096 | no |
| rw50 longest return us hyperion | 548.5 [443.0, 834.0] | 277.5 [236.0, 360.0] | 0.506 | yes |
| rw50 longest return us titan | 409.0 [369.0, 531.0] | 354.5 [346.0, 457.0] | 0.867 | no |
| rw50 returns/s europa | 21.9 [19.5, 22.9] | 21.3 [20.1, 22.7] | 0.972 | no |
| rw50 returns/s hyperion | 12.7 [11.2, 15.3] | 13.7 [10.8, 16.7] | 1.075 | no |
| rw50 returns/s titan | 9.6 [8.1, 12.2] | 11.0 [10.0, 15.1] | 1.152 | no |
| rw50 runs of returns past 100 us europa | 54.5 [47.0, 56.0] | 6.5 [4.0, 7.0] | 0.119 | yes |
| rw50 runs of returns past 100 us hyperion | 69.0 [63.0, 76.0] | 2.0 [1.0, 3.0] | 0.029 | yes |
| rw50 runs of returns past 100 us titan | 52.0 [48.0, 60.0] | 3.0 [0.0, 4.0] | 0.058 | yes |
