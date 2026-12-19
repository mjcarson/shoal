side side A: 9abdad55 docs(scans): O219 a whole run a whole budget, the fork's 5a8e0a6, and the third cell's predictions; node 4e7181b2c7156695; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 9abdad55 docs(scans): O219 a whole run a whole budget, the fork's 5a8e0a6, and the third cell's predictions; node 4e7181b2c7156695; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| both arms bursts past 100 us europa | 47.5 [42.0, 61.0] | 5.5 [4.0, 8.0] | 0.116 | yes |
| both arms bursts past 100 us hyperion | 231.0 [206.0, 244.0] | 297.0 [269.0, 335.0] | 1.286 | yes |
| both arms bursts past 100 us titan | 239.5 [218.0, 246.0] | 284.5 [236.0, 334.0] | 1.188 | no |
| both arms bursts past 500 us europa | 8.0 [6.0, 16.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms bursts past 500 us hyperion | 54.0 [45.0, 56.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms bursts past 500 us titan | 48.0 [42.0, 50.0] | 0.5 [0.0, 2.0] | 0.010 | yes |
| both arms longest burst us europa | 1011.0 [882.0, 1196.0] | 134.0 [127.0, 146.0] | 0.133 | yes |
| both arms longest burst us hyperion | 4799.5 [3771.0, 5860.0] | 454.0 [302.0, 464.0] | 0.095 | yes |
| both arms longest burst us titan | 5473.5 [3737.0, 7029.0] | 491.5 [307.0, 661.0] | 0.090 | yes |
| both arms longest return us europa | 147.0 [121.0, 202.0] | 129.5 [121.0, 141.0] | 0.881 | no |
| both arms longest return us hyperion | 594.0 [474.0, 765.0] | 439.5 [285.0, 455.0] | 0.740 | yes |
| both arms longest return us titan | 487.0 [428.0, 528.0] | 475.0 [303.0, 639.0] | 0.975 | no |
| both arms runs of returns past 100 us europa | 44.5 [39.0, 57.0] | 1.5 [1.0, 2.0] | 0.034 | yes |
| both arms runs of returns past 100 us hyperion | 172.0 [147.0, 183.0] | 0.5 [0.0, 4.0] | 0.003 | yes |
| both arms runs of returns past 100 us titan | 169.5 [163.0, 178.0] | 0.5 [0.0, 2.0] | 0.003 | yes |
| insert100 MiB returned/s europa | 2.7 [2.5, 4.4] | 2.2 [1.7, 3.1] | 0.804 | no |
| insert100 MiB returned/s hyperion | 5.8 [5.6, 6.0] | 4.9 [4.5, 5.2] | 0.832 | yes |
| insert100 MiB returned/s titan | 5.7 [5.5, 5.7] | 4.3 [4.1, 4.7] | 0.769 | yes |
| insert100 TLB sent/s europa | 14.5 [13.5, 19.5] | 15.9 [12.4, 16.9] | 1.095 | no |
| insert100 TLB sent/s hyperion | 92.1 [89.4, 98.3] | 85.6 [83.2, 96.9] | 0.929 | no |
| insert100 TLB sent/s titan | 117.6 [109.5, 136.8] | 112.6 [105.3, 119.0] | 0.957 | no |
| insert100 bursts past 100 us europa | 31.0 [26.0, 39.0] | 4.5 [4.0, 7.0] | 0.145 | yes |
| insert100 bursts past 100 us hyperion | 130.0 [121.0, 141.0] | 239.5 [208.0, 255.0] | 1.842 | yes |
| insert100 bursts past 100 us titan | 134.0 [123.0, 137.0] | 221.5 [168.0, 247.0] | 1.653 | yes |
| insert100 bursts past 500 us europa | 8.0 [6.0, 16.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 bursts past 500 us hyperion | 46.5 [40.0, 50.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 bursts past 500 us titan | 40.0 [37.0, 40.0] | 0.5 [0.0, 2.0] | 0.013 | yes |
| insert100 faults/s europa | 583.5 [526.2, 683.8] | 530.0 [468.5, 560.7] | 0.908 | no |
| insert100 faults/s hyperion | 828.9 [815.3, 871.3] | 610.0 [561.9, 643.8] | 0.736 | yes |
| insert100 faults/s titan | 796.0 [725.4, 867.2] | 549.1 [522.0, 805.9] | 0.690 | no |
| insert100 longest burst us europa | 1011.0 [882.0, 1196.0] | 132.5 [127.0, 146.0] | 0.131 | yes |
| insert100 longest burst us hyperion | 4799.5 [3771.0, 5860.0] | 454.0 [302.0, 464.0] | 0.095 | yes |
| insert100 longest burst us titan | 5473.5 [3737.0, 7029.0] | 489.5 [307.0, 661.0] | 0.089 | yes |
| insert100 longest return us europa | 125.5 [120.0, 164.0] | 127.5 [121.0, 141.0] | 1.016 | no |
| insert100 longest return us hyperion | 594.0 [474.0, 765.0] | 439.5 [285.0, 455.0] | 0.740 | yes |
| insert100 longest return us titan | 487.0 [428.0, 528.0] | 475.0 [303.0, 639.0] | 0.975 | no |
| insert100 returns/s europa | 7.6 [6.7, 11.0] | 8.2 [5.6, 9.4] | 1.071 | no |
| insert100 returns/s hyperion | 23.3 [22.0, 24.0] | 18.6 [17.5, 20.1] | 0.798 | yes |
| insert100 returns/s titan | 21.6 [20.8, 22.2] | 17.9 [17.5, 18.0] | 0.830 | yes |
| insert100 runs of returns past 100 us europa | 31.0 [25.0, 38.0] | 1.0 [1.0, 2.0] | 0.032 | yes |
| insert100 runs of returns past 100 us hyperion | 119.5 [106.0, 122.0] | 0.0 [0.0, 2.0] | 0.000 | yes |
| insert100 runs of returns past 100 us titan | 115.0 [112.0, 118.0] | 0.0 [0.0, 1.0] | 0.000 | yes |
| rw50 MiB returned/s europa | 7.4 [6.4, 8.4] | 7.3 [6.0, 7.7] | 0.978 | no |
| rw50 MiB returned/s hyperion | 6.6 [6.1, 8.0] | 5.7 [4.6, 7.2] | 0.855 | no |
| rw50 MiB returned/s titan | 7.1 [6.3, 7.8] | 5.9 [4.4, 7.3] | 0.827 | no |
| rw50 TLB sent/s europa | 13.1 [11.9, 15.4] | 13.6 [12.3, 15.3] | 1.038 | no |
| rw50 TLB sent/s hyperion | 74.9 [74.4, 86.0] | 75.4 [73.3, 83.4] | 1.007 | no |
| rw50 TLB sent/s titan | 107.1 [100.2, 137.0] | 98.6 [96.1, 104.9] | 0.921 | no |
| rw50 bursts past 100 us europa | 16.5 [16.0, 22.0] | 1.0 [0.0, 1.0] | 0.061 | yes |
| rw50 bursts past 100 us hyperion | 97.0 [85.0, 111.0] | 70.5 [35.0, 80.0] | 0.727 | yes |
| rw50 bursts past 100 us titan | 103.0 [95.0, 114.0] | 67.0 [60.0, 87.0] | 0.650 | yes |
| rw50 bursts past 500 us europa | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no |
| rw50 bursts past 500 us hyperion | 5.5 [5.0, 10.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 bursts past 500 us titan | 8.0 [5.0, 10.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 faults/s europa | 560.0 [555.3, 600.5] | 499.0 [481.5, 511.9] | 0.891 | yes |
| rw50 faults/s hyperion | 641.8 [613.4, 699.6] | 567.8 [474.0, 645.3] | 0.885 | no |
| rw50 faults/s titan | 662.5 [652.8, 688.0] | 607.6 [492.9, 629.8] | 0.917 | yes |
| rw50 longest burst us europa | 267.5 [222.0, 308.0] | 104.5 [98.0, 133.0] | 0.391 | yes |
| rw50 longest burst us hyperion | 873.5 [811.0, 1248.0] | 213.0 [184.0, 411.0] | 0.244 | yes |
| rw50 longest burst us titan | 1132.0 [879.0, 1214.0] | 304.5 [231.0, 359.0] | 0.269 | yes |
| rw50 longest return us europa | 104.5 [92.0, 202.0] | 91.5 [77.0, 130.0] | 0.876 | no |
| rw50 longest return us hyperion | 352.0 [333.0, 405.0] | 200.0 [174.0, 394.0] | 0.568 | no |
| rw50 longest return us titan | 342.0 [240.0, 391.0] | 293.5 [196.0, 333.0] | 0.858 | no |
| rw50 returns/s europa | 4.8 [4.1, 5.8] | 8.2 [6.9, 8.9] | 1.726 | yes |
| rw50 returns/s hyperion | 7.3 [6.1, 9.1] | 8.4 [6.5, 10.4] | 1.146 | no |
| rw50 returns/s titan | 8.2 [7.7, 8.8] | 9.3 [6.3, 11.0] | 1.135 | no |
| rw50 runs of returns past 100 us europa | 14.0 [13.0, 19.0] | 0.0 [0.0, 1.0] | 0.000 | yes |
| rw50 runs of returns past 100 us hyperion | 51.0 [41.0, 64.0] | 0.5 [0.0, 2.0] | 0.010 | yes |
| rw50 runs of returns past 100 us titan | 55.5 [49.0, 60.0] | 0.0 [0.0, 2.0] | 0.000 | yes |