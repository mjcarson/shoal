side side A: 0b79ade5 perf(scans): O219 owed purges returned before evicting, and the fourth cell's predictions; node 0d150129037f6e14; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 0b79ade5 perf(scans): O219 owed purges returned before evicting, and the fourth cell's predictions; node 0d150129037f6e14; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| both arms bursts past 100 us europa | 49.0 [44.0, 51.0] | 7.0 [2.0, 10.0] | 0.143 | yes |
| both arms bursts past 100 us hyperion | 236.0 [214.0, 250.0] | 322.0 [269.0, 344.0] | 1.364 | yes |
| both arms bursts past 100 us titan | 250.0 [239.0, 258.0] | 347.5 [277.0, 394.0] | 1.390 | yes |
| both arms bursts past 500 us europa | 8.5 [7.0, 9.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms bursts past 500 us hyperion | 56.0 [46.0, 60.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms bursts past 500 us titan | 52.0 [49.0, 54.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms longest burst us europa | 1120.0 [979.0, 1572.0] | 137.0 [130.0, 162.0] | 0.122 | yes |
| both arms longest burst us hyperion | 3907.5 [2826.0, 5080.0] | 344.5 [305.0, 427.0] | 0.088 | yes |
| both arms longest burst us titan | 3820.0 [3307.0, 5099.0] | 329.0 [249.0, 401.0] | 0.086 | yes |
| both arms longest return us europa | 156.5 [141.0, 180.0] | 133.0 [125.0, 157.0] | 0.850 | no |
| both arms longest return us hyperion | 476.0 [364.0, 495.0] | 334.5 [289.0, 411.0] | 0.703 | no |
| both arms longest return us titan | 589.5 [562.0, 629.0] | 322.5 [232.0, 375.0] | 0.547 | yes |
| both arms runs of returns past 100 us europa | 47.0 [46.0, 49.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms runs of returns past 100 us hyperion | 167.5 [158.0, 183.0] | 2.0 [1.0, 2.0] | 0.012 | yes |
| both arms runs of returns past 100 us titan | 182.0 [175.0, 184.0] | 1.0 [0.0, 2.0] | 0.005 | yes |
| insert100 MiB returned/s europa | 2.8 [2.7, 3.3] | 2.5 [1.7, 3.7] | 0.879 | no |
| insert100 MiB returned/s hyperion | 5.6 [5.4, 5.8] | 4.8 [4.7, 4.9] | 0.853 | yes |
| insert100 MiB returned/s titan | 5.8 [5.7, 6.0] | 4.7 [4.5, 5.1] | 0.805 | yes |
| insert100 TLB sent/s europa | 21.2 [18.9, 27.6] | 23.4 [17.2, 26.3] | 1.104 | no |
| insert100 TLB sent/s hyperion | 87.3 [84.3, 98.5] | 86.4 [84.0, 90.6] | 0.990 | no |
| insert100 TLB sent/s titan | 121.1 [112.2, 149.2] | 119.1 [113.5, 139.3] | 0.983 | no |
| insert100 bursts past 100 us europa | 31.0 [29.0, 31.0] | 6.5 [2.0, 9.0] | 0.210 | yes |
| insert100 bursts past 100 us hyperion | 133.5 [120.0, 142.0] | 262.0 [218.0, 286.0] | 1.963 | yes |
| insert100 bursts past 100 us titan | 144.0 [135.0, 152.0] | 271.0 [205.0, 320.0] | 1.882 | yes |
| insert100 bursts past 500 us europa | 8.5 [7.0, 9.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 bursts past 500 us hyperion | 48.0 [40.0, 51.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 bursts past 500 us titan | 46.5 [43.0, 47.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 faults/s europa | 555.9 [512.0, 653.6] | 529.8 [481.2, 585.5] | 0.953 | no |
| insert100 faults/s hyperion | 846.5 [756.9, 978.3] | 573.7 [542.4, 616.4] | 0.678 | yes |
| insert100 faults/s titan | 881.5 [757.6, 943.5] | 624.1 [542.4, 679.0] | 0.708 | yes |
| insert100 longest burst us europa | 1120.0 [979.0, 1572.0] | 137.0 [130.0, 162.0] | 0.122 | yes |
| insert100 longest burst us hyperion | 3907.5 [2826.0, 5080.0] | 344.5 [305.0, 427.0] | 0.088 | yes |
| insert100 longest burst us titan | 3820.0 [3307.0, 5099.0] | 329.0 [249.0, 401.0] | 0.086 | yes |
| insert100 longest return us europa | 156.5 [127.0, 180.0] | 133.0 [125.0, 157.0] | 0.850 | no |
| insert100 longest return us hyperion | 418.5 [350.0, 479.0] | 334.5 [287.0, 411.0] | 0.799 | no |
| insert100 longest return us titan | 589.5 [562.0, 629.0] | 322.5 [232.0, 375.0] | 0.547 | yes |
| insert100 returns/s europa | 8.2 [7.6, 9.6] | 7.9 [6.9, 11.2] | 0.965 | no |
| insert100 returns/s hyperion | 23.2 [20.6, 25.5] | 17.9 [17.0, 18.1] | 0.771 | yes |
| insert100 returns/s titan | 23.4 [23.2, 23.9] | 18.6 [17.7, 19.7] | 0.794 | yes |
| insert100 runs of returns past 100 us europa | 30.5 [28.0, 31.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 runs of returns past 100 us hyperion | 119.5 [104.0, 129.0] | 0.5 [0.0, 1.0] | 0.004 | yes |
| insert100 runs of returns past 100 us titan | 129.0 [116.0, 136.0] | 0.0 [0.0, 1.0] | 0.000 | yes |
| rw50 MiB returned/s europa | 7.6 [6.8, 8.1] | 7.6 [6.5, 7.8] | 0.999 | no |
| rw50 MiB returned/s hyperion | 6.9 [6.7, 7.3] | 6.0 [4.4, 6.8] | 0.868 | no |
| rw50 MiB returned/s titan | 6.5 [6.3, 8.7] | 5.6 [5.4, 6.3] | 0.870 | yes |
| rw50 TLB sent/s europa | 17.7 [13.8, 22.3] | 18.5 [16.9, 19.7] | 1.044 | no |
| rw50 TLB sent/s hyperion | 71.7 [69.3, 76.8] | 79.2 [76.4, 80.9] | 1.104 | no |
| rw50 TLB sent/s titan | 113.1 [104.0, 117.8] | 107.9 [101.7, 118.4] | 0.954 | no |
| rw50 bursts past 100 us europa | 19.0 [13.0, 20.0] | 0.5 [0.0, 1.0] | 0.026 | yes |
| rw50 bursts past 100 us hyperion | 105.5 [88.0, 108.0] | 58.5 [51.0, 61.0] | 0.555 | yes |
| rw50 bursts past 100 us titan | 100.5 [98.0, 123.0] | 73.0 [70.0, 83.0] | 0.726 | yes |
| rw50 bursts past 500 us europa | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no |
| rw50 bursts past 500 us hyperion | 8.0 [6.0, 9.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 bursts past 500 us titan | 6.5 [3.0, 8.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 faults/s europa | 568.3 [510.9, 588.1] | 521.6 [518.8, 524.3] | 0.918 | no |
| rw50 faults/s hyperion | 658.1 [606.8, 688.8] | 571.8 [503.3, 616.2] | 0.869 | no |
| rw50 faults/s titan | 663.5 [629.3, 720.8] | 583.8 [565.7, 616.5] | 0.880 | yes |
| rw50 longest burst us europa | 267.5 [211.0, 343.0] | 101.0 [81.0, 135.0] | 0.378 | yes |
| rw50 longest burst us hyperion | 871.0 [745.0, 1224.0] | 284.0 [211.0, 298.0] | 0.326 | yes |
| rw50 longest burst us titan | 1131.5 [890.0, 1208.0] | 286.0 [211.0, 382.0] | 0.253 | yes |
| rw50 longest return us europa | 137.5 [100.0, 141.0] | 93.5 [74.0, 133.0] | 0.680 | no |
| rw50 longest return us hyperion | 386.0 [329.0, 495.0] | 269.0 [194.0, 289.0] | 0.697 | yes |
| rw50 longest return us titan | 400.0 [340.0, 551.0] | 272.5 [190.0, 364.0] | 0.681 | no |
| rw50 returns/s europa | 5.2 [4.2, 5.6] | 8.4 [7.7, 9.2] | 1.625 | yes |
| rw50 returns/s hyperion | 7.2 [6.8, 8.3] | 9.1 [7.2, 9.5] | 1.276 | no |
| rw50 returns/s titan | 7.0 [6.8, 10.3] | 8.7 [8.0, 9.1] | 1.233 | no |
| rw50 runs of returns past 100 us europa | 17.5 [15.0, 19.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 runs of returns past 100 us hyperion | 51.0 [48.0, 54.0] | 1.5 [0.0, 2.0] | 0.029 | yes |
| rw50 runs of returns past 100 us titan | 50.5 [48.0, 64.0] | 1.0 [0.0, 1.0] | 0.020 | yes |
