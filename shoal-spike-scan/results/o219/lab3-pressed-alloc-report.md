side side A: 9abdad55 docs(scans): O219 a whole run a whole budget, the fork's 5a8e0a6, and the third cell's predictions; node 4e7181b2c7156695; env []; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]
side side B: 9abdad55 docs(scans): O219 a whole run a whole budget, the fork's 5a8e0a6, and the third cell's predictions; node 4e7181b2c7156695; env [MIMALLOC_PURGE_BUDGET=50]; wal [buffered]; segment [default]; iowq [default]; poll [none]; waldev [with the archives]; scans [the product's defaults]

| figure | A median [range] | B median [range] | B/A | disjoint |
| --- | --- | --- | --- | --- |
| both arms bursts past 100 us europa | 119.5 [93.0, 129.0] | 11.0 [9.0, 18.0] | 0.092 | yes |
| both arms bursts past 100 us hyperion | 171.0 [163.0, 200.0] | 157.0 [125.0, 170.0] | 0.918 | no |
| both arms bursts past 100 us titan | 171.0 [146.0, 186.0] | 146.0 [135.0, 176.0] | 0.854 | no |
| both arms bursts past 500 us europa | 44.5 [36.0, 50.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms bursts past 500 us hyperion | 55.0 [52.0, 66.0] | 0.5 [0.0, 1.0] | 0.009 | yes |
| both arms bursts past 500 us titan | 53.5 [40.0, 58.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| both arms longest burst us europa | 1435.0 [1156.0, 1699.0] | 164.0 [152.0, 229.0] | 0.114 | yes |
| both arms longest burst us hyperion | 2596.5 [2307.0, 3404.0] | 494.5 [377.0, 592.0] | 0.190 | yes |
| both arms longest burst us titan | 2636.5 [2077.0, 2923.0] | 423.0 [406.0, 441.0] | 0.160 | yes |
| both arms longest return us europa | 193.5 [147.0, 233.0] | 158.5 [149.0, 206.0] | 0.819 | no |
| both arms longest return us hyperion | 521.5 [395.0, 1456.0] | 482.0 [367.0, 575.0] | 0.924 | no |
| both arms longest return us titan | 506.0 [461.0, 681.0] | 404.0 [396.0, 433.0] | 0.798 | yes |
| both arms runs of returns past 100 us europa | 115.5 [89.0, 126.0] | 3.5 [3.0, 8.0] | 0.030 | yes |
| both arms runs of returns past 100 us hyperion | 154.5 [153.0, 181.0] | 1.0 [0.0, 1.0] | 0.006 | yes |
| both arms runs of returns past 100 us titan | 157.5 [130.0, 164.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 MiB returned/s europa | 7.2 [6.0, 8.2] | 5.5 [4.0, 6.6] | 0.773 | no |
| insert100 MiB returned/s hyperion | 4.0 [3.7, 4.3] | 3.3 [3.2, 3.6] | 0.836 | yes |
| insert100 MiB returned/s titan | 4.1 [3.9, 4.7] | 3.7 [3.6, 3.8] | 0.886 | yes |
| insert100 TLB sent/s europa | 23.9 [19.5, 30.1] | 18.5 [16.7, 21.9] | 0.773 | no |
| insert100 TLB sent/s hyperion | 81.4 [78.9, 88.1] | 84.6 [76.5, 87.1] | 1.039 | no |
| insert100 TLB sent/s titan | 123.9 [109.2, 138.2] | 117.4 [115.5, 118.7] | 0.948 | no |
| insert100 bursts past 100 us europa | 59.5 [49.0, 64.0] | 8.5 [7.0, 13.0] | 0.143 | yes |
| insert100 bursts past 100 us hyperion | 94.0 [90.0, 109.0] | 87.0 [66.0, 107.0] | 0.926 | no |
| insert100 bursts past 100 us titan | 100.5 [96.0, 111.0] | 106.5 [88.0, 109.0] | 1.060 | no |
| insert100 bursts past 500 us europa | 21.0 [19.0, 23.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 bursts past 500 us hyperion | 37.5 [32.0, 42.0] | 0.5 [0.0, 1.0] | 0.013 | yes |
| insert100 bursts past 500 us titan | 36.5 [34.0, 38.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 faults/s europa | 732.6 [635.9, 769.9] | 635.5 [558.1, 717.7] | 0.868 | no |
| insert100 faults/s hyperion | 564.5 [511.3, 626.1] | 456.4 [424.1, 467.8] | 0.809 | yes |
| insert100 faults/s titan | 545.6 [491.6, 595.3] | 458.6 [404.3, 481.4] | 0.840 | yes |
| insert100 longest burst us europa | 1183.5 [1156.0, 1346.0] | 156.0 [127.0, 229.0] | 0.132 | yes |
| insert100 longest burst us hyperion | 2532.5 [2149.0, 3404.0] | 494.5 [377.0, 592.0] | 0.195 | yes |
| insert100 longest burst us titan | 2636.5 [2077.0, 2923.0] | 423.0 [406.0, 441.0] | 0.160 | yes |
| insert100 longest return us europa | 193.5 [147.0, 233.0] | 149.5 [122.0, 206.0] | 0.773 | no |
| insert100 longest return us hyperion | 521.5 [395.0, 1456.0] | 482.0 [367.0, 575.0] | 0.924 | no |
| insert100 longest return us titan | 506.0 [461.0, 681.0] | 404.0 [396.0, 433.0] | 0.798 | yes |
| insert100 returns/s europa | 14.3 [12.7, 16.7] | 12.0 [10.3, 14.3] | 0.834 | no |
| insert100 returns/s hyperion | 17.3 [15.0, 19.2] | 16.6 [15.8, 17.3] | 0.956 | no |
| insert100 returns/s titan | 17.9 [15.3, 18.6] | 17.4 [16.7, 19.2] | 0.970 | no |
| insert100 runs of returns past 100 us europa | 57.5 [47.0, 63.0] | 2.0 [1.0, 7.0] | 0.035 | yes |
| insert100 runs of returns past 100 us hyperion | 90.0 [85.0, 106.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| insert100 runs of returns past 100 us titan | 95.0 [89.0, 103.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 MiB returned/s europa | 6.3 [5.2, 6.6] | 5.9 [5.3, 6.6] | 0.946 | no |
| rw50 MiB returned/s hyperion | 5.8 [4.9, 5.9] | 4.6 [4.4, 5.4] | 0.796 | no |
| rw50 MiB returned/s titan | 4.9 [4.6, 5.6] | 4.6 [3.4, 4.6] | 0.925 | no |
| rw50 TLB sent/s europa | 29.9 [25.4, 75.2] | 32.4 [29.2, 34.9] | 1.083 | no |
| rw50 TLB sent/s hyperion | 82.3 [77.6, 95.5] | 77.6 [76.6, 79.8] | 0.942 | no |
| rw50 TLB sent/s titan | 118.6 [96.1, 130.2] | 111.7 [105.0, 116.6] | 0.942 | no |
| rw50 bursts past 100 us europa | 58.5 [44.0, 68.0] | 3.0 [1.0, 5.0] | 0.051 | yes |
| rw50 bursts past 100 us hyperion | 77.0 [73.0, 91.0] | 57.5 [54.0, 93.0] | 0.747 | no |
| rw50 bursts past 100 us titan | 67.0 [50.0, 82.0] | 45.0 [36.0, 67.0] | 0.672 | no |
| rw50 bursts past 500 us europa | 23.5 [17.0, 27.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 bursts past 500 us hyperion | 20.5 [14.0, 24.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 bursts past 500 us titan | 16.0 [6.0, 22.0] | 0.0 [0.0, 0.0] | 0.000 | yes |
| rw50 faults/s europa | 595.6 [566.0, 641.1] | 523.1 [432.3, 583.8] | 0.878 | no |
| rw50 faults/s hyperion | 542.9 [518.5, 577.8] | 555.6 [485.6, 579.0] | 1.023 | no |
| rw50 faults/s titan | 496.8 [488.8, 504.6] | 463.4 [415.7, 552.1] | 0.933 | no |
| rw50 longest burst us europa | 1435.0 [1028.0, 1699.0] | 128.0 [103.0, 168.0] | 0.089 | yes |
| rw50 longest burst us hyperion | 1994.5 [1636.0, 2435.0] | 324.0 [260.0, 372.0] | 0.162 | yes |
| rw50 longest burst us titan | 1551.5 [951.0, 2212.0] | 318.0 [208.0, 340.0] | 0.205 | yes |
| rw50 longest return us europa | 121.0 [86.0, 143.0] | 125.0 [87.0, 167.0] | 1.033 | no |
| rw50 longest return us hyperion | 450.5 [354.0, 588.0] | 300.5 [242.0, 354.0] | 0.667 | no |
| rw50 longest return us titan | 352.5 [286.0, 415.0] | 307.0 [200.0, 327.0] | 0.871 | no |
| rw50 returns/s europa | 21.9 [17.2, 25.4] | 23.7 [22.9, 24.6] | 1.086 | no |
| rw50 returns/s hyperion | 12.8 [9.6, 15.2] | 13.6 [12.8, 15.4] | 1.059 | no |
| rw50 returns/s titan | 10.4 [7.0, 12.8] | 12.6 [9.4, 16.9] | 1.216 | no |
| rw50 runs of returns past 100 us europa | 56.0 [42.0, 67.0] | 1.0 [1.0, 3.0] | 0.018 | yes |
| rw50 runs of returns past 100 us hyperion | 68.0 [61.0, 75.0] | 1.0 [0.0, 1.0] | 0.015 | yes |
| rw50 runs of returns past 100 us titan | 59.0 [41.0, 68.0] | 0.0 [0.0, 0.0] | 0.000 | yes |