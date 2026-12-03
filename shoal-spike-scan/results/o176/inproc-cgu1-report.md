Rounds: A 4, B 4

## The shard's cpu a page

| Way | A, ms, median [range] | B, ms, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| no filter | 1.09 [1.09, 1.11] | 1.11 [1.10, 1.12] | 1.015 | no |
| one kind | 27.42 [27.08, 27.44] | 27.41 [27.14, 27.70] | 1.000 | no |
| one kind, 300 titles | 32.06 [31.49, 32.76] | 27.38 [27.16, 27.62] | 0.854 | yes |
| one kind, 3,000 titles | 80.30 [76.04, 83.97] | 28.08 [27.94, 28.26] | 0.350 | yes |
| aggregate, one kind, 3,000 titles | 79.55 [75.02, 84.19] | 27.75 [27.72, 28.14] | 0.349 | yes |

## Every figure

| Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| no filter | shard's cpu, ms a page | 1.09 [1.09, 1.11] | 1.11 [1.10, 1.12] | 1.015 | no |
| no filter | shard's cpu, ms | 220.1 [218.6, 223.6] | 223.3 [220.9, 225.3] | 1.015 | no |
| no filter | seconds | 0.2371 [0.2356, 0.2403] | 0.2411 [0.2384, 0.2432] | 1.017 | no |
| no filter | loop steps, ms | 72.6 [71.2, 74.7] | 75.6 [73.8, 76.9] | 1.042 | no |
| no filter | tasks, ms | 23.0 [22.4, 23.6] | 22.4 [22.3, 22.7] | 0.973 | no |
| no filter | pages | 201 [201, 201] | 201 [201, 201] | 1.000 | no |
| no filter | walks | 4296 [4296, 4296] | 4296 [4296, 4296] | 1.000 | no |
| no filter | rows kept | 200000 [200000, 200000] | 200000 [200000, 200000] | 1.000 | no |
| no filter | specs read | 4497 [4497, 4497] | 201 [201, 201] | 0.045 | yes |
| no filter | a spec's bytes | 32 [32, 32] | 32 [32, 32] | 1.000 | no |
| no filter | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| no filter | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| one kind | shard's cpu, ms a page | 27.42 [27.08, 27.44] | 27.41 [27.14, 27.70] | 1.000 | no |
| one kind | shard's cpu, ms | 191.9 [189.6, 192.1] | 191.9 [189.9, 193.9] | 1.000 | no |
| one kind | seconds | 0.1943 [0.1919, 0.1944] | 0.1942 [0.1923, 0.1962] | 1.000 | no |
| one kind | loop steps, ms | 70.2 [69.3, 70.9] | 71.5 [69.7, 73.7] | 1.018 | no |
| one kind | tasks, ms | 17.0 [16.5, 17.4] | 16.4 [16.4, 16.5] | 0.967 | yes |
| one kind | pages | 7 [7, 7] | 7 [7, 7] | 1.000 | no |
| one kind | walks | 4105 [4105, 4105] | 4105 [4105, 4105] | 1.000 | no |
| one kind | rows kept | 2000 [2000, 2000] | 2000 [2000, 2000] | 1.000 | no |
| one kind | specs read | 4112 [4112, 4112] | 7 [7, 7] | 0.002 | yes |
| one kind | a spec's bytes | 36 [36, 36] | 36 [36, 36] | 1.000 | no |
| one kind | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| one kind | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| one kind, 300 titles | shard's cpu, ms a page | 32.06 [31.49, 32.76] | 27.38 [27.16, 27.62] | 0.854 | yes |
| one kind, 300 titles | shard's cpu, ms | 224.4 [220.4, 229.3] | 191.6 [190.1, 193.4] | 0.854 | yes |
| one kind, 300 titles | seconds | 0.2266 [0.2226, 0.2315] | 0.1939 [0.1923, 0.1956] | 0.856 | yes |
| one kind, 300 titles | loop steps, ms | 71.6 [70.5, 73.1] | 70.8 [70.3, 73.8] | 0.989 | no |
| one kind, 300 titles | tasks, ms | 48.6 [46.5, 51.3] | 16.5 [16.4, 16.6] | 0.340 | yes |
| one kind, 300 titles | pages | 7 [7, 7] | 7 [7, 7] | 1.000 | no |
| one kind, 300 titles | walks | 4104 [4103, 4106] | 4103 [4103, 4106] | 1.000 | no |
| one kind, 300 titles | rows kept | 300 [300, 300] | 300 [300, 300] | 1.000 | no |
| one kind, 300 titles | specs read | 4112 [4110, 4113] | 7 [7, 7] | 0.002 | yes |
| one kind, 300 titles | a spec's bytes | 5248 [5248, 5248] | 5248 [5248, 5248] | 1.000 | no |
| one kind, 300 titles | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| one kind, 300 titles | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| one kind, 3,000 titles | shard's cpu, ms a page | 80.30 [76.04, 83.97] | 28.08 [27.94, 28.26] | 0.350 | yes |
| one kind, 3,000 titles | shard's cpu, ms | 562.1 [532.3, 587.8] | 196.6 [195.6, 197.8] | 0.350 | yes |
| one kind, 3,000 titles | seconds | 0.5649 [0.5350, 0.5905] | 0.1990 [0.1981, 0.2003] | 0.352 | yes |
| one kind, 3,000 titles | loop steps, ms | 76.7 [75.8, 77.2] | 72.4 [71.5, 74.1] | 0.944 | yes |
| one kind, 3,000 titles | tasks, ms | 375.2 [347.9, 401.5] | 19.0 [18.9, 19.4] | 0.051 | yes |
| one kind, 3,000 titles | pages | 7 [7, 7] | 7 [7, 7] | 1.000 | no |
| one kind, 3,000 titles | walks | 4105 [4105, 4105] | 4105 [4105, 4105] | 1.000 | no |
| one kind, 3,000 titles | rows kept | 2000 [2000, 2000] | 2000 [2000, 2000] | 1.000 | no |
| one kind, 3,000 titles | specs read | 4112 [4112, 4112] | 7 [7, 7] | 0.002 | yes |
| one kind, 3,000 titles | a spec's bytes | 55848 [55848, 55848] | 55848 [55848, 55848] | 1.000 | no |
| one kind, 3,000 titles | tasks' polls past 100 µs | 720 [30, 1564] | 0 [0, 0] | 0.000 | yes |
| one kind, 3,000 titles | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| aggregate, one kind, 3,000 titles | shard's cpu, ms a page | 79.55 [75.02, 84.19] | 27.75 [27.72, 28.14] | 0.349 | yes |
| aggregate, one kind, 3,000 titles | shard's cpu, ms | 556.9 [525.1, 589.3] | 194.2 [194.0, 197.0] | 0.349 | yes |
| aggregate, one kind, 3,000 titles | seconds | 0.5594 [0.5276, 0.5918] | 0.1966 [0.1964, 0.1993] | 0.351 | yes |
| aggregate, one kind, 3,000 titles | loop steps, ms | 75.5 [75.1, 76.8] | 72.4 [71.8, 74.4] | 0.959 | yes |
| aggregate, one kind, 3,000 titles | tasks, ms | 370.5 [341.1, 405.0] | 17.7 [17.7, 18.0] | 0.048 | yes |
| aggregate, one kind, 3,000 titles | pages | 7 [7, 7] | 7 [7, 7] | 1.000 | no |
| aggregate, one kind, 3,000 titles | walks | 4103 [4103, 4103] | 4104 [4103, 4105] | 1.000 | no |
| aggregate, one kind, 3,000 titles | rows kept | 2000 [2000, 2000] | 2000 [2000, 2000] | 1.000 | no |
| aggregate, one kind, 3,000 titles | specs read | 4117 [4117, 4117] | 7 [7, 7] | 0.002 | yes |
| aggregate, one kind, 3,000 titles | a spec's bytes | 55848 [55848, 55848] | 55848 [55848, 55848] | 1.000 | no |
| aggregate, one kind, 3,000 titles | tasks' polls past 100 µs | 649 [17, 1749] | 0 [0, 0] | 0.000 | yes |
| aggregate, one kind, 3,000 titles | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
