Rounds: A 4, B 4

## The shard's cpu a page

| Way | A, ms, median [range] | B, ms, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| no filter | 1.13 [1.12, 1.14] | 1.14 [1.14, 1.14] | 1.009 | yes |
| one kind | 27.77 [27.65, 28.26] | 28.33 [28.29, 28.43] | 1.020 | yes |
| one kind, 300 titles | 32.59 [32.23, 33.17] | 28.44 [28.34, 28.75] | 0.873 | yes |
| one kind, 3,000 titles | 80.35 [76.83, 83.96] | 29.06 [29.01, 29.31] | 0.362 | yes |
| aggregate, one kind, 3,000 titles | 80.05 [76.26, 83.86] | 28.77 [28.60, 28.97] | 0.359 | yes |

## Every figure

| Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| no filter | shard's cpu, ms a page | 1.13 [1.12, 1.14] | 1.14 [1.14, 1.14] | 1.009 | yes |
| no filter | shard's cpu, ms | 227.4 [224.6, 228.2] | 229.4 [228.6, 230.1] | 1.009 | yes |
| no filter | seconds | 0.2445 [0.2419, 0.2465] | 0.2467 [0.2459, 0.2474] | 1.009 | no |
| no filter | loop steps, ms | 74.2 [73.5, 75.8] | 76.4 [75.9, 77.2] | 1.030 | yes |
| no filter | tasks, ms | 23.9 [23.1, 24.4] | 24.5 [24.3, 24.8] | 1.025 | no |
| no filter | pages | 201 [201, 201] | 201 [201, 201] | 1.000 | no |
| no filter | walks | 4296 [4296, 4296] | 4296 [4296, 4296] | 1.000 | no |
| no filter | rows kept | 200000 [200000, 200000] | 200000 [200000, 200000] | 1.000 | no |
| no filter | specs read | 4497 [4497, 4497] | 201 [201, 201] | 0.045 | yes |
| no filter | a spec's bytes | 32 [32, 32] | 32 [32, 32] | 1.000 | no |
| no filter | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| no filter | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| one kind | shard's cpu, ms a page | 27.77 [27.65, 28.26] | 28.33 [28.29, 28.43] | 1.020 | yes |
| one kind | shard's cpu, ms | 194.4 [193.5, 197.8] | 198.3 [198.0, 199.0] | 1.020 | yes |
| one kind | seconds | 0.1965 [0.1959, 0.2001] | 0.2007 [0.2005, 0.2013] | 1.021 | yes |
| one kind | loop steps, ms | 70.3 [70.0, 72.3] | 74.0 [73.7, 74.9] | 1.052 | yes |
| one kind | tasks, ms | 17.2 [16.7, 17.9] | 17.9 [17.9, 18.1] | 1.044 | no |
| one kind | pages | 7 [7, 7] | 7 [7, 7] | 1.000 | no |
| one kind | walks | 4105 [4105, 4105] | 4105 [4105, 4107] | 1.000 | no |
| one kind | rows kept | 2000 [2000, 2000] | 2000 [2000, 2000] | 1.000 | no |
| one kind | specs read | 4112 [4112, 4112] | 7 [7, 7] | 0.002 | yes |
| one kind | a spec's bytes | 36 [36, 36] | 36 [36, 36] | 1.000 | no |
| one kind | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| one kind | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| one kind, 300 titles | shard's cpu, ms a page | 32.59 [32.23, 33.17] | 28.44 [28.34, 28.75] | 0.873 | yes |
| one kind, 300 titles | shard's cpu, ms | 228.1 [225.6, 232.2] | 199.1 [198.4, 201.2] | 0.873 | yes |
| one kind, 300 titles | seconds | 0.2304 [0.2277, 0.2344] | 0.2013 [0.2006, 0.2034] | 0.874 | yes |
| one kind, 300 titles | loop steps, ms | 71.8 [71.2, 72.1] | 74.4 [74.3, 75.1] | 1.036 | yes |
| one kind, 300 titles | tasks, ms | 48.9 [46.9, 51.9] | 18.0 [17.9, 18.2] | 0.368 | yes |
| one kind, 300 titles | pages | 7 [7, 7] | 7 [7, 7] | 1.000 | no |
| one kind, 300 titles | walks | 4103 [4103, 4105] | 4103 [4103, 4104] | 1.000 | no |
| one kind, 300 titles | rows kept | 300 [300, 300] | 300 [300, 300] | 1.000 | no |
| one kind, 300 titles | specs read | 4110 [4110, 4112] | 7 [7, 7] | 0.002 | yes |
| one kind, 300 titles | a spec's bytes | 5248 [5248, 5248] | 5248 [5248, 5248] | 1.000 | no |
| one kind, 300 titles | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| one kind, 300 titles | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| one kind, 3,000 titles | shard's cpu, ms a page | 80.35 [76.83, 83.96] | 29.06 [29.01, 29.31] | 0.362 | yes |
| one kind, 3,000 titles | shard's cpu, ms | 562.4 [537.8, 587.7] | 203.4 [203.1, 205.2] | 0.362 | yes |
| one kind, 3,000 titles | seconds | 0.5652 [0.5405, 0.5904] | 0.2060 [0.2056, 0.2077] | 0.364 | yes |
| one kind, 3,000 titles | loop steps, ms | 76.0 [75.1, 76.5] | 75.3 [74.4, 77.2] | 0.991 | no |
| one kind, 3,000 titles | tasks, ms | 372.7 [349.9, 397.8] | 20.4 [20.3, 20.4] | 0.055 | yes |
| one kind, 3,000 titles | pages | 7 [7, 7] | 7 [7, 7] | 1.000 | no |
| one kind, 3,000 titles | walks | 4105 [4105, 4105] | 4105 [4105, 4105] | 1.000 | no |
| one kind, 3,000 titles | rows kept | 2000 [2000, 2000] | 2000 [2000, 2000] | 1.000 | no |
| one kind, 3,000 titles | specs read | 4112 [4112, 4112] | 7 [7, 7] | 0.002 | yes |
| one kind, 3,000 titles | a spec's bytes | 55848 [55848, 55848] | 55848 [55848, 55848] | 1.000 | no |
| one kind, 3,000 titles | tasks' polls past 100 µs | 408 [27, 1311] | 0 [0, 0] | 0.000 | yes |
| one kind, 3,000 titles | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| aggregate, one kind, 3,000 titles | shard's cpu, ms a page | 80.05 [76.26, 83.86] | 28.77 [28.60, 28.97] | 0.359 | yes |
| aggregate, one kind, 3,000 titles | shard's cpu, ms | 560.3 [533.8, 587.0] | 201.4 [200.2, 202.8] | 0.359 | yes |
| aggregate, one kind, 3,000 titles | seconds | 0.5627 [0.5363, 0.5895] | 0.2038 [0.2025, 0.2051] | 0.362 | yes |
| aggregate, one kind, 3,000 titles | loop steps, ms | 75.6 [75.0, 76.2] | 75.9 [74.1, 76.7] | 1.004 | no |
| aggregate, one kind, 3,000 titles | tasks, ms | 372.7 [347.5, 400.0] | 18.6 [18.3, 19.2] | 0.050 | yes |
| aggregate, one kind, 3,000 titles | pages | 7 [7, 7] | 7 [7, 7] | 1.000 | no |
| aggregate, one kind, 3,000 titles | walks | 4103 [4103, 4103] | 4103 [4103, 4104] | 1.000 | no |
| aggregate, one kind, 3,000 titles | rows kept | 2000 [2000, 2000] | 2000 [2000, 2000] | 1.000 | no |
| aggregate, one kind, 3,000 titles | specs read | 4117 [4117, 4117] | 7 [7, 7] | 0.002 | yes |
| aggregate, one kind, 3,000 titles | a spec's bytes | 55848 [55848, 55848] | 55848 [55848, 55848] | 1.000 | no |
| aggregate, one kind, 3,000 titles | tasks' polls past 100 µs | 448 [31, 1434] | 0 [0, 0] | 0.000 | yes |
| aggregate, one kind, 3,000 titles | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
