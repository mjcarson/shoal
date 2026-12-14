# O207's in-process A/B, both sides built as one codegen unit, on mimalloc

`python3 -I inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o207/inproc-cgu1`, side A `eae75aec` (the harness) against side B `bf6f1e9b` (O207), 2026-12-14. A scan's figure is a page's, a get way's a get's.

Rounds: A 4, B 4

## The shard's cpu a page, or a get

| Way | A, ms, median [range] | B, ms, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| no filter | 0.905 [0.902, 0.916] | 0.890 [0.878, 0.894] | 0.983 | yes |
| one kind | 15.027 [14.950, 15.205] | 14.753 [14.695, 14.778] | 0.982 | yes |
| one kind, 300 titles | 14.959 [14.874, 15.441] | 14.629 [14.608, 14.643] | 0.978 | yes |
| one kind, 3,000 titles | 15.633 [15.581, 15.644] | 14.797 [14.742, 14.906] | 0.947 | yes |
| aggregate, one kind, 3,000 titles | 22.280 [22.102, 22.573] | 21.852 [21.793, 21.927] | 0.981 | yes |
| 3 titles | 14.793 [14.752, 14.827] | 14.559 [14.507, 14.603] | 0.984 | yes |
| 30 titles | 15.730 [15.687, 16.149] | 15.529 [15.501, 15.951] | 0.987 | no |
| 300 titles | 23.034 [22.753, 23.364] | 15.293 [15.237, 15.357] | 0.664 | yes |
| 3,000 titles | 102.683 [100.783, 105.031] | 15.612 [15.570, 15.662] | 0.152 | yes |
| 10,000 kinds | 67.897 [67.804, 67.998] | 14.838 [14.737, 14.969] | 0.219 | yes |
| gets, 3 titles | 3.919 [3.909, 3.932] | 3.737 [3.727, 3.859] | 0.953 | yes |
| gets, 3,000 titles | 10.556 [10.526, 10.578] | 4.074 [4.032, 4.106] | 0.386 | yes |

## A long filter against a short one, medians of the shard's cpu a page

| Long | Short | A | B |
| --- | --- | --- | --- |
| 3,000 titles | 3 titles | 6.941 | 1.072 |
| 300 titles | 3 titles | 1.557 | 1.050 |
| 30 titles | 3 titles | 1.063 | 1.067 |
| 10,000 kinds | one kind | 4.518 | 1.006 |
| gets, 3,000 titles | gets, 3 titles | 2.693 | 1.090 |

## Every figure

| Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| no filter | shard's cpu, ms a page or a get | 0.905 [0.902, 0.916] | 0.890 [0.878, 0.894] | 0.983 | yes |
| no filter | shard's cpu, ms | 182.0 [181.3, 184.0] | 178.9 [176.4, 179.6] | 0.983 | yes |
| no filter | seconds | 0.1940 [0.1932, 0.1961] | 0.1910 [0.1887, 0.1917] | 0.985 | yes |
| no filter | loop steps, ms | 67.4 [65.0, 68.1] | 65.3 [63.3, 65.7] | 0.969 | no |
| no filter | tasks, ms | 19.4 [19.1, 20.2] | 18.9 [18.7, 19.0] | 0.975 | yes |
| no filter | pages | 201 [201, 201] | 201 [201, 201] | 1.000 | no |
| no filter | walks | 4296 [4296, 4296] | 4296 [4296, 4296] | 1.000 | no |
| no filter | rows kept | 200000 [200000, 200000] | 200000 [200000, 200000] | 1.000 | no |
| no filter | specs read | 201 [201, 201] | 201 [201, 201] | 1.000 | no |
| no filter | a spec's bytes | 32 [32, 32] | 32 [32, 32] | 1.000 | no |
| no filter | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| no filter | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| one kind | shard's cpu, ms a page or a get | 15.027 [14.950, 15.205] | 14.753 [14.695, 14.778] | 0.982 | yes |
| one kind | shard's cpu, ms | 120.2 [119.6, 121.6] | 118.0 [117.6, 118.2] | 0.982 | yes |
| one kind | seconds | 0.1225 [0.1219, 0.1240] | 0.1204 [0.1199, 0.1206] | 0.983 | yes |
| one kind | loop steps, ms | 33.7 [33.5, 34.7] | 32.2 [31.9, 32.5] | 0.954 | yes |
| one kind | tasks, ms | 8.1 [8.0, 8.2] | 7.9 [7.9, 7.9] | 0.973 | yes |
| one kind | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| one kind | walks | 4103 [4103, 4103] | 4103 [4103, 4103] | 1.000 | no |
| one kind | rows kept | 2000 [2000, 2000] | 2000 [2000, 2000] | 1.000 | no |
| one kind | specs read | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| one kind | a spec's bytes | 36 [36, 36] | 36 [36, 36] | 1.000 | no |
| one kind | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| one kind | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| one kind, 300 titles | shard's cpu, ms a page or a get | 14.959 [14.874, 15.441] | 14.629 [14.608, 14.643] | 0.978 | yes |
| one kind, 300 titles | shard's cpu, ms | 119.7 [119.0, 123.5] | 117.0 [116.9, 117.1] | 0.978 | yes |
| one kind, 300 titles | seconds | 0.1219 [0.1213, 0.1258] | 0.1193 [0.1192, 0.1194] | 0.978 | yes |
| one kind, 300 titles | loop steps, ms | 33.0 [32.7, 36.8] | 31.4 [31.2, 31.6] | 0.950 | yes |
| one kind, 300 titles | tasks, ms | 7.7 [7.7, 7.8] | 7.5 [7.5, 7.5] | 0.967 | yes |
| one kind, 300 titles | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| one kind, 300 titles | walks | 4103 [4103, 4103] | 4103 [4103, 4103] | 1.000 | no |
| one kind, 300 titles | rows kept | 300 [300, 300] | 300 [300, 300] | 1.000 | no |
| one kind, 300 titles | specs read | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| one kind, 300 titles | a spec's bytes | 5248 [5248, 5248] | 5248 [5248, 5248] | 1.000 | no |
| one kind, 300 titles | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| one kind, 300 titles | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| one kind, 3,000 titles | shard's cpu, ms a page or a get | 15.633 [15.581, 15.644] | 14.797 [14.742, 14.906] | 0.947 | yes |
| one kind, 3,000 titles | shard's cpu, ms | 125.1 [124.6, 125.1] | 118.4 [117.9, 119.2] | 0.947 | yes |
| one kind, 3,000 titles | seconds | 0.1277 [0.1273, 0.1278] | 0.1209 [0.1205, 0.1218] | 0.947 | yes |
| one kind, 3,000 titles | loop steps, ms | 35.9 [35.5, 36.2] | 32.1 [31.9, 32.7] | 0.893 | yes |
| one kind, 3,000 titles | tasks, ms | 10.2 [10.0, 10.3] | 7.9 [7.8, 8.0] | 0.776 | yes |
| one kind, 3,000 titles | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| one kind, 3,000 titles | walks | 4103 [4103, 4103] | 4103 [4103, 4103] | 1.000 | no |
| one kind, 3,000 titles | rows kept | 2000 [2000, 2000] | 2000 [2000, 2000] | 1.000 | no |
| one kind, 3,000 titles | specs read | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| one kind, 3,000 titles | a spec's bytes | 55848 [55848, 55848] | 55848 [55848, 55848] | 1.000 | no |
| one kind, 3,000 titles | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| one kind, 3,000 titles | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| aggregate, one kind, 3,000 titles | shard's cpu, ms a page or a get | 22.280 [22.102, 22.573] | 21.852 [21.793, 21.927] | 0.981 | yes |
| aggregate, one kind, 3,000 titles | shard's cpu, ms | 156.0 [154.7, 158.0] | 153.0 [152.5, 153.5] | 0.981 | yes |
| aggregate, one kind, 3,000 titles | seconds | 0.1583 [0.1571, 0.1604] | 0.1553 [0.1549, 0.1558] | 0.981 | yes |
| aggregate, one kind, 3,000 titles | loop steps, ms | 61.2 [59.9, 63.2] | 60.5 [60.2, 61.1] | 0.988 | no |
| aggregate, one kind, 3,000 titles | tasks, ms | 14.7 [14.7, 14.8] | 12.7 [12.7, 12.7] | 0.863 | yes |
| aggregate, one kind, 3,000 titles | pages | 7 [7, 7] | 7 [7, 7] | 1.000 | no |
| aggregate, one kind, 3,000 titles | walks | 4103 [4103, 4104] | 4103 [4103, 4104] | 1.000 | no |
| aggregate, one kind, 3,000 titles | rows kept | 2000 [2000, 2000] | 2000 [2000, 2000] | 1.000 | no |
| aggregate, one kind, 3,000 titles | specs read | 7 [7, 7] | 7 [7, 7] | 1.000 | no |
| aggregate, one kind, 3,000 titles | a spec's bytes | 55848 [55848, 55848] | 55848 [55848, 55848] | 1.000 | no |
| aggregate, one kind, 3,000 titles | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| aggregate, one kind, 3,000 titles | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| 3 titles | shard's cpu, ms a page or a get | 14.793 [14.752, 14.827] | 14.559 [14.507, 14.603] | 0.984 | yes |
| 3 titles | shard's cpu, ms | 118.3 [118.0, 118.6] | 116.5 [116.1, 116.8] | 0.984 | yes |
| 3 titles | seconds | 0.1206 [0.1202, 0.1208] | 0.1187 [0.1183, 0.1190] | 0.984 | yes |
| 3 titles | loop steps, ms | 32.7 [32.5, 32.8] | 31.2 [31.1, 31.5] | 0.954 | yes |
| 3 titles | tasks, ms | 7.5 [7.4, 7.5] | 7.3 [7.3, 7.4] | 0.979 | yes |
| 3 titles | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| 3 titles | walks | 4103 [4103, 4103] | 4103 [4103, 4103] | 1.000 | no |
| 3 titles | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| 3 titles | specs read | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| 3 titles | a spec's bytes | 56 [56, 56] | 56 [56, 56] | 1.000 | no |
| 3 titles | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| 3 titles | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| 30 titles | shard's cpu, ms a page or a get | 15.730 [15.687, 16.149] | 15.529 [15.501, 15.951] | 0.987 | no |
| 30 titles | shard's cpu, ms | 125.8 [125.5, 129.2] | 124.2 [124.0, 127.6] | 0.987 | no |
| 30 titles | seconds | 0.1281 [0.1277, 0.1314] | 0.1265 [0.1263, 0.1299] | 0.987 | no |
| 30 titles | loop steps, ms | 39.8 [39.7, 42.6] | 38.8 [38.4, 42.3] | 0.974 | no |
| 30 titles | tasks, ms | 7.5 [7.4, 7.5] | 7.3 [7.3, 7.4] | 0.977 | yes |
| 30 titles | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| 30 titles | walks | 4103 [4103, 4103] | 4103 [4103, 4103] | 1.000 | no |
| 30 titles | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| 30 titles | specs read | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| 30 titles | a spec's bytes | 572 [572, 572] | 572 [572, 572] | 1.000 | no |
| 30 titles | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| 30 titles | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| 300 titles | shard's cpu, ms a page or a get | 23.034 [22.753, 23.364] | 15.293 [15.237, 15.357] | 0.664 | yes |
| 300 titles | shard's cpu, ms | 184.3 [182.0, 186.9] | 122.3 [121.9, 122.9] | 0.664 | yes |
| 300 titles | seconds | 0.1866 [0.1843, 0.1892] | 0.1246 [0.1242, 0.1251] | 0.668 | yes |
| 300 titles | loop steps, ms | 97.6 [95.2, 99.5] | 36.7 [36.5, 37.4] | 0.376 | yes |
| 300 titles | tasks, ms | 7.5 [7.5, 7.6] | 7.4 [7.3, 7.5] | 0.982 | no |
| 300 titles | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| 300 titles | walks | 4103 [4103, 4103] | 4103 [4103, 4103] | 1.000 | no |
| 300 titles | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| 300 titles | specs read | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| 300 titles | a spec's bytes | 5700 [5700, 5700] | 5700 [5700, 5700] | 1.000 | no |
| 300 titles | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| 300 titles | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| 3,000 titles | shard's cpu, ms a page or a get | 102.683 [100.783, 105.031] | 15.612 [15.570, 15.662] | 0.152 | yes |
| 3,000 titles | shard's cpu, ms | 821.5 [806.3, 840.2] | 124.9 [124.6, 125.3] | 0.152 | yes |
| 3,000 titles | seconds | 0.8243 [0.8093, 0.8431] | 0.1273 [0.1270, 0.1277] | 0.154 | yes |
| 3,000 titles | loop steps, ms | 678.3 [663.7, 695.7] | 38.9 [38.5, 39.1] | 0.057 | yes |
| 3,000 titles | tasks, ms | 7.8 [7.7, 7.8] | 7.4 [7.3, 7.5] | 0.954 | yes |
| 3,000 titles | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| 3,000 titles | walks | 4103 [4103, 4103] | 4103 [4103, 4103] | 1.000 | no |
| 3,000 titles | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| 3,000 titles | specs read | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| 3,000 titles | a spec's bytes | 57000 [57000, 57000] | 57000 [57000, 57000] | 1.000 | no |
| 3,000 titles | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| 3,000 titles | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| 10,000 kinds | shard's cpu, ms a page or a get | 67.897 [67.804, 67.998] | 14.838 [14.737, 14.969] | 0.219 | yes |
| 10,000 kinds | shard's cpu, ms | 543.2 [542.4, 544.0] | 118.7 [117.9, 119.7] | 0.219 | yes |
| 10,000 kinds | seconds | 0.5459 [0.5450, 0.5468] | 0.1212 [0.1204, 0.1222] | 0.222 | yes |
| 10,000 kinds | loop steps, ms | 424.3 [423.7, 425.0] | 32.5 [32.0, 33.8] | 0.077 | yes |
| 10,000 kinds | tasks, ms | 8.1 [8.0, 8.2] | 7.9 [7.8, 7.9] | 0.969 | yes |
| 10,000 kinds | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| 10,000 kinds | walks | 4103 [4103, 4103] | 4103 [4103, 4103] | 1.000 | no |
| 10,000 kinds | rows kept | 2000 [2000, 2000] | 2000 [2000, 2000] | 1.000 | no |
| 10,000 kinds | specs read | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| 10,000 kinds | a spec's bytes | 40032 [40032, 40032] | 40032 [40032, 40032] | 1.000 | no |
| 10,000 kinds | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| 10,000 kinds | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| gets, 3 titles | shard's cpu, ms a page or a get | 3.919 [3.909, 3.932] | 3.737 [3.727, 3.859] | 0.953 | yes |
| gets, 3 titles | shard's cpu, ms | 78.4 [78.2, 78.6] | 74.7 [74.5, 77.2] | 0.953 | yes |
| gets, 3 titles | seconds | 0.0883 [0.0881, 0.0884] | 0.0848 [0.0844, 0.0877] | 0.961 | yes |
| gets, 3 titles | loop steps, ms | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no |
| gets, 3 titles | tasks, ms | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no |
| gets, 3 titles | pages | 0 [0, 0] | 0 [0, 0] | - | no |
| gets, 3 titles | walks | 0 [0, 0] | 0 [0, 0] | - | no |
| gets, 3 titles | rows kept | 60 [60, 60] | 60 [60, 60] | 1.000 | no |
| gets, 3 titles | specs read | 0 [0, 0] | 0 [0, 0] | - | no |
| gets, 3 titles | a spec's bytes | 0 [0, 0] | 0 [0, 0] | - | no |
| gets, 3 titles | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| gets, 3 titles | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
| gets, 3,000 titles | shard's cpu, ms a page or a get | 10.556 [10.526, 10.578] | 4.074 [4.032, 4.106] | 0.386 | yes |
| gets, 3,000 titles | shard's cpu, ms | 211.1 [210.5, 211.6] | 81.5 [80.6, 82.1] | 0.386 | yes |
| gets, 3,000 titles | seconds | 0.2215 [0.2208, 0.2220] | 0.0921 [0.0913, 0.0929] | 0.416 | yes |
| gets, 3,000 titles | loop steps, ms | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no |
| gets, 3,000 titles | tasks, ms | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no |
| gets, 3,000 titles | pages | 0 [0, 0] | 0 [0, 0] | - | no |
| gets, 3,000 titles | walks | 0 [0, 0] | 0 [0, 0] | - | no |
| gets, 3,000 titles | rows kept | 60 [60, 60] | 60 [60, 60] | 1.000 | no |
| gets, 3,000 titles | specs read | 0 [0, 0] | 0 [0, 0] | - | no |
| gets, 3,000 titles | a spec's bytes | 0 [0, 0] | 0 [0, 0] | - | no |
| gets, 3,000 titles | tasks' polls past 100 µs | 0 [0, 0] | 0 [0, 0] | - | no |
| gets, 3,000 titles | tasks' polls past 1 ms | 0 [0, 0] | 0 [0, 0] | - | no |
