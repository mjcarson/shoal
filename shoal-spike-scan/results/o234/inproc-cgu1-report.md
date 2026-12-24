# O234's in-process A/B: every figure

`python3 -I inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o234/inproc-cgu1`, side A `eabed140` against side B `df25f986`.

Rounds: titles A 4, B 4; spec A 4, B 4

## Looked up against searched in a line, the shard's cpu a page

By 3 titles both tables search in a line, so the two are held to costing alike there.

| Side | Titles | Shape | Items, ms | Line items, ms | Items/line | Disjoint | No more |
| --- | --- | --- | --- | --- | --- | --- | --- |
| A | 3 | rows' lengths | 13.434 [13.255, 13.449] | 13.407 [13.217, 13.461] | 1.002 | no | yes |
| A | 3 | lengths lacked | 13.362 [13.228, 13.469] | 13.376 [13.222, 13.447] | 0.999 | no | yes |
| A | 5 | rows' lengths | 14.425 [14.160, 15.101] | 14.225 [13.999, 14.793] | 1.014 | no | yes |
| A | 5 | lengths lacked | 14.389 [14.138, 14.847] | 13.382 [13.217, 13.436] | 1.075 | yes | **no** |
| A | 10 | rows' lengths | 14.397 [14.146, 14.866] | 14.413 [14.156, 15.068] | 0.999 | no | yes |
| A | 10 | lengths lacked | 14.391 [14.132, 14.594] | 13.400 [13.253, 13.519] | 1.074 | yes | **no** |
| A | 20 | rows' lengths | 14.435 [14.211, 14.720] | 14.629 [14.409, 14.864] | 0.987 | no | yes |
| A | 20 | lengths lacked | 14.383 [14.130, 15.038] | 13.438 [13.296, 13.576] | 1.070 | yes | **no** |
| A | 30 | rows' lengths | 14.687 [14.411, 15.084] | 15.216 [14.677, 15.573] | 0.965 | no | yes |
| A | 30 | lengths lacked | 14.723 [14.301, 15.058] | 13.670 [13.418, 13.727] | 1.077 | yes | **no** |
| B | 3 | rows' lengths | 13.550 [13.472, 13.885] | 13.495 [13.467, 13.882] | 1.004 | no | yes |
| B | 3 | lengths lacked | 13.500 [13.448, 13.886] | 13.488 [13.445, 13.889] | 1.001 | no | yes |
| B | 5 (judged) | rows' lengths | 14.502 [14.449, 15.389] | 14.333 [14.317, 15.218] | 1.012 | no | yes |
| B | 5 (judged) | lengths lacked | 13.516 [13.475, 13.899] | 13.459 [13.439, 13.888] | 1.004 | no | yes |
| B | 10 (judged) | rows' lengths | 14.508 [14.444, 15.395] | 14.526 [14.513, 15.464] | 0.999 | no | yes |
| B | 10 (judged) | lengths lacked | 13.521 [13.485, 13.890] | 13.485 [13.467, 13.899] | 1.003 | no | yes |
| B | 20 (judged) | rows' lengths | 14.524 [14.482, 15.430] | 14.755 [14.740, 15.697] | 0.984 | no | yes |
| B | 20 (judged) | lengths lacked | 13.527 [13.473, 13.878] | 13.530 [13.503, 13.939] | 1.000 | no | yes |
| B | 30 | rows' lengths | 14.863 [14.732, 15.573] | 15.107 [15.023, 15.941] | 0.984 | no | yes |
| B | 30 | lengths lacked | 13.571 [13.490, 13.892] | 13.878 [13.671, 14.188] | 0.978 | no | yes |

## Filters of titles alone, the shard's cpu a page

| Way | A, ms, median [range] | B, ms, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| items, 3 titles, rows' lengths | 13.434 [13.255, 13.449] | 13.550 [13.472, 13.885] | 1.009 | yes |
| line items, 3 titles, rows' lengths | 13.407 [13.217, 13.461] | 13.495 [13.467, 13.882] | 1.007 | yes |
| items, 3 titles, lengths lacked | 13.362 [13.228, 13.469] | 13.500 [13.448, 13.886] | 1.010 | no |
| line items, 3 titles, lengths lacked | 13.376 [13.222, 13.447] | 13.488 [13.445, 13.889] | 1.008 | no |
| items, 5 titles, rows' lengths | 14.425 [14.160, 15.101] | 14.502 [14.449, 15.389] | 1.005 | no |
| line items, 5 titles, rows' lengths | 14.225 [13.999, 14.793] | 14.333 [14.317, 15.218] | 1.008 | no |
| items, 5 titles, lengths lacked | 14.389 [14.138, 14.847] | 13.516 [13.475, 13.899] | 0.939 | yes |
| line items, 5 titles, lengths lacked | 13.382 [13.217, 13.436] | 13.459 [13.439, 13.888] | 1.006 | yes |
| items, 10 titles, rows' lengths | 14.397 [14.146, 14.866] | 14.508 [14.444, 15.395] | 1.008 | no |
| line items, 10 titles, rows' lengths | 14.413 [14.156, 15.068] | 14.526 [14.513, 15.464] | 1.008 | no |
| items, 10 titles, lengths lacked | 14.391 [14.132, 14.594] | 13.521 [13.485, 13.890] | 0.940 | yes |
| line items, 10 titles, lengths lacked | 13.400 [13.253, 13.519] | 13.485 [13.467, 13.899] | 1.006 | no |
| items, 20 titles, rows' lengths | 14.435 [14.211, 14.720] | 14.524 [14.482, 15.430] | 1.006 | no |
| line items, 20 titles, rows' lengths | 14.629 [14.409, 14.864] | 14.755 [14.740, 15.697] | 1.009 | no |
| items, 20 titles, lengths lacked | 14.383 [14.130, 15.038] | 13.527 [13.473, 13.878] | 0.941 | yes |
| line items, 20 titles, lengths lacked | 13.438 [13.296, 13.576] | 13.530 [13.503, 13.939] | 1.007 | no |
| items, 30 titles, rows' lengths | 14.687 [14.411, 15.084] | 14.863 [14.732, 15.573] | 1.012 | no |
| line items, 30 titles, rows' lengths | 15.216 [14.677, 15.573] | 15.107 [15.023, 15.941] | 0.993 | no |
| items, 30 titles, lengths lacked | 14.723 [14.301, 15.058] | 13.571 [13.490, 13.892] | 0.922 | yes |
| line items, 30 titles, lengths lacked | 13.670 [13.418, 13.727] | 13.878 [13.671, 14.188] | 1.015 | no |

## O176's and O207's ways, the shard's cpu a page, or a get

| Way | A, ms, median [range] | B, ms, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| no filter | 0.845 [0.839, 0.852] | 0.836 [0.832, 0.838] | 0.989 | yes |
| one kind | 13.481 [13.458, 13.517] | 13.582 [13.482, 13.595] | 1.007 | no |
| one kind, 300 titles | 13.356 [13.329, 13.377] | 13.433 [13.381, 13.650] | 1.006 | yes |
| one kind, 3,000 titles | 13.583 [13.473, 13.652] | 13.661 [13.599, 13.750] | 1.006 | no |
| aggregate, one kind, 3,000 titles | 21.643 [21.441, 21.728] | 21.379 [21.306, 21.617] | 0.988 | no |
| 3 titles | 13.298 [13.245, 13.391] | 13.345 [13.301, 13.443] | 1.004 | no |
| 30 titles | 14.231 [14.189, 14.281] | 13.957 [13.853, 14.103] | 0.981 | yes |
| 300 titles | 14.064 [13.975, 14.086] | 13.876 [13.800, 13.995] | 0.987 | no |
| 3,000 titles | 14.368 [14.319, 14.385] | 14.152 [14.062, 14.574] | 0.985 | no |
| 10,000 kinds | 13.546 [13.458, 13.592] | 13.634 [13.583, 14.143] | 1.006 | no |
| gets, 3 titles | 3.831 [3.763, 3.929] | 3.929 [3.910, 3.934] | 1.026 | no |
| gets, 3,000 titles | 4.042 [4.024, 4.061] | 3.978 [3.956, 3.984] | 0.984 | yes |

## Filters of titles alone: every figure

| Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| items, 3 titles, rows' lengths | shard's cpu, ms a page or a get | 13.434 [13.255, 13.449] | 13.550 [13.472, 13.885] | 1.009 | yes |
| items, 3 titles, rows' lengths | shard's cpu, ms a run | 107.5 [106.0, 107.6] | 108.4 [107.8, 111.1] | 1.009 | yes |
| items, 3 titles, rows' lengths | seconds a run | 0.1098 [0.1082, 0.1103] | 0.1107 [0.1101, 0.1134] | 1.007 | no |
| items, 3 titles, rows' lengths | loop steps, ms | 31.3 [31.1, 32.6] | 32.5 [32.3, 32.9] | 1.037 | no |
| items, 3 titles, rows' lengths | tasks, ms | 5.2 [5.2, 5.3] | 5.2 [5.2, 5.9] | 1.000 | no |
| items, 3 titles, rows' lengths | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| items, 3 titles, rows' lengths | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| line items, 3 titles, rows' lengths | shard's cpu, ms a page or a get | 13.407 [13.217, 13.461] | 13.495 [13.467, 13.882] | 1.007 | yes |
| line items, 3 titles, rows' lengths | shard's cpu, ms a run | 107.3 [105.7, 107.7] | 108.0 [107.7, 111.1] | 1.007 | yes |
| line items, 3 titles, rows' lengths | seconds a run | 0.1095 [0.1080, 0.1099] | 0.1102 [0.1100, 0.1133] | 1.007 | yes |
| line items, 3 titles, rows' lengths | loop steps, ms | 31.3 [31.0, 32.6] | 32.4 [32.2, 32.5] | 1.035 | no |
| line items, 3 titles, rows' lengths | tasks, ms | 5.1 [5.1, 5.2] | 5.0 [5.0, 5.1] | 0.987 | no |
| line items, 3 titles, rows' lengths | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| line items, 3 titles, rows' lengths | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| items, 3 titles, lengths lacked | shard's cpu, ms a page or a get | 13.362 [13.228, 13.469] | 13.500 [13.448, 13.886] | 1.010 | no |
| items, 3 titles, lengths lacked | shard's cpu, ms a run | 106.9 [105.8, 107.8] | 108.0 [107.6, 111.1] | 1.010 | no |
| items, 3 titles, lengths lacked | seconds a run | 0.1091 [0.1081, 0.1100] | 0.1103 [0.1099, 0.1133] | 1.010 | no |
| items, 3 titles, lengths lacked | loop steps, ms | 31.2 [31.0, 32.8] | 32.4 [32.3, 32.6] | 1.041 | no |
| items, 3 titles, lengths lacked | tasks, ms | 5.2 [5.2, 5.3] | 5.2 [5.1, 5.6] | 0.988 | no |
| items, 3 titles, lengths lacked | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| items, 3 titles, lengths lacked | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| line items, 3 titles, lengths lacked | shard's cpu, ms a page or a get | 13.376 [13.222, 13.447] | 13.488 [13.445, 13.889] | 1.008 | no |
| line items, 3 titles, lengths lacked | shard's cpu, ms a run | 107.0 [105.8, 107.6] | 107.9 [107.6, 111.1] | 1.008 | no |
| line items, 3 titles, lengths lacked | seconds a run | 0.1093 [0.1081, 0.1099] | 0.1102 [0.1098, 0.1134] | 1.008 | no |
| line items, 3 titles, lengths lacked | loop steps, ms | 31.3 [31.0, 32.6] | 32.4 [32.3, 32.7] | 1.035 | no |
| line items, 3 titles, lengths lacked | tasks, ms | 5.1 [5.0, 5.2] | 5.1 [5.1, 5.1] | 1.003 | no |
| line items, 3 titles, lengths lacked | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| line items, 3 titles, lengths lacked | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| items, 5 titles, rows' lengths | shard's cpu, ms a page or a get | 14.425 [14.160, 15.101] | 14.502 [14.449, 15.389] | 1.005 | no |
| items, 5 titles, rows' lengths | shard's cpu, ms a run | 115.4 [113.3, 120.8] | 116.0 [115.6, 123.1] | 1.005 | no |
| items, 5 titles, rows' lengths | seconds a run | 0.1177 [0.1155, 0.1231] | 0.1183 [0.1179, 0.1255] | 1.005 | no |
| items, 5 titles, rows' lengths | loop steps, ms | 39.3 [38.0, 45.2] | 40.1 [39.7, 44.3] | 1.020 | no |
| items, 5 titles, rows' lengths | tasks, ms | 5.2 [5.2, 5.3] | 5.2 [5.1, 5.7] | 0.997 | no |
| items, 5 titles, rows' lengths | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| items, 5 titles, rows' lengths | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| line items, 5 titles, rows' lengths | shard's cpu, ms a page or a get | 14.225 [13.999, 14.793] | 14.333 [14.317, 15.218] | 1.008 | no |
| line items, 5 titles, rows' lengths | shard's cpu, ms a run | 113.8 [112.0, 118.3] | 114.7 [114.5, 121.7] | 1.008 | no |
| line items, 5 titles, rows' lengths | seconds a run | 0.1161 [0.1142, 0.1206] | 0.1169 [0.1168, 0.1241] | 1.008 | no |
| line items, 5 titles, rows' lengths | loop steps, ms | 37.7 [36.6, 43.1] | 39.0 [38.7, 42.9] | 1.032 | no |
| line items, 5 titles, rows' lengths | tasks, ms | 5.1 [5.0, 5.2] | 5.1 [5.0, 5.1] | 0.996 | no |
| line items, 5 titles, rows' lengths | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| line items, 5 titles, rows' lengths | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| items, 5 titles, lengths lacked | shard's cpu, ms a page or a get | 14.389 [14.138, 14.847] | 13.516 [13.475, 13.899] | 0.939 | yes |
| items, 5 titles, lengths lacked | shard's cpu, ms a run | 115.1 [113.1, 118.8] | 108.1 [107.8, 111.2] | 0.939 | yes |
| items, 5 titles, lengths lacked | seconds a run | 0.1173 [0.1154, 0.1210] | 0.1104 [0.1100, 0.1135] | 0.941 | yes |
| items, 5 titles, lengths lacked | loop steps, ms | 39.0 [37.7, 43.3] | 32.5 [32.3, 32.6] | 0.833 | yes |
| items, 5 titles, lengths lacked | tasks, ms | 5.2 [5.2, 5.3] | 5.2 [5.1, 5.6] | 1.002 | no |
| items, 5 titles, lengths lacked | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| items, 5 titles, lengths lacked | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| line items, 5 titles, lengths lacked | shard's cpu, ms a page or a get | 13.382 [13.217, 13.436] | 13.459 [13.439, 13.888] | 1.006 | yes |
| line items, 5 titles, lengths lacked | shard's cpu, ms a run | 107.1 [105.7, 107.5] | 107.7 [107.5, 111.1] | 1.006 | yes |
| line items, 5 titles, lengths lacked | seconds a run | 0.1093 [0.1080, 0.1097] | 0.1100 [0.1098, 0.1134] | 1.006 | yes |
| line items, 5 titles, lengths lacked | loop steps, ms | 31.3 [31.0, 32.5] | 32.4 [32.3, 32.6] | 1.033 | no |
| line items, 5 titles, lengths lacked | tasks, ms | 5.1 [5.0, 5.2] | 5.0 [5.0, 5.1] | 0.994 | no |
| line items, 5 titles, lengths lacked | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| line items, 5 titles, lengths lacked | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| items, 10 titles, rows' lengths | shard's cpu, ms a page or a get | 14.397 [14.146, 14.866] | 14.508 [14.444, 15.395] | 1.008 | no |
| items, 10 titles, rows' lengths | shard's cpu, ms a run | 115.2 [113.2, 118.9] | 116.1 [115.6, 123.2] | 1.008 | no |
| items, 10 titles, rows' lengths | seconds a run | 0.1175 [0.1154, 0.1212] | 0.1184 [0.1178, 0.1254] | 1.008 | no |
| items, 10 titles, rows' lengths | loop steps, ms | 39.0 [37.8, 43.3] | 39.9 [39.6, 44.3] | 1.023 | no |
| items, 10 titles, rows' lengths | tasks, ms | 5.2 [5.2, 5.3] | 5.2 [5.1, 5.8] | 0.985 | no |
| items, 10 titles, rows' lengths | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| items, 10 titles, rows' lengths | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| line items, 10 titles, rows' lengths | shard's cpu, ms a page or a get | 14.413 [14.156, 15.068] | 14.526 [14.513, 15.464] | 1.008 | no |
| line items, 10 titles, rows' lengths | shard's cpu, ms a run | 115.3 [113.2, 120.5] | 116.2 [116.1, 123.7] | 1.008 | no |
| line items, 10 titles, rows' lengths | seconds a run | 0.1175 [0.1155, 0.1228] | 0.1184 [0.1183, 0.1260] | 1.008 | no |
| line items, 10 titles, rows' lengths | loop steps, ms | 39.2 [38.0, 45.0] | 40.4 [40.3, 44.9] | 1.031 | no |
| line items, 10 titles, rows' lengths | tasks, ms | 5.1 [5.0, 5.2] | 5.1 [5.0, 5.1] | 0.993 | no |
| line items, 10 titles, rows' lengths | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| line items, 10 titles, rows' lengths | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| items, 10 titles, lengths lacked | shard's cpu, ms a page or a get | 14.391 [14.132, 14.594] | 13.521 [13.485, 13.890] | 0.940 | yes |
| items, 10 titles, lengths lacked | shard's cpu, ms a run | 115.1 [113.1, 116.8] | 108.2 [107.9, 111.1] | 0.940 | yes |
| items, 10 titles, lengths lacked | seconds a run | 0.1174 [0.1153, 0.1191] | 0.1105 [0.1102, 0.1134] | 0.941 | yes |
| items, 10 titles, lengths lacked | loop steps, ms | 39.0 [37.6, 41.1] | 32.5 [32.4, 32.6] | 0.834 | yes |
| items, 10 titles, lengths lacked | tasks, ms | 5.2 [5.2, 5.3] | 5.2 [5.1, 5.6] | 0.999 | no |
| items, 10 titles, lengths lacked | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| items, 10 titles, lengths lacked | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| line items, 10 titles, lengths lacked | shard's cpu, ms a page or a get | 13.400 [13.253, 13.519] | 13.485 [13.467, 13.899] | 1.006 | no |
| line items, 10 titles, lengths lacked | shard's cpu, ms a run | 107.2 [106.0, 108.2] | 107.9 [107.7, 111.2] | 1.006 | no |
| line items, 10 titles, lengths lacked | seconds a run | 0.1095 [0.1083, 0.1105] | 0.1102 [0.1100, 0.1135] | 1.006 | no |
| line items, 10 titles, lengths lacked | loop steps, ms | 31.4 [31.1, 33.0] | 32.5 [32.4, 32.7] | 1.035 | no |
| line items, 10 titles, lengths lacked | tasks, ms | 5.1 [5.0, 5.1] | 5.0 [5.0, 5.1] | 0.990 | no |
| line items, 10 titles, lengths lacked | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| line items, 10 titles, lengths lacked | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| items, 20 titles, rows' lengths | shard's cpu, ms a page or a get | 14.435 [14.211, 14.720] | 14.524 [14.482, 15.430] | 1.006 | no |
| items, 20 titles, rows' lengths | shard's cpu, ms a run | 115.5 [113.7, 117.8] | 116.2 [115.9, 123.4] | 1.006 | no |
| items, 20 titles, rows' lengths | seconds a run | 0.1177 [0.1159, 0.1200] | 0.1185 [0.1181, 0.1257] | 1.007 | no |
| items, 20 titles, rows' lengths | loop steps, ms | 39.3 [38.2, 42.4] | 40.2 [40.0, 44.6] | 1.025 | no |
| items, 20 titles, rows' lengths | tasks, ms | 5.2 [5.2, 5.3] | 5.2 [5.1, 5.6] | 1.000 | no |
| items, 20 titles, rows' lengths | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| items, 20 titles, rows' lengths | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| line items, 20 titles, rows' lengths | shard's cpu, ms a page or a get | 14.629 [14.409, 14.864] | 14.755 [14.740, 15.697] | 1.009 | no |
| line items, 20 titles, rows' lengths | shard's cpu, ms a run | 117.0 [115.3, 118.9] | 118.0 [117.9, 125.6] | 1.009 | no |
| line items, 20 titles, rows' lengths | seconds a run | 0.1193 [0.1176, 0.1212] | 0.1204 [0.1202, 0.1279] | 1.009 | no |
| line items, 20 titles, rows' lengths | loop steps, ms | 40.9 [39.9, 43.2] | 42.2 [42.1, 46.8] | 1.032 | no |
| line items, 20 titles, rows' lengths | tasks, ms | 5.1 [5.1, 5.2] | 5.0 [5.0, 5.2] | 0.991 | no |
| line items, 20 titles, rows' lengths | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| line items, 20 titles, rows' lengths | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| items, 20 titles, lengths lacked | shard's cpu, ms a page or a get | 14.383 [14.130, 15.038] | 13.527 [13.473, 13.878] | 0.941 | yes |
| items, 20 titles, lengths lacked | shard's cpu, ms a run | 115.1 [113.0, 120.3] | 108.2 [107.8, 111.0] | 0.941 | yes |
| items, 20 titles, lengths lacked | seconds a run | 0.1173 [0.1153, 0.1226] | 0.1105 [0.1101, 0.1133] | 0.942 | yes |
| items, 20 titles, lengths lacked | loop steps, ms | 39.0 [37.7, 44.6] | 32.5 [32.3, 32.6] | 0.835 | yes |
| items, 20 titles, lengths lacked | tasks, ms | 5.2 [5.2, 5.3] | 5.2 [5.1, 5.6] | 1.005 | no |
| items, 20 titles, lengths lacked | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| items, 20 titles, lengths lacked | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| line items, 20 titles, lengths lacked | shard's cpu, ms a page or a get | 13.438 [13.296, 13.576] | 13.530 [13.503, 13.939] | 1.007 | no |
| line items, 20 titles, lengths lacked | shard's cpu, ms a run | 107.5 [106.4, 108.6] | 108.2 [108.0, 111.5] | 1.007 | no |
| line items, 20 titles, lengths lacked | seconds a run | 0.1098 [0.1086, 0.1108] | 0.1105 [0.1103, 0.1138] | 1.007 | no |
| line items, 20 titles, lengths lacked | loop steps, ms | 31.8 [31.5, 33.5] | 32.8 [32.7, 33.1] | 1.033 | no |
| line items, 20 titles, lengths lacked | tasks, ms | 5.1 [5.1, 5.2] | 5.1 [5.0, 5.1] | 1.000 | no |
| line items, 20 titles, lengths lacked | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| line items, 20 titles, lengths lacked | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| items, 30 titles, rows' lengths | shard's cpu, ms a page or a get | 14.687 [14.411, 15.084] | 14.863 [14.732, 15.573] | 1.012 | no |
| items, 30 titles, rows' lengths | shard's cpu, ms a run | 117.5 [115.3, 120.7] | 118.9 [117.9, 124.6] | 1.012 | no |
| items, 30 titles, rows' lengths | seconds a run | 0.1198 [0.1175, 0.1229] | 0.1212 [0.1201, 0.1269] | 1.012 | no |
| items, 30 titles, rows' lengths | loop steps, ms | 41.2 [39.8, 44.8] | 42.8 [41.9, 45.7] | 1.038 | no |
| items, 30 titles, rows' lengths | tasks, ms | 5.2 [5.2, 5.4] | 5.2 [5.1, 5.6] | 0.995 | no |
| items, 30 titles, rows' lengths | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| items, 30 titles, rows' lengths | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| line items, 30 titles, rows' lengths | shard's cpu, ms a page or a get | 15.216 [14.677, 15.573] | 15.107 [15.023, 15.941] | 0.993 | no |
| line items, 30 titles, rows' lengths | shard's cpu, ms a run | 121.7 [117.4, 124.6] | 120.9 [120.2, 127.5] | 0.993 | no |
| line items, 30 titles, rows' lengths | seconds a run | 0.1240 [0.1198, 0.1269] | 0.1231 [0.1225, 0.1299] | 0.993 | no |
| line items, 30 titles, rows' lengths | loop steps, ms | 45.4 [41.9, 48.9] | 44.8 [44.1, 48.9] | 0.986 | no |
| line items, 30 titles, rows' lengths | tasks, ms | 5.1 [5.0, 5.2] | 5.1 [5.0, 5.1] | 1.000 | no |
| line items, 30 titles, rows' lengths | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| line items, 30 titles, rows' lengths | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| items, 30 titles, lengths lacked | shard's cpu, ms a page or a get | 14.723 [14.301, 15.058] | 13.571 [13.490, 13.892] | 0.922 | yes |
| items, 30 titles, lengths lacked | shard's cpu, ms a run | 117.8 [114.4, 120.5] | 108.6 [107.9, 111.1] | 0.922 | yes |
| items, 30 titles, lengths lacked | seconds a run | 0.1201 [0.1167, 0.1228] | 0.1108 [0.1102, 0.1134] | 0.923 | yes |
| items, 30 titles, lengths lacked | loop steps, ms | 41.6 [38.8, 44.6] | 32.6 [32.5, 33.1] | 0.785 | yes |
| items, 30 titles, lengths lacked | tasks, ms | 5.2 [5.2, 5.3] | 5.2 [5.1, 5.6] | 0.987 | no |
| items, 30 titles, lengths lacked | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| items, 30 titles, lengths lacked | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| line items, 30 titles, lengths lacked | shard's cpu, ms a page or a get | 13.670 [13.418, 13.727] | 13.878 [13.671, 14.188] | 1.015 | no |
| line items, 30 titles, lengths lacked | shard's cpu, ms a run | 109.4 [107.3, 109.8] | 111.0 [109.4, 113.5] | 1.015 | no |
| line items, 30 titles, lengths lacked | seconds a run | 0.1116 [0.1096, 0.1122] | 0.1133 [0.1116, 0.1160] | 1.015 | no |
| line items, 30 titles, lengths lacked | loop steps, ms | 33.5 [32.5, 34.6] | 34.0 [34.0, 36.6] | 1.017 | no |
| line items, 30 titles, lengths lacked | tasks, ms | 5.1 [5.0, 5.2] | 5.1 [5.0, 5.1] | 1.000 | no |
| line items, 30 titles, lengths lacked | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| line items, 30 titles, lengths lacked | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |

## O176's and O207's ways: every figure

| Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| no filter | shard's cpu, ms a page or a get | 0.845 [0.839, 0.852] | 0.836 [0.832, 0.838] | 0.989 | yes |
| no filter | shard's cpu, ms a run | 169.9 [168.6, 171.2] | 168.1 [167.3, 168.5] | 0.989 | yes |
| no filter | seconds a run | 0.1821 [0.1807, 0.1831] | 0.1799 [0.1792, 0.1804] | 0.988 | yes |
| no filter | loop steps, ms | 65.4 [63.6, 66.6] | 63.9 [63.8, 64.4] | 0.978 | no |
| no filter | tasks, ms | 16.2 [16.2, 16.3] | 16.1 [16.0, 16.2] | 0.989 | no |
| no filter | pages | 201 [201, 201] | 201 [201, 201] | 1.000 | no |
| no filter | rows kept | 200000 [200000, 200000] | 200000 [200000, 200000] | 1.000 | no |
| one kind | shard's cpu, ms a page or a get | 13.481 [13.458, 13.517] | 13.582 [13.482, 13.595] | 1.007 | no |
| one kind | shard's cpu, ms a run | 107.8 [107.7, 108.1] | 108.7 [107.9, 108.8] | 1.007 | no |
| one kind | seconds a run | 0.1102 [0.1099, 0.1106] | 0.1110 [0.1103, 0.1111] | 1.007 | no |
| one kind | loop steps, ms | 32.4 [32.1, 32.7] | 33.2 [32.4, 33.3] | 1.026 | no |
| one kind | tasks, ms | 5.7 [5.7, 5.7] | 5.6 [5.6, 5.7] | 0.993 | no |
| one kind | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| one kind | rows kept | 2000 [2000, 2000] | 2000 [2000, 2000] | 1.000 | no |
| one kind, 300 titles | shard's cpu, ms a page or a get | 13.356 [13.329, 13.377] | 13.433 [13.381, 13.650] | 1.006 | yes |
| one kind, 300 titles | shard's cpu, ms a run | 106.8 [106.6, 107.0] | 107.5 [107.0, 109.2] | 1.006 | yes |
| one kind, 300 titles | seconds a run | 0.1091 [0.1089, 0.1093] | 0.1098 [0.1093, 0.1115] | 1.006 | yes |
| one kind, 300 titles | loop steps, ms | 31.6 [31.4, 31.6] | 32.1 [31.8, 33.9] | 1.017 | yes |
| one kind, 300 titles | tasks, ms | 5.4 [5.4, 5.4] | 5.3 [5.3, 5.6] | 0.988 | no |
| one kind, 300 titles | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| one kind, 300 titles | rows kept | 300 [300, 300] | 300 [300, 300] | 1.000 | no |
| one kind, 3,000 titles | shard's cpu, ms a page or a get | 13.583 [13.473, 13.652] | 13.661 [13.599, 13.750] | 1.006 | no |
| one kind, 3,000 titles | shard's cpu, ms a run | 108.7 [107.8, 109.2] | 109.3 [108.8, 110.0] | 1.006 | no |
| one kind, 3,000 titles | seconds a run | 0.1114 [0.1104, 0.1196] | 0.1120 [0.1115, 0.1126] | 1.005 | no |
| one kind, 3,000 titles | loop steps, ms | 32.3 [32.1, 33.0] | 32.9 [32.6, 33.7] | 1.021 | no |
| one kind, 3,000 titles | tasks, ms | 5.8 [5.8, 5.8] | 5.7 [5.7, 5.9] | 0.984 | no |
| one kind, 3,000 titles | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| one kind, 3,000 titles | rows kept | 2000 [2000, 2000] | 2000 [2000, 2000] | 1.000 | no |
| aggregate, one kind, 3,000 titles | shard's cpu, ms a page or a get | 21.643 [21.441, 21.728] | 21.379 [21.306, 21.617] | 0.988 | no |
| aggregate, one kind, 3,000 titles | shard's cpu, ms a run | 151.5 [150.1, 152.1] | 149.6 [149.1, 151.3] | 0.988 | no |
| aggregate, one kind, 3,000 titles | seconds a run | 0.1539 [0.1524, 0.1544] | 0.1521 [0.1516, 0.1537] | 0.988 | no |
| aggregate, one kind, 3,000 titles | loop steps, ms | 60.7 [59.9, 61.2] | 58.8 [58.6, 60.8] | 0.969 | no |
| aggregate, one kind, 3,000 titles | tasks, ms | 11.6 [11.5, 11.7] | 11.7 [11.6, 11.7] | 1.005 | no |
| aggregate, one kind, 3,000 titles | pages | 7 [7, 7] | 7 [7, 7] | 1.000 | no |
| aggregate, one kind, 3,000 titles | rows kept | 2000 [2000, 2000] | 2000 [2000, 2000] | 1.000 | no |
| 3 titles | shard's cpu, ms a page or a get | 13.298 [13.245, 13.391] | 13.345 [13.301, 13.443] | 1.004 | no |
| 3 titles | shard's cpu, ms a run | 106.4 [106.0, 107.1] | 106.8 [106.4, 107.5] | 1.004 | no |
| 3 titles | seconds a run | 0.1087 [0.1082, 0.1094] | 0.1090 [0.1087, 0.1099] | 1.003 | no |
| 3 titles | loop steps, ms | 31.5 [31.3, 32.1] | 32.0 [31.5, 32.6] | 1.018 | no |
| 3 titles | tasks, ms | 5.2 [5.2, 5.3] | 5.2 [5.1, 5.2] | 0.992 | yes |
| 3 titles | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| 3 titles | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| 30 titles | shard's cpu, ms a page or a get | 14.231 [14.189, 14.281] | 13.957 [13.853, 14.103] | 0.981 | yes |
| 30 titles | shard's cpu, ms a run | 113.8 [113.5, 114.2] | 111.7 [110.8, 112.8] | 0.981 | yes |
| 30 titles | seconds a run | 0.1161 [0.1158, 0.1165] | 0.1139 [0.1132, 0.1151] | 0.981 | yes |
| 30 titles | loop steps, ms | 38.5 [38.2, 39.0] | 36.5 [35.8, 37.5] | 0.947 | yes |
| 30 titles | tasks, ms | 5.3 [5.2, 5.3] | 5.2 [5.2, 5.2] | 0.992 | no |
| 30 titles | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| 30 titles | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| 300 titles | shard's cpu, ms a page or a get | 14.064 [13.975, 14.086] | 13.876 [13.800, 13.995] | 0.987 | no |
| 300 titles | shard's cpu, ms a run | 112.5 [111.8, 112.7] | 111.0 [110.4, 112.0] | 0.987 | no |
| 300 titles | seconds a run | 0.1148 [0.1141, 0.1151] | 0.1132 [0.1126, 0.1142] | 0.987 | no |
| 300 titles | loop steps, ms | 37.1 [36.7, 37.4] | 35.8 [35.4, 36.6] | 0.964 | yes |
| 300 titles | tasks, ms | 5.2 [5.2, 5.3] | 5.2 [5.2, 5.5] | 1.003 | no |
| 300 titles | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| 300 titles | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| 3,000 titles | shard's cpu, ms a page or a get | 14.368 [14.319, 14.385] | 14.152 [14.062, 14.574] | 0.985 | no |
| 3,000 titles | shard's cpu, ms a run | 114.9 [114.5, 115.1] | 113.2 [112.5, 116.6] | 0.985 | no |
| 3,000 titles | seconds a run | 0.1174 [0.1170, 0.1176] | 0.1157 [0.1150, 0.1193] | 0.986 | no |
| 3,000 titles | loop steps, ms | 39.0 [38.7, 39.2] | 37.3 [36.8, 39.7] | 0.958 | no |
| 3,000 titles | tasks, ms | 5.3 [5.2, 5.3] | 5.2 [5.2, 5.3] | 0.992 | no |
| 3,000 titles | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| 3,000 titles | rows kept | 3 [3, 3] | 3 [3, 3] | 1.000 | no |
| 10,000 kinds | shard's cpu, ms a page or a get | 13.546 [13.458, 13.592] | 13.634 [13.583, 14.143] | 1.006 | no |
| 10,000 kinds | shard's cpu, ms a run | 108.4 [107.7, 108.7] | 109.1 [108.7, 113.1] | 1.006 | no |
| 10,000 kinds | seconds a run | 0.1110 [0.1102, 0.1113] | 0.1116 [0.1112, 0.1158] | 1.006 | no |
| 10,000 kinds | loop steps, ms | 32.6 [32.0, 32.7] | 33.1 [32.8, 36.3] | 1.018 | yes |
| 10,000 kinds | tasks, ms | 5.7 [5.7, 5.7] | 5.8 [5.6, 5.8] | 1.014 | no |
| 10,000 kinds | pages | 8 [8, 8] | 8 [8, 8] | 1.000 | no |
| 10,000 kinds | rows kept | 2000 [2000, 2000] | 2000 [2000, 2000] | 1.000 | no |
| gets, 3 titles | shard's cpu, ms a page or a get | 3.831 [3.763, 3.929] | 3.929 [3.910, 3.934] | 1.026 | no |
| gets, 3 titles | shard's cpu, ms a run | 76.6 [75.3, 78.6] | 78.6 [78.2, 78.7] | 1.026 | no |
| gets, 3 titles | seconds a run | 0.0868 [0.0853, 0.0887] | 0.0885 [0.0879, 0.0887] | 1.020 | no |
| gets, 3 titles | loop steps, ms | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no |
| gets, 3 titles | tasks, ms | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no |
| gets, 3 titles | pages | 0 [0, 0] | 0 [0, 0] | - | no |
| gets, 3 titles | rows kept | 60 [60, 60] | 60 [60, 60] | 1.000 | no |
| gets, 3,000 titles | shard's cpu, ms a page or a get | 4.042 [4.024, 4.061] | 3.978 [3.956, 3.984] | 0.984 | yes |
| gets, 3,000 titles | shard's cpu, ms a run | 80.8 [80.5, 81.2] | 79.6 [79.1, 79.7] | 0.984 | yes |
| gets, 3,000 titles | seconds a run | 0.0914 [0.0895, 0.0922] | 0.0904 [0.0900, 0.0911] | 0.989 | no |
| gets, 3,000 titles | loop steps, ms | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no |
| gets, 3,000 titles | tasks, ms | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - | no |
| gets, 3,000 titles | pages | 0 [0, 0] | 0 [0, 0] | - | no |
| gets, 3,000 titles | rows kept | 60 [60, 60] | 60 [60, 60] | 1.000 | no |