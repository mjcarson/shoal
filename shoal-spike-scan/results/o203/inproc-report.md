# O203's in-process A/B, the figures

`inproc-report.py` over `../shoal-benchmarks/shoal-spike-scan/results/o203/inproc/` and `inproc-cgu1/`:
`what_an_aggregate_costs_beside_a_scan_of_rows` on europa, release, two shards on cpus 8 and 9
(`SHOAL_AGGREGATE_EXCLUDE_CORES=0,...,7`), the client on 12 to 14, storage on the Optane, its tmdb node stopped. Side A
is the commit before with the harness's sorted gets (`7158c7f4`), side B is O203 (`d4c68a9f`). Four rounds a side in
the order A B B A B A A B, each round the median of three runs (2026-12-13), by `inproc.sh`; then the same again with
both sides built at one codegen unit (`CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`, `inproc-cgu1.sh`), since two builds a
change apart inline differently at the workspace's sixteen and a few-percent miss is judged so. The reads columns are
three runs' together.

## At the workspace's codegen units

Rounds: A 4, B 4

| State | Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- |
| resident | rows | seconds | 0.1265 [0.125, 0.141] | 0.1285 [0.12, 0.143] | 1.016 | no |
| resident | rows | archive reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | rows | map reads a run | 246 [246, 246] | 246 [246, 246] | 1.000 | no |
| resident | rows | pages a run | 201 [201, 201] | 201 [201, 201] | 1.000 | no |
| resident | count | seconds | 0.056 [0.054, 0.058] | 0.057 [0.056, 0.061] | 1.018 | no |
| resident | count | archive reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | count | map reads a run | 246 [246, 246] | 246 [246, 246] | 1.000 | no |
| resident | count | pages a run | 20 [20, 20] | 20 [20, 20] | 1.000 | no |
| resident | sum of two fields | seconds | 0.097 [0.096, 0.102] | 0.0995 [0.098, 0.104] | 1.026 | no |
| resident | sum of two fields | archive reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | sum of two fields | map reads a run | 246 [246, 246] | 246 [246, 246] | 1.000 | no |
| resident | sum of two fields | pages a run | 18 [18, 18] | 18 [18, 18] | 1.000 | no |
| resident | count of a filter | seconds | 0.096 [0.095, 0.103] | 0.098 [0.097, 0.102] | 1.021 | no |
| resident | count of a filter | archive reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | count of a filter | map reads a run | 246 [246, 246] | 246 [246, 246] | 1.000 | no |
| resident | count of a filter | pages a run | 18 [18, 18] | 18 [18, 18] | 1.000 | no |
| resident | sorted rows | seconds | 3.459 [3.392, 3.532] | 3.671 [3.464, 3.745] | 1.061 | no |
| resident | sorted rows | archive reads a run | 2.73e+04 [2.729e+04, 2.731e+04] | 2.731e+04 [2.73e+04, 2.731e+04] | 1.000 | no |
| resident | sorted rows | map reads a run | 4 [4, 4] | 6 [6, 6] | 1.500 | yes |
| resident | sorted rows | pages a run | 102 [102, 102] | 102 [102, 102] | 1.000 | no |
| resident | sorted count | seconds | 3.742 [3.572, 4.205] | 3.754 [3.438, 4] | 1.003 | no |
| resident | sorted count | archive reads a run | 2.73e+04 [2.729e+04, 2.731e+04] | 2.731e+04 [2.73e+04, 2.731e+04] | 1.000 | no |
| resident | sorted count | map reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | sorted count | pages a run | 26 [26, 26] | 26 [26, 26] | 1.000 | no |
| resident | sorted gets | seconds | 0.4695 [0.466, 0.472] | 0.47 [0.469, 0.473] | 1.001 | no |
| resident | sorted gets | archive reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | sorted gets | map reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | sorted gets | pages a run | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | rows | seconds | 0.872 [0.872, 0.872] | 0.8715 [0.871, 0.872] | 0.999 | no |
| archived | rows | archive reads a run | 4244 [4233, 4266] | 4251 [4218, 4269] | 1.002 | no |
| archived | rows | map reads a run | 264 [264, 264] | 264 [264, 264] | 1.000 | no |
| archived | rows | pages a run | 201 [201, 201] | 201 [201, 201] | 1.000 | no |
| archived | count | seconds | 0.0555 [0.054, 0.058] | 0.055 [0.054, 0.06] | 0.991 | no |
| archived | count | archive reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | count | map reads a run | 264 [264, 264] | 264 [264, 264] | 1.000 | no |
| archived | count | pages a run | 18 [18, 18] | 18 [18, 18] | 1.000 | no |
| archived | sum of two fields | seconds | 0.837 [0.837, 0.837] | 0.837 [0.837, 0.837] | 1.000 | no |
| archived | sum of two fields | archive reads a run | 1536 [1527, 1542] | 1545 [1527, 1563] | 1.006 | no |
| archived | sum of two fields | map reads a run | 264 [264, 264] | 264 [264, 264] | 1.000 | no |
| archived | sum of two fields | pages a run | 18 [18, 18] | 18 [18, 18] | 1.000 | no |
| archived | count of a filter | seconds | 0.837 [0.837, 0.837] | 0.837 [0.837, 0.837] | 1.000 | no |
| archived | count of a filter | archive reads a run | 1536 [1527, 1542] | 1545 [1527, 1563] | 1.006 | no |
| archived | count of a filter | map reads a run | 264 [264, 264] | 264 [264, 264] | 1.000 | no |
| archived | count of a filter | pages a run | 18 [18, 18] | 18 [18, 18] | 1.000 | no |
| archived | sorted rows | seconds | 1.049 [1.049, 1.049] | 1.049 [1.049, 1.049] | 1.000 | no |
| archived | sorted rows | archive reads a run | 2464 [2445, 2480] | 2478 [2462, 2492] | 1.006 | no |
| archived | sorted rows | map reads a run | 6 [6, 6] | 8 [8, 8] | 1.333 | yes |
| archived | sorted rows | pages a run | 101 [101, 101] | 101 [101, 101] | 1.000 | no |
| archived | sorted count | seconds | 1.977 [1.971, 1.988] | 0.0195 [0.018, 0.022] | 0.010 | yes |
| archived | sorted count | archive reads a run | 2.445e+04 [2.444e+04, 2.446e+04] | 33 [24, 42] | 0.001 | yes |
| archived | sorted count | map reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | sorted count | pages a run | 26 [26, 26] | 26 [26, 26] | 1.000 | no |
| archived | sorted gets | seconds | 0.8115 [0.807, 0.814] | 0.818 [0.816, 0.822] | 1.008 | yes |
| archived | sorted gets | archive reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | sorted gets | map reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | sorted gets | pages a run | 0 [0, 0] | 0 [0, 0] | - | no |

## At one codegen unit

Rounds: A 4, B 4

| State | Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- | --- |
| resident | rows | seconds | 0.142 [0.124, 0.142] | 0.1355 [0.119, 0.145] | 0.954 | no |
| resident | rows | archive reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | rows | map reads a run | 246 [246, 246] | 246 [246, 246] | 1.000 | no |
| resident | rows | pages a run | 201 [201, 201] | 201 [201, 201] | 1.000 | no |
| resident | count | seconds | 0.057 [0.053, 0.057] | 0.058 [0.057, 0.058] | 1.018 | no |
| resident | count | archive reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | count | map reads a run | 246 [246, 246] | 246 [246, 246] | 1.000 | no |
| resident | count | pages a run | 20 [20, 20] | 20 [20, 20] | 1.000 | no |
| resident | sum of two fields | seconds | 0.1035 [0.098, 0.105] | 0.104 [0.099, 0.105] | 1.005 | no |
| resident | sum of two fields | archive reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | sum of two fields | map reads a run | 246 [246, 246] | 246 [246, 246] | 1.000 | no |
| resident | sum of two fields | pages a run | 18 [18, 18] | 18 [18, 18] | 1.000 | no |
| resident | count of a filter | seconds | 0.102 [0.096, 0.102] | 0.105 [0.104, 0.106] | 1.029 | yes |
| resident | count of a filter | archive reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | count of a filter | map reads a run | 246 [246, 246] | 246 [246, 246] | 1.000 | no |
| resident | count of a filter | pages a run | 18 [18, 18] | 18 [18, 18] | 1.000 | no |
| resident | sorted rows | seconds | 3.393 [3.358, 3.461] | 3.418 [3.19, 3.581] | 1.008 | no |
| resident | sorted rows | archive reads a run | 2.731e+04 [2.73e+04, 2.732e+04] | 2.731e+04 [2.731e+04, 2.731e+04] | 1.000 | no |
| resident | sorted rows | map reads a run | 4 [4, 4] | 6 [6, 6] | 1.500 | yes |
| resident | sorted rows | pages a run | 102 [102, 102] | 102 [102, 102] | 1.000 | no |
| resident | sorted count | seconds | 3.75 [3.55, 3.867] | 3.792 [3.66, 4.429] | 1.011 | no |
| resident | sorted count | archive reads a run | 2.731e+04 [2.73e+04, 2.732e+04] | 2.731e+04 [2.731e+04, 2.731e+04] | 1.000 | no |
| resident | sorted count | map reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | sorted count | pages a run | 26 [26, 26] | 26 [26, 26] | 1.000 | no |
| resident | sorted gets | seconds | 0.465 [0.463, 0.466] | 0.4645 [0.461, 0.469] | 0.999 | no |
| resident | sorted gets | archive reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | sorted gets | map reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| resident | sorted gets | pages a run | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | rows | seconds | 0.872 [0.872, 0.872] | 0.872 [0.872, 0.872] | 1.000 | no |
| archived | rows | archive reads a run | 4244 [4233, 4254] | 4256 [4218, 4257] | 1.003 | no |
| archived | rows | map reads a run | 264 [264, 264] | 264 [264, 264] | 1.000 | no |
| archived | rows | pages a run | 201 [201, 201] | 201 [201, 201] | 1.000 | no |
| archived | count | seconds | 0.0545 [0.053, 0.055] | 0.054 [0.054, 0.054] | 0.991 | no |
| archived | count | archive reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | count | map reads a run | 264 [264, 264] | 264 [264, 264] | 1.000 | no |
| archived | count | pages a run | 18 [18, 18] | 18 [18, 18] | 1.000 | no |
| archived | sum of two fields | seconds | 0.837 [0.837, 0.837] | 0.837 [0.837, 0.837] | 1.000 | no |
| archived | sum of two fields | archive reads a run | 1528 [1521, 1533] | 1538 [1527, 1545] | 1.006 | no |
| archived | sum of two fields | map reads a run | 264 [264, 264] | 264 [264, 264] | 1.000 | no |
| archived | sum of two fields | pages a run | 18 [18, 18] | 18 [18, 18] | 1.000 | no |
| archived | count of a filter | seconds | 0.837 [0.837, 0.837] | 0.837 [0.837, 0.837] | 1.000 | no |
| archived | count of a filter | archive reads a run | 1528 [1521, 1533] | 1538 [1527, 1545] | 1.006 | no |
| archived | count of a filter | map reads a run | 264 [264, 264] | 264 [264, 264] | 1.000 | no |
| archived | count of a filter | pages a run | 18 [18, 18] | 18 [18, 18] | 1.000 | no |
| archived | sorted rows | seconds | 1.049 [1.049, 1.049] | 1.049 [1.049, 1.05] | 1.000 | no |
| archived | sorted rows | archive reads a run | 2477 [2456, 2486] | 2498 [2469, 2517] | 1.008 | no |
| archived | sorted rows | map reads a run | 6 [6, 6] | 8 [8, 8] | 1.333 | yes |
| archived | sorted rows | pages a run | 101 [101, 101] | 101 [101, 101] | 1.000 | no |
| archived | sorted count | seconds | 1.969 [1.964, 1.977] | 0.021 [0.018, 0.022] | 0.011 | yes |
| archived | sorted count | archive reads a run | 2.445e+04 [2.444e+04, 2.446e+04] | 48 [30, 60] | 0.002 | yes |
| archived | sorted count | map reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | sorted count | pages a run | 26 [26, 26] | 26 [26, 26] | 1.000 | no |
| archived | sorted gets | seconds | 0.808 [0.8, 0.811] | 0.802 [0.798, 0.807] | 0.993 | no |
| archived | sorted gets | archive reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | sorted gets | map reads a run | 0 [0, 0] | 0 [0, 0] | - | no |
| archived | sorted gets | pages a run | 0 [0, 0] | 0 [0, 0] | - | no |
