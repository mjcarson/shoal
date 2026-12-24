# O233's in-process A/B, both sides built as one codegen unit, on mimalloc

`python3 -I inproc-report.py ../shoal-benchmarks/shoal-spike-scan/results/o233/inproc-cgu1`, side A `e6c864aa` (the harness) against side B `085e402d` (O233), 2026-12-24. A resident get names 10,000 items and never parks; an archived get names 1,000 items, each read from disk, so 1,000 parks a get.

Rounds: A 4, B 4

## The shard's cpu a get

| Way | A, ms, median [range] | B, ms, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- |
| resident, 3 titles | 3.924 [3.903, 3.939] | 3.830 [3.739, 3.955] | 0.976 | no |
| resident, 3,000 titles | 4.001 [3.859, 4.077] | 3.878 [3.852, 4.053] | 0.969 | no |
| archived, 3 titles | 9.306 [9.225, 9.380] | 9.106 [9.054, 9.173] | 0.979 | yes |
| archived, 3,000 titles | 46.728 [46.220, 47.719] | 9.240 [9.156, 9.276] | 0.198 | yes |

## A long filter against a short one, the shard's cpu a get

| Long | Short | A: long/short | A: disjoint | B: long/short | B: disjoint |
| --- | --- | --- | --- | --- | --- |
| archived, 3,000 titles | archived, 3 titles | 5.022 | yes | 1.015 | no |
| resident, 3,000 titles | resident, 3 titles | 1.020 | no | 1.013 | no |

## Every figure

| Way | Figure | A, median [range] | B, median [range] | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| resident, 3 titles | shard's cpu, ms a get | 3.924 [3.903, 3.939] | 3.830 [3.739, 3.955] | 0.976 | no |
| resident, 3 titles | shard's cpu, µs an item named | 0.392 [0.390, 0.394] | 0.383 [0.374, 0.395] | 0.976 | no |
| resident, 3 titles | shard's cpu, ms a run | 78.5 [78.1, 78.8] | 76.6 [74.8, 79.1] | 0.976 | no |
| resident, 3 titles | seconds a run | 0.0887 [0.0882, 0.0890] | 0.0869 [0.0850, 0.0893] | 0.980 | no |
| resident, 3 titles | rows kept | 60 [60, 60] | 60 [60, 60] | 1.000 | no |
| resident, 3,000 titles | shard's cpu, ms a get | 4.001 [3.859, 4.077] | 3.878 [3.852, 4.053] | 0.969 | no |
| resident, 3,000 titles | shard's cpu, µs an item named | 0.400 [0.386, 0.408] | 0.388 [0.385, 0.405] | 0.969 | no |
| resident, 3,000 titles | shard's cpu, ms a run | 80.0 [77.2, 81.5] | 77.6 [77.0, 81.1] | 0.969 | no |
| resident, 3,000 titles | seconds a run | 0.0908 [0.0881, 0.0925] | 0.0886 [0.0878, 0.0919] | 0.975 | no |
| resident, 3,000 titles | rows kept | 60 [60, 60] | 60 [60, 60] | 1.000 | no |
| archived, 3 titles | shard's cpu, ms a get | 9.306 [9.225, 9.380] | 9.106 [9.054, 9.173] | 0.979 | yes |
| archived, 3 titles | shard's cpu, µs an item named | 9.306 [9.225, 9.380] | 9.106 [9.054, 9.173] | 0.979 | yes |
| archived, 3 titles | shard's cpu, ms a run | 186.1 [184.5, 187.6] | 182.1 [181.1, 183.5] | 0.979 | yes |
| archived, 3 titles | seconds a run | 0.1888 [0.1873, 0.1902] | 0.1850 [0.1840, 0.1863] | 0.980 | yes |
| archived, 3 titles | rows kept | 60 [60, 60] | 60 [60, 60] | 1.000 | no |
| archived, 3,000 titles | shard's cpu, ms a get | 46.728 [46.220, 47.719] | 9.240 [9.156, 9.276] | 0.198 | yes |
| archived, 3,000 titles | shard's cpu, µs an item named | 46.728 [46.220, 47.719] | 9.240 [9.156, 9.276] | 0.198 | yes |
| archived, 3,000 titles | shard's cpu, ms a run | 934.6 [924.4, 954.4] | 184.8 [183.1, 185.5] | 0.198 | yes |
| archived, 3,000 titles | seconds a run | 0.9400 [0.9299, 0.9597] | 0.1885 [0.1867, 0.1891] | 0.201 | yes |
| archived, 3,000 titles | rows kept | 60 [60, 60] | 60 [60, 60] | 1.000 | no |
