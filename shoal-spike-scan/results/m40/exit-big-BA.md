# M40's exit: the Big rounds, side B against side A

<!-- written by ab-report.py: python3 -I shoal-spike-scan/results/ab-report.py big ../shoal-benchmarks/shoal-spike-scan/results/m40-exit/m23 --pair B,A -->

Twelve side-rounds, `A C B B C A A C B B C A`, 2026-12-27: A every Bulk limit lifted, B the exit's defaults, C the device's pace lifted and the link's quarter kept.

### Every big round

| Round | Side | cell inserts/s | cell read p99 ms | cell insert p99 ms | whole scan beside the cell s | europa share of pages, beside the cell | hyperion share of pages, beside the cell | titan share of pages, beside the cell | europa tablets taken from another lane, beside the cell | hyperion tablets taken from another lane, beside the cell | titan tablets taken from another lane, beside the cell | pages a leader's copy answered, beside the cell | tablets taken from another lane, beside the cell | Zen1 map bytes a partition, beside the cell | Zen1 map bytes a data byte, beside the cell | Zen1 map bytes a read, beside the cell | Zen1 map pages cached a page read, beside the cell | europa dry s a minute, beside the cell | europa paced MiB/s while reading, beside the cell | hyperion dry s a minute, beside the cell | hyperion paced MiB/s while reading, beside the cell | titan dry s a minute, beside the cell | titan paced MiB/s while reading, beside the cell | cell alone inserts/s | cell alone read p99 ms | cell alone insert p99 ms | Big alone partitions/s | Big alone MiB/s | Big alone pages a million partitions | europa share of pages, Big alone | hyperion share of pages, Big alone | titan share of pages, Big alone | europa tablets taken from another lane, Big alone | hyperion tablets taken from another lane, Big alone | titan tablets taken from another lane, Big alone | pages a leader's copy answered, Big alone | tablets taken from another lane, Big alone | Zen1 map bytes a partition, Big alone | Zen1 map bytes a data byte, Big alone | Zen1 map bytes a read, Big alone | Zen1 map pages cached a page read, Big alone | europa dry s a minute, Big alone | europa paced MiB/s while reading, Big alone | hyperion dry s a minute, Big alone | hyperion paced MiB/s while reading, Big alone | titan dry s a minute, Big alone | titan paced MiB/s while reading, Big alone | Big alone partitions/s over its arm | Zen1 partitions/s, Big alone | node cpu ms a 1,000 partitions over its arm, Big alone | Zen1 partitions a device read, Big alone | node cpu ms a 1,000 partitions, Big alone | Zen1 long captures a 10,000 | Zen1 view-held captures a 10,000 | Keyword alone partitions/s | Keyword alone partitions/s over its arm | Keyword alone pages a million partitions | node cpu ms a 1,000 partitions, Keyword alone | Zen1 partitions a device read, Keyword alone | Zen1 steps past 100 us by the wall alone a 10,000, Big alone | steps past 100 us by the wall alone, Big alone | Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | steps past 100 us by the wall alone, cell beside Big | restart returned s | restart to every member up s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | A | 1440 | 4.037 | 42.75 | 2.9 | 0.7935 | 0.1044 | 0.1021 | 1869 | 0 | 4 | 0.332 | 1873 | 46.86 | 0.04245 | 4.558e+04 | 1.015 | 1.501 | 689.3 | 0 | 52.24 | 0 | 52.15 | 1688 | 3.845 | 33.47 | 1.156e+06 | 1139 | 1030 | 0.8098 | 0.09517 | 0.095 | 4.498e+04 | 54 | 60 | 0.3492 | 4.509e+04 | 50.3 | 0.04837 | 4.577e+04 | 0.4777 | 0 | 1092 | 0 | 131.2 | 0 | 131.2 | 1.161e+06 | 2.24e+05 | 3.448 | 28.68 | 9.232 | 167.7 | 28.41 | 1.95e+06 | 1.953e+06 | 831.1 | 7.104 | 22.97 | 24.5 | 210 | 55.68 | 12 | 7.028 | 8.508 |
| 2 | C | 1664 | 3.089 | 33.22 | 3.4 | 0.9324 | 0.03346 | 0.03411 | 2449 | 0 | 0 | 0.3906 | 2449 | 49.33 | 0.04676 | 4.428e+04 | 0.6223 | 1.5 | 810.2 | 0 | 14.87 | 0.7497 | 20.35 | 1682 | 3.709 | 33.53 | 9.624e+05 | 947.9 | 1038 | 0.9369 | 0.03196 | 0.03117 | 4.745e+04 | 0 | 0 | 0.3879 | 4.745e+04 | 50.64 | 0.04869 | 4.761e+04 | 0.4831 | 0 | 1049 | 0 | 35.67 | 0 | 35.42 | 9.656e+05 | 6.056e+04 | 2.826 | 28.34 | 7.561 | 21.81 | 2.726 | 1.907e+06 | 1.899e+06 | 830.9 | 5.899 | 38.08 | 3.61 | 8 | 0 | 0 | 10.01 | 10.99 |
| 3 | B | 1677 | 3.109 | 33.18 | 24.7 | 0.8543 | 0.07284 | 0.07284 | 2126 | 0 | 4 | 0.3561 | 2130 | 48.68 | 0.04473 | 4.416e+04 | 0.7273 | 1.499 | 114 | 0 | 10.24 | 1.499 | 9.94 | 1673 | 3.767 | 32.93 | 9.614e+05 | 947 | 1038 | 0.9354 | 0.03118 | 0.03344 | 4.689e+04 | 0 | 0 | 0.4188 | 4.689e+04 | 50.03 | 0.0481 | 4.805e+04 | 0.485 | 0 | 1043 | 0 | 35.42 | 0 | 37.9 | 9.622e+05 | 6.264e+04 | 2.854 | 28.84 | 7.616 | 24.9 | 3.058 | 1.848e+06 | 1.843e+06 | 830.3 | 5.92 | 39.18 | 6.053 | 15 | 21.93 | 3 | 10.26 | 11.2 |
| 4 | B | 1671 | 3.185 | 33.73 | 25.2 | 0.8467 | 0.08067 | 0.0726 | 2090 | 0 | 0 | 0.3975 | 2090 | 47.48 | 0.04415 | 4.662e+04 | 0.7675 | 1.501 | 112.9 | 0 | 10.7 | 1.501 | 9.972 | 1680 | 3.665 | 32.66 | 9.666e+05 | 952.1 | 1037 | 0.9379 | 0.03098 | 0.03113 | 4.765e+04 | 0 | 0 | 0.471 | 4.765e+04 | 48.54 | 0.04667 | 4.87e+04 | 0.5208 | 0 | 1050 | 0 | 35 | 0 | 35.25 | 9.659e+05 | 6.028e+04 | 2.81 | 29.67 | 7.487 | 17.24 | 1.815 | 1.862e+06 | 1.866e+06 | 833.3 | 5.911 | 40.09 | 7.211 | 16 | 14.2 | 2 | 10.72 | 11.63 |
| 5 | C | 1674 | 3.081 | 33.15 | 3.5 | 0.9307 | 0.03434 | 0.03498 | 2444 | 0 | 0 | 0.4833 | 2444 | 42.53 | 0.03543 | 5.129e+04 | 1.511 | 1.5 | 807.7 | 0.7498 | 20.3 | 0.7498 | 34.95 | 1648 | 4.403 | 34.14 | 9.701e+05 | 955.5 | 1037 | 0.937 | 0.03203 | 0.03097 | 4.83e+04 | 0 | 0 | 0.4885 | 4.83e+04 | 48.45 | 0.04659 | 4.748e+04 | 0.5153 | 0 | 1053 | 0 | 35.67 | 0 | 35.17 | 9.698e+05 | 6.079e+04 | 2.825 | 29.76 | 7.53 | 19.8 | 3.151 | 1.885e+06 | 1.889e+06 | 835.2 | 6.04 | 32.44 | 5.351 | 12 | 35.71 | 3 | 9.61 | 10.55 |
| 6 | A | 1486 | 4.047 | 37.47 | 2.9 | 0.792 | 0.1042 | 0.1038 | 1887 | 0 | 0 | 0.3975 | 1887 | 46.2 | 0.04102 | 4.363e+04 | 1.099 | 1.5 | 686.8 | 0 | 50.65 | 0 | 59.72 | 1666 | 4.001 | 33.18 | 1.158e+06 | 1141 | 1031 | 0.8106 | 0.09495 | 0.09447 | 4.534e+04 | 44 | 86 | 0.4167 | 4.547e+04 | 47.63 | 0.04579 | 4.402e+04 | 0.5047 | 0 | 1092 | 0 | 130.3 | 0 | 130.6 | 1.161e+06 | 2.241e+05 | 3.404 | 29.65 | 9.099 | 151.9 | 26.47 | 1.929e+06 | 1.929e+06 | 828.6 | 7.118 | 23.11 | 20.55 | 174 | 35.89 | 8 | 11.36 | 12.28 |
| 7 | A | 1485 | 4.287 | 37.89 | 3.1 | 0.7827 | 0.1083 | 0.109 | 1824 | 0 | 9 | 0.2957 | 1833 | 46.19 | 0.03994 | 4.527e+04 | 1.3 | 1.5 | 679 | 0 | 60.24 | 0 | 60.9 | 1680 | 3.773 | 32.64 | 1.161e+06 | 1143 | 1030 | 0.8107 | 0.09462 | 0.09466 | 4.532e+04 | 119 | 59 | 0.3184 | 4.549e+04 | 50.18 | 0.04825 | 4.364e+04 | 0.4609 | 0 | 1090 | 0 | 131.3 | 0 | 131.5 | 1.162e+06 | 2.24e+05 | 3.431 | 28.24 | 9.164 | 159.7 | 26.13 | 1.929e+06 | 1.936e+06 | 830.7 | 7.155 | 23.38 | 23.99 | 204 | 28.02 | 7 | 9.294 | 10.19 |
| 8 | C | 1620 | 3.145 | 34.24 | 3.5 | 0.9319 | 0.03423 | 0.0339 | 2449 | 0 | 0 | 0.3558 | 2449 | 49.79 | 0.04788 | 4.728e+04 | 0.489 | 0.7501 | 810.6 | 0.7501 | 30.32 | 0 | 19.99 | 1674 | 3.791 | 33.41 | 9.54e+05 | 939.7 | 1038 | 0.9352 | 0.03312 | 0.03168 | 4.68e+04 | 0 | 0 | 0.3566 | 4.68e+04 | 50.94 | 0.04899 | 4.767e+04 | 0.4737 | 0 | 1040 | 0 | 36.18 | 0 | 35.64 | 9.577e+05 | 6.112e+04 | 2.854 | 28.1 | 7.64 | 26.42 | 2.687 | 1.837e+06 | 1.837e+06 | 830.6 | 5.929 | 39.44 | 3.991 | 9 | 0 | 0 | 11.28 | 12.25 |
| 9 | B | 1672 | 3.037 | 33.44 | 24.9 | 0.8441 | 0.07441 | 0.08153 | 2080 | 0 | 0 | 0.4235 | 2080 | 47.37 | 0.04555 | 4.615e+04 | 0.5276 | 0 | 112.5 | 0 | 10.23 | 0 | 11.1 | 1680 | 3.887 | 32.46 | 9.6e+05 | 945.6 | 1038 | 0.9375 | 0.03124 | 0.03127 | 4.701e+04 | 0 | 0 | 0.5035 | 4.701e+04 | 46.56 | 0.04477 | 4.814e+04 | 0.5468 | 0 | 1043 | 0 | 35.21 | 0 | 34.96 | 9.6e+05 | 6.035e+04 | 2.851 | 30.06 | 7.601 | 21.32 | 4.536 | 1.861e+06 | 1.856e+06 | 834.3 | 6.236 | 30.88 | 4.507 | 10 | 26.32 | 3 | 12.41 | 13.31 |
| 10 | B | 1668 | 3.025 | 34.27 | 24.3 | 0.8442 | 0.07598 | 0.07986 | 2081 | 0 | 0 | 0.4258 | 2081 | 44.94 | 0.03852 | 4.593e+04 | 1.455 | 2.25 | 121.9 | 0 | 11.48 | 0.7498 | 13.3 | 1693 | 3.891 | 33.15 | 9.583e+05 | 943.9 | 1038 | 0.9331 | 0.03374 | 0.03319 | 4.69e+04 | 0 | 0 | 0.5051 | 4.69e+04 | 47.6 | 0.04577 | 4.831e+04 | 0.5283 | 0 | 1041 | 0 | 37.14 | 0 | 35.81 | 9.58e+05 | 6.257e+04 | 2.826 | 29.3 | 7.534 | 20.56 | 2.624 | 1.807e+06 | 1.808e+06 | 841.8 | 6.885 | 23.54 | 3.029 | 9 | 25.37 | 5 | 7.352 | 8.271 |
| 11 | C | 1652 | 3.047 | 33.02 | 3.6 | 0.9285 | 0.03544 | 0.03608 | 2433 | 0 | 0 | 0.375 | 2433 | 43.85 | 0.0337 | 4.976e+04 | 1.714 | 0.7502 | 538.1 | 0 | 22.21 | 0 | 25.66 | 1689 | 3.671 | 32.69 | 9.637e+05 | 949.2 | 1037 | 0.9353 | 0.0311 | 0.03358 | 4.71e+04 | 0 | 0 | 0.3754 | 4.71e+04 | 50.87 | 0.04891 | 4.695e+04 | 0.4669 | 0 | 1045 | 0 | 35.56 | 0 | 37.41 | 9.643e+05 | 6.211e+04 | 2.825 | 27.96 | 7.539 | 26.42 | 2.201 | 1.922e+06 | 1.922e+06 | 823.1 | 4.995 | 85.11 | 3.049 | 8 | 26.57 | 3 | 9.243 | 10.13 |
| 12 | A | 1416 | 3.983 | 40.99 | 2.9 | 0.7902 | 0.1046 | 0.1052 | 1853 | 0 | 4 | 0.3221 | 1857 | 51.14 | 0.04917 | 4.309e+04 | 0.4421 | 0 | 685.8 | 0 | 94.18 | 0 | 94.54 | 1693 | 3.613 | 32.48 | 1.164e+06 | 1146 | 1030 | 0.8111 | 0.09443 | 0.09452 | 4.467e+04 | 25 | 67 | 0.3351 | 4.476e+04 | 51.14 | 0.04917 | 4.586e+04 | 0.4679 | 0 | 1100 | 0 | 131.5 | 0 | 133.6 | 1.168e+06 | 2.257e+05 | 3.407 | 28.24 | 9.115 | 159.5 | 27.72 | 1.971e+06 | 1.972e+06 | 819.2 | 6.29 | 30.5 | 20.83 | 179 | 62.62 | 10 | 11.5 | 12.41 |

### Side B against side A

| Figure | B, median [range] | A, median [range] | A/B | Disjoint |
| --- | --- | --- | --- | --- |
| cell inserts/s | 1671 [1668, 1677] | 1463 [1416, 1486] | 0.875 | yes |
| cell read p99 ms | 3.073 [3.025, 3.185] | 4.042 [3.983, 4.287] | 1.315 | yes |
| cell insert p99 ms | 33.58 [33.18, 34.27] | 39.44 [37.47, 42.75] | 1.174 | yes |
| whole scan beside the cell s | 24.8 [24.3, 25.2] | 2.9 [2.9, 3.1] | 0.117 | yes |
| europa share of pages, beside the cell | 0.8454 [0.8441, 0.8543] | 0.7911 [0.7827, 0.7935] | 0.936 | yes |
| hyperion share of pages, beside the cell | 0.07519 [0.07284, 0.08067] | 0.1045 [0.1042, 0.1083] | 1.390 | yes |
| titan share of pages, beside the cell | 0.07635 [0.0726, 0.08153] | 0.1045 [0.1021, 0.109] | 1.369 | yes |
| europa tablets taken from another lane, beside the cell | 2086 [2080, 2126] | 1861 [1824, 1887] | 0.892 | yes |
| hyperion tablets taken from another lane, beside the cell | 0 [0, 0] | 0 [0, 0] | - | no |
| titan tablets taken from another lane, beside the cell | 0 [0, 4] | 4 [0, 9] | - | no |
| pages a leader's copy answered, beside the cell | 0.4105 [0.3561, 0.4258] | 0.3271 [0.2957, 0.3975] | 0.797 | no |
| tablets taken from another lane, beside the cell | 2086 [2080, 2130] | 1865 [1833, 1887] | 0.894 | yes |
| Zen1 map bytes a partition, beside the cell | 47.43 [44.94, 48.68] | 46.53 [46.19, 51.14] | 0.981 | no |
| Zen1 map bytes a data byte, beside the cell | 0.04444 [0.03852, 0.04555] | 0.04173 [0.03994, 0.04917] | 0.939 | no |
| Zen1 map bytes a read, beside the cell | 4.604e+04 [4.416e+04, 4.662e+04] | 4.445e+04 [4.309e+04, 4.558e+04] | 0.966 | no |
| Zen1 map pages cached a page read, beside the cell | 0.7474 [0.5276, 1.455] | 1.057 [0.4421, 1.3] | 1.414 | no |
| europa dry s a minute, beside the cell | 1.5 [0, 2.25] | 1.5 [0, 1.501] | 1.000 | no |
| europa paced MiB/s while reading, beside the cell | 113.4 [112.5, 121.9] | 686.3 [679, 689.3] | 6.051 | yes |
| hyperion dry s a minute, beside the cell | 0 [0, 0] | 0 [0, 0] | - | no |
| hyperion paced MiB/s while reading, beside the cell | 10.47 [10.23, 11.48] | 56.24 [50.65, 94.18] | 5.371 | yes |
| titan dry s a minute, beside the cell | 1.125 [0, 1.501] | 0 [0, 0] | 0.000 | no |
| titan paced MiB/s while reading, beside the cell | 10.54 [9.94, 13.3] | 60.31 [52.15, 94.54] | 5.723 | yes |
| cell alone inserts/s | 1680 [1673, 1693] | 1684 [1666, 1693] | 1.002 | no |
| cell alone read p99 ms | 3.827 [3.665, 3.891] | 3.809 [3.613, 4.001] | 0.995 | no |
| cell alone insert p99 ms | 32.79 [32.46, 33.15] | 32.91 [32.48, 33.47] | 1.004 | no |
| Big alone partitions/s | 9.607e+05 [9.583e+05, 9.666e+05] | 1.159e+06 [1.156e+06, 1.164e+06] | 1.207 | yes |
| Big alone MiB/s | 946.3 [943.9, 952.1] | 1142 [1139, 1146] | 1.207 | yes |
| Big alone pages a million partitions | 1038 [1037, 1038] | 1030 [1030, 1031] | 0.993 | yes |
| europa share of pages, Big alone | 0.9364 [0.9331, 0.9379] | 0.8106 [0.8098, 0.8111] | 0.866 | yes |
| hyperion share of pages, Big alone | 0.03121 [0.03098, 0.03374] | 0.09478 [0.09443, 0.09517] | 3.037 | yes |
| titan share of pages, Big alone | 0.03223 [0.03113, 0.03344] | 0.09459 [0.09447, 0.095] | 2.935 | yes |
| europa tablets taken from another lane, Big alone | 4.696e+04 [4.689e+04, 4.765e+04] | 4.515e+04 [4.467e+04, 4.534e+04] | 0.961 | yes |
| hyperion tablets taken from another lane, Big alone | 0 [0, 0] | 49 [25, 119] | - | yes |
| titan tablets taken from another lane, Big alone | 0 [0, 0] | 63.5 [59, 86] | - | yes |
| pages a leader's copy answered, Big alone | 0.4872 [0.4188, 0.5051] | 0.3421 [0.3184, 0.4167] | 0.702 | yes |
| tablets taken from another lane, Big alone | 4.696e+04 [4.689e+04, 4.765e+04] | 4.528e+04 [4.476e+04, 4.549e+04] | 0.964 | yes |
| Zen1 map bytes a partition, Big alone | 48.07 [46.56, 50.03] | 50.24 [47.63, 51.14] | 1.045 | no |
| Zen1 map bytes a data byte, Big alone | 0.04622 [0.04477, 0.0481] | 0.04831 [0.04579, 0.04917] | 1.045 | no |
| Zen1 map bytes a read, Big alone | 4.823e+04 [4.805e+04, 4.87e+04] | 4.49e+04 [4.364e+04, 4.586e+04] | 0.931 | yes |
| Zen1 map pages cached a page read, Big alone | 0.5246 [0.485, 0.5468] | 0.4728 [0.4609, 0.5047] | 0.901 | no |
| europa dry s a minute, Big alone | 0 [0, 0] | 0 [0, 0] | - | no |
| europa paced MiB/s while reading, Big alone | 1043 [1041, 1050] | 1092 [1090, 1100] | 1.047 | yes |
| hyperion dry s a minute, Big alone | 0 [0, 0] | 0 [0, 0] | - | no |
| hyperion paced MiB/s while reading, Big alone | 35.31 [35, 37.14] | 131.3 [130.3, 131.5] | 3.717 | yes |
| titan dry s a minute, Big alone | 0 [0, 0] | 0 [0, 0] | - | no |
| titan paced MiB/s while reading, Big alone | 35.53 [34.96, 37.9] | 131.4 [130.6, 133.6] | 3.697 | yes |
| Big alone partitions/s over its arm | 9.611e+05 [9.58e+05, 9.659e+05] | 1.162e+06 [1.161e+06, 1.168e+06] | 1.209 | yes |
| Zen1 partitions/s, Big alone | 6.146e+04 [6.028e+04, 6.264e+04] | 2.24e+05 [2.24e+05, 2.257e+05] | 3.645 | yes |
| node cpu ms a 1,000 partitions over its arm, Big alone | 2.838 [2.81, 2.854] | 3.419 [3.404, 3.448] | 1.204 | yes |
| Zen1 partitions a device read, Big alone | 29.49 [28.84, 30.06] | 28.46 [28.24, 29.65] | 0.965 | no |
| node cpu ms a 1,000 partitions, Big alone | 7.568 [7.487, 7.616] | 9.139 [9.099, 9.232] | 1.208 | yes |
| Zen1 long captures a 10,000 | 20.94 [17.24, 24.9] | 159.6 [151.9, 167.7] | 7.623 | yes |
| Zen1 view-held captures a 10,000 | 2.841 [1.815, 4.536] | 27.09 [26.13, 28.41] | 9.536 | yes |
| Keyword alone partitions/s | 1.854e+06 [1.807e+06, 1.862e+06] | 1.939e+06 [1.929e+06, 1.971e+06] | 1.046 | yes |
| Keyword alone partitions/s over its arm | 1.85e+06 [1.808e+06, 1.866e+06] | 1.945e+06 [1.929e+06, 1.972e+06] | 1.051 | yes |
| Keyword alone pages a million partitions | 833.8 [830.3, 841.8] | 829.6 [819.2, 831.1] | 0.995 | no |
| node cpu ms a 1,000 partitions, Keyword alone | 6.078 [5.911, 6.885] | 7.111 [6.29, 7.155] | 1.170 | no |
| Zen1 partitions a device read, Keyword alone | 35.03 [23.54, 40.09] | 23.24 [22.97, 30.5] | 0.664 | no |
| Zen1 steps past 100 us by the wall alone a 10,000, Big alone | 5.28 [3.029, 7.211] | 22.41 [20.55, 24.5] | 4.244 | yes |
| steps past 100 us by the wall alone, Big alone | 12.5 [9, 16] | 191.5 [174, 210] | 15.320 | yes |
| Zen1 steps past 100 us by the wall alone a 10,000, cell beside Big | 23.65 [14.2, 26.32] | 45.79 [28.02, 62.62] | 1.936 | yes |
| steps past 100 us by the wall alone, cell beside Big | 3 [2, 5] | 9 [7, 12] | 3.000 | yes |
| restart returned s | 10.49 [7.352, 12.41] | 10.33 [7.028, 11.5] | 0.985 | no |
| restart to every member up s | 11.42 [8.271, 13.31] | 11.24 [8.508, 12.41] | 0.984 | no |