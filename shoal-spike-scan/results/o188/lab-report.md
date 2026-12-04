# O188's A/B/C on titan: 4 rounds

The control, the cell alone: its read p99 460 [452, 463] µs, during over before 1.00 [0.99, 1.02].


## The cell's read p99 during, µs

| Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| a scan in rows, 25% of the link | 896 [865, 951] | 832 [788, 876] | 924 [854, 985] | 0.928 | 1.031 | 1.111 |
| projected | 1756 [1689, 2044] | 1738 [1500, 1926] | 1101 [948, 1340] | 0.990 | 0.627 (disjoint) | 0.633 (disjoint) |
| filtered | 2337 [2277, 2465] | 2252 [1750, 2485] | 1116 [958, 1235] | 0.964 | 0.478 (disjoint) | 0.496 (disjoint) |

## The cell's read p99, during over before

| Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| a scan in rows, 25% of the link | 1.87 [1.74, 2.09] | 1.82 [1.69, 1.86] | 1.96 [1.84, 2.13] | 0.973 | 1.049 | 1.078 |
| projected | 3.75 [3.70, 4.24] | 3.71 [3.29, 4.25] | 2.36 [1.98, 3.00] | 0.989 | 0.629 (disjoint) | 0.636 (disjoint) |
| filtered | 5.02 [4.74, 5.20] | 4.70 [3.84, 5.41] | 2.39 [2.08, 2.71] | 0.937 | 0.477 (disjoint) | 0.509 (disjoint) |

## The node's cpu a row read, µs

| Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| a scan in rows, 25% of the link | 20.3 [17.3, 22.4] | 18.3 [17.5, 19.6] | 21.0 [18.4, 23.7] | 0.905 | 1.034 | 1.143 |
| projected | 8.70 [7.15, 9.10] | 7.84 [7.43, 8.83] | 7.51 [6.20, 8.32] | 0.901 | 0.863 | 0.958 |
| filtered | 8.45 [7.78, 9.27] | 7.57 [6.75, 7.88] | 7.07 [6.77, 7.50] | 0.895 | 0.836 (disjoint) | 0.934 |

## Scan steps' own cpu a row read, µs

| Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| a scan in rows, 25% of the link | 1.31 [1.29, 1.37] | 1.10 [1.06, 1.12] | 1.10 [1.09, 1.11] | 0.836 (disjoint) | 0.836 (disjoint) | 1.000 |
| projected | 1.06 [1.03, 1.08] | 0.87 [0.85, 0.90] | 0.46 [0.46, 0.48] | 0.825 (disjoint) | 0.438 (disjoint) | 0.531 (disjoint) |
| filtered | 1.05 [1.03, 1.05] | 0.84 [0.83, 0.86] | 0.40 [0.39, 0.40] | 0.800 (disjoint) | 0.376 (disjoint) | 0.470 (disjoint) |

## Encode steps' own cpu a row read, ns

| Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| a scan in rows, 25% of the link | 972 [949, 1019] | 763 [736, 784] | 761 [748, 777] | 0.786 (disjoint) | 0.784 (disjoint) | 0.997 |
| projected | 756 [735, 771] | 580 [568, 595] | 180 [176, 186] | 0.767 (disjoint) | 0.238 (disjoint) | 0.310 (disjoint) |
| filtered | 778 [760, 781] | 575 [566, 584] | 132 [129, 133] | 0.739 (disjoint) | 0.169 (disjoint) | 0.229 (disjoint) |

## The scan's seconds

| Way | A | B | C | B/A | C/A | C/B |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| a scan in rows, 25% of the link | 33.3 [33.3, 33.4] | 33.3 [33.3, 33.3] | 33.3 [33.3, 33.3] | 0.999 | 0.999 (disjoint) | 1.000 |
| projected | 43.1 [36.8, 45.6] | 38.3 [36.4, 43.4] | 38.7 [35.7, 45.6] | 0.888 | 0.899 | 1.012 |
| filtered | 39.8 [36.0, 44.6] | 42.7 [41.4, 43.9] | 42.4 [38.7, 46.8] | 1.072 | 1.065 | 0.993 |
