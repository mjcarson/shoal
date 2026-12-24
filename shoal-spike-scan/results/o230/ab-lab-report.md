# O230's A/B on titan: 4 rounds

Every arm's scan whole: yes; cell operations failed: 0.

The control, the cell alone: its read p99 482 [480, 504] µs, its resident set 2,017 [2,010, 2,020] MiB.


## Encode steps past 100 µs on their own cpu, a 10,000

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 84.3 [73.6, 159.4] | 100.3 [71.4, 127.0] | 1.189 |
| 25% of the link | 12.9 [10.1, 19.7] | 15.2 [5.0, 16.7] | 1.181 |

## Of them faulted, a 10,000

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 0.0 [0.0, 0.3] | 0.2 [0.0, 0.3] | - |
| 25% of the link | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.4] | - |

## Every encode step's own cpu a row, µs

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 0.776 [0.753, 0.870] | 0.787 [0.748, 0.849] | 1.014 |
| 25% of the link | 0.625 [0.616, 0.638] | 0.607 [0.596, 0.616] | 0.971 (disjoint) |

## MADV_DONTNEED a second on the shards, beside the scan

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 17.9 [11.4, 35.9] | 12.6 [9.2, 13.8] | 0.707 |
| 25% of the link | 35.2 [33.1, 37.0] | 6.2 [5.5, 8.1] | 0.175 (disjoint) |

## MADV_DONTNEED a second on the shards, before the scan

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 2.3 [2.0, 4.1] | 3.5 [1.8, 4.1] | 1.502 |
| 25% of the link | 2.4 [1.8, 3.2] | 3.3 [2.2, 3.5] | 1.376 |

## Faults a second on the shards, beside the scan

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 827 [515, 1,458] | 244 [213, 275] | 0.295 (disjoint) |
| 25% of the link | 2,301 [2,257, 2,403] | 189 [183, 198] | 0.082 (disjoint) |

## Faults a second on the shards, before the scan

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 110 [86, 138] | 117 [82, 154] | 1.064 |
| 25% of the link | 109 [86, 125] | 108 [85, 130] | 0.991 |

## System calls of every kind past 100 µs beside the scan, a second

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 4.81 [0.86, 8.78] | 0.28 [0.00, 1.38] | 0.059 |
| 25% of the link | 10.85 [10.28, 11.52] | 0.05 [0.03, 0.12] | 0.004 (disjoint) |

## The node's resident set beside the scan, median, MiB

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 1,978 [1,972, 1,999] | 1,973 [1,969, 1,986] | 0.997 |
| 25% of the link | 1,980 [1,971, 1,986] | 1,984 [1,982, 1,989] | 1.002 |

## The node's resident set beside the scan, peak, MiB

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 1,987 [1,982, 2,017] | 1,989 [1,978, 1,991] | 1.001 |
| 25% of the link | 1,992 [1,987, 1,998] | 1,994 [1,987, 2,002] | 1.001 |

## The node's eviction passes and floor checks over the scan

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 0 [0, 0] | 0 [0, 0] | - |
| 25% of the link | 0 [0, 0] | 0 [0, 0] | - |

## The cell's read p99 beside the scan, µs

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 1,612 [1,155, 3,755] | 1,380 [1,137, 1,630] | 0.857 |
| 25% of the link | 1,014 [961, 1,343] | 926 [876, 1,325] | 0.914 |

## The cell's operations a second, beside over before

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 0.927 [0.679, 1.329] | 1.026 [0.811, 1.098] | 1.107 |
| 25% of the link | 0.997 [0.893, 1.028] | 1.043 [0.761, 1.127] | 1.046 |

## The scan's seconds

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 10.4 [9.0, 11.4] | 10.2 [9.4, 10.9] | 0.980 |
| 25% of the link | 33.3 [33.3, 33.3] | 33.3 [33.2, 33.3] | 1.000 |

## O230's criteria

1. B's paced scan's `MADV_DONTNEED` a second 6.2 [5.5, 8.1] against B's unpaced 12.6 [9.2, 13.8] (A's paced 35.2 [33.1, 37.0]); its faults a second 189 [183, 198] against 244 [213, 275] (A's paced 2,301 [2,257, 2,403]): **met**.
2. Eviction passes and floor checks in every arm: none; every node's peak under 6,144 MiB: yes; B's paced peak 1,994 [1,987, 2,002] against A's 1,992 [1,987, 1,998] MiB, within A's and 20 MiB: yes: **met**.
3. The cell's read p99 beside the paced scan: A 1,014 [961, 1,343], B 926 [876, 1,325] µs, B 0.914 of A's: **met**.