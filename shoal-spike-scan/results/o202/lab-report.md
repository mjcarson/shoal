# O202's A/B on titan: 4 rounds

Every arm's scan whole: yes; cell operations failed: 0.

The control, the cell alone: its read p99 502 [470, 510] µs, its resident set 2,008 [1,990, 2,020] MiB.


## Encode steps past 100 µs on their own cpu, a 10,000

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 108.4 [90.8, 172.2] | 90.1 [52.2, 101.5] | 0.831 |
| 25% of the link | 144.2 [137.1, 177.2] | 13.8 [11.0, 15.4] | 0.096 (disjoint) |
| 25%, never purging | 53.1 [49.0, 60.5] | 10.7 [6.0, 14.7] | 0.201 (disjoint) |

## Of them faulted, a 10,000

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 0.8 [0.3, 3.0] | 0.0 [0.0, 0.0] | 0.000 (disjoint) |
| 25% of the link | 8.8 [7.0, 12.1] | 0.0 [0.0, 0.4] | 0.000 (disjoint) |
| 25%, never purging | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - |

## Every encode step's own cpu a row, µs

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 0.796 [0.756, 0.906] | 0.741 [0.709, 0.764] | 0.931 |
| 25% of the link | 0.788 [0.786, 0.830] | 0.589 [0.584, 0.602] | 0.747 (disjoint) |
| 25%, never purging | 0.553 [0.540, 0.563] | 0.514 [0.506, 0.514] | 0.930 (disjoint) |

## MADV_DONTNEED a second on the shards, beside the scan

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 14.5 [10.2, 23.7] | 21.1 [9.0, 23.4] | 1.452 |
| 25% of the link | 58.5 [51.8, 65.5] | 26.1 [25.0, 28.3] | 0.446 (disjoint) |
| 25%, never purging | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - |

## MADV_DONTNEED a second on the shards, before the scan

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 2.7 [1.7, 3.5] | 1.8 [1.5, 3.3] | 0.686 |
| 25% of the link | 2.1 [1.6, 3.6] | 2.2 [1.6, 3.1] | 1.012 |
| 25%, never purging | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | - |

## Faults a second on the shards, beside the scan

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 767 [371, 986] | 1,106 [864, 1,514] | 1.441 |
| 25% of the link | 3,590 [3,377, 3,897] | 2,354 [2,312, 2,457] | 0.656 (disjoint) |
| 25%, never purging | 0 [0, 1] | 1 [0, 1] | 1.481 |

## Faults a second on the shards, before the scan

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 152 [124, 208] | 124 [91, 215] | 0.813 |
| 25% of the link | 143 [99, 169] | 146 [104, 178] | 1.026 |
| 25%, never purging | 1 [0, 1] | 0 [0, 1] | 0.800 |

## System calls of every kind past 100 µs beside the scan, a second

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 3.29 [1.00, 4.00] | 7.12 [2.12, 8.33] | 2.162 |
| 25% of the link | 11.18 [8.84, 14.90] | 9.27 [8.61, 10.32] | 0.830 |
| 25%, never purging | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | - |

## The node's resident set beside the scan, median, MiB

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 1,990 [1,985, 1,992] | 1,975 [1,968, 1,992] | 0.993 |
| 25% of the link | 1,983 [1,975, 1,993] | 1,974 [1,972, 1,980] | 0.995 |
| 25%, never purging | 2,034 [2,032, 2,036] | 2,042 [2,033, 2,048] | 1.004 |

## The node's resident set beside the scan, peak, MiB

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 2,004 [1,997, 2,011] | 1,991 [1,987, 2,010] | 0.994 |
| 25% of the link | 2,005 [1,985, 2,017] | 1,989 [1,984, 1,993] | 0.992 |
| 25%, never purging | 2,036 [2,033, 2,062] | 2,042 [2,033, 2,048] | 1.003 |

## The node's eviction passes and floor checks over the scan

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 0 [0, 0] | 0 [0, 0] | - |
| 25% of the link | 0 [0, 0] | 0 [0, 0] | - |
| 25%, never purging | 0 [0, 0] | 0 [0, 0] | - |

## The cell's read p99 beside the scan, µs

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 3,226 [2,911, 3,411] | 3,370 [3,187, 3,741] | 1.045 |
| 25% of the link | 1,176 [1,111, 1,293] | 1,090 [985, 1,427] | 0.926 |
| 25%, never purging | 991 [990, 1,010] | 1,027 [976, 1,387] | 1.036 |

## The cell's operations a second, beside over before

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 0.998 [0.732, 2.024] | 0.929 [0.737, 0.943] | 0.931 |
| 25% of the link | 0.998 [0.880, 1.319] | 0.983 [0.927, 1.033] | 0.985 |
| 25%, never purging | 0.997 [0.860, 1.178] | 1.059 [0.994, 1.201] | 1.063 |

## The scan's seconds

| Arm | A | B | B/A |
| --- | ---: | ---: | ---: |
| unpaced | 10.8 [9.0, 11.2] | 10.3 [10.1, 10.6] | 0.956 |
| 25% of the link | 33.3 [33.3, 33.3] | 33.3 [33.2, 33.3] | 0.999 |
| 25%, never purging | 33.3 [33.2, 33.3] | 33.3 [33.1, 33.3] | 1.000 |

## O202's criteria

1. B's paced scan's `MADV_DONTNEED` a second 26.1 [25.0, 28.3] against B's unpaced 21.1 [9.0, 23.4]; its faults a second 2,354 [2,312, 2,457] against 1,106 [864, 1,514]: **unmet**.
2. Every paced encode step's own cpu a row: A 0.788 [0.786, 0.830], B 0.589 [0.584, 0.602], A never purging 0.553 [0.540, 0.563] µs, B 0.747 (disjoint) of A's. Paced encode steps past 100 µs a 10,000: A 144.2 [137.1, 177.2], B 13.8 [11.0, 15.4], A never purging 53.1 [49.0, 60.5]; B took 130.4 off them where the purge's share was 91.1, its median within A's purge-off range: **met**.
3. Eviction passes and floor checks in every arm: none; every node's peak under 6,144 MiB: yes; B's paced peak 1,989 [1,984, 1,993] against A's 2,005 [1,985, 2,017] MiB, within A's and 20 MiB: yes: **met**.
