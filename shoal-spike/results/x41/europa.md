X41 in process: host cpu 10, writer cpu 11, sink cpu 14; 8 rounds of 256 bodies of 4 MiB a side
| Round | Side | Writes, ms of cpu a GiB | Hop, ms of cpu a GiB | Wall, GiB/s |
| --- | --- | --- | --- | --- |
| 1 | here | 125.8 | 0.00 | 3.50 |
| 1 | hop | 128.0 | 6.03 | 3.43 |
| 2 | hop | 149.6 | 7.11 | 3.04 |
| 2 | here | 130.0 | 0.00 | 3.46 |
| 3 | here | 128.0 | 0.00 | 3.30 |
| 3 | hop | 129.5 | 5.92 | 3.43 |
| 4 | hop | 128.7 | 5.81 | 3.42 |
| 4 | here | 126.9 | 0.00 | 3.55 |
| 5 | here | 125.4 | 0.00 | 3.58 |
| 5 | hop | 126.7 | 5.86 | 3.48 |
| 6 | hop | 126.0 | 5.70 | 3.49 |
| 6 | here | 125.0 | 0.00 | 3.59 |
| 7 | here | 124.9 | 0.00 | 3.59 |
| 7 | hop | 127.0 | 5.85 | 3.48 |
| 8 | hop | 125.6 | 5.65 | 3.50 |
| 8 | here | 125.0 | 0.00 | 3.58 |

here 125.6 ms a GiB [124.9, 130.0]; hop 133.5 [131.2, 156.7]; the hop 1.063 times, 0.02% of a core at 31.2 MB/s
X41's rule: the hop at least 1.25 times false; the difference at least 2% of a core false
