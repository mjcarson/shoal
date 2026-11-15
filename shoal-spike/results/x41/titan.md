7.0.0-34-generic
Model name:                              AMD Ryzen Embedded V1756B with Radeon Vega Gfx
X41 in process: host cpu 2, writer cpu 4, sink cpu 6; 8 rounds of 256 bodies of 4 MiB a side
| Round | Side | Writes, ms of cpu a GiB | Hop, ms of cpu a GiB | Wall, GiB/s |
| --- | --- | --- | --- | --- |
| 1 | here | 336.8 | 0.00 | 1.72 |
| 1 | hop | 354.3 | 12.43 | 1.64 |
| 2 | hop | 326.6 | 11.38 | 1.74 |
| 2 | here | 325.0 | 0.00 | 1.78 |
| 3 | here | 324.9 | 0.00 | 1.78 |
| 3 | hop | 351.5 | 12.52 | 1.65 |
| 4 | hop | 325.1 | 11.42 | 1.74 |
| 4 | here | 326.8 | 0.00 | 1.77 |
| 5 | here | 331.3 | 0.00 | 1.76 |
| 5 | hop | 350.2 | 12.74 | 1.66 |
| 6 | hop | 324.8 | 11.70 | 1.73 |
| 6 | here | 326.9 | 0.00 | 1.77 |
| 7 | here | 326.7 | 0.00 | 1.78 |
| 7 | hop | 352.6 | 12.65 | 1.64 |
| 8 | hop | 325.7 | 11.52 | 1.74 |
| 8 | here | 323.6 | 0.00 | 1.78 |

here 326.8 ms a GiB [323.6, 336.8]; hop 350.5 [336.5, 366.8]; the hop 1.072 times, 0.07% of a core at 31.2 MB/s
X41's rule: the hop at least 1.25 times false; the difference at least 2% of a core false
