# M24's reference cell before and after, on titan (2026-11-12)

`python3 -I shoal-spike-scan/results/m24-ab-report.py shoal-spike-scan/results/m24-ab/runs`. Microseconds, but the rate. Eight rounds an arm, and the reads-only arm sixteen more.

### macro_get_ephemeral

| figure | before median [range] | after median [range] | after / before | ranges | rounds |
| --- | --- | --- | --- | --- | --- |
| operations a second | 67161 [59732, 69676] | 66494 [62956, 68914] | 0.990 | within | 8 |
| get p50 us | 227 [214, 265] | 229 [217, 247] | 1.012 | within | 8 |
| get p99 us | 401 [364, 443] | 402 [370, 431] | 1.003 | within | 8 |
| get mean us | 227 [219, 256] | 230 [221, 242] | 1.010 | within | 8 |

### macro_grid_unsorted_r100_1024

| figure | before median [range] | after median [range] | after / before | ranges | rounds |
| --- | --- | --- | --- | --- | --- |
| operations a second | 71414 [61648, 73969] | 71925 [63220, 74244] | 1.007 | within | 24 |
| read p50 us | 389 [368, 493] | 388 [370, 468] | 0.997 | within | 24 |
| read p99 us | 825 [794, 988] | 844 [791, 1003] | 1.023 | within | 24 |
| read mean us | 408 [392, 480] | 402 [392, 460] | 0.983 | within | 24 |

### macro_grid_unsorted_r50_1024

| figure | before median [range] | after median [range] | after / before | ranges | rounds |
| --- | --- | --- | --- | --- | --- |
| operations a second | 8087 [7975, 8233] | 8064 [7888, 8209] | 0.997 | within | 8 |
| read p50 us | 171 [165, 179] | 170 [164, 178] | 0.994 | within | 8 |
| read p99 us | 393 [357, 425] | 383 [355, 408] | 0.975 | within | 8 |
| read mean us | 180 [174, 192] | 181 [174, 188] | 1.006 | within | 8 |
| write p50 us | 6948 [6776, 7023] | 6962 [6802, 7092] | 1.002 | within | 8 |
| write p99 us | 14782 [14098, 16109] | 14896 [14232, 15233] | 1.008 | within | 8 |
| write mean us | 7307 [7176, 7401] | 7305 [7189, 7513] | 1.000 | within | 8 |

