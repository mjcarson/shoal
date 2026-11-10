titan, 5 writers of 8192 bytes, buffered appends and their own fdatasync, warmed 100 s and measured 60 s a run, write cache write back

| Round | Layout | Commits a second | Flushes a second | Flushes a commit | p50 ms | p99 ms |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | control | 281 | 260 | 0.92 | 16.87 | 31.80 |
| 1 | own | 406 | 407 | 1.00 | 11.25 | 19.25 |
| 1 | spare | 391 | 363 | 0.93 | 12.29 | 26.19 |
| 2 | control | 278 | 257 | 0.93 | 16.91 | 32.37 |
| 2 | own | 398 | 398 | 1.00 | 11.87 | 19.70 |
| 2 | spare | 282 | 259 | 0.92 | 16.89 | 31.13 |
| 3 | control | 282 | 262 | 0.93 | 16.85 | 31.71 |
| 3 | own | 397 | 398 | 1.00 | 12.27 | 19.90 |
| 3 | spare | 284 | 261 | 0.92 | 16.88 | 31.04 |
| 4 | control | 284 | 261 | 0.92 | 16.82 | 31.68 |
| 4 | own | 399 | 400 | 1.00 | 13.61 | 19.79 |
| 4 | spare | 285 | 261 | 0.92 | 16.84 | 30.88 |

| Layout | Commits a second | Flushes a commit | p50 ms | p99 ms |
| --- | --- | --- | --- | --- |
| control | 282 [278, 284] | 0.925 [0.92, 0.927] | 16.9 [16.8, 16.9] | 31.8 [31.7, 32.4] |
| own | 399 [397, 406] | 1 [1, 1] | 12.1 [11.2, 13.6] | 19.7 [19.3, 19.9] |
| spare | 284 [282, 391] | 0.92 [0.916, 0.928] | 16.9 [12.3, 16.9] | 31 [26.2, 31.1] |
