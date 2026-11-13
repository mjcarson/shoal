# M24's exit: 4 rounds, 40 arms

Loads: 100,000 cell rows in 3.5 [2.6, 3.9] s, 1,000,000 tagged rows in 47.3 [42.2, 50.6] s.

Scans that handed out every row once: 32 of 32.
Cell operations answered with an error: none.

## The share's sweep

Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; the control is the cell alone on a node made fresh and loaded. W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its range is disjoint from the control's.

| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | titan resent /s | Steps past 100 µs, a 10,000 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control | - | - | 1.0 [1.0, 1.1] | 460 [449, 477] | 464 [457, 468] | 1.00 [0.98, 1.03] | - | 40,575 [39,199, 42,079] | 39,759 [37,279, 41,343] | 0.98 [0.93, 1.01] | - | read within, insert within | 42.8 [35.3, 47.5] | - |
| null | 9.0 [9.0, 9.0] | 110.4 [110.1, 110.8] | 113.0 [109.0, 117.2] | 478 [472, 483] | 1,602 [1,138, 1,615] | 3.33 [2.41, 3.40] | disjoint | 38,959 [38,079, 41,759] | 63,391 [32,047, 69,695] | 1.59 [0.84, 1.75] | overlap | read OVER, insert OVER | 95.4 [15.2, 125.2] | 31.6 [28.7, 34.9] |
| 12.5% | 66.7 [66.6, 66.7] | 14.9 [14.9, 14.9] | 16.6 [16.5, 16.9] | 464 [450, 476] | 873 [861, 875] | 1.88 [1.81, 1.94] | disjoint | 39,855 [37,951, 40,863] | 45,567 [43,711, 47,807] | 1.16 [1.07, 1.23] | disjoint | read OVER, insert OVER | 56.5 [49.9, 63.7] | 87.6 [80.8, 92.8] |
| 25% | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 32.1 [32.1, 32.1] | 466 [456, 477] | 962 [951, 982] | 2.07 [1.99, 2.15] | disjoint | 39,935 [37,151, 40,863] | 47,311 [44,447, 47,935] | 1.16 [1.13, 1.28] | disjoint | read OVER, insert OVER | 63.1 [51.8, 70.5] | 107.1 [93.8, 113.6] |
| 50% | 16.7 [16.7, 16.7] | 59.5 [59.4, 59.5] | 62.5 [61.7, 63.3] | 458 [455, 467] | 1,038 [1,027, 1,095] | 2.27 [2.20, 2.41] | disjoint | 40,271 [39,231, 40,895] | 57,471 [54,815, 57,887] | 1.42 [1.37, 1.46] | disjoint | read OVER, insert OVER | 76.5 [58.6, 105.9] | 114.7 [82.0, 124.9] |
| 75% | 11.1 [11.1, 11.2] | 89.1 [89.0, 89.1] | 91.7 [89.3, 94.3] | 454 [450, 466] | 1,366 [1,328, 1,420] | 3.02 [2.85, 3.14] | disjoint | 39,599 [39,359, 39,903] | 66,031 [59,103, 71,103] | 1.66 [1.49, 1.81] | disjoint | read OVER, insert OVER | 137.8 [94.4, 161.6] | 77.0 [68.9, 80.4] |
| 25%, filtered | 36.1 [35.7, 36.5] | 4.5 [4.4, 5.2] | 5.6 [5.6, 6.8] | 450 [445, 472] | 1,437 [1,355, 1,532] | 3.19 [2.91, 3.40] | disjoint | 39,615 [38,623, 40,479] | 53,839 [46,943, 66,623] | 1.37 [1.19, 1.65] | disjoint | read OVER, insert OVER | 105.2 [69.1, 150.7] | 35.3 [34.6, 36.2] |
| 25%, projected | 36.4 [35.5, 37.3] | 14.0 [13.5, 16.2] | 15.5 [15.1, 18.2] | 457 [438, 464] | 1,360 [1,311, 1,435] | 2.98 [2.83, 3.28] | disjoint | 40,079 [37,055, 41,215] | 55,039 [48,927, 60,575] | 1.42 [1.23, 1.47] | disjoint | read OVER, insert OVER | 107.7 [74.1, 147.8] | 33.3 [32.9, 35.0] |
| 25%, another client's cell | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 30.6 [30.4, 30.8] | 476 [472, 486] | 949 [943, 977] | 1.99 [1.97, 2.07] | disjoint | 38,127 [37,119, 39,999] | 49,727 [45,663, 53,279] | 1.30 [1.20, 1.39] | disjoint | read OVER, insert OVER | 71.7 [46.5, 91.0] | 107.9 [98.3, 113.2] |

## The cell beside a scan

Each cell is the median over the rounds and its range. The ratio is the window beside the scan over the window before it; W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians.

| Arm | Ops/s before | Ops during / before | Read p99 before, µs | Read p99 during, µs | Read ratio | Insert p99 before, µs | Insert p99 during, µs | Insert ratio | Budget |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |

### Against the control

The same ratios beside the control's, the cell alone over the same seconds of an arm: a scan arm's rise is the scan's only where its range is disjoint from the control's.

| Arm | Read ratio | vs control | Insert ratio | vs control | Read p99 a second, ratio | vs control | Insert p99 a second, ratio | vs control |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |

## The scans

| Arm | Scan, s | Rows/s handed out | Rows/s read | MiB/s of bodies | Node: partitions/s | Node: MiB/s | Wire MiB/s (titan's NIC) | Pages | Asked again | Cut | Longest frame |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |

## What a row costs, the scans alone

| Way | Bytes of body a row handed out | Wire bytes a row handed out | Driver cpu a row handed out, µs | Driver cpu a row read, µs | Node cpu a row read, µs | Scan steps' own cpu a row read, µs |
| --- | --- | --- | --- | --- | --- | --- |

## The node's own figures over each scan

| Arm | Scan steps | Past 100 µs by the wall, a 10,000 | Past 100 µs on their own cpu, a 10,000 | Past 1 ms | Past 10 ms | Eviction passes: resident | budget | floor | Pages shed | Abandoned | Read waits | Take waits |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |

## The link

Both hosts' TCP counters over each scan's seconds, a second: titan sends the scan's bytes and the cell's answers, europa the requests. The control's are the cell's alone.

| Arm | titan: sent MiB/s | titan: segments resent /s | titan: loss probes /s | titan: timeouts /s | europa: segments resent /s | europa: loss probes /s | europa: timeouts /s |
| --- | --- | --- | --- | --- | --- | --- | --- |

## Every arm

| Arm | Ops/s b/d/a | Read p99 b/d/a, µs | Insert p99 b/d/a, µs | Scan s | Rows | Whole | Asked again | Failed |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| r1-pace-ctl | 1,385 / 1,480 / 1,409 | 455 / 457 / 437 | 39,199 / 37,279 / 37,055 | - | - | - | - | 0 |
| r1-pace-filtered | 1,436 / 1,314 / 1,436 | 472 / 1,374 / 458 | 38,623 / 49,215 / 38,783 | 36.4 | 160,000 | yes | 813 | 0 |
| r1-pace-none | 1,386 / 1,135 / 1,376 | 480 / 1,593 / 556 | 39,807 / 69,695 / 44,191 | 9.0 | 1,000,000 | yes | 0 | 0 |
| r1-pace-other25 | 1,369 / 1,224 / 1,394 | 486 / 955 / 476 | 39,999 / 53,279 / 40,223 | - | - | - | - | 0 |
| r1-pace-other25scan | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r1-pace-p125 | 1,370 / 1,827 / 1,345 | 475 / 861 / 540 | 40,863 / 43,711 / 41,663 | 66.7 | 1,000,000 | yes | 0 | 0 |
| r1-pace-p25 | 1,369 / 1,352 / 1,378 | 464 / 969 / 496 | 40,703 / 47,007 / 38,975 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r1-pace-p50 | 1,375 / 1,214 / 1,473 | 467 / 1,027 / 553 | 40,895 / 57,791 / 38,623 | 16.7 | 1,000,000 | yes | 0 | 0 |
| r1-pace-p75 | 1,392 / 1,123 / 1,405 | 466 / 1,328 / 511 | 39,615 / 59,103 / 38,079 | 11.2 | 1,000,000 | yes | 0 | 0 |
| r1-pace-projected | 1,785 / 1,211 / 1,379 | 458 / 1,380 / 453 | 37,055 / 52,735 / 41,599 | 36.7 | 19,000,000 | yes | 6816 | 0 |
| r2-pace-ctl | 1,383 / 1,354 / 1,543 | 465 / 465 / 477 | 41,055 / 41,343 / 37,087 | - | - | - | - | 0 |
| r2-pace-filtered | 1,372 / 1,150 / 1,417 | 450 / 1,532 / 511 | 39,903 / 58,463 / 39,167 | 35.9 | 160,000 | yes | 801 | 0 |
| r2-pace-none | 1,620 / 2,270 / 1,384 | 472 / 1,138 / 460 | 38,111 / 32,047 / 41,151 | 9.0 | 1,000,000 | yes | 0 | 0 |
| r2-pace-other25 | 1,677 / 1,310 / 1,368 | 478 / 943 / 475 | 38,047 / 47,903 / 40,543 | - | - | - | - | 0 |
| r2-pace-other25scan | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-p125 | 1,392 / 1,323 / 1,348 | 476 / 872 / 496 | 39,231 / 47,807 / 41,055 | 66.7 | 1,000,000 | yes | 0 | 0 |
| r2-pace-p25 | 1,350 / 1,301 / 1,376 | 477 / 951 / 468 | 40,863 / 47,935 / 39,327 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-p50 | 1,386 / 1,187 / 1,407 | 457 / 1,049 / 686 | 40,447 / 57,887 / 39,679 | 16.7 | 1,000,000 | yes | 0 | 0 |
| r2-pace-p75 | 1,802 / 1,045 / 1,352 | 455 / 1,339 / 508 | 39,359 / 71,103 / 41,407 | 11.1 | 1,000,000 | yes | 0 | 0 |
| r2-pace-projected | 1,387 / 1,133 / 1,388 | 464 / 1,311 / 471 | 40,351 / 57,343 / 40,191 | 37.3 | 16,000,000 | yes | 4933 | 0 |
| r3-pace-ctl | 1,344 / 1,588 / 1,643 | 449 / 464 / 463 | 42,079 / 39,007 / 34,975 | - | - | - | - | 0 |
| r3-pace-filtered | 1,377 / 1,098 / 1,355 | 451 / 1,500 / 494 | 40,479 / 66,623 / 43,423 | 35.7 | 160,000 | yes | 823 | 0 |
| r3-pace-none | 1,412 / 1,159 / 1,499 | 483 / 1,611 / 580 | 41,759 / 62,399 / 38,623 | 9.0 | 1,000,000 | yes | 0 | 0 |
| r3-pace-other25 | 1,630 / 1,604 / 1,342 | 473 / 977 / 457 | 38,207 / 45,663 / 39,999 | - | - | - | - | 0 |
| r3-pace-other25scan | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-p125 | 1,391 / 1,647 / 1,358 | 450 / 875 / 500 | 40,479 / 44,575 / 41,855 | 66.7 | 1,000,000 | yes | 0 | 0 |
| r3-pace-p25 | 1,559 / 1,417 / 1,383 | 467 / 954 / 471 | 39,167 / 44,447 / 40,351 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-p50 | 1,406 / 1,266 / 1,403 | 455 / 1,095 / 666 | 39,231 / 57,151 / 39,487 | 16.7 | 1,000,000 | yes | 0 | 0 |
| r3-pace-p75 | 1,383 / 1,213 / 1,398 | 452 / 1,420 / 462 | 39,903 / 61,791 / 40,255 | 11.1 | 1,000,000 | yes | 0 | 0 |
| r3-pace-projected | 1,357 / 1,110 / 1,780 | 438 / 1,435 / 463 | 41,215 / 60,575 / 36,671 | 35.5 | 16,000,000 | yes | 5613 | 0 |
| r4-pace-ctl | 1,435 / 1,397 / 1,402 | 477 / 468 / 446 | 40,095 / 40,511 / 38,431 | - | - | - | - | 0 |
| r4-pace-filtered | 1,388 / 1,984 / 1,382 | 445 / 1,355 / 426 | 39,327 / 46,943 / 40,223 | 36.5 | 190,000 | yes | 1038 | 0 |
| r4-pace-none | 1,802 / 1,200 / 1,378 | 475 / 1,615 / 452 | 38,079 / 64,383 / 41,887 | 9.0 | 1,000,000 | yes | 0 | 0 |
| r4-pace-other25 | 1,839 / 1,262 / 1,411 | 472 / 943 / 447 | 37,119 / 51,551 / 38,495 | - | - | - | - | 0 |
| r4-pace-other25scan | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r4-pace-p125 | 1,727 / 1,321 / 1,340 | 453 / 874 / 493 | 37,951 / 46,559 / 43,391 | 66.6 | 1,000,000 | yes | 0 | 0 |
| r4-pace-p25 | 1,764 / 1,318 / 1,366 | 456 / 982 / 452 | 37,151 / 47,615 / 39,103 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r4-pace-p50 | 1,392 / 1,350 / 1,663 | 458 / 1,027 / 725 | 40,095 / 54,815 / 34,271 | 16.7 | 1,000,000 | yes | 0 | 0 |
| r4-pace-p75 | 1,368 / 1,068 / 1,391 | 450 / 1,394 / 462 | 39,583 / 70,271 / 39,231 | 11.1 | 1,000,000 | yes | 0 | 0 |
| r4-pace-projected | 1,378 / 1,336 / 1,485 | 456 / 1,341 / 448 | 39,807 / 48,927 / 36,447 | 36.1 | 16,000,000 | yes | 5693 | 0 |
