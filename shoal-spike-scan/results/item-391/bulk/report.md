# M24's exit: 3 rounds, 12 arms

Loads: 100,000 cell rows in 3.5 [2.5, 3.7] s, 1,000,000 tagged rows in 46.2 [40.9, 49.7] s.

Scans that handed out every row once: 3 of 3.
Cell operations answered with an error: none.

## The share's sweep

Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; the control is the cell alone on a node made fresh and loaded. W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its range is disjoint from the control's.

| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | titan resent /s | Steps past 100 µs, a 10,000 | Shards waiting to run, ms/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control | - | - | 1.0 [1.0, 1.0] | 469 [453, 469] | 450 [450, 455] | 0.96 [0.96, 1.00] | - | 39,647 [37,151, 41,823] | 39,967 [39,903, 40,383] | 1.01 [0.97, 1.07] | - | read within, insert within | 44.3 [43.0, 47.3] | - | 43.99 [43.72, 44.37] |
| p25: 25% | 33.4 [33.3, 33.4] | 29.8 [29.8, 29.8] | 32.1 [32.1, 32.1] | 464 [450, 476] | 953 [944, 977] | 2.03 [2.00, 2.17] | disjoint | 40,319 [39,135, 42,079] | 49,887 [48,031, 54,367] | 1.27 [1.19, 1.29] | disjoint | read OVER, insert OVER | 72.4 [72.0, 77.3] | 101.0 [91.1, 112.1] | 46.21 [46.00, 47.58] |
| bulk125: cell,bulk=15625000 | - | - | 16.6 [16.5, 16.6] | 474 [471, 475] | 712 [600, 1,132] | 1.50 [1.27, 2.40] | disjoint | 38,911 [37,567, 40,735] | 39,583 [38,687, 41,247] | 1.02 [0.95, 1.10] | overlap | read OVER, insert within | 41.2 [39.2, 45.5] | - | 47.17 [45.26, 47.96] |
| bulk25: cell,bulk=31250000 | - | - | 32.1 [31.9, 32.2] | 461 [453, 466] | 898 [838, 1,216] | 1.93 [1.85, 2.64] | disjoint | 39,807 [39,327, 40,351] | 40,159 [38,943, 40,479] | 1.00 [0.99, 1.02] | overlap | read OVER, insert within | 40.1 [35.0, 42.3] | - | 45.32 [45.04, 47.60] |

### On the node

How long the cell's gets and inserts waited on the node itself, from their frame's arrival to their answer's write, by the node's own query counters (item 391), beside the cell's own p99 at the client. A rise at the client the node's wait does not show was spent outside the node's threads: in its kernel, on the wire, or at the client.

| Share | Node's get p99 before, µs | During, µs | Client's read p99 before, µs | During, µs | Node's insert p99 before, µs | During, µs |
| --- | --- | --- | --- | --- | --- | --- |
| the control | 261 [257, 265] | 255 [251, 255] | 469 [453, 469] | 450 [450, 455] | 40,329 [39,092, 42,357] | 40,580 [40,549, 40,672] |
| p25: 25% | 265 [253, 271] | 314 [304, 317] | 464 [450, 476] | 953 [944, 977] | 40,647 [40,308, 42,217] | 50,395 [48,504, 54,957] |
| bulk125: cell,bulk=15625000 | 270 [267, 280] | 266 [259, 271] | 474 [471, 475] | 712 [600, 1,132] | 40,092 [39,198, 40,895] | 40,423 [40,042, 41,135] |
| bulk25: cell,bulk=31250000 | 256 [255, 272] | 266 [259, 277] | 461 [453, 466] | 898 [838, 1,216] | 40,587 [40,259, 40,726] | 40,594 [39,953, 40,654] |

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
| r1-pace-bulk125 | 1,397 / 1,449 / 1,374 | 471 / 1,132 / 443 | 40,735 / 38,687 / 39,103 | - | - | - | - | 0 |
| r1-pace-bulk25 | 1,410 / 1,434 / 1,408 | 461 / 1,216 / 439 | 39,327 / 38,943 / 37,311 | - | - | - | - | 0 |
| r1-pace-ctl | 1,740 / 1,384 / 1,464 | 453 / 455 / 467 | 39,647 / 39,967 / 37,951 | - | - | - | - | 0 |
| r1-pace-p25 | 1,390 / 1,302 / 1,392 | 476 / 953 / 472 | 40,319 / 48,031 / 39,647 | 33.4 | 1,000,000 | yes | 0 | 0 |
| r2-pace-bulk125 | 1,608 / 1,453 / 1,362 | 475 / 712 / 439 | 38,911 / 39,583 / 39,583 | - | - | - | - | 0 |
| r2-pace-bulk25 | 1,361 / 1,373 / 1,428 | 466 / 898 / 477 | 40,351 / 40,159 / 40,031 | - | - | - | - | 0 |
| r2-pace-ctl | 1,359 / 1,406 / 1,416 | 469 / 450 / 425 | 41,823 / 40,383 / 38,847 | - | - | - | - | 0 |
| r2-pace-p25 | 1,398 / 1,303 / 1,371 | 464 / 944 / 474 | 42,079 / 54,367 / 42,271 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-bulk125 | 1,748 / 1,370 / 1,379 | 474 / 600 / 453 | 37,567 / 41,247 / 41,791 | - | - | - | - | 0 |
| r3-pace-bulk25 | 1,398 / 1,379 / 1,528 | 453 / 838 / 462 | 39,807 / 40,479 / 37,791 | - | - | - | - | 0 |
| r3-pace-ctl | 1,753 / 1,380 / 1,380 | 469 / 450 / 450 | 37,151 / 39,903 / 40,351 | - | - | - | - | 0 |
| r3-pace-p25 | 1,385 / 1,295 / 1,401 | 450 / 977 / 462 | 39,135 / 49,887 / 39,999 | 33.4 | 1,000,000 | yes | 0 | 0 |
