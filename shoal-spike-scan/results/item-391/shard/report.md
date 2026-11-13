# M24's exit: 3 rounds, 12 arms

Loads: 100,000 cell rows in 3.5 [2.6, 3.9] s, 1,000,000 tagged rows in 46.6 [42.4, 49.1] s.

Scans that handed out every row once: 3 of 3.
Cell operations answered with an error: none.

## The share's sweep

Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; the control is the cell alone on a node made fresh and loaded. W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its range is disjoint from the control's.

| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | titan resent /s | Steps past 100 µs, a 10,000 | Shards waiting to run, ms/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control | - | - | 1.0 [1.0, 1.1] | 463 [454, 474] | 469 [454, 472] | 1.00 [0.99, 1.02] | - | 40,031 [38,527, 40,959] | 39,551 [38,047, 39,967] | 1.00 [0.93, 1.03] | - | read within, insert within | 42.7 [36.6, 42.8] | - | 44.82 [42.94, 50.56] |
| p25: 25% | 33.3 [33.3, 33.4] | 29.8 [29.8, 29.8] | 31.6 [31.6, 32.5] | 446 [438, 448] | 974 [968, 980] | 2.19 [2.18, 2.21] | disjoint | 40,351 [39,743, 41,791] | 49,567 [44,959, 67,327] | 1.23 [1.13, 1.61] | disjoint | read OVER, insert OVER | 77.3 [49.5, 126.9] | 100.7 [89.9, 103.7] | 47.00 [43.99, 65.26] |
| bulk25: cell,bulk=31250000 | - | - | 32.1 [31.9, 32.1] | 461 [452, 467] | 916 [810, 1,268] | 1.96 [1.79, 2.75] | disjoint | 40,191 [36,991, 40,895] | 39,967 [38,943, 40,799] | 1.02 [0.95, 1.08] | overlap | read OVER, insert within | 39.5 [35.6, 45.6] | - | 47.30 [45.48, 47.48] |
| bulkshard25: cell,bulk=31250000,sendcpu=2 | - | - | 32.1 [32.0, 32.2] | 454 [447, 461] | 1,217 [1,026, 1,280] | 2.64 [2.30, 2.82] | disjoint | 39,487 [38,879, 40,063] | 39,679 [39,615, 40,255] | 1.02 [0.99, 1.02] | overlap | read OVER, insert within | 38.3 [38.0, 40.3] | - | 48.06 [47.41, 49.42] |

### On the node

How long the cell's gets and inserts waited on the node itself, from their frame's arrival to their answer's write, by the node's own query counters (item 391), beside the cell's own p99 at the client. A rise at the client the node's wait does not show was spent outside the node's threads: in its kernel, on the wire, or at the client.

| Share | Node's get p99 before, µs | During, µs | Client's read p99 before, µs | During, µs | Node's insert p99 before, µs | During, µs |
| --- | --- | --- | --- | --- | --- | --- |
| the control | 270 [253, 270] | 267 [255, 268] | 463 [454, 474] | 469 [454, 472] | 40,562 [40,235, 40,912] | 40,345 [39,633, 40,546] |
| p25: 25% | 251 [251, 254] | 324 [315, 326] | 446 [438, 448] | 974 [968, 980] | 40,767 [40,581, 42,075] | 49,080 [45,899, 67,959] |
| bulk25: cell,bulk=31250000 | 259 [257, 261] | 272 [265, 278] | 461 [452, 467] | 916 [810, 1,268] | 40,604 [38,844, 40,915] | 40,600 [40,145, 40,837] |
| bulkshard25: cell,bulk=31250000,sendcpu=2 | 258 [251, 261] | 283 [282, 285] | 454 [447, 461] | 1,217 [1,026, 1,280] | 40,462 [40,011, 40,574] | 40,461 [40,395, 40,657] |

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
| r1-pace-bulk25 | 1,609 / 1,389 / 1,382 | 461 / 1,268 / 442 | 36,991 / 39,967 / 38,783 | - | - | - | - | 0 |
| r1-pace-bulkshard25 | 1,600 / 1,442 / 1,368 | 447 / 1,026 / 480 | 38,879 / 39,679 / 40,319 | - | - | - | - | 0 |
| r1-pace-ctl | 1,385 / 1,375 / 1,386 | 474 / 469 / 450 | 40,031 / 39,967 / 38,751 | - | - | - | - | 0 |
| r1-pace-p25 | 1,374 / 1,190 / 1,395 | 448 / 980 / 502 | 41,791 / 67,327 / 42,239 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-bulk25 | 1,367 / 1,407 / 1,386 | 467 / 916 / 446 | 40,895 / 38,943 / 39,199 | - | - | - | - | 0 |
| r2-pace-bulkshard25 | 1,385 / 1,376 / 1,372 | 461 / 1,217 / 479 | 39,487 / 40,255 / 41,887 | - | - | - | - | 0 |
| r2-pace-ctl | 1,383 / 1,615 / 1,400 | 454 / 454 / 452 | 40,959 / 38,047 / 39,423 | - | - | - | - | 0 |
| r2-pace-p25 | 1,393 / 1,922 / 1,365 | 438 / 968 / 449 | 39,743 / 44,959 / 41,823 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-bulk25 | 1,370 / 1,368 / 1,362 | 452 / 810 / 504 | 40,191 / 40,799 / 43,391 | - | - | - | - | 0 |
| r3-pace-bulkshard25 | 1,368 / 1,396 / 1,540 | 454 / 1,280 / 459 | 40,063 / 39,615 / 35,327 | - | - | - | - | 0 |
| r3-pace-ctl | 1,393 / 1,414 / 1,395 | 463 / 472 / 445 | 38,527 / 39,551 / 40,799 | - | - | - | - | 0 |
| r3-pace-p25 | 1,393 / 1,284 / 1,387 | 446 / 974 / 466 | 40,351 / 49,567 / 39,263 | 33.4 | 1,000,000 | yes | 0 | 0 |
