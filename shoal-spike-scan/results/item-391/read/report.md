# M24's exit: 3 rounds, 15 arms

Loads: 100,000 cell rows in 3.5 [2.6, 3.7] s, 1,000,000 tagged rows in 46.6 [42.7, 49.1] s.

Scans that handed out every row once: 6 of 6.
Cell operations answered with an error: none.

## The share's sweep

Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; the control is the cell alone on a node made fresh and loaded. W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its range is disjoint from the control's.

| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | titan resent /s | Steps past 100 µs, a 10,000 | Shards waiting to run, ms/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control | - | - | 1.0 [1.0, 1.0] | 488 [486, 500] | 497 [487, 502] | 1.00 [1.00, 1.02] | - | 40,319 [40,191, 40,607] | 38,879 [38,751, 39,967] | 0.97 [0.95, 0.99] | - | read within, insert within | 43.7 [40.6, 44.7] | - | 48.58 [47.10, 50.09] |
| p25: 25% | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 31.6 [31.6, 31.6] | 487 [486, 497] | 1,101 [1,049, 1,319] | 2.22 [2.16, 2.71] | disjoint | 39,967 [39,903, 41,023] | 42,431 [41,599, 43,455] | 1.06 [1.04, 1.06] | disjoint | read OVER, insert within | 50.1 [45.3, 51.9] | 112.1 [99.7, 112.2] | 49.26 [49.14, 49.74] |
| bulk25: cell,bulk=31250000 | - | - | 32.1 [32.1, 32.2] | 492 [488, 494] | 930 [902, 1,223] | 1.89 [1.83, 2.51] | disjoint | 40,895 [38,431, 42,719] | 39,487 [39,039, 40,863] | 1.00 [0.92, 1.02] | overlap | read OVER, insert within | 38.0 [37.9, 42.4] | - | 49.27 [49.08, 56.11] |
| other25: 25%, another client's cell | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 30.4 [30.3, 30.5] | 506 [492, 515] | 1,119 [1,032, 1,124] | 2.22 [2.00, 2.27] | disjoint | 39,199 [38,527, 39,519] | 40,575 [39,839, 41,791] | 1.04 [1.03, 1.06] | disjoint | read OVER, insert within | 37.3 [35.1, 44.3] | 131.0 [121.9, 133.7] | 50.56 [48.14, 53.70] |

### On the node

How long the cell's gets and inserts waited on the node itself, from their frame's arrival to their answer's write, by the node's own query counters (item 391), beside the cell's own p99 at the client. A rise at the client the node's wait does not show was spent outside the node's threads: in its kernel, on the wire, or at the client.

| Share | Node's get p99 before, µs | During, µs | Client's read p99 before, µs | During, µs | Node's insert p99 before, µs | During, µs |
| --- | --- | --- | --- | --- | --- | --- |
| the control | 291 [286, 293] | 295 [291, 299] | 488 [486, 500] | 497 [487, 502] | 40,647 [40,637, 40,748] | 40,149 [40,139, 40,555] |
| p25: 25% | 291 [289, 292] | 316 [313, 326] | 487 [486, 497] | 1,101 [1,049, 1,319] | 40,620 [40,463, 40,936] | 42,830 [41,894, 44,253] |
| bulk25: cell,bulk=31250000 | 291 [288, 292] | 300 [296, 305] | 492 [488, 494] | 930 [902, 1,223] | 40,857 [40,019, 43,053] | 40,285 [40,195, 40,846] |
| other25: 25% | 281 [279, 292] | 325 [319, 328] | 506 [492, 515] | 1,119 [1,032, 1,124] | 40,345 [39,883, 40,356] | 40,730 [40,310, 42,501] |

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
| r1-pace-bulk25 | 1,383 / 1,587 / 1,398 | 488 / 1,223 / 488 | 42,719 / 39,487 / 39,071 | - | - | - | - | 0 |
| r1-pace-ctl | 1,374 / 1,426 / 1,446 | 500 / 502 / 468 | 40,191 / 38,879 / 37,503 | - | - | - | - | 0 |
| r1-pace-other25 | 1,452 / 1,407 / 1,430 | 515 / 1,032 / 520 | 38,527 / 39,839 / 37,887 | - | - | - | - | 0 |
| r1-pace-other25scan | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r1-pace-p25 | 1,380 / 1,358 / 1,378 | 487 / 1,319 / 525 | 41,023 / 43,455 / 42,943 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-bulk25 | 1,409 / 1,389 / 1,619 | 494 / 902 / 491 | 38,431 / 39,039 / 35,647 | - | - | - | - | 0 |
| r2-pace-ctl | 1,377 / 1,388 / 1,477 | 488 / 487 / 500 | 40,319 / 39,967 / 36,415 | - | - | - | - | 0 |
| r2-pace-other25 | 1,384 / 1,364 / 1,385 | 492 / 1,119 / 524 | 39,519 / 41,791 / 39,423 | - | - | - | - | 0 |
| r2-pace-other25scan | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-p25 | 1,392 / 1,360 / 1,375 | 486 / 1,049 / 550 | 39,903 / 42,431 / 41,567 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-bulk25 | 1,369 / 1,365 / 1,352 | 492 / 930 / 542 | 40,895 / 40,863 / 41,247 | - | - | - | - | 0 |
| r3-pace-ctl | 1,389 / 1,483 / 1,682 | 486 / 497 / 478 | 40,607 / 38,751 / 37,023 | - | - | - | - | 0 |
| r3-pace-other25 | 1,414 / 1,421 / 1,550 | 506 / 1,124 / 502 | 39,199 / 40,575 / 35,711 | - | - | - | - | 0 |
| r3-pace-other25scan | 0 / 0 / 0 | 0 / 0 / 0 | 0 / 0 / 0 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-p25 | 1,354 / 1,346 / 1,734 | 497 / 1,101 / 518 | 39,967 / 41,599 / 36,767 | 33.3 | 1,000,000 | yes | 0 | 0 |
