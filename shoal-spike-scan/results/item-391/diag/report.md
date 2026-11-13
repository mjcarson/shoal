# M24's exit: 2 rounds, 10 arms

Loads: 100,000 cell rows in 3.6 [2.7, 3.8] s, 1,000,000 tagged rows in 47.7 [41.2, 52.1] s.

Scans that handed out every row once: 8 of 8.
Cell operations answered with an error: none.

## The share's sweep

Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; the control is the cell alone on a node made fresh and loaded. W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its range is disjoint from the control's.

| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | titan resent /s | Steps past 100 µs, a 10,000 | Shards waiting to run, ms/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control | - | - | 1.1 [1.1, 1.1] | 464 [450, 479] | 460 [455, 465] | 0.99 [0.95, 1.03] | - | 40,799 [40,767, 40,831] | 38,511 [37,951, 39,071] | 0.94 [0.93, 0.96] | - | read within, insert within | 39.3 [38.1, 40.5] | - | 51.22 [50.50, 51.95] |
| p25: 25% | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 31.7 [31.6, 31.9] | 476 [464, 489] | 938 [927, 948] | 1.97 [1.94, 2.00] | disjoint | 40,175 [39,231, 41,119] | 54,111 [50,527, 57,695] | 1.35 [1.29, 1.40] | disjoint | read OVER, insert OVER | 63.8 [63.0, 64.7] | 102.2 [99.8, 104.5] | 53.73 [44.10, 63.37] |
| bigpage25: 25%,page=10000/4194304 | 33.5 [33.4, 33.6] | 29.6 [29.6, 29.7] | 31.5 [31.5, 31.6] | 458 [456, 461] | 950 [914, 986] | 2.07 [1.98, 2.16] | disjoint | 40,031 [39,647, 40,415] | 52,367 [50,751, 53,983] | 1.31 [1.28, 1.34] | disjoint | read OVER, insert OVER | 65.3 [62.6, 68.0] | 74.5 [70.9, 78.1] | 44.43 [44.24, 44.61] |
| iowq25: 25%,iowq=spare | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 31.7 [31.4, 32.0] | 358 [355, 360] | 906 [896, 915] | 2.53 [2.49, 2.58] | disjoint | 50,639 [50,591, 50,687] | 66,719 [64,127, 69,311] | 1.32 [1.27, 1.37] | disjoint | read OVER, insert OVER | 113.1 [109.8, 116.4] | 72.8 [70.2, 75.4] | 2.70 [2.31, 3.09] |
| purge25: 25%,purge=-1 | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 32.1 [32.1, 32.1] | 458 [455, 461] | 951 [948, 954] | 2.08 [2.07, 2.08] | disjoint | 39,055 [38,879, 39,231] | 55,743 [50,655, 60,831] | 1.43 [1.30, 1.55] | disjoint | read OVER, insert OVER | 109.1 [77.1, 141.0] | 57.9 [56.9, 58.9] | 42.94 [42.44, 43.44] |

### On the node

How long the cell's gets and inserts waited on the node itself, from their frame's arrival to their answer's write, by the node's own query counters (item 391), beside the cell's own p99 at the client. A rise at the client the node's wait does not show was spent outside the node's threads: in its kernel, on the wire, or at the client.

| Share | Node's get p99 before, µs | During, µs | Client's read p99 before, µs | During, µs | Node's insert p99 before, µs | During, µs |
| --- | --- | --- | --- | --- | --- | --- |
| the control | 263 [251, 275] | 261 [254, 267] | 464 [450, 479] | 460 [455, 465] | 40,754 [40,592, 40,916] | 39,978 [39,797, 40,159] |
| p25: 25% | 268 [255, 281] | 311 [309, 313] | 476 [464, 489] | 938 [927, 948] | 40,530 [40,137, 40,923] | 54,623 [51,808, 57,437] |
| bigpage25: 25%,page=10000/4194304 | 257 [253, 260] | 306 [295, 317] | 458 [456, 461] | 950 [914, 986] | 40,590 [40,503, 40,678] | 52,324 [50,231, 54,417] |
| iowq25: 25%,iowq=spare | 169 [163, 175] | 245 [236, 253] | 358 [355, 360] | 906 [896, 915] | 51,457 [51,276, 51,638] | 68,032 [64,457, 71,607] |
| purge25: 25%,purge=-1 | 260 [257, 263] | 312 [310, 315] | 458 [455, 461] | 951 [948, 954] | 40,232 [40,119, 40,345] | 56,095 [50,828, 61,363] |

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
| r1-pace-bigpage25 | 1,361 / 1,293 / 2,374 | 456 / 986 / 455 | 40,415 / 53,983 / 33,055 | 33.4 | 1,000,000 | yes | 0 | 0 |
| r1-pace-ctl | 1,481 / 1,592 / 1,366 | 479 / 455 / 459 | 40,831 / 39,071 / 40,223 | - | - | - | - | 0 |
| r1-pace-iowq25 | 1,146 / 1,045 / 1,126 | 360 / 896 / 386 | 50,687 / 69,311 / 52,095 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r1-pace-p25 | 1,605 / 1,865 / 1,375 | 489 / 948 / 462 | 39,231 / 50,527 / 39,711 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r1-pace-purge25 | 1,371 / 1,185 / 1,340 | 455 / 948 / 454 | 39,231 / 60,831 / 41,631 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-bigpage25 | 1,399 / 1,351 / 1,414 | 461 / 914 / 496 | 39,647 / 50,751 / 40,031 | 33.6 | 1,000,000 | yes | 0 | 0 |
| r2-pace-ctl | 1,366 / 1,635 / 1,375 | 450 / 465 / 478 | 40,767 / 37,951 / 40,383 | - | - | - | - | 0 |
| r2-pace-iowq25 | 1,162 / 1,059 / 1,464 | 355 / 915 / 363 | 50,591 / 64,127 / 42,175 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-p25 | 1,390 / 1,285 / 1,390 | 464 / 927 / 487 | 41,119 / 57,695 / 41,759 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-purge25 | 1,400 / 1,279 / 1,370 | 461 / 954 / 470 | 38,879 / 50,655 / 40,991 | 33.3 | 1,000,000 | yes | 0 | 0 |

## A ping beside each arm, round 2

hyperion pinged titan a hundred times a second through round 2 (`ping -i 0.01`): an echo is answered in titan's kernel and never by the node, so a rise here is titan's network path, not the node's threads. Round 1 ran before the ping began.

| Arm | Pings before | p50 before, ms | p99 before, ms | Pings during | p50 during, ms | p99 during, ms | p99.9 during, ms |
| --- | --- | --- | --- | --- | --- | --- | --- |
| r2-pace-bigpage25 | 5298 | 0.106 | 0.152 | 2918 | 0.114 | 0.699 | 0.725 |
| r2-pace-ctl | 5288 | 0.107 | 0.146 | 8818 | 0.108 | 0.147 | 0.167 |
| r2-pace-iowq25 | 5293 | 0.107 | 0.148 | 2909 | 0.114 | 0.700 | 0.741 |
| r2-pace-p25 | 5292 | 0.107 | 0.151 | 2914 | 0.116 | 0.707 | 0.739 |
| r2-pace-purge25 | 5294 | 0.106 | 0.141 | 2905 | 0.114 | 0.705 | 0.742 |
