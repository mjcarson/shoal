# M24's exit: 3 rounds, 6 arms

Loads: 100,000 cell rows in 3.5 [2.6, 3.8] s, 1,000,000 tagged rows in 47.9 [45.3, 50.0] s.

Scans that handed out every row once: 3 of 3.
Cell operations answered with an error: none.

## The share's sweep

Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; the control is the cell alone on a node made fresh and loaded. W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its range is disjoint from the control's.

| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | titan resent /s | Steps past 100 µs, a 10,000 | Shards waiting to run, ms/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control | - | - | 1.0 [1.0, 1.1] | 513 [485, 537] | 498 [492, 503] | 0.98 [0.93, 1.01] | - | 39,231 [37,823, 42,559] | 39,647 [38,655, 39,935] | 1.02 [0.91, 1.05] | - | read within, insert within | 43.1 [37.1, 43.5] | - | 47.95 [47.30, 53.17] |
| p25: 25% | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 32.4 [32.1, 32.5] | 509 [498, 512] | 1,013 [961, 1,032] | 1.99 [1.88, 2.07] | disjoint | 40,287 [40,223, 40,415] | 44,479 [43,839, 53,119] | 1.11 [1.08, 1.32] | disjoint | read OVER, insert OVER | 60.0 [45.2, 85.0] | 104.7 [103.5, 106.8] | 63.76 [46.18, 69.39] |

### On the node

How long the cell's gets and inserts waited on the node itself, from their frame's arrival to their answer's write, by the node's own query counters (item 391), beside the cell's own p99 at the client. A rise at the client the node's wait does not show was spent outside the node's threads: in its kernel, on the wire, or at the client.

| Share | Node's get p99 before, µs | During, µs | Client's read p99 before, µs | During, µs | Node's insert p99 before, µs | During, µs |
| --- | --- | --- | --- | --- | --- | --- |
| the control | 302 [285, 314] | 295 [290, 297] | 513 [485, 537] | 498 [492, 503] | 40,259 [39,740, 43,577] | 40,552 [39,879, 40,559] |
| p25: 25% | 305 [298, 309] | 345 [328, 359] | 509 [498, 512] | 1,013 [961, 1,032] | 40,658 [40,637, 40,694] | 45,458 [45,279, 53,929] |

## A write's time on the node, by stage

Every sampled write's stages on the node (a `stage-profile` build), by when it arrived: the window before the arm's scan and beside it. Each cell is the p99 in microseconds, the median over the rounds; an interval that grows beside the scan is where the scan holds writes up.

| Arm | Writes before, during | executed: before, during | staged: before, during | written: before, during | waited for its sync: before, during | synced: before, during | released: before, during | answered: before, during | on the node: before, during |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| pace-ctl | 42,303, 70,259 | 171, 166 | 33, 30 | 9,199, 8,816 | 18,388, 19,052 | 22,814, 23,308 | 83, 89 | 178, 182 | 38,923, 39,403 |
| pace-p25 | 41,222, 29,880 | 174, 204 | 34, 36 | 9,074, 7,027 | 19,395, 23,353 | 23,581, 27,832 | 89, 110 | 182, 223 | 39,930, 44,215 |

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
| r1-pace-ctl | 1,346 / 1,566 / 1,379 | 513 / 503 / 494 | 42,559 / 38,655 / 40,927 | - | - | - | - | 0 |
| r1-pace-p25 | 1,374 / 1,801 / 1,471 | 512 / 961 / 510 | 40,415 / 43,839 / 39,327 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-ctl | 1,410 / 1,388 / 1,702 | 485 / 492 / 514 | 39,231 / 39,935 / 35,487 | - | - | - | - | 0 |
| r2-pace-p25 | 1,371 / 1,224 / 1,364 | 498 / 1,032 / 545 | 40,287 / 53,119 / 41,311 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-ctl | 1,604 / 1,403 / 1,376 | 537 / 498 / 495 | 37,823 / 39,647 / 39,423 | - | - | - | - | 0 |
| r3-pace-p25 | 1,438 / 1,916 / 1,344 | 509 / 1,013 / 528 | 40,223 / 44,479 / 41,215 | 33.3 | 1,000,000 | yes | 0 | 0 |
