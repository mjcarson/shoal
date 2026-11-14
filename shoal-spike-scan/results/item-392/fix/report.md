# M24's exit: 3 rounds, 9 arms

Loads: 100,000 cell rows in 3.6 [2.6, 3.9] s, 1,000,000 tagged rows in 47.1 [43.2, 49.2] s.

Scans that handed out every row once: 3 of 3.
Cell operations answered with an error: none.

## The share's sweep

Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; the control is the cell alone on a node made fresh and loaded. W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its range is disjoint from the control's.

| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | titan resent /s | Steps past 100 µs, a 10,000 | Shards waiting to run, ms/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control | - | - | 1.0 [1.0, 1.0] | 516 [510, 521] | 496 [495, 505] | 0.97 [0.96, 0.97] | - | 41,087 [40,639, 42,111] | 38,943 [37,567, 39,583] | 0.96 [0.89, 0.96] | - | read within, insert within | 42.9 [39.8, 43.3] | - | 49.57 [47.18, 50.14] |
| ctltr: cell,trace=1 | - | - | 1.1 [1.0, 1.1] | 543 [540, 549] | 546 [545, 547] | 1.01 [0.99, 1.01] | disjoint | 40,031 [38,559, 40,319] | 39,167 [38,943, 40,575] | 1.01 [0.97, 1.02] | disjoint | read within, insert within | 43.7 [42.3, 44.7] | - | 54.57 [53.23, 55.61] |
| p25tr: 25%,trace=1 | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 31.6 [31.6, 32.2] | 527 [519, 531] | 1,443 [1,198, 1,468] | 2.78 [2.26, 2.79] | disjoint | 40,351 [39,711, 42,335] | 42,079 [40,191, 47,615] | 1.06 [0.95, 1.18] | overlap | read OVER, insert within | 44.9 [43.6, 47.0] | 136.9 [119.5, 137.7] | 58.82 [56.41, 61.09] |

### On the node

How long the cell's gets and inserts waited on the node itself, from their frame's arrival to their answer's write, by the node's own query counters (item 391), beside the cell's own p99 at the client. A rise at the client the node's wait does not show was spent outside the node's threads: in its kernel, on the wire, or at the client.

| Share | Node's get p99 before, µs | During, µs | Client's read p99 before, µs | During, µs | Node's insert p99 before, µs | During, µs |
| --- | --- | --- | --- | --- | --- | --- |
| the control | 302 [301, 304] | 294 [293, 298] | 516 [510, 521] | 496 [495, 505] | 40,955 [40,813, 42,628] | 40,124 [39,483, 40,369] |
| ctltr: cell,trace=1 | 322 [319, 329] | 320 [319, 322] | 543 [540, 549] | 546 [545, 547] | 40,573 [39,973, 40,804] | 40,188 [40,054, 40,764] |
| p25tr: 25%,trace=1 | 312 [310, 316] | 373 [351, 384] | 527 [519, 531] | 1,443 [1,198, 1,468] | 40,676 [40,515, 42,965] | 42,383 [40,718, 47,969] |

## A write's time on the node, by stage

Every sampled write's stages on the node (a `stage-profile` build), by when it arrived: the window before the arm's scan and beside it. Each cell is the p99 in microseconds, the median over the rounds; an interval that grows beside the scan is where the scan holds writes up.

| Arm | Writes before, during | executed: before, during | staged: before, during | written: before, during | waited for its sync: before, during | synced: before, during | released: before, during | answered: before, during | on the node: before, during |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| pace-ctl | 41,526, 72,785 | 180, 166 | 34, 31 | 9,088, 8,328 | 19,825, 18,947 | 23,667, 22,915 | 85, 85 | 184, 181 | 40,666, 38,674 |
| pace-ctltr | 41,574, 70,990 | 187, 190 | 36, 32 | 9,153, 8,951 | 19,333, 18,756 | 23,752, 23,075 | 96, 95 | 202, 205 | 39,724, 38,848 |
| pace-p25tr | 41,186, 22,858 | 184, 220 | 36, 37 | 8,827, 8,904 | 19,364, 20,784 | 23,589, 24,682 | 93, 103 | 198, 245 | 40,087, 41,791 |

## An fsync's time on the node's host

Every fdatasync the node's io-wq workers ran (`vfs_fsync_range`: the kernel's fsync, its log force and the device's flush) and every fsync from its ring's submission to its completion posted, by a trace of the node's host (`item-391-fsync.bt`), in the window before the arm's scan and beside it. A write's `synced` stage less the ring's time is what the shard's executor adds by submitting and reaping its ring. The run delay is how long the node's io-wq workers and the kworkers waited on the shards' cpus to run, in milliseconds a second. Each cell is the median over the rounds.

| Arm | Fsyncs a second before, during | Kernel p99 µs before, during | Ring p99 µs before, during | Workers' run delay ms/s before, during | Workers' waits past 1 ms a second | Kworkers' run delay ms/s before, during |
| --- | --- | --- | --- | --- | --- | --- |
| pace-ctltr | 368.3, 376.2 | 23,084.0, 22,639.0 | 23,202.0, 22,758.0 | 113.0, 116.0 | 0.6, 0.8 | 4.1, 4.3 |
| pace-p25tr | 362.5, 364.3 | 23,386.0, 24,167.0 | 23,468.0, 24,334.0 | 110.2, 138.4 | 0.4, 10.0 | 3.8, 9.0 |

Every wait past 1 ms of an io-wq worker or a kworker on a shard's cpu, by the thread that ran on that cpu just before the waiter did, which is most often the one it waited behind; the window beside each arm's scan, summed over the rounds.

| Arm | Waits | shard | io-wq worker | kworker | ksoftirqd | other |
| --- | --- | --- | --- | --- | --- | --- |
| pace-ctltr | 260 | 129 (50%) | 21 (8%) | 23 (9%) | 0 (0%) | 87 (33%) |
| pace-p25tr | 1,138 | 917 (81%) | 114 (10%) | 29 (3%) | 0 (0%) | 78 (7%) |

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
| r1-pace-ctl | 1,393 / 1,455 / 1,370 | 516 / 496 / 478 | 40,639 / 38,943 / 38,847 | - | - | - | - | 0 |
| r1-pace-ctltr | 1,388 / 1,453 / 1,392 | 543 / 547 / 534 | 40,031 / 38,943 / 40,159 | - | - | - | - | 0 |
| r1-pace-p25tr | 1,375 / 1,378 / 1,671 | 527 / 1,468 / 554 | 39,711 / 42,079 / 34,623 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-ctl | 1,364 / 1,470 / 1,428 | 510 / 495 / 478 | 42,111 / 37,567 / 38,463 | - | - | - | - | 0 |
| r2-pace-ctltr | 1,370 / 1,378 / 1,364 | 549 / 546 / 561 | 40,319 / 40,575 / 40,095 | - | - | - | - | 0 |
| r2-pace-p25tr | 1,369 / 1,323 / 1,400 | 519 / 1,443 / 546 | 40,351 / 47,615 / 39,935 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-ctl | 1,383 / 1,391 / 1,384 | 521 / 505 / 486 | 41,087 / 39,583 / 40,607 | - | - | - | - | 0 |
| r3-pace-ctltr | 1,473 / 1,417 / 1,376 | 540 / 545 / 525 | 38,559 / 39,167 / 40,383 | - | - | - | - | 0 |
| r3-pace-p25tr | 1,379 / 1,385 / 1,516 | 531 / 1,198 / 532 | 42,335 / 40,191 / 36,863 | 33.3 | 1,000,000 | yes | 0 | 0 |
