# M24's exit: 3 rounds, 9 arms

Loads: 100,000 cell rows in 3.3 [2.8, 3.7] s, 1,000,000 tagged rows in 47.0 [42.6, 50.3] s.

Scans that handed out every row once: 3 of 3.
Cell operations answered with an error: none.

## The share's sweep

Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; the control is the cell alone on a node made fresh and loaded. W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its range is disjoint from the control's.

| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | titan resent /s | Steps past 100 µs, a 10,000 | Shards waiting to run, ms/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control | - | - | 1.0 [1.0, 1.1] | 499 [485, 510] | 493 [491, 507] | 1.02 [0.96, 1.02] | - | 40,127 [40,063, 42,015] | 39,423 [39,327, 40,575] | 0.98 [0.94, 1.01] | - | read within, insert within | 45.4 [44.6, 47.3] | - | 47.62 [46.46, 53.39] |
| ctltr: cell,trace=1 | - | - | 1.0 [1.0, 1.1] | 542 [532, 544] | 544 [543, 549] | 1.01 [1.00, 1.02] | overlap | 40,575 [39,903, 42,335] | 40,063 [39,551, 40,479] | 0.99 [0.93, 1.01] | overlap | read within, insert within | 45.1 [42.8, 47.1] | - | 53.26 [52.19, 56.04] |
| p25tr: 25%,trace=1 | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 32.1 [31.6, 32.2] | 539 [538, 548] | 1,065 [1,025, 1,081] | 1.97 [1.91, 1.98] | disjoint | 39,903 [37,791, 40,223] | 55,327 [48,255, 55,647] | 1.38 [1.28, 1.39] | disjoint | read OVER, insert OVER | 85.3 [58.8, 105.2] | 101.0 [89.1, 105.4] | 51.50 [50.03, 54.64] |

### On the node

How long the cell's gets and inserts waited on the node itself, from their frame's arrival to their answer's write, by the node's own query counters (item 391), beside the cell's own p99 at the client. A rise at the client the node's wait does not show was spent outside the node's threads: in its kernel, on the wire, or at the client.

| Share | Node's get p99 before, µs | During, µs | Client's read p99 before, µs | During, µs | Node's insert p99 before, µs | During, µs |
| --- | --- | --- | --- | --- | --- | --- |
| the control | 297 [291, 303] | 294 [291, 306] | 499 [485, 510] | 493 [491, 507] | 40,647 [40,647, 42,477] | 40,397 [40,309, 40,783] |
| ctltr: cell,trace=1 | 317 [312, 317] | 318 [316, 326] | 542 [532, 544] | 544 [543, 549] | 40,787 [40,591, 42,880] | 40,650 [40,347, 40,792] |
| p25tr: 25%,trace=1 | 317 [316, 330] | 371 [357, 388] | 539 [538, 548] | 1,065 [1,025, 1,081] | 40,616 [39,595, 40,667] | 55,665 [48,710, 55,893] |

## A write's time on the node, by stage

Every sampled write's stages on the node (a `stage-profile` build), by when it arrived: the window before the arm's scan and beside it. Each cell is the p99 in microseconds, the median over the rounds; an interval that grows beside the scan is where the scan holds writes up.

| Arm | Writes before, during | executed: before, during | staged: before, during | written: before, during | waited for its sync: before, during | synced: before, during | released: before, during | answered: before, during | on the node: before, during |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| pace-ctl | 41,431, 69,383 | 170, 167 | 34, 30 | 8,886, 9,173 | 19,728, 19,079 | 23,491, 22,959 | 86, 86 | 182, 180 | 39,836, 39,130 |
| pace-ctltr | 41,271, 68,938 | 187, 183 | 36, 32 | 8,908, 8,941 | 19,790, 18,917 | 23,832, 23,450 | 98, 96 | 204, 204 | 40,314, 39,762 |
| pace-p25tr | 41,398, 20,636 | 190, 232 | 36, 39 | 8,767, 9,236 | 18,802, 29,789 | 23,798, 34,870 | 99, 108 | 205, 253 | 39,612, 54,878 |

## An fsync's time on the node's host

Every fdatasync the node's io-wq workers ran (`vfs_fsync_range`: the kernel's fsync, its log force and the device's flush) and every fsync from its ring's submission to its completion posted, by a trace of the node's host (`item-391-fsync.bt`), in the window before the arm's scan and beside it. A write's `synced` stage less the ring's time is what the shard's executor adds by submitting and reaping its ring. The run delay is how long the node's io-wq workers and the kworkers waited on the shards' cpus to run, in milliseconds a second. Each cell is the median over the rounds.

| Arm | Fsyncs a second before, during | Kernel p99 µs before, during | Ring p99 µs before, during | Workers' run delay ms/s before, during | Workers' waits past 1 ms a second | Kworkers' run delay ms/s before, during |
| --- | --- | --- | --- | --- | --- | --- |
| pace-ctltr | 362.4, 365.8 | 23,623.0, 23,141.0 | 23,710.0, 23,312.0 | 112.2, 112.4 | 0.8, 0.7 | 4.2, 4.3 |
| pace-p25tr | 363.9, 329.1 | 23,366.0, 34,725.0 | 23,449.0, 34,805.0 | 112.6, 131.3 | 0.8, 15.6 | 4.1, 7.1 |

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
| r1-pace-ctl | 1,383 / 1,540 / 1,361 | 499 / 507 / 495 | 40,127 / 39,327 / 40,095 | - | - | - | - | 0 |
| r1-pace-ctltr | 1,377 / 1,356 / 1,355 | 532 / 543 / 552 | 39,903 / 40,479 / 41,695 | - | - | - | - | 0 |
| r1-pace-p25tr | 1,811 / 1,341 / 1,407 | 538 / 1,025 / 556 | 37,791 / 48,255 / 40,927 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-ctl | 1,393 / 1,386 / 1,439 | 485 / 493 / 524 | 40,063 / 40,575 / 40,543 | - | - | - | - | 0 |
| r2-pace-ctltr | 1,348 / 1,375 / 1,350 | 542 / 544 / 561 | 40,575 / 40,063 / 42,143 | - | - | - | - | 0 |
| r2-pace-p25tr | 1,369 / 1,206 / 1,315 | 548 / 1,081 / 556 | 40,223 / 55,647 / 42,655 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-ctl | 1,350 / 1,380 / 1,446 | 510 / 491 / 474 | 42,015 / 39,423 / 37,119 | - | - | - | - | 0 |
| r3-pace-ctltr | 1,385 / 1,462 / 1,376 | 544 / 549 / 522 | 42,335 / 39,551 / 39,935 | - | - | - | - | 0 |
| r3-pace-p25tr | 1,382 / 1,243 / 1,357 | 539 / 1,065 / 560 | 39,903 / 55,327 / 40,927 | 33.3 | 1,000,000 | yes | 0 | 0 |
