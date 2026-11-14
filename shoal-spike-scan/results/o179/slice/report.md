# M24's exit: 4 rounds, 16 arms

Loads: 100,000 cell rows in 3.4 [2.7, 3.8] s, 1,000,000 tagged rows in 47.0 [43.2, 49.8] s.

Scans that handed out every row once: 8 of 8.
Cell operations answered with an error: none.

## The share's sweep

Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; the control is the cell alone on a node made fresh and loaded. W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its range is disjoint from the control's.

| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | titan resent /s | Steps past 100 µs, a 10,000 | Shards waiting to run, ms/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control | - | - | 1.0 [1.0, 1.0] | 463 [442, 469] | 454 [450, 462] | 0.99 [0.96, 1.02] | - | 39,727 [38,335, 40,319] | 39,743 [37,855, 40,767] | 1.01 [0.94, 1.05] | - | read within, insert within | 41.8 [39.4, 44.3] | - | 45.07 [43.27, 46.07] |
| ctlns: cell,trace=1,nodeslice=100000 | - | - | 1.0 [1.0, 1.1] | 510 [499, 518] | 506 [499, 510] | 0.99 [0.98, 1.00] | overlap | 40,223 [39,455, 41,151] | 39,359 [38,623, 41,279] | 0.99 [0.94, 1.03] | overlap | read within, insert within | 45.0 [40.9, 46.2] | - | 50.60 [48.89, 53.45] |
| p25ns: 25%,trace=1,nodeslice=100000 | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 31.9 [31.6, 32.2] | 506 [501, 513] | 1,018 [1,005, 1,154] | 2.00 [1.99, 2.29] | disjoint | 41,295 [39,615, 41,599] | 39,423 [39,263, 43,423] | 0.95 [0.94, 1.10] | overlap | read OVER, insert within | 40.4 [35.2, 48.9] | 135.4 [125.9, 150.1] | 54.10 [52.55, 54.68] |
| p25tr: 25%,trace=1 | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 32.2 [32.2, 32.3] | 519 [504, 523] | 1,020 [1,013, 1,289] | 1.97 [1.94, 2.56] | disjoint | 40,031 [39,263, 40,831] | 39,807 [37,311, 41,919] | 0.99 [0.93, 1.05] | overlap | read OVER, insert within | 38.9 [33.1, 47.3] | 133.4 [124.7, 141.3] | 56.16 [50.62, 65.90] |

### On the node

How long the cell's gets and inserts waited on the node itself, from their frame's arrival to their answer's write, by the node's own query counters (item 391), beside the cell's own p99 at the client. A rise at the client the node's wait does not show was spent outside the node's threads: in its kernel, on the wire, or at the client.

| Share | Node's get p99 before, µs | During, µs | Client's read p99 before, µs | During, µs | Node's insert p99 before, µs | During, µs |
| --- | --- | --- | --- | --- | --- | --- |
| the control | 262 [251, 273] | 254 [253, 266] | 463 [442, 469] | 454 [450, 462] | 40,472 [39,764, 40,638] | 40,406 [39,806, 40,824] |
| ctlns: cell,trace=1,nodeslice=100000 | 302 [293, 308] | 301 [291, 302] | 510 [499, 518] | 506 [499, 510] | 40,701 [40,462, 41,047] | 40,319 [40,021, 41,105] |
| p25ns: 25%,trace=1,nodeslice=100000 | 303 [301, 306] | 317 [312, 350] | 506 [501, 513] | 1,018 [1,005, 1,154] | 41,291 [40,501, 41,689] | 40,198 [40,030, 44,099] |
| p25tr: 25%,trace=1 | 305 [301, 309] | 326 [316, 339] | 519 [504, 523] | 1,020 [1,013, 1,289] | 40,596 [40,347, 40,893] | 40,286 [39,355, 42,323] |

## An fsync's time on the node's host

Every fdatasync the node's io-wq workers ran (`vfs_fsync_range`: the kernel's fsync, its log force and the device's flush) and every fsync from its ring's submission to its completion posted, by a trace of the node's host (`item-391-fsync.bt`), in the window before the arm's scan and beside it. A write's `synced` stage less the ring's time is what the shard's executor adds by submitting and reaping its ring. The run delay is how long the node's io-wq workers and the kworkers waited on the shards' cpus to run, in milliseconds a second. Each cell is the median over the rounds.

| Arm | Fsyncs a second before, during | Kernel p99 µs before, during | Ring p99 µs before, during | Workers' run delay ms/s before, during | Workers' waits past 1 ms a second | Kworkers' run delay ms/s before, during |
| --- | --- | --- | --- | --- | --- | --- |
| pace-ctlns | 364.5, 372.7 | 23,241.5, 22,899.5 | 23,409.0, 22,983.0 | 91.9, 93.8 | 0.2, 0.2 | 4.2, 4.1 |
| pace-p25ns | 361.0, 362.9 | 23,850.0, 22,757.0 | 24,021.0, 22,867.5 | 92.3, 97.0 | 0.2, 0.2 | 4.3, 4.7 |
| pace-p25tr | 365.1, 378.1 | 23,222.0, 23,291.5 | 23,367.0, 23,358.0 | 95.5, 124.2 | 0.9, 9.8 | 4.4, 9.2 |

Every wait past 1 ms of an io-wq worker or a kworker on a shard's cpu, by the thread that ran on that cpu just before the waiter did, which is most often the one it waited behind; the window beside each arm's scan, summed over the rounds.

| Arm | Waits | shard | io-wq worker | kworker | ksoftirqd | other |
| --- | --- | --- | --- | --- | --- | --- |
| pace-ctlns | 123 | 53 (43%) | 8 (7%) | 8 (7%) | 0 (0%) | 54 (44%) |
| pace-p25ns | 37 | 21 (57%) | 1 (3%) | 1 (3%) | 0 (0%) | 14 (38%) |
| pace-p25tr | 1,438 | 1,202 (84%) | 168 (12%) | 30 (2%) | 0 (0%) | 38 (3%) |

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
| r1-pace-ctl | 1,707 / 1,385 / 1,362 | 469 / 462 / 463 | 38,335 / 40,319 / 39,551 | - | - | - | - | 0 |
| r1-pace-ctlns | 1,374 / 1,370 / 1,623 | 499 / 499 / 497 | 39,455 / 39,551 / 37,023 | - | - | - | - | 0 |
| r1-pace-p25ns | 1,362 / 1,372 / 1,380 | 509 / 1,014 / 507 | 41,055 / 39,583 / 39,711 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r1-pace-p25tr | 1,368 / 1,342 / 1,369 | 504 / 1,289 / 506 | 39,839 / 41,919 / 40,319 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-ctl | 1,375 / 1,366 / 1,359 | 442 / 452 / 469 | 39,487 / 40,767 / 42,847 | - | - | - | - | 0 |
| r2-pace-ctlns | 1,355 / 1,456 / 1,422 | 505 / 504 / 497 | 41,151 / 38,623 / 40,543 | - | - | - | - | 0 |
| r2-pace-p25ns | 1,362 / 1,336 / 1,358 | 504 / 1,154 / 526 | 39,615 / 43,423 / 41,439 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-p25tr | 1,419 / 1,748 / 1,357 | 523 / 1,013 / 523 | 39,263 / 38,783 / 40,927 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-ctl | 1,431 / 1,459 / 1,400 | 469 / 450 / 432 | 39,967 / 39,167 / 37,471 | - | - | - | - | 0 |
| r3-pace-ctlns | 1,382 / 1,399 / 1,407 | 515 / 510 / 503 | 40,287 / 39,167 / 38,847 | - | - | - | - | 0 |
| r3-pace-p25ns | 1,361 / 1,385 / 1,386 | 513 / 1,022 / 521 | 41,535 / 39,263 / 39,487 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-p25tr | 1,369 / 1,365 / 2,122 | 515 / 1,022 / 494 | 40,831 / 40,831 / 36,223 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r4-pace-ctl | 1,376 / 1,414 / 1,445 | 457 / 456 / 454 | 40,319 / 37,855 / 37,631 | - | - | - | - | 0 |
| r4-pace-ctlns | 1,408 / 1,403 / 1,376 | 518 / 509 / 487 | 40,159 / 41,279 / 40,223 | - | - | - | - | 0 |
| r4-pace-p25ns | 1,364 / 1,388 / 1,451 | 501 / 1,005 / 504 | 41,599 / 39,263 / 37,727 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r4-pace-p25tr | 1,435 / 1,492 / 1,417 | 523 / 1,018 / 531 | 40,223 / 37,311 / 38,527 | 33.3 | 1,000,000 | yes | 0 | 0 |
