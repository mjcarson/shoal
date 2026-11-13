# M24's exit: 3 rounds, 12 arms

Loads: 100,000 cell rows in 3.6 [2.8, 3.7] s, 1,000,000 tagged rows in 47.0 [41.1, 49.7] s.

Scans that handed out every row once: 6 of 6.
Cell operations answered with an error: none.

## The share's sweep

Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; the control is the cell alone on a node made fresh and loaded. W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its range is disjoint from the control's.

| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | titan resent /s | Steps past 100 µs, a 10,000 | Shards waiting to run, ms/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control | - | - | 1.0 [1.0, 1.0] | 503 [495, 510] | 498 [498, 513] | 1.01 [0.99, 1.01] | - | 39,807 [39,743, 40,671] | 40,607 [40,319, 40,959] | 1.01 [1.00, 1.03] | - | read within, insert within | 43.4 [42.0, 43.8] | - | 47.47 [47.03, 47.63] |
| ctlns: cell,trace=1,nodeslice=100000 | - | - | 1.0 [1.0, 1.2] | 536 [520, 550] | 543 [534, 567] | 1.03 [0.99, 1.06] | overlap | 40,543 [40,351, 40,703] | 40,255 [39,199, 40,255] | 0.99 [0.97, 1.00] | disjoint | read within, insert within | 44.3 [42.0, 45.8] | - | 53.80 [52.57, 63.11] |
| p25ns: 25%,trace=1,nodeslice=100000 | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 31.9 [31.8, 32.1] | 543 [543, 550] | 1,004 [995, 1,052] | 1.85 [1.81, 1.94] | disjoint | 40,991 [40,959, 41,503] | 42,687 [42,047, 51,711] | 1.04 [1.03, 1.25] | overlap | read OVER, insert within | 49.6 [45.4, 83.9] | 117.0 [111.1, 125.3] | 75.72 [52.44, 76.39] |
| p25tr: 25%,trace=1 | 33.4 [33.3, 33.4] | 29.8 [29.8, 29.8] | 32.1 [32.1, 32.1] | 543 [518, 546] | 1,029 [1,025, 1,050] | 1.90 [1.88, 2.03] | disjoint | 40,703 [40,191, 40,895] | 54,495 [52,735, 56,863] | 1.34 [1.31, 1.39] | disjoint | read OVER, insert OVER | 99.7 [85.2, 103.4] | 100.2 [94.5, 100.5] | 49.24 [49.21, 53.70] |

### On the node

How long the cell's gets and inserts waited on the node itself, from their frame's arrival to their answer's write, by the node's own query counters (item 391), beside the cell's own p99 at the client. A rise at the client the node's wait does not show was spent outside the node's threads: in its kernel, on the wire, or at the client.

| Share | Node's get p99 before, µs | During, µs | Client's read p99 before, µs | During, µs | Node's insert p99 before, µs | During, µs |
| --- | --- | --- | --- | --- | --- | --- |
| the control | 297 [293, 298] | 295 [294, 303] | 503 [495, 510] | 498 [498, 513] | 40,455 [40,279, 40,730] | 40,782 [40,704, 40,900] |
| ctlns: cell,trace=1,nodeslice=100000 | 324 [313, 326] | 320 [315, 339] | 536 [520, 550] | 543 [534, 567] | 40,764 [40,714, 40,816] | 40,661 [40,189, 40,694] |
| p25ns: 25%,trace=1,nodeslice=100000 | 322 [320, 332] | 371 [368, 390] | 543 [543, 550] | 1,004 [995, 1,052] | 40,920 [40,913, 41,211] | 42,930 [41,985, 52,669] |
| p25tr: 25%,trace=1 | 318 [313, 323] | 368 [349, 374] | 543 [518, 546] | 1,029 [1,025, 1,050] | 40,812 [40,759, 40,868] | 55,142 [53,232, 56,943] |

## A write's time on the node, by stage

Every sampled write's stages on the node (a `stage-profile` build), by when it arrived: the window before the arm's scan and beside it. Each cell is the p99 in microseconds, the median over the rounds; an interval that grows beside the scan is where the scan holds writes up.

| Arm | Writes before, during | executed: before, during | staged: before, during | written: before, during | waited for its sync: before, during | synced: before, during | released: before, during | answered: before, during | on the node: before, during |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| pace-ctl | 41,680, 69,721 | 167, 164 | 35, 30 | 8,769, 8,853 | 19,255, 19,818 | 23,322, 23,726 | 88, 89 | 180, 180 | 39,465, 40,317 |
| pace-ctlns | 40,988, 68,788 | 188, 187 | 36, 32 | 9,034, 9,312 | 19,347, 19,101 | 23,732, 23,192 | 99, 99 | 203, 211 | 40,324, 39,889 |
| pace-p25ns | 41,343, 29,080 | 194, 222 | 36, 38 | 9,157, 6,947 | 19,939, 21,618 | 24,130, 26,658 | 100, 131 | 212, 252 | 40,598, 42,583 |
| pace-p25tr | 40,780, 20,352 | 190, 231 | 36, 38 | 9,201, 9,179 | 20,176, 28,436 | 23,871, 33,372 | 95, 114 | 206, 233 | 40,398, 54,073 |

## An fsync's time on the node's host

Every fdatasync the node's io-wq workers ran (`vfs_fsync_range`: the kernel's fsync, its log force and the device's flush) and every fsync from its ring's submission to its completion posted, by a trace of the node's host (`item-391-fsync.bt`), in the window before the arm's scan and beside it. A write's `synced` stage less the ring's time is what the shard's executor adds by submitting and reaping its ring. The run delay is how long the node's io-wq workers and the kworkers waited on the shards' cpus to run, in milliseconds a second. Each cell is the median over the rounds.

| Arm | Fsyncs a second before, during | Kernel p99 µs before, during | Ring p99 µs before, during | Workers' run delay ms/s before, during | Workers' waits past 1 ms a second | Kworkers' run delay ms/s before, during |
| --- | --- | --- | --- | --- | --- | --- |
| pace-ctlns | 363.8, 364.2 | 23,432.0, 22,946.0 | 23,536.0, 23,135.0 | 107.7, 108.5 | 0.1, 0.3 | 3.9, 4.2 |
| pace-p25ns | 362.8, 469.3 | 23,882.0, 26,334.0 | 24,000.0, 26,380.0 | 107.1, 151.5 | 0.2, 0.2 | 4.2, 6.5 |
| pace-p25tr | 357.9, 321.9 | 23,455.0, 33,195.0 | 23,651.0, 33,239.0 | 110.5, 125.2 | 1.0, 10.2 | 4.4, 7.3 |

Every wait past 1 ms of an io-wq worker or a kworker on a shard's cpu, by the thread that ran on that cpu just before the waiter did, which is most often the one it waited behind; the window beside each arm's scan, summed over the rounds.

| Arm | Waits | shard | io-wq worker | kworker | ksoftirqd | other |
| --- | --- | --- | --- | --- | --- | --- |
| pace-ctlns | 106 | 45 (42%) | 5 (5%) | 11 (10%) | 0 (0%) | 45 (42%) |
| pace-p25ns | 39 | 17 (44%) | 2 (5%) | 1 (3%) | 0 (0%) | 19 (49%) |
| pace-p25tr | 1,170 | 1,016 (87%) | 122 (10%) | 10 (1%) | 0 (0%) | 22 (2%) |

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
| r1-pace-ctl | 1,390 / 1,382 / 1,389 | 510 / 513 / 526 | 39,807 / 40,959 / 40,607 | - | - | - | - | 0 |
| r1-pace-ctlns | 1,433 / 1,584 / 1,385 | 536 / 567 / 530 | 40,543 / 39,199 / 39,263 | - | - | - | - | 0 |
| r1-pace-p25ns | 1,360 / 1,858 / 1,366 | 543 / 1,004 / 547 | 40,991 / 42,047 / 39,295 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r1-pace-p25tr | 1,356 / 1,272 / 1,471 | 543 / 1,029 / 605 | 40,191 / 52,735 / 39,103 | 33.4 | 1,000,000 | yes | 0 | 0 |
| r2-pace-ctl | 1,533 / 1,393 / 1,366 | 495 / 498 / 484 | 39,743 / 40,319 / 40,703 | - | - | - | - | 0 |
| r2-pace-ctlns | 1,358 / 1,364 / 1,509 | 520 / 534 / 566 | 40,703 / 40,255 / 36,831 | - | - | - | - | 0 |
| r2-pace-p25ns | 1,411 / 1,256 / 1,355 | 550 / 995 / 623 | 41,503 / 51,711 / 41,151 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-p25tr | 1,390 / 1,224 / 1,357 | 546 / 1,025 / 578 | 40,895 / 56,863 / 39,967 | 33.4 | 1,000,000 | yes | 0 | 0 |
| r3-pace-ctl | 1,388 / 1,394 / 1,436 | 503 / 498 / 479 | 40,671 / 40,607 / 37,023 | - | - | - | - | 0 |
| r3-pace-ctlns | 1,368 / 1,374 / 1,637 | 550 / 543 / 533 | 40,351 / 40,255 / 34,879 | - | - | - | - | 0 |
| r3-pace-p25ns | 1,380 / 1,758 / 1,356 | 543 / 1,052 / 549 | 40,959 / 42,687 / 40,959 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-p25tr | 1,362 / 1,214 / 1,371 | 518 / 1,050 / 572 | 40,703 / 54,495 / 41,119 | 33.3 | 1,000,000 | yes | 0 | 0 |
