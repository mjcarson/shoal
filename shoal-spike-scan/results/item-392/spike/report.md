# M24's exit: 3 rounds, 12 arms

Loads: 100,000 cell rows in 3.4 [2.7, 3.7] s, 1,000,000 tagged rows in 46.5 [41.8, 50.6] s.

Scans that handed out every row once: 6 of 6.
Cell operations answered with an error: none.

## The share's sweep

Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; the control is the cell alone on a node made fresh and loaded. W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its range is disjoint from the control's.

| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | titan resent /s | Steps past 100 µs, a 10,000 | Shards waiting to run, ms/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control | - | - | 1.1 [1.0, 1.1] | 496 [495, 532] | 504 [503, 510] | 1.01 [0.96, 1.02] | - | 40,991 [39,455, 41,215] | 39,519 [38,623, 39,807] | 0.97 [0.96, 0.98] | - | read within, insert within | 42.8 [39.5, 45.2] | - | 50.80 [48.51, 55.14] |
| ctlmem: cell,trace=1,nodeenv=SHOAL_SPIKE_RUNS_IN_MEMORY=1 | - | - | 1.0 [1.0, 1.0] | 543 [528, 543] | 528 [526, 539] | 0.97 [0.97, 1.02] | overlap | 41,119 [39,519, 41,183] | 40,671 [40,351, 41,055] | 1.00 [0.98, 1.03] | disjoint | read within, insert within | 45.5 [41.7, 47.5] | - | 51.21 [50.80, 53.02] |
| p25mem: 25%,trace=1,nodeenv=SHOAL_SPIKE_RUNS_IN_MEMORY=1 | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 32.2 [32.2, 32.3] | 535 [523, 554] | 1,273 [1,159, 1,397] | 2.38 [2.09, 2.67] | disjoint | 40,863 [40,383, 45,759] | 38,815 [35,199, 41,183] | 0.90 [0.87, 0.95] | disjoint | read OVER, insert within | 40.8 [28.3, 44.1] | 147.1 [144.4, 163.5] | 60.98 [55.78, 72.49] |
| p25tr: 25%,trace=1 | 33.3 [33.3, 33.4] | 29.8 [29.8, 29.8] | 32.0 [31.9, 32.1] | 535 [534, 538] | 1,031 [1,009, 1,060] | 1.92 [1.89, 1.98] | disjoint | 40,927 [40,447, 41,503] | 53,951 [45,951, 57,503] | 1.30 [1.12, 1.42] | disjoint | read OVER, insert OVER | 95.7 [53.2, 102.6] | 91.6 [85.7, 95.8] | 51.34 [49.81, 78.66] |

### On the node

How long the cell's gets and inserts waited on the node itself, from their frame's arrival to their answer's write, by the node's own query counters (item 391), beside the cell's own p99 at the client. A rise at the client the node's wait does not show was spent outside the node's threads: in its kernel, on the wire, or at the client.

| Share | Node's get p99 before, µs | During, µs | Client's read p99 before, µs | During, µs | Node's insert p99 before, µs | During, µs |
| --- | --- | --- | --- | --- | --- | --- |
| the control | 296 [288, 312] | 299 [298, 302] | 496 [495, 532] | 504 [503, 510] | 40,906 [40,402, 40,908] | 40,365 [39,924, 40,383] |
| ctlmem: cell,trace=1,nodeenv=SHOAL_SPIKE_RUNS_IN_MEMORY=1 | 317 [314, 317] | 315 [313, 320] | 543 [528, 543] | 528 [526, 539] | 40,956 [40,298, 40,996] | 40,867 [40,685, 40,912] |
| p25mem: 25%,trace=1,nodeenv=SHOAL_SPIKE_RUNS_IN_MEMORY=1 | 317 [313, 331] | 373 [364, 377] | 535 [523, 554] | 1,273 [1,159, 1,397] | 40,842 [40,711, 47,060] | 40,154 [36,866, 40,903] |
| p25tr: 25%,trace=1 | 316 [316, 317] | 377 [350, 378] | 535 [534, 538] | 1,031 [1,009, 1,060] | 41,277 [40,786, 41,451] | 55,284 [46,630, 57,103] |

## A write's time on the node, by stage

Every sampled write's stages on the node (a `stage-profile` build), by when it arrived: the window before the arm's scan and beside it. Each cell is the p99 in microseconds, the median over the rounds; an interval that grows beside the scan is where the scan holds writes up.

| Arm | Writes before, during | executed: before, during | staged: before, during | written: before, during | waited for its sync: before, during | synced: before, during | released: before, during | answered: before, during | on the node: before, during |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| pace-ctl | 41,249, 75,923 | 167, 172 | 35, 30 | 8,971, 7,911 | 19,904, 19,141 | 23,551, 23,033 | 87, 84 | 183, 180 | 40,642, 39,236 |
| pace-ctlmem | 41,186, 68,044 | 185, 180 | 37, 32 | 9,218, 9,150 | 19,789, 19,514 | 23,977, 23,593 | 96, 95 | 202, 198 | 40,623, 40,356 |
| pace-p25mem | 40,740, 23,341 | 184, 226 | 36, 38 | 9,243, 8,221 | 19,708, 19,012 | 23,888, 23,212 | 97, 105 | 205, 267 | 40,482, 38,592 |
| pace-p25tr | 40,870, 20,726 | 186, 217 | 37, 40 | 9,267, 9,184 | 19,471, 29,140 | 23,716, 34,799 | 95, 116 | 203, 243 | 40,682, 53,704 |

## An fsync's time on the node's host

Every fdatasync the node's io-wq workers ran (`vfs_fsync_range`: the kernel's fsync, its log force and the device's flush) and every fsync from its ring's submission to its completion posted, by a trace of the node's host (`item-391-fsync.bt`), in the window before the arm's scan and beside it. A write's `synced` stage less the ring's time is what the shard's executor adds by submitting and reaping its ring. The run delay is how long the node's io-wq workers and the kworkers waited on the shards' cpus to run, in milliseconds a second. Each cell is the median over the rounds.

| Arm | Fsyncs a second before, during | Kernel p99 µs before, during | Ring p99 µs before, during | Workers' run delay ms/s before, during | Workers' waits past 1 ms a second | Kworkers' run delay ms/s before, during |
| --- | --- | --- | --- | --- | --- | --- |
| pace-ctlmem | 363.9, 360.6 | 23,731.0, 23,370.0 | 23,863.0, 23,431.0 | 111.2, 110.8 | 0.8, 0.7 | 4.3, 4.1 |
| pace-p25mem | 358.3, 370.3 | 23,545.0, 22,815.0 | 23,652.0, 22,878.0 | 108.1, 136.3 | 0.6, 8.7 | 4.0, 9.3 |
| pace-p25tr | 360.2, 328.8 | 23,521.0, 34,069.0 | 23,584.0, 34,095.0 | 110.7, 129.2 | 0.8, 12.8 | 4.1, 6.8 |

Every wait past 1 ms of an io-wq worker or a kworker on a shard's cpu, by the thread that ran on that cpu just before the waiter did, which is most often the one it waited behind; the window beside each arm's scan, summed over the rounds.

| Arm | Waits | shard | io-wq worker | kworker | ksoftirqd | other |
| --- | --- | --- | --- | --- | --- | --- |
| pace-ctlmem | 256 | 98 (38%) | 25 (10%) | 24 (9%) | 0 (0%) | 109 (43%) |
| pace-p25mem | 1,030 | 833 (81%) | 129 (13%) | 35 (3%) | 0 (0%) | 33 (3%) |
| pace-p25tr | 1,297 | 1,098 (85%) | 139 (11%) | 16 (1%) | 0 (0%) | 44 (3%) |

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
| r1-pace-ctl | 1,376 / 1,603 / 1,388 | 496 / 503 / 477 | 40,991 / 39,807 / 39,359 | - | - | - | - | 0 |
| r1-pace-ctlmem | 1,372 / 1,356 / 1,374 | 543 / 528 / 516 | 41,183 / 41,055 / 40,831 | - | - | - | - | 0 |
| r1-pace-p25mem | 1,364 / 1,762 / 1,357 | 535 / 1,273 / 582 | 40,383 / 35,199 / 39,967 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r1-pace-p25tr | 1,365 / 1,246 / 1,346 | 535 / 1,060 / 591 | 40,447 / 57,503 / 43,263 | 33.4 | 1,000,000 | yes | 0 | 0 |
| r2-pace-ctl | 1,364 / 1,404 / 1,382 | 532 / 510 / 498 | 41,215 / 39,519 / 39,007 | - | - | - | - | 0 |
| r2-pace-ctlmem | 1,383 / 1,371 / 1,357 | 528 / 539 / 561 | 39,519 / 40,671 / 41,215 | - | - | - | - | 0 |
| r2-pace-p25mem | 1,359 / 1,409 / 1,401 | 554 / 1,159 / 565 | 40,863 / 38,815 / 41,311 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-p25tr | 1,383 / 1,972 / 1,370 | 538 / 1,031 / 571 | 40,927 / 45,951 / 40,447 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-ctl | 1,384 / 1,517 / 1,378 | 495 / 504 / 482 | 39,455 / 38,623 / 39,807 | - | - | - | - | 0 |
| r3-pace-ctlmem | 1,362 / 1,359 / 1,374 | 543 / 526 / 534 | 41,119 / 40,351 / 39,903 | - | - | - | - | 0 |
| r3-pace-p25mem | 1,303 / 1,390 / 2,039 | 523 / 1,397 / 548 | 45,759 / 41,183 / 35,551 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-p25tr | 1,360 / 1,181 / 1,335 | 534 / 1,009 / 552 | 41,503 / 53,951 / 43,103 | 33.3 | 1,000,000 | yes | 0 | 0 |
