# M24's exit: 2 rounds, 10 arms

Loads: 100,000 cell rows in 3.4 [2.5, 3.7] s, 1,000,000 tagged rows in 47.9 [44.8, 50.9] s.

Scans that handed out every row once: 8 of 8.
Cell operations answered with an error: none.

## The share's sweep

Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; the control is the cell alone on a node made fresh and loaded. W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its range is disjoint from the control's.

| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | titan resent /s | Steps past 100 µs, a 10,000 | Shards waiting to run, ms/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control | - | - | 1.0 [1.0, 1.0] | 492 [486, 497] | 486 [486, 487] | 0.99 [0.98, 1.00] | - | 39,791 [39,199, 40,383] | 40,543 [40,095, 40,991] | 1.02 [1.02, 1.02] | - | read within, insert within | 44.3 [42.6, 46.0] | - | 45.80 [45.31, 46.29] |
| none: null,alloctrace=1,perf=1 | 10.5 [9.2, 11.9] | 95.9 [83.7, 108.1] | 98.4 [82.3, 114.4] | 498 [495, 502] | 1,418 [1,199, 1,638] | 2.84 [2.42, 3.26] | disjoint | 40,271 [39,967, 40,575] | 37,647 [33,759, 41,535] | 0.94 [0.83, 1.04] | overlap | read OVER, insert within | 33.7 [24.6, 42.8] | 374.0 [276.6, 471.4] | 84.04 [70.77, 97.31] |
| nonef: null,freestrace=1 | 9.2 [9.1, 9.3] | 108.0 [107.0, 108.9] | 115.0 [113.2, 116.8] | 516 [512, 519] | 2,388 [1,915, 2,861] | 4.63 [3.74, 5.51] | disjoint | 39,695 [39,455, 39,935] | 36,615 [21,967, 51,263] | 0.92 [0.55, 1.30] | overlap | read OVER, insert within | 26.1 [14.2, 38.0] | 461.4 [424.0, 498.9] | 136.07 [87.80, 184.34] |
| p25: 25%,alloctrace=1,perf=1 | 33.2 [33.1, 33.3] | 29.9 [29.8, 30.0] | 32.1 [31.8, 32.3] | 518 [498, 537] | 956 [922, 989] | 1.85 [1.72, 1.99] | disjoint | 40,175 [39,615, 40,735] | 41,647 [40,863, 42,431] | 1.04 [1.03, 1.04] | disjoint | read OVER, insert within | 41.9 [40.1, 43.7] | 142.1 [137.8, 146.4] | 52.21 [50.35, 54.06] |
| p25f: 25%,freestrace=1 | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 31.8 [31.4, 32.2] | 527 [517, 537] | 1,020 [982, 1,058] | 1.94 [1.83, 2.05] | disjoint | 39,919 [39,583, 40,255] | 42,223 [42,079, 42,367] | 1.06 [1.05, 1.06] | disjoint | read OVER, insert within | 40.9 [40.7, 41.1] | 141.0 [135.7, 146.3] | 53.74 [50.66, 56.81] |

### On the node

How long the cell's gets and inserts waited on the node itself, from their frame's arrival to their answer's write, by the node's own query counters (item 391), beside the cell's own p99 at the client. A rise at the client the node's wait does not show was spent outside the node's threads: in its kernel, on the wire, or at the client.

| Share | Node's get p99 before, µs | During, µs | Client's read p99 before, µs | During, µs | Node's insert p99 before, µs | During, µs |
| --- | --- | --- | --- | --- | --- | --- |
| the control | 295 [291, 298] | 288 [286, 291] | 492 [486, 497] | 486 [486, 487] | 40,499 [40,230, 40,767] | 40,791 [40,591, 40,990] |
| none: null,alloctrace=1,perf=1 | 298 [297, 299] | 521 [493, 549] | 498 [495, 502] | 1,418 [1,199, 1,638] | 40,703 [40,658, 40,748] | 37,536 [33,133, 41,939] |
| nonef: null,freestrace=1 | 313 [310, 316] | 1,178 [901, 1,454] | 516 [512, 519] | 2,388 [1,915, 2,861] | 40,469 [40,365, 40,573] | 35,998 [21,346, 50,649] |
| p25: 25%,alloctrace=1,perf=1 | 305 [295, 314] | 377 [348, 406] | 518 [498, 537] | 956 [922, 989] | 40,627 [40,442, 40,812] | 42,256 [40,844, 43,668] |
| p25f: 25%,freestrace=1 | 319 [313, 325] | 395 [378, 411] | 527 [517, 537] | 1,020 [982, 1,058] | 40,534 [40,355, 40,714] | 42,843 [42,327, 43,358] |

## A paced scan's long encode steps (O180)

Each arm is the cell beside a scan of its resident rows, on a node made fresh and loaded, read over the scan's own seconds from the node's own figures; each figure is its median over the rounds and its range. A step past 100 µs on its own cpu passed it by its work, by the interrupts its cpu took (titan has no irq time accounting), or by what the kernel did for it inside, a page fault or a system call. A long step is one past 100 µs by the wall. `vs p25` is whether an arm's range is disjoint from p25's.

| Arm | Scan, s | Encode steps | Rows a step | Past 100 µs by the wall, a 10,000 | On their own cpu, a 10,000 | vs p25 | Of them faulted, a 10,000 | Long steps switched off their cpu, a 10,000 | A long step's rows | Its own cpu a row, µs | Every step's own cpu a row, µs | Each shard's, on their own cpu, a 10,000 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| none: null | 10.5 [9.2, 11.9] | 30,780 [29,474, 32,086] | 31.7 [29.8, 33.6] | 169.1 [114.7, 223.5] | 109.0 [69.9, 148.0] | disjoint | 0.0 [0.0, 0.0] | 48.6 [38.7, 58.6] | 12.5 [12.2, 12.7] | 7.20 [6.77, 7.62] | 0.84 [0.76, 0.91] | 138 / 0 / 217 / 0 / 0 |
| p25: 25% | 33.2 [33.1, 33.3] | 25,930 [25,692, 26,167] | 37.7 [37.5, 37.9] | 45.8 [38.9, 52.7] | 20.6 [17.5, 23.7] | - | 0.0 [0.0, 0.0] | 24.5 [20.6, 28.3] | 23.4 [22.7, 24.2] | 2.89 [2.83, 2.96] | 0.65 [0.64, 0.65] | 29 / 27 / 3 / 23 / 19 |

### What the allocator did to the shards

The node's own threads on the shards' cpus, by a trace of titan (`o180-alloc.bt`), in the window before the arm's scan and beside it, a second: `madvise(MADV_DONTNEED)` is mimalloc's purge of an empty page, which waits for every other cpu running the node to flush its TLB. A shootdown taken is a shards' cpu flushing its TLB for another cpu, of any process. Beside them, the scan's encode steps past 100 µs on their own cpu a second, from the node's figures.

| Arm | Encode steps past 100 µs on their own cpu a second | DONTNEED a second, before, during | Their mean, µs | Past 100 µs a second | Calls of every kind past 100 µs a second | Longest, µs | FREE a second | munmap a second | mmap a second | Shootdowns taken a second, before, during | Faults a second, before, during |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| none: null | 33.79 [16.55, 51.03] | 3.7 [3.7, 3.8], 13.3 [3.6, 22.9] | 58.2 [50.2, 66.1] | 3.95 [0.50, 7.40] | 3.77 [0.25, 7.30] | 268 [158, 378] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 36.5 [8.4, 64.5], 11.0 [10.9, 11.2] | 99.2 [87.5, 110.8], 1,000.0 [489.5, 1,510.6] |
| p25: 25% | 1.62 [1.36, 1.88] | 2.5 [2.0, 3.0], 35.6 [30.4, 40.8] | 67.3 [64.3, 70.2] | 10.79 [9.74, 11.84] | 10.87 [9.77, 11.97] | 321 [294, 348] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 26.6 [10.1, 43.1], 18.9 [16.5, 21.3] | 119.3 [108.8, 129.8], 2,374.0 [2,326.3, 2,421.7] |

### The shards' cpus

Every shard's cpu counted by `perf stat` on titan, summed over the cpus, a second: the cell's work on them as well as the scan's. A scan's own is its seconds' rise over the window before it on the same node, divided by the rows its encode steps took a second. Cold caches would raise its L2 and dTLB misses a row; the allocator's purge and faults, its kernel cycles a row.

| Arm | Cycles a second, G, before, during | IPC before, during | Kernel's share of cycles, before, during | Cycles an encoded row | Kernel cycles an encoded row | L2 misses an encoded row | dTLB misses an encoded row |
| --- | --- | --- | --- | --- | --- | --- | --- |
| none: null | 2.14 [2.13, 2.15], 5.84 [5.41, 6.26] | 0.31 [0.30, 0.32], 0.36 [0.36, 0.37] | 0.839 [0.832, 0.845], 0.797 [0.789, 0.804] | 40,592 [39,918, 41,266] | 31,340 [30,593, 32,087] | 472.4 [454.8, 489.9] | 52.8 [52.0, 53.7] |
| p25: 25% | 2.21 [2.08, 2.35], 3.34 [3.27, 3.40] | 0.31 [0.29, 0.33], 0.32 [0.31, 0.32] | 0.839 [0.827, 0.851], 0.824 [0.820, 0.828] | 37,929 [35,842, 40,016] | 30,177 [29,722, 30,632] | 366.9 [314.6, 419.2] | 30.9 [23.1, 38.6] |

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
| r1-pace-ctl | 1,529 / 1,381 / 1,419 | 497 / 487 / 479 | 39,199 / 40,095 / 38,783 | - | - | - | - | 0 |
| r1-pace-none | 1,419 / 1,688 / 1,399 | 502 / 1,638 / 543 | 40,575 / 33,759 / 39,903 | 9.2 | 1,000,000 | yes | 0 | 0 |
| r1-pace-nonef | 1,402 / 2,729 / 1,639 | 519 / 2,861 / 586 | 39,935 / 21,967 / 40,159 | 9.1 | 1,000,000 | yes | 0 | 0 |
| r1-pace-p25 | 1,368 / 1,331 / 1,355 | 498 / 989 / 557 | 40,735 / 42,431 / 41,695 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r1-pace-p25f | 1,369 / 1,367 / 1,375 | 517 / 1,058 / 515 | 40,255 / 42,367 / 40,191 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-ctl | 1,389 / 1,352 / 1,360 | 486 / 486 / 493 | 40,383 / 40,991 / 42,783 | - | - | - | - | 0 |
| r2-pace-none | 1,377 / 1,339 / 1,397 | 495 / 1,199 / 1,081 | 39,967 / 41,535 / 39,359 | 11.9 | 1,000,000 | yes | 0 | 0 |
| r2-pace-nonef | 1,387 / 1,310 / 2,464 | 512 / 1,915 / 588 | 39,455 / 51,263 / 32,751 | 9.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-p25 | 1,616 / 1,461 / 1,354 | 537 / 922 / 515 | 39,615 / 40,863 / 42,015 | 33.1 | 1,000,000 | yes | 0 | 0 |
| r2-pace-p25f | 1,686 / 1,347 / 1,425 | 537 / 982 / 528 | 39,583 / 42,079 / 39,935 | 33.3 | 1,000,000 | yes | 0 | 0 |
