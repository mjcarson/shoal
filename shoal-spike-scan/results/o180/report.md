# M24's exit: 4 rounds, 16 arms

Loads: 100,000 cell rows in 3.4 [2.8, 3.8] s, 1,000,000 tagged rows in 35.5 [33.3, 38.8] s.

Scans that handed out every row once: 12 of 12.
Cell operations answered with an error: none.

## The share's sweep

Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; the control is the cell alone on a node made fresh and loaded. W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its range is disjoint from the control's.

| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | titan resent /s | Steps past 100 µs, a 10,000 | Shards waiting to run, ms/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control | - | - | 2.1 [2.1, 2.1] | 462 [457, 474] | 456 [452, 463] | 0.99 [0.96, 1.01] | - | 18,711 [18,479, 18,943] | 18,815 [18,671, 18,959] | 1.01 [1.00, 1.01] | - | read within, insert within | 14.1 [13.7, 14.5] | - | 99.49 [99.04, 100.30] |
| none: null,alloctrace=1,perf=1 | 9.0 [9.0, 9.1] | 109.7 [109.7, 109.8] | 109.8 [109.8, 109.8] | 474 [469, 483] | 2,696 [2,673, 2,713] | 5.68 [5.58, 5.75] | disjoint | 18,903 [18,575, 19,279] | 19,359 [19,327, 20,303] | 1.04 [1.00, 1.07] | overlap | read OVER, insert within | 13.6 [13.4, 16.7] | 60.8 [59.5, 62.0] | 106.11 [104.47, 109.87] |
| nopurge: 25%,purge=-1,alloctrace=1,perf=1 | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 33.0 [32.4, 33.2] | 472 [455, 483] | 1,031 [1,002, 1,083] | 2.18 [2.09, 2.38] | disjoint | 18,831 [18,639, 18,943] | 19,415 [19,055, 19,615] | 1.03 [1.01, 1.04] | overlap | read OVER, insert within | 15.0 [14.2, 15.2] | 77.8 [73.0, 80.6] | 106.46 [103.47, 115.80] |
| p25: 25%,alloctrace=1,perf=1 | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 33.2 [33.0, 33.2] | 482 [480, 487] | 1,021 [971, 1,102] | 2.11 [2.02, 2.28] | disjoint | 18,639 [18,399, 19,007] | 19,143 [19,023, 19,247] | 1.02 [1.01, 1.05] | overlap | read OVER, insert within | 15.5 [14.9, 15.9] | 89.9 [84.3, 94.1] | 109.15 [107.35, 111.40] |

### On the node

How long the cell's gets and inserts waited on the node itself, from their frame's arrival to their answer's write, by the node's own query counters (item 391), beside the cell's own p99 at the client. A rise at the client the node's wait does not show was spent outside the node's threads: in its kernel, on the wire, or at the client.

| Share | Node's get p99 before, µs | During, µs | Client's read p99 before, µs | During, µs | Node's insert p99 before, µs | During, µs |
| --- | --- | --- | --- | --- | --- | --- |
| the control | 267 [262, 276] | 263 [257, 268] | 462 [457, 474] | 456 [452, 463] | 19,195 [18,942, 19,404] | 19,284 [19,124, 19,377] |
| none: null,alloctrace=1,perf=1 | 282 [273, 285] | 363 [358, 375] | 474 [469, 483] | 2,696 [2,673, 2,713] | 19,330 [19,106, 19,563] | 19,290 [19,100, 19,931] |
| nopurge: 25%,purge=-1,alloctrace=1,perf=1 | 274 [265, 285] | 317 [310, 342] | 472 [455, 483] | 1,031 [1,002, 1,083] | 19,314 [19,145, 19,339] | 19,620 [19,547, 19,718] |
| p25: 25%,alloctrace=1,perf=1 | 285 [282, 285] | 333 [321, 349] | 482 [480, 487] | 1,021 [971, 1,102] | 19,152 [18,912, 19,396] | 19,461 [19,387, 19,570] |

## A paced scan's long encode steps (O180)

Each arm is the cell beside a scan of its resident rows, on a node made fresh and loaded, read over the scan's own seconds from the node's own figures; each figure is its median over the rounds and its range. A step past 100 µs on its own cpu passed it by its work, by the interrupts its cpu took (titan has no irq time accounting), or by what the kernel did for it inside, a page fault or a system call. A long step is one past 100 µs by the wall. `vs p25` is whether an arm's range is disjoint from p25's.

| Arm | Scan, s | Encode steps | Rows a step | Past 100 µs by the wall, a 10,000 | On their own cpu, a 10,000 | vs p25 | Of them faulted, a 10,000 | Long steps switched off their cpu, a 10,000 | A long step's rows | Its own cpu a row, µs | Every step's own cpu a row, µs | Each shard's, on their own cpu, a 10,000 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| none: null | 9.0 [9.0, 9.1] | 36,642 [32,952, 36,958] | 27.3 [27.1, 28.3] | 48.6 [45.5, 51.3] | 35.1 [31.4, 37.6] | disjoint | 0.1 [0.0, 0.5] | 16.7 [14.7, 17.0] | 16.2 [16.2, 19.0] | 9.22 [8.15, 9.70] | 0.91 [0.88, 0.92] | 35 / 35 / 33 / 33 / 36 |
| p25: 25% | 33.3 [33.3, 33.3] | 36,404 [34,289, 37,333] | 27.3 [26.7, 28.6] | 80.2 [76.3, 87.2] | 62.0 [59.8, 70.9] | - | 2.7 [1.9, 3.7] | 20.0 [19.4, 21.8] | 16.6 [15.8, 18.2] | 9.16 [7.85, 9.57] | 0.93 [0.88, 0.95] | 45 / 67 / 72 / 60 / 51 |
| nopurge: 25%,purge=-1 | 33.3 [33.3, 33.3] | 31,440 [30,946, 32,516] | 31.8 [30.8, 32.3] | 73.8 [66.6, 75.6] | 57.5 [53.0, 61.1] | overlap | 0.3 [0.0, 0.6] | 18.4 [16.5, 19.2] | 19.8 [17.3, 20.8] | 7.28 [6.77, 8.22] | 0.77 [0.76, 0.80] | 43 / 62 / 41 / 43 / 54 |

### What the allocator did to the shards

The node's own threads on the shards' cpus, by a trace of titan (`o180-alloc.bt`), in the window before the arm's scan and beside it, a second: `madvise(MADV_DONTNEED)` is mimalloc's purge of an empty page, which waits for every other cpu running the node to flush its TLB. A shootdown taken is a shards' cpu flushing its TLB for another cpu, of any process. Beside them, the scan's encode steps past 100 µs on their own cpu a second, from the node's figures.

| Arm | Encode steps past 100 µs on their own cpu a second | DONTNEED a second, before, during | Their mean, µs | Past 100 µs a second | Calls of every kind past 100 µs a second | Longest, µs | FREE a second | munmap a second | mmap a second | Shootdowns taken a second, before, during | Faults a second, before, during |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| none: null | 13.69 [12.33, 14.77] | 4.4 [4.2, 4.5], 1.8 [0.3, 2.6] | 54.0 [45.2, 70.9] | 0.14 [0.00, 1.00] | 0.14 [0.00, 1.00] | 55 [0, 183] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 11.2 [10.7, 56.4], 5.3 [1.0, 9.6] | 417.9 [391.9, 439.7], 556.9 [163.3, 1,111.4] |
| p25: 25% | 6.89 [6.21, 7.63] | 4.1 [3.9, 4.5], 16.1 [13.5, 17.9] | 53.6 [48.1, 58.0] | 2.41 [1.71, 3.10] | 2.41 [1.74, 3.16] | 346 [290, 559] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 29.7 [9.1, 76.6], 40.4 [15.1, 134.5] | 393.5 [359.9, 444.5], 1,493.5 [1,077.7, 1,600.9] |
| nopurge: 25%,purge=-1 | 5.39 [4.83, 5.68] | 0.0 [0.0, 0.0], 0.0 [0.0, 0.0] | - | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0 [0, 0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 0.0 [0.0, 0.0] | 50.1 [5.4, 58.4], 6.2 [3.1, 128.8] | 0.9 [0.9, 0.9], 1.1 [1.0, 1.2] |

### The shards' cpus

Every shard's cpu counted by `perf stat` on titan, summed over the cpus, a second: the cell's work on them as well as the scan's. A scan's own is its seconds' rise over the window before it on the same node, divided by the rows its encode steps took a second. Cold caches would raise its L2 and dTLB misses a row; the allocator's purge and faults, its kernel cycles a row.

| Arm | Cycles a second, G, before, during | IPC before, during | Kernel's share of cycles, before, during | Cycles an encoded row | Kernel cycles an encoded row | L2 misses an encoded row | dTLB misses an encoded row |
| --- | --- | --- | --- | --- | --- | --- | --- |
| none: null | 4.01 [4.00, 4.11], 7.58 [7.52, 7.77] | 0.32 [0.31, 0.32], 0.26 [0.25, 0.26] | 0.835 [0.831, 0.837], 0.771 [0.766, 0.776] | 33,617 [31,972, 34,021] | 23,362 [22,197, 24,318] | 171.2 [166.9, 180.6] | 20.4 [19.5, 21.2] |
| p25: 25% | 3.98 [3.86, 4.08], 5.07 [5.06, 5.27] | 0.32 [0.32, 0.33], 0.30 [0.29, 0.31] | 0.829 [0.828, 0.830], 0.817 [0.801, 0.827] | 39,957 [32,904, 40,583] | 29,273 [26,424, 32,799] | 251.5 [208.6, 287.0] | 24.2 [15.4, 34.0] |
| nopurge: 25%,purge=-1 | 4.06 [4.03, 4.12], 5.11 [5.03, 5.17] | 0.32 [0.32, 0.32], 0.30 [0.29, 0.31] | 0.831 [0.830, 0.838], 0.826 [0.817, 0.829] | 34,433 [32,778, 38,770] | 27,873 [26,238, 29,199] | 218.3 [210.4, 248.3] | 10.2 [8.9, 21.8] |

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
| r1-pace-ctl | 3,190 / 3,157 / 3,193 | 459 / 463 / 458 | 18,943 / 18,959 / 18,447 | - | - | - | - | 0 |
| r1-pace-none | 3,154 / 2,977 / 3,198 | 476 / 2,713 / 481 | 19,279 / 19,343 / 19,119 | 9.1 | 1,000,000 | yes | 0 | 0 |
| r1-pace-nopurge | 3,186 / 3,072 / 3,143 | 455 / 1,083 / 487 | 18,639 / 19,359 / 19,087 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r1-pace-p25 | 3,155 / 3,078 / 3,134 | 480 / 971 / 512 | 19,007 / 19,215 / 19,359 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-ctl | 3,189 / 3,200 / 3,190 | 474 / 453 / 446 | 18,479 / 18,671 / 18,879 | - | - | - | - | 0 |
| r2-pace-none | 3,159 / 2,852 / 3,154 | 469 / 2,697 / 506 | 19,007 / 20,303 / 18,975 | 9.0 | 1,000,000 | yes | 0 | 0 |
| r2-pace-nopurge | 3,175 / 3,092 / 3,171 | 471 / 1,002 / 492 | 18,879 / 19,055 / 18,863 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-p25 | 3,201 / 3,108 / 3,172 | 484 / 1,102 / 510 | 18,399 / 19,247 / 18,623 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-ctl | 3,149 / 3,152 / 3,154 | 464 / 459 / 457 | 18,911 / 18,895 / 18,703 | - | - | - | - | 0 |
| r3-pace-none | 3,200 / 2,958 / 3,207 | 473 / 2,673 / 513 | 18,575 / 19,327 / 18,927 | 9.0 | 1,000,000 | yes | 0 | 0 |
| r3-pace-nopurge | 3,165 / 3,082 / 3,221 | 483 / 1,011 / 475 | 18,783 / 19,615 / 18,271 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-p25 | 3,186 / 3,098 / 3,224 | 480 / 984 / 494 | 18,655 / 19,023 / 18,511 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r4-pace-ctl | 3,188 / 3,193 / 3,162 | 457 / 452 / 463 | 18,511 / 18,735 / 18,447 | - | - | - | - | 0 |
| r4-pace-none | 3,192 / 2,950 / 3,225 | 483 / 2,695 / 463 | 18,799 / 19,375 / 18,559 | 9.1 | 1,000,000 | yes | 0 | 0 |
| r4-pace-nopurge | 3,177 / 3,049 / 3,203 | 472 / 1,051 / 513 | 18,943 / 19,471 / 18,495 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r4-pace-p25 | 3,187 / 3,123 / 3,149 | 487 / 1,058 / 491 | 18,623 / 19,071 / 18,543 | 33.3 | 1,000,000 | yes | 0 | 0 |
