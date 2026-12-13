# M24's exit: 4 rounds, 28 arms

Loads: 100,000 cell rows in 2.9 [2.7, 3.8] s, 1,000,000 tagged rows in 47.2 [44.5, 51.8] s.

Scans that handed out every row once: 24 of 24.
Cell operations answered with an error: none.

## The share's sweep

Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; the control is the cell alone on a node made fresh and loaded. W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its range is disjoint from the control's.

| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | titan resent /s | Steps past 100 µs, a 10,000 | Shards waiting to run, ms/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control | - | - | 1.1 [1.0, 1.1] | 478 [452, 493] | 502 [470, 510] | 1.04 [1.03, 1.07] | - | 39,055 [38,879, 39,743] | 39,263 [38,911, 40,319] | 1.01 [0.98, 1.03] | - | read within, insert within | 40.5 [40.0, 43.8] | - | 49.50 [44.53, 52.48] |
| noneA: noneA | 10.8 [9.0, 11.2] | 91.7 [88.8, 109.8] | 93.2 [89.8, 110.0] | 499 [497, 507] | 3,226 [2,911, 3,411] | 6.48 [5.74, 6.82] | disjoint | 39,391 [37,119, 39,903] | 38,975 [20,975, 51,039] | 1.02 [0.53, 1.30] | overlap | read OVER, insert within | 31.5 [13.9, 53.6] | 302.6 [256.5, 442.7] | 78.03 [72.41, 153.69] |
| noneB: noneB | 10.3 [10.1, 10.6] | 96.0 [93.5, 98.4] | 99.5 [94.6, 103.4] | 498 [470, 511] | 3,370 [3,187, 3,741] | 6.96 [6.24, 7.54] | disjoint | 38,783 [36,415, 40,063] | 48,575 [42,047, 49,887] | 1.24 [1.15, 1.28] | disjoint | read OVER, insert OVER | 44.1 [37.1, 56.1] | 298.8 [231.1, 324.4] | 76.56 [72.13, 78.50] |
| nopurgeA: nopurgeA | 33.3 [33.2, 33.3] | 29.8 [29.8, 29.9] | 31.7 [31.4, 32.3] | 482 [470, 506] | 991 [990, 1,010] | 2.05 [1.96, 2.15] | disjoint | 39,775 [36,991, 40,799] | 38,767 [37,503, 43,071] | 1.00 [0.93, 1.09] | overlap | read OVER, insert within | 35.7 [29.2, 54.1] | 96.8 [80.8, 105.9] | 55.58 [49.02, 62.24] |
| nopurgeB: nopurgeB | 33.3 [33.1, 33.3] | 29.8 [29.8, 30.0] | 32.0 [31.6, 32.1] | 482 [457, 506] | 1,027 [976, 1,387] | 2.21 [1.93, 2.84] | disjoint | 40,223 [39,391, 41,311] | 41,183 [36,767, 42,207] | 1.02 [0.91, 1.06] | overlap | read OVER, insert within | 42.9 [41.2, 47.1] | 50.0 [38.2, 64.6] | 53.25 [47.95, 64.41] |
| p25A: p25A | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 31.9 [31.8, 31.9] | 506 [490, 527] | 1,176 [1,111, 1,293] | 2.36 [2.20, 2.45] | disjoint | 39,391 [37,215, 40,415] | 39,871 [37,439, 42,111] | 1.03 [0.97, 1.05] | overlap | read OVER, insert within | 37.5 [32.8, 45.6] | 204.8 [193.0, 228.6] | 52.03 [49.55, 75.53] |
| p25B: p25B | 33.3 [33.2, 33.3] | 29.8 [29.8, 29.9] | 32.2 [32.0, 32.2] | 489 [480, 533] | 1,090 [985, 1,427] | 2.25 [2.01, 2.68] | disjoint | 39,839 [39,039, 41,247] | 39,807 [38,559, 42,527] | 1.00 [0.93, 1.08] | overlap | read OVER, insert within | 42.0 [35.7, 52.1] | 89.0 [76.0, 96.4] | 51.05 [49.57, 55.74] |

### On the node

How long the cell's gets and inserts waited on the node itself, from their frame's arrival to their answer's write, by the node's own query counters (item 391), beside the cell's own p99 at the client. A rise at the client the node's wait does not show was spent outside the node's threads: in its kernel, on the wire, or at the client.

| Share | Node's get p99 before, µs | During, µs | Client's read p99 before, µs | During, µs | Node's insert p99 before, µs | During, µs |
| --- | --- | --- | --- | --- | --- | --- |
| the control | 281 [263, 288] | 298 [271, 304] | 478 [452, 493] | 502 [470, 510] | 40,293 [40,204, 40,403] | 40,244 [40,116, 40,692] |
| noneA: noneA | 302 [291, 304] | 756 [536, 987] | 499 [497, 507] | 3,226 [2,911, 3,411] | 40,394 [39,122, 40,602] | 38,858 [20,667, 51,668] |
| noneB: noneB | 297 [279, 305] | 696 [551, 855] | 498 [470, 511] | 3,370 [3,187, 3,741] | 40,174 [38,485, 40,685] | 48,412 [40,944, 48,932] |
| nopurgeA: nopurgeA | 292 [284, 301] | 332 [312, 347] | 482 [470, 506] | 991 [990, 1,010] | 40,423 [38,984, 40,826] | 39,809 [39,358, 44,245] |
| nopurgeB: nopurgeB | 287 [263, 302] | 324 [315, 362] | 482 [457, 506] | 1,027 [976, 1,387] | 40,654 [40,333, 41,317] | 41,219 [38,674, 42,775] |
| p25A: p25A | 302 [296, 313] | 364 [324, 407] | 506 [490, 527] | 1,176 [1,111, 1,293] | 40,343 [39,400, 40,782] | 40,956 [38,917, 42,490] |
| p25B: p25B | 293 [278, 315] | 367 [337, 372] | 489 [480, 533] | 1,090 [985, 1,427] | 40,510 [40,119, 41,271] | 40,351 [39,678, 43,085] |

## A paced scan's long encode steps (O180)

Each arm is the cell beside a scan of its resident rows, on a node made fresh and loaded, read over the scan's own seconds from the node's own figures; each figure is its median over the rounds and its range. A step past 100 µs on its own cpu passed it by its work, by the interrupts its cpu took (titan has no irq time accounting), or by what the kernel did for it inside, a page fault or a system call. A long step is one past 100 µs by the wall. `vs p25` is whether an arm's range is disjoint from p25's.

| Arm | Scan, s | Encode steps | Rows a step | Past 100 µs by the wall, a 10,000 | On their own cpu, a 10,000 | vs p25 | Of them faulted, a 10,000 | Long steps switched off their cpu, a 10,000 | A long step's rows | Its own cpu a row, µs | Every step's own cpu a row, µs | Each shard's, on their own cpu, a 10,000 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |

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
| r1-pace-ctl | 1,373 / 1,450 / 2,053 | 464 / 497 / 480 | 39,007 / 39,135 / 35,327 | - | - | - | - | 0 |
| r1-pace-noneA | 1,396 / 2,827 / 1,524 | 497 / 3,249 / 508 | 39,903 / 20,975 / 37,951 | 9.0 | 1,000,000 | yes | 0 | 0 |
| r1-pace-noneB | 1,373 / 1,274 / 1,488 | 499 / 3,445 / 567 | 38,975 / 49,887 / 35,711 | 10.6 | 1,000,000 | yes | 0 | 0 |
| r1-pace-nopurgeA | 1,425 / 1,462 / 1,394 | 476 / 992 / 487 | 40,095 / 37,503 / 39,775 | 33.2 | 1,000,000 | yes | 0 | 0 |
| r1-pace-nopurgeB | 1,376 / 1,368 / 2,379 | 457 / 1,038 / 459 | 39,391 / 41,087 / 34,623 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r1-pace-p25A | 1,364 / 1,366 / 1,398 | 490 / 1,199 / 539 | 40,191 / 42,111 / 39,103 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r1-pace-p25B | 1,364 / 1,361 / 2,077 | 488 / 1,130 / 526 | 40,447 / 40,863 / 32,719 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-ctl | 1,378 / 1,403 / 1,646 | 452 / 470 / 492 | 38,879 / 39,391 / 35,647 | - | - | - | - | 0 |
| r2-pace-noneA | 1,391 / 1,238 / 1,396 | 498 / 3,203 / 523 | 39,231 / 51,039 / 39,135 | 11.2 | 1,000,000 | yes | 0 | 0 |
| r2-pace-noneB | 1,383 / 1,304 / 1,511 | 496 / 3,741 / 487 | 38,591 / 47,551 / 37,407 | 10.1 | 1,000,000 | yes | 0 | 0 |
| r2-pace-nopurgeA | 1,883 / 1,619 / 1,362 | 489 / 990 / 464 | 36,991 / 39,615 / 38,783 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-nopurgeB | 1,395 / 1,675 / 1,361 | 489 / 1,387 / 499 | 40,511 / 36,767 / 39,935 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-p25A | 1,617 / 1,423 / 1,353 | 527 / 1,293 / 503 | 37,215 / 37,759 / 40,959 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-p25B | 1,384 / 1,341 / 1,368 | 480 / 1,050 / 497 | 39,231 / 42,527 / 41,439 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-ctl | 1,375 / 1,570 / 1,390 | 493 / 508 / 463 | 39,743 / 38,911 / 38,879 | - | - | - | - | 0 |
| r3-pace-noneA | 1,391 / 1,538 / 1,626 | 507 / 2,911 / 1,076 | 39,551 / 36,863 / 33,887 | 10.9 | 1,000,000 | yes | 0 | 0 |
| r3-pace-noneB | 1,838 / 1,356 / 1,369 | 511 / 3,187 / 510 | 36,415 / 42,047 / 39,967 | 10.1 | 1,000,000 | yes | 0 | 0 |
| r3-pace-nopurgeA | 1,385 / 1,342 / 1,392 | 470 / 1,010 / 477 | 39,455 / 43,071 / 38,463 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-nopurgeB | 1,352 / 1,355 / 1,890 | 506 / 976 / 469 | 41,311 / 41,279 / 37,215 | 33.1 | 1,000,000 | yes | 0 | 0 |
| r3-pace-p25A | 1,480 / 1,952 / 1,399 | 504 / 1,111 / 506 | 38,591 / 37,439 / 37,503 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-p25B | 1,374 / 1,419 / 1,393 | 490 / 985 / 498 | 41,247 / 38,559 / 40,319 | 33.2 | 1,000,000 | yes | 0 | 0 |
| r4-pace-ctl | 1,386 / 1,565 / 1,363 | 491 / 510 / 496 | 39,103 / 40,319 / 39,583 | - | - | - | - | 0 |
| r4-pace-noneA | 1,843 / 1,349 / 1,364 | 500 / 3,411 / 1,046 | 37,119 / 41,087 / 39,647 | 10.7 | 1,000,000 | yes | 0 | 0 |
| r4-pace-noneB | 1,370 / 1,274 / 1,392 | 470 / 3,295 / 583 | 40,063 / 49,599 / 38,399 | 10.6 | 1,000,000 | yes | 0 | 0 |
| r4-pace-nopurgeA | 1,362 / 1,604 / 1,377 | 506 / 990 / 509 | 40,799 / 37,919 / 40,927 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r4-pace-nopurgeB | 1,372 / 1,533 / 1,881 | 474 / 1,016 / 488 | 39,935 / 42,207 / 36,255 | 33.2 | 1,000,000 | yes | 0 | 0 |
| r4-pace-p25A | 1,363 / 1,356 / 1,358 | 508 / 1,154 / 546 | 40,415 / 41,983 / 40,799 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r4-pace-p25B | 1,527 / 1,416 / 1,351 | 533 / 1,427 / 542 | 39,039 / 38,751 / 40,191 | 33.3 | 1,000,000 | yes | 0 | 0 |
