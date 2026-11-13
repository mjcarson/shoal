# M24's exit: 3 rounds, 11 arms

Loads: 100,000 cell rows in 3.6 [2.8, 3.8] s, 1,000,000 tagged rows in 46.6 [41.5, 51.3] s.

Scans that handed out every row once: 6 of 6.
Cell operations answered with an error: none.

## The share's sweep

Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; the control is the cell alone on a node made fresh and loaded. W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its range is disjoint from the control's.

| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | titan resent /s | Steps past 100 µs, a 10,000 | Shards waiting to run, ms/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control | - | - | 1.1 [1.1, 1.1] | 504 [502, 505] | 492 [490, 494] | 0.98 [0.97, 0.98] | - | 39,823 [39,743, 39,903] | 38,799 [38,335, 39,263] | 0.97 [0.96, 0.98] | - | read within, insert within | 39.1 [36.9, 41.3] | - | 54.48 [53.44, 55.53] |
| p25: 25% | 33.4 [33.3, 33.4] | 29.8 [29.8, 29.8] | 32.1 [31.6, 32.1] | 498 [497, 508] | 1,019 [991, 1,067] | 2.05 [1.95, 2.15] | disjoint | 39,839 [39,551, 43,199] | 55,359 [50,975, 56,191] | 1.40 [1.18, 1.41] | disjoint | read OVER, insert OVER | 83.6 [83.0, 112.0] | 103.5 [97.9, 107.6] | 46.90 [45.56, 48.84] |
| ctldl: cell,nodeenv=GLOMMIO_PREEMPT_ON_DEADLINE=1 | - | - | 1.0 [1.0, 1.0] | 493 [488, 510] | 502 [496, 513] | 1.03 [0.97, 1.04] | overlap | 41,023 [40,351, 41,535] | 39,775 [38,879, 39,807] | 0.96 [0.96, 0.97] | overlap | read within, insert within | 43.0 [39.7, 46.4] | - | 47.35 [47.15, 49.46] |
| p25dl: 25%,nodeenv=GLOMMIO_PREEMPT_ON_DEADLINE=1 | 33.3 [33.3, 33.4] | 29.8 [29.8, 29.8] | 32.1 [32.1, 32.5] | 506 [482, 529] | 930 [924, 939] | 1.84 [1.75, 1.95] | disjoint | 40,287 [38,271, 40,927] | 51,615 [46,239, 51,967] | 1.27 [1.15, 1.35] | disjoint | read OVER, insert OVER | 80.2 [53.0, 110.3] | 107.4 [90.0, 114.5] | 47.22 [45.47, 70.91] |

### On the node

How long the cell's gets and inserts waited on the node itself, from their frame's arrival to their answer's write, by the node's own query counters (item 391), beside the cell's own p99 at the client. A rise at the client the node's wait does not show was spent outside the node's threads: in its kernel, on the wire, or at the client.

| Share | Node's get p99 before, µs | During, µs | Client's read p99 before, µs | During, µs | Node's insert p99 before, µs | During, µs |
| --- | --- | --- | --- | --- | --- | --- |
| the control | 297 [297, 298] | 292 [289, 295] | 504 [502, 505] | 492 [490, 494] | 40,531 [40,505, 40,556] | 40,031 [39,823, 40,240] |
| p25: 25% | 295 [290, 302] | 348 [319, 383] | 498 [497, 508] | 1,019 [991, 1,067] | 40,509 [40,432, 44,036] | 55,739 [51,736, 56,636] |
| ctldl: cell,nodeenv=GLOMMIO_PREEMPT_ON_DEADLINE=1 | 291 [291, 301] | 300 [296, 301] | 493 [488, 510] | 502 [496, 513] | 40,907 [40,718, 41,539] | 40,460 [40,235, 40,579] |
| p25dl: 25%,nodeenv=GLOMMIO_PREEMPT_ON_DEADLINE=1 | 303 [290, 311] | 322 [317, 360] | 506 [482, 529] | 930 [924, 939] | 40,717 [39,743, 40,876] | 52,662 [46,830, 53,105] |

## A write's time on the node, by stage

Every sampled write's stages on the node (a `stage-profile` build), by when it arrived: the window before the arm's scan and beside it. Each cell is the p99 in microseconds, the median over the rounds; an interval that grows beside the scan is where the scan holds writes up.

| Arm | Writes before, during | executed: before, during | staged: before, during | written: before, during | waited for its sync: before, during | synced: before, during | released: before, during | answered: before, during | on the node: before, during |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| pace-ctl | 42,150, 80,311 | 174, 166 | 35, 30 | 8,955, 7,877 | 19,130, 18,492 | 23,129, 22,770 | 89, 86 | 179, 178 | 39,425, 38,449 |
| pace-ctldl | 41,295, 70,365 | 167, 167 | 34, 31 | 8,757, 8,597 | 19,687, 18,959 | 23,718, 23,070 | 85, 86 | 174, 182 | 40,726, 39,475 |
| pace-p25 | 41,061, 20,822 | 170, 210 | 34, 37 | 8,789, 9,261 | 19,326, 28,982 | 23,365, 34,184 | 90, 101 | 173, 233 | 39,537, 54,791 |
| pace-p25dl | 42,197, 20,692 | 172, 203 | 34, 36 | 8,623, 8,781 | 19,729, 27,684 | 23,798, 32,019 | 88, 109 | 178, 227 | 40,054, 51,133 |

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
| r1-pace-ctldl | 1,373 / 1,450 / 1,323 | 493 / 513 / 472 | 41,023 / 39,807 / 43,615 | - | - | - | - | 0 |
| r1-pace-p25 | 1,369 / 1,257 / 1,359 | 497 / 1,067 / 522 | 39,551 / 55,359 / 40,319 | 33.4 | 1,000,000 | yes | 0 | 0 |
| r1-pace-p25dl | 1,713 / 1,244 / 1,354 | 506 / 930 / 511 | 38,271 / 51,615 / 40,767 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-ctl | 1,396 / 1,649 / 1,365 | 505 / 490 / 486 | 39,743 / 38,335 / 41,247 | - | - | - | - | 0 |
| r2-pace-ctldl | 1,379 / 1,381 / 1,383 | 488 / 502 / 498 | 40,351 / 38,879 / 39,103 | - | - | - | - | 0 |
| r2-pace-p25 | 1,357 / 1,283 / 1,352 | 508 / 991 / 493 | 43,199 / 50,975 / 41,471 | 33.4 | 1,000,000 | yes | 0 | 0 |
| r2-pace-p25dl | 1,366 / 1,250 / 1,369 | 529 / 924 / 515 | 40,927 / 51,967 / 39,871 | 33.4 | 1,000,000 | yes | 0 | 0 |
| r3-pace-ctl | 1,416 / 1,560 / 1,373 | 502 / 494 / 503 | 39,903 / 39,263 / 38,783 | - | - | - | - | 0 |
| r3-pace-ctldl | 1,392 / 1,406 / 1,514 | 510 / 496 / 471 | 41,535 / 39,775 / 36,927 | - | - | - | - | 0 |
| r3-pace-p25 | 1,380 / 1,227 / 1,371 | 498 / 1,019 / 514 | 39,839 / 56,191 / 40,735 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-p25dl | 1,408 / 1,965 / 1,351 | 482 / 939 / 523 | 40,287 / 46,239 / 41,663 | 33.3 | 1,000,000 | yes | 0 | 0 |
