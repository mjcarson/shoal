# M24's exit: 3 rounds, 9 arms

Loads: 100,000 cell rows in 3.3 [2.5, 3.9] s, 1,000,000 tagged rows in 37.0 [35.5, 39.0] s.

Scans that handed out every row once: 6 of 6.
Cell operations answered with an error: none.

## The share's sweep

Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; the control is the cell alone on a node made fresh and loaded. W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its range is disjoint from the control's.

| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | titan resent /s | Steps past 100 µs, a 10,000 | Shards waiting to run, ms/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control | - | - | 2.1 [2.1, 2.1] | 468 [466, 477] | 465 [460, 469] | 0.99 [0.96, 1.01] | - | 18,863 [18,591, 19,295] | 19,023 [18,719, 19,055] | 1.01 [0.97, 1.02] | - | read within, insert within | 15.1 [13.4, 15.2] | - | 98.64 [98.54, 99.80] |
| none: null,stepstrace=1 | 9.1 [9.0, 9.1] | 109.7 [109.6, 109.8] | 109.9 [109.6, 116.8] | 534 [530, 552] | 4,243 [3,811, 4,299] | 7.79 [7.14, 8.01] | disjoint | 18,911 [18,847, 19,055] | 19,983 [19,791, 19,999] | 1.05 [1.05, 1.06] | disjoint | read OVER, insert within | 14.7 [13.4, 15.1] | 97.3 [91.8, 99.9] | 118.60 [115.96, 120.18] |
| p25: 25%,stepstrace=1 | 33.3 [33.3, 33.3] | 29.8 [29.8, 29.8] | 32.9 [32.8, 33.1] | 528 [525, 548] | 1,530 [1,524, 1,703] | 2.91 [2.89, 3.11] | disjoint | 18,799 [18,591, 19,071] | 19,279 [19,039, 19,519] | 1.02 [1.01, 1.04] | overlap | read OVER, insert within | 13.4 [13.0, 16.0] | 119.3 [115.7, 122.5] | 120.50 [116.65, 122.95] |

### On the node

How long the cell's gets and inserts waited on the node itself, from their frame's arrival to their answer's write, by the node's own query counters (item 391), beside the cell's own p99 at the client. A rise at the client the node's wait does not show was spent outside the node's threads: in its kernel, on the wire, or at the client.

| Share | Node's get p99 before, µs | During, µs | Client's read p99 before, µs | During, µs | Node's insert p99 before, µs | During, µs |
| --- | --- | --- | --- | --- | --- | --- |
| the control | 276 [272, 276] | 271 [270, 272] | 468 [466, 477] | 465 [460, 469] | 19,246 [19,212, 19,647] | 19,438 [19,202, 19,514] |
| none: null,stepstrace=1 | 320 [316, 331] | 506 [462, 554] | 534 [530, 552] | 4,243 [3,811, 4,299] | 19,357 [19,280, 19,534] | 19,639 [19,404, 19,646] |
| p25: 25%,stepstrace=1 | 317 [315, 327] | 401 [383, 405] | 528 [525, 548] | 1,530 [1,524, 1,703] | 19,231 [19,097, 19,388] | 19,539 [19,422, 19,632] |

## A paced scan's long encode steps (O180)

Each arm is the cell beside a scan of its resident rows, on a node made fresh and loaded, read over the scan's own seconds from the node's own figures; each figure is its median over the rounds and its range. A step past 100 µs on its own cpu passed it by its work, by the interrupts its cpu took (titan has no irq time accounting), or by what the kernel did for it inside, a page fault or a system call. A long step is one past 100 µs by the wall. `vs p25` is whether an arm's range is disjoint from p25's.

| Arm | Scan, s | Encode steps | Rows a step | Past 100 µs by the wall, a 10,000 | On their own cpu, a 10,000 | vs p25 | Of them faulted, a 10,000 | Long steps switched off their cpu, a 10,000 | A long step's rows | Its own cpu a row, µs | Every step's own cpu a row, µs | Each shard's, on their own cpu, a 10,000 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| none: null | 9.1 [9.0, 9.1] | 51,596 [47,877, 53,709] | 18.8 [18.6, 19.3] | 47.5 [46.9, 50.3] | 25.6 [22.9, 26.3] | disjoint | 0.2 [0.2, 0.2] | 25.7 [24.4, 26.7] | 11.0 [11.0, 11.3] | 11.86 [11.58, 12.26] | 1.17 [1.13, 1.18] | 25 / 25 / 23 / 29 / 26 |
| p25: 25% | 33.3 [33.3, 33.3] | 52,091 [50,197, 55,853] | 18.7 [17.9, 19.8] | 80.1 [68.6, 82.3] | 49.1 [40.3, 51.6] | - | 2.0 [1.9, 2.6] | 28.9 [27.8, 30.3] | 10.7 [10.7, 10.8] | 12.28 [11.60, 12.39] | 1.19 [1.13, 1.25] | 60 / 35 / 37 / 37 / 57 |

### What the kernel did inside each long step

Every step of a shard past 100 µs by the wall, as a trace of titan timed it between its clock's two reads of its thread's cpu (`o180-steps.bt`), over the scan's seconds. Its wall is split into its time off its cpu, its cpu's interrupts (device interrupts, the timer and IPIs) and softirqs, its page faults and its system calls, and what is left, its work. A step is counted under the part that took the most of it, summed over the rounds; each median is a round's over its long steps, then the median of the rounds'. A step's gap is the time its thread spent since its last step or poll closed.

| Arm | Steps traced | Past 100 µs | Its wall's median, µs | Held by off cpu | Held by interrupts | Held by softirqs | Held by faults | Held by system calls | Held by its work | Median µs: off cpu, interrupts, softirqs, faults, system calls, its work | IPIs inside them | Past 100 µs a 10,000, by gap: under 100 µs, to 10 ms, 10 ms or more |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| none: null | 127,311 | 782 | 146 | 150 (19%) | 0 (0%) | 5 (1%) | 0 (0%) | 4 (1%) | 623 (80%) | 0, 3, 0, 0, 0, 94 | 751 | 59.6 of 126,181; 151.5 of 1,254; 0.0 of 0 |
| p25: 25% | 154,803 | 1,192 | 163 | 211 (18%) | 0 (0%) | 214 (18%) | 12 (1%) | 146 (12%) | 609 (51%) | 0, 2, 0, 0, 0, 76 | 977 | 77.4 of 153,604; 195.3 of 1,229; 0.0 of 0 |

| Arm | Long steps' top softirq (2 NET_TX, 3 NET_RX, 1 TIMER, 8 HRTIMER, 6 TASKLET, 9 RCU) | Their longest system call, by number | Shootdowns sent over the trace, by thread |
| --- | --- | --- | --- |
| none: null | 3: 160, 1: 62, 2: 13, 9: 7 | 28: 14 | kubelet: 28,386, etcd: 16,351, kworker/u32:5: 2,708, kworker/u32:7: 2,044, kworker/u32:3: 2,020 |
| p25: 25% | 8: 267, 1: 58, 3: 29, 9: 26, 2: 11 | 28: 168 | kubelet: 32,071, etcd: 17,508, kworker/u32:12: 4,183, kworker/u32:13: 2,976, kworker/u32:0: 2,601 |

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
| r1-pace-ctl | 3,136 / 3,144 / 3,177 | 466 / 469 / 454 | 19,295 / 18,719 / 18,623 | - | - | - | - | 0 |
| r1-pace-none | 3,164 / 2,750 / 3,123 | 530 / 4,243 / 590 | 18,847 / 19,983 / 19,279 | 9.1 | 1,000,000 | yes | 0 | 0 |
| r1-pace-p25 | 3,155 / 3,045 / 3,131 | 528 / 1,524 / 595 | 18,591 / 19,279 / 19,103 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r2-pace-ctl | 3,165 / 3,160 / 3,117 | 477 / 460 / 468 | 18,863 / 19,055 / 19,231 | - | - | - | - | 0 |
| r2-pace-none | 3,146 / 2,800 / 3,126 | 534 / 3,811 / 611 | 18,911 / 19,791 / 19,343 | 9.1 | 1,000,000 | yes | 0 | 0 |
| r2-pace-p25 | 3,137 / 3,067 / 3,144 | 525 / 1,530 / 571 | 19,071 / 19,519 / 19,119 | 33.3 | 1,000,000 | yes | 0 | 0 |
| r3-pace-ctl | 3,168 / 3,138 / 3,148 | 468 / 465 / 449 | 18,591 / 19,023 / 18,639 | - | - | - | - | 0 |
| r3-pace-none | 3,115 / 2,709 / 3,088 | 552 / 4,299 / 543 | 19,055 / 19,999 / 18,991 | 9.0 | 1,000,000 | yes | 0 | 0 |
| r3-pace-p25 | 3,149 / 3,037 / 3,132 | 548 / 1,703 / 570 | 18,799 / 19,039 / 19,151 | 33.3 | 1,000,000 | yes | 0 | 0 |
