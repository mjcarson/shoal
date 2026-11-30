# M24's exit: 4 rounds, 20 arms

Loads: 100,000 cell rows in 3.6 [2.8, 4.0] s, 1,000,000 tagged rows in 37.4 [32.8, 39.0] s.

Scans that handed out every row once: 0 of 0.
Cell operations answered with an error: none.

## The share's sweep

Each share's node was made fresh and loaded, and the cell ran beside a scan of its resident rows in rows; the control is the cell alone on a node made fresh and loaded. W7's budget is `max(1.10 x before, before + 0.1 ms)`, judged at the medians, and a ratio is the scan's only where its range is disjoint from the control's.

| Share | Scan, s | MiB/s of bodies | titan sent MiB/s | Read p99 before, µs | During, µs | Read ratio | vs control | Insert p99 before, µs | During, µs | Insert ratio | vs control | Budget | titan resent /s | Steps past 100 µs, a 10,000 | Shards waiting to run, ms/s |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control | - | - | 2.1 [2.1, 2.1] | 462 [456, 471] | 460 [456, 468] | 0.99 [0.97, 1.03] | - | 18,863 [18,623, 19,007] | 19,031 [18,639, 19,247] | 1.00 [1.00, 1.02] | - | read within, insert within | 14.5 [12.2, 15.0] | - | 99.51 [98.87, 100.71] |
| kernel: cell,rto=0ms | - | - | 2.1 [2.1, 2.1] | 472 [455, 478] | 460 [454, 463] | 0.97 [0.96, 1.02] | overlap | 18,751 [18,431, 19,311] | 18,727 [18,607, 19,071] | 1.00 [0.99, 1.01] | overlap | read within, insert within | 0.0 [0.0, 0.0] | - | 100.93 [100.07, 101.77] |
| quick: cell,quickack=1 | - | - | 2.1 [2.1, 2.1] | 465 [462, 468] | 463 [457, 465] | 1.00 [0.98, 1.00] | overlap | 18,839 [18,783, 18,911] | 18,791 [18,655, 18,943] | 1.00 [0.99, 1.00] | overlap | read within, insert within | 0.0 [0.0, 0.0] | - | 100.21 [98.55, 101.01] |
| rto20: cell,rto=20ms | - | - | 2.1 [2.0, 2.1] | 470 [462, 482] | 460 [456, 478] | 0.99 [0.96, 0.99] | overlap | 18,879 [18,799, 19,023] | 18,863 [18,479, 19,263] | 1.00 [0.97, 1.01] | overlap | read within, insert within | 0.1 [0.0, 0.2] | - | 99.40 [98.53, 100.79] |
| rto50: cell,rto=50ms | - | - | 2.1 [2.0, 2.1] | 468 [466, 477] | 462 [451, 468] | 0.98 [0.96, 1.00] | overlap | 18,975 [18,367, 19,183] | 18,895 [18,735, 19,055] | 1.00 [0.99, 1.02] | overlap | read within, insert within | 0.0 [0.0, 0.0] | - | 99.55 [98.85, 99.59] |

### On the node

How long the cell's gets and inserts waited on the node itself, from their frame's arrival to their answer's write, by the node's own query counters (item 391), beside the cell's own p99 at the client. A rise at the client the node's wait does not show was spent outside the node's threads: in its kernel, on the wire, or at the client.

| Share | Node's get p99 before, µs | During, µs | Client's read p99 before, µs | During, µs | Node's insert p99 before, µs | During, µs |
| --- | --- | --- | --- | --- | --- | --- |
| the control | 266 [261, 276] | 267 [263, 269] | 462 [456, 471] | 460 [456, 468] | 19,315 [19,104, 19,445] | 19,418 [19,036, 19,591] |
| kernel: cell,rto=0ms | 275 [260, 283] | 264 [261, 267] | 472 [455, 478] | 460 [454, 463] | 19,186 [18,917, 19,511] | 19,151 [19,055, 19,463] |
| quick: cell,quickack=1 | 265 [261, 267] | 268 [263, 269] | 465 [462, 468] | 463 [457, 465] | 19,341 [19,313, 19,409] | 19,311 [19,196, 19,402] |
| rto20: cell,rto=20ms | 271 [268, 280] | 266 [260, 271] | 470 [462, 482] | 460 [456, 478] | 19,422 [19,250, 19,452] | 19,247 [19,047, 19,548] |
| rto50: cell,rto=50ms | 275 [270, 280] | 265 [257, 268] | 468 [466, 477] | 462 [451, 468] | 19,410 [19,006, 19,630] | 19,344 [19,136, 19,561] |

## The client's minimum retransmission timeout (O178)

Each arm is the cell alone on a node made fresh and loaded, read over its middle window; each figure is its median over the rounds and its range. The control holds a client's connection at the node's default minimum, 5 ms. A probe of an answer that was not lost comes back as a duplicate the client DSACKs. `rto` and `ato` are the median of every connection's as `ss` read them every fifth second: the node's ends' retransmission timeout, which says the floor took, and the client's ends' delayed-acknowledgement timeout. `vs control` is whether an arm's range is disjoint from the control's.

| Arm | titan rto, ms | europa ato, ms | titan loss probes /s | titan DSACKs in /s | europa DSACKs sent /s | titan resent /s | titan segments in /s | Ops /s | Read p99, µs | vs control | Insert p99, µs | vs control |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the control: 5 ms | 10.8 [10.0, 11.0] | 40.0 [40.0, 40.0] | 14.54 [12.17, 15.01] | 14.54 [12.17, 15.01] | 14.98 [12.91, 15.38] | 14.55 [12.19, 15.01] | 4,104 [4,061, 4,124] | 3,183 [3,149, 3,201] | 460 [456, 468] | - | 19,031 [18,639, 19,247] | - |
| rto20: rto=20ms | 24.0 [23.0, 24.0] | 40.0 [40.0, 40.0] | 0.06 [0.00, 0.16] | 0.06 [0.00, 0.16] | 0.06 [0.01, 1.80] | 0.07 [0.00, 0.18] | 4,096 [4,040, 4,112] | 3,189 [3,144, 3,201] | 460 [456, 478] | overlap | 18,863 [18,479, 19,263] | overlap |
| rto50: rto=50ms | 54.0 [54.0, 54.0] | 40.0 [40.0, 40.0] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.12 [0.00, 1.35] | 0.02 [0.00, 0.02] | 4,074 [4,017, 4,109] | 3,172 [3,124, 3,201] | 462 [451, 468] | overlap | 18,895 [18,735, 19,055] | overlap |
| kernel: rto=0ms | 204.0 [203.0, 204.0] | 40.0 [40.0, 40.0] | 0.00 [0.00, 0.00] | 0.00 [0.00, 0.00] | 0.00 [0.00, 1.17] | 0.01 [0.00, 0.01] | 4,093 [4,057, 4,120] | 3,185 [3,160, 3,211] | 460 [454, 463] | overlap | 18,727 [18,607, 19,071] | overlap |
| quick: quickack=1 | 6.0 [6.0, 6.0] | 40.0 [40.0, 40.0] | 0.00 [0.00, 0.01] | 0.00 [0.00, 0.00] | 0.11 [0.00, 0.33] | 0.03 [0.01, 0.05] | 6,510 [6,502, 6,526] | 3,178 [3,174, 3,187] | 463 [457, 465] | overlap | 18,791 [18,655, 18,943] | overlap |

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
| r1-pace-ctl | 3,192 / 3,201 / 3,220 | 467 / 461 / 452 | 18,623 / 18,639 / 18,191 | - | - | - | - | 0 |
| r1-pace-kernel | 3,161 / 3,160 / 3,161 | 478 / 462 / 458 | 18,959 / 18,847 / 18,575 | - | - | - | - | 0 |
| r1-pace-quick | 3,175 / 3,174 / 3,180 | 465 / 463 / 457 | 18,863 / 18,783 / 18,431 | - | - | - | - | 0 |
| r1-pace-rto20 | 3,153 / 3,144 / 3,144 | 482 / 478 / 470 | 19,023 / 19,263 / 19,327 | - | - | - | - | 0 |
| r1-pace-rto50 | 3,115 / 3,124 / 3,162 | 466 / 468 / 464 | 19,183 / 19,039 / 18,847 | - | - | - | - | 0 |
| r2-pace-ctl | 3,169 / 3,168 / 3,201 | 456 / 468 / 472 | 19,007 / 19,135 / 18,543 | - | - | - | - | 0 |
| r2-pace-kernel | 3,197 / 3,206 / 3,187 | 455 / 463 / 457 | 18,543 / 18,607 / 18,351 | - | - | - | - | 0 |
| r2-pace-quick | 3,172 / 3,187 / 3,175 | 468 / 457 / 450 | 18,783 / 18,655 / 19,135 | - | - | - | - | 0 |
| r2-pace-rto20 | 3,170 / 3,180 / 3,182 | 467 / 462 / 476 | 18,799 / 19,055 / 18,223 | - | - | - | - | 0 |
| r2-pace-rto50 | 3,143 / 3,179 / 3,142 | 468 / 451 / 440 | 19,103 / 19,055 / 18,799 | - | - | - | - | 0 |
| r3-pace-ctl | 3,161 / 3,149 / 3,194 | 457 / 456 / 446 | 18,831 / 19,247 / 18,607 | - | - | - | - | 0 |
| r3-pace-kernel | 3,153 / 3,164 / 3,144 | 472 / 454 / 449 | 19,311 / 19,071 / 18,719 | - | - | - | - | 0 |
| r3-pace-quick | 3,172 / 3,176 / 3,218 | 465 / 465 / 444 | 18,815 / 18,799 / 18,383 | - | - | - | - | 0 |
| r3-pace-rto20 | 3,181 / 3,198 / 3,183 | 473 / 456 / 445 | 18,799 / 18,671 / 18,351 | - | - | - | - | 0 |
| r3-pace-rto50 | 3,176 / 3,201 / 3,183 | 477 / 464 / 447 | 18,847 / 18,735 / 18,463 | - | - | - | - | 0 |
| r4-pace-ctl | 3,174 / 3,198 / 3,171 | 471 / 458 / 437 | 18,895 / 18,927 / 18,783 | - | - | - | - | 0 |
| r4-pace-kernel | 3,209 / 3,211 / 3,257 | 473 / 458 / 438 | 18,431 / 18,607 / 17,711 | - | - | - | - | 0 |
| r4-pace-quick | 3,158 / 3,181 / 3,141 | 462 / 463 / 463 | 18,911 / 18,943 / 18,623 | - | - | - | - | 0 |
| r4-pace-rto20 | 3,162 / 3,201 / 3,217 | 462 / 458 / 434 | 18,959 / 18,479 / 18,191 | - | - | - | - | 0 |
| r4-pace-rto50 | 3,193 / 3,166 / 3,167 | 467 / 461 / 468 | 18,367 / 18,751 / 18,463 | - | - | - | - | 0 |
