# Item 434's trace on europa

## Long polls and long stretches a second of their own cpu

Over each run's measured window, from the driver's own figures: the index's commit and merge polls past 100 µs, and each control's stretches past 100 µs, a second of each's own cpu.

| Tracer | Side or pin | Runs | Index polls past 100 µs | a cpu-second | ALU control past | a cpu-second | Memory control past | a cpu-second | Memory control's mean stretch, µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| probes | pin latency | 6 | 20 | 3.23 | 7 | 0.62 | 84 | 6.75 | 21.6 |
| probes | pin none | 6 | 18 | 2.78 | 7 | 0.62 | 97 | 7.84 | 21.5 |

## What each long window met, in the runs traced for events

Each window is an index poll's longest gap between two reads of its step's clock (its work taken as 5 µs), or a control's long stretch (its work its kind's mean). An event covers it where it overlaps at least 50% of what the window took past its work. Windows before the tracer began are left out.

| Side | Window | Windows | Verdict |
| --- | --- | ---: | --- |

Events the tracer lost: 0.

## The events overlapping the long windows most

| Side | Window | Event | Overlaps | Most overlapped, µs | Longest, µs |
| --- | --- | --- | ---: | ---: | ---: |

## What the probes met beside each long window, in the probes runs

A memory probe chases dependent loads through 64 MiB on a spare cpu of each CCD, and a register probe multiplies beside it, each timed continuously; a probe stalled with a window where it kept a gap overlapping it.

| Side | Window | Windows | Probes |
| --- | --- | ---: | --- |
| pin latency | alu | 8 | both CCDs' memory probes stalled 8 |
| pin latency | index | 25 | both CCDs' memory probes stalled 25 |
| pin latency | mem | 98 | both CCDs' memory probes stalled 97; no probe stalled 1 |
| pin none | alu | 8 | both CCDs' memory probes stalled 8 |
| pin none | index | 24 | both CCDs' memory probes stalled 24 |
| pin none | mem | 124 | both CCDs' memory probes stalled 124 |

## The probes' own gaps

| Run | Probe | Seconds | Gaps past its bound | a second | past 50 µs | past 100 µs | Longest, µs | With the other CCD's memory probe |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| r1-pin-latency | alu on 10 | 42 | 23 | 0.54 | 0 | 0 | 29 | - |
| r1-pin-latency | alu on 7 | 42 | 1 | 0.02 | 0 | 0 | 25 | - |
| r1-pin-latency | mem on 6 | 42 | 287 | 6.81 | 279 | 8 | 188 | 277 |
| r1-pin-latency | mem on 9 | 42 | 339 | 8.04 | 286 | 5 | 150 | 277 |
| r1-pin-none | alu on 10 | 42 | 25 | 0.59 | 1 | 0 | 91 | - |
| r1-pin-none | alu on 7 | 42 | 0 | 0.00 | 0 | 0 | 17 | - |
| r1-pin-none | mem on 6 | 42 | 490 | 11.61 | 400 | 121 | 392 | 318 |
| r1-pin-none | mem on 9 | 42 | 614 | 14.53 | 505 | 191 | 378 | 322 |
| r2-pin-latency | alu on 10 | 42 | 29 | 0.68 | 4 | 0 | 85 | - |
| r2-pin-latency | alu on 7 | 42 | 4 | 0.09 | 4 | 1 | 121 | - |
| r2-pin-latency | mem on 6 | 42 | 520 | 12.33 | 457 | 157 | 1193 | 349 |
| r2-pin-latency | mem on 9 | 42 | 637 | 15.09 | 511 | 189 | 2025 | 356 |
| r2-pin-none | alu on 10 | 42 | 26 | 0.61 | 0 | 0 | 42 | - |
| r2-pin-none | alu on 7 | 42 | 0 | 0.00 | 0 | 0 | 20 | - |
| r2-pin-none | mem on 6 | 42 | 466 | 11.04 | 393 | 101 | 462 | 306 |
| r2-pin-none | mem on 9 | 42 | 544 | 12.87 | 451 | 117 | 442 | 308 |
| r3-pin-latency | alu on 10 | 42 | 21 | 0.50 | 0 | 0 | 49 | - |
| r3-pin-latency | alu on 7 | 42 | 0 | 0.00 | 0 | 0 | 14 | - |
| r3-pin-latency | mem on 6 | 42 | 510 | 12.09 | 450 | 136 | 310 | 326 |
| r3-pin-latency | mem on 9 | 42 | 539 | 12.77 | 448 | 129 | 344 | 323 |
| r3-pin-none | alu on 10 | 42 | 24 | 0.57 | 0 | 0 | 36 | - |
| r3-pin-none | alu on 7 | 42 | 18 | 0.42 | 4 | 0 | 66 | - |
| r3-pin-none | mem on 6 | 42 | 527 | 12.47 | 464 | 138 | 1063 | 358 |
| r3-pin-none | mem on 9 | 42 | 608 | 14.37 | 502 | 153 | 489 | 361 |
| r4-pin-latency | alu on 10 | 42 | 69 | 1.63 | 8 | 2 | 147 | - |
| r4-pin-latency | alu on 7 | 42 | 7 | 0.17 | 4 | 1 | 162 | - |
| r4-pin-latency | mem on 6 | 42 | 446 | 10.57 | 381 | 131 | 387 | 285 |
| r4-pin-latency | mem on 9 | 42 | 537 | 12.72 | 460 | 178 | 398 | 288 |
| r4-pin-none | alu on 10 | 42 | 42 | 0.99 | 1 | 0 | 79 | - |
| r4-pin-none | alu on 7 | 42 | 3 | 0.07 | 1 | 0 | 91 | - |
| r4-pin-none | mem on 6 | 42 | 450 | 10.66 | 398 | 90 | 344 | 331 |
| r4-pin-none | mem on 9 | 42 | 734 | 17.38 | 571 | 207 | 510 | 335 |
| r5-pin-latency | alu on 10 | 42 | 30 | 0.71 | 1 | 0 | 87 | - |
| r5-pin-latency | alu on 7 | 42 | 1 | 0.02 | 1 | 0 | 87 | - |
| r5-pin-latency | mem on 6 | 42 | 439 | 10.38 | 395 | 99 | 1510 | 322 |
| r5-pin-latency | mem on 9 | 42 | 600 | 14.18 | 432 | 116 | 382 | 327 |
| r5-pin-none | alu on 10 | 42 | 52 | 1.23 | 3 | 0 | 90 | - |
| r5-pin-none | alu on 7 | 42 | 6 | 0.14 | 4 | 3 | 252 | - |
| r5-pin-none | mem on 6 | 42 | 450 | 10.65 | 395 | 116 | 284 | 313 |
| r5-pin-none | mem on 9 | 42 | 567 | 13.41 | 486 | 154 | 568 | 320 |
| r6-pin-latency | alu on 10 | 42 | 26 | 0.61 | 3 | 1 | 173 | - |
| r6-pin-latency | alu on 7 | 42 | 6 | 0.14 | 2 | 0 | 98 | - |
| r6-pin-latency | mem on 6 | 42 | 364 | 8.62 | 335 | 57 | 267 | 295 |
| r6-pin-latency | mem on 9 | 42 | 572 | 13.54 | 446 | 113 | 1184 | 297 |
| r6-pin-none | alu on 10 | 42 | 46 | 1.08 | 5 | 2 | 164 | - |
| r6-pin-none | alu on 7 | 42 | 2 | 0.05 | 2 | 0 | 96 | - |
| r6-pin-none | mem on 6 | 42 | 461 | 10.92 | 398 | 80 | 532 | 325 |
| r6-pin-none | mem on 9 | 42 | 493 | 11.67 | 450 | 127 | 237 | 324 |

## Timer samples inside the long windows

| Side | Window | In the kernel | In user code | User code's functions, most sampled first |
| --- | --- | ---: | ---: | --- |

## The APU's clocks each second

| Run | Readings | Changes of the memory or SoC clock | Memory clock | SoC clock |
| --- | ---: | ---: | --- | --- |
| r1-pin-latency | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |
| r1-pin-none | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |
| r2-pin-latency | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |
| r2-pin-none | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |
| r3-pin-latency | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |
| r3-pin-none | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |
| r4-pin-latency | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |
| r4-pin-none | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |
| r5-pin-latency | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |
| r5-pin-none | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |
| r6-pin-latency | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |
| r6-pin-none | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |

## SMIs


## The index's long polls' gaps by phase

49 long polls over every run; their longest gap 93 µs at the median, 129 at most; by the phase the gap ended in: 4: 35, 5: 10, 8: 1, 10: 3
