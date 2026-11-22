# Item 434's trace on europa

## Long polls and long stretches a second of their own cpu

Over each run's measured window, from the driver's own figures: the index's commit and merge polls past 100 µs, and each control's stretches past 100 µs, a second of each's own cpu.

| Tracer | Side or pin | Runs | Index polls past 100 µs | a cpu-second | ALU control past | a cpu-second | Memory control past | a cpu-second | Memory control's mean stretch, µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| events | off | 3 | 0 | nan | 2 | 0.35 | 36 | 5.91 | 21.6 |
| events | on | 3 | 3 | 0.97 | 2 | 0.35 | 33 | 5.46 | 21.5 |
| none | off | 2 | 0 | nan | 0 | 0.00 | 18 | 4.46 | 20.8 |
| none | on | 2 | 2 | 1.05 | 2 | 0.53 | 17 | 4.17 | 21.0 |
| probes | off | 3 | 0 | nan | 1 | 0.18 | 33 | 5.29 | 21.6 |
| probes | on | 3 | 2 | 0.67 | 1 | 0.18 | 33 | 5.33 | 21.4 |
| samples | off | 2 | 0 | nan | 3 | 0.76 | 13 | 3.11 | 21.4 |
| samples | on | 2 | 7 | 3.49 | 0 | 0.00 | 25 | 6.01 | 21.6 |

## What each long window met, in the runs traced for events

Each window is an index poll's longest gap between two reads of its step's clock (its work taken as 5 µs), or a control's long stretch (its work its kind's mean). An event covers it where it overlaps at least 50% of what the window took past its work. Windows before the tracer began are left out.

| Side | Window | Windows | Verdict |
| --- | --- | ---: | --- |
| off | alu | 4 | uncovered, inside a syscall of its own 2; uncovered, a switch inside it 2 |
| off | mem | 42 | uncovered 25; uncovered, a switch inside it 9; uncovered, inside a syscall of its own 6; event: taskwork 2 |
| on | alu | 2 | event: taskwork 1; event: local_timer 1 |
| on | index | 4 | uncovered 4 |
| on | mem | 40 | uncovered 21; uncovered, a switch inside it 11; uncovered, inside a syscall of its own 6; event: soft 1 1; event: call_function 1 |

Events the tracer lost: 0.

## The events overlapping the long windows most

| Side | Window | Event | Overlaps | Most overlapped, µs | Longest, µs |
| --- | --- | --- | ---: | ---: | ---: |
| off | alu | sys | 10 | 121.6 | 3148564.5 |
| off | mem | sys | 28 | 130.2 | 1583419.3 |
| off | mem | taskwork | 1 | 95.2 | 95.2 |
| off | mem | uringwork | 1 | 94.1 | 94.1 |
| on | alu | local_timer | 1 | 89.5 | 89.5 |
| on | alu | hrtimer | 1 | 86.3 | 86.3 |
| on | alu | taskwork | 1 | 84.1 | 84.1 |
| on | mem | sys | 27 | 140.6 | 1577151.0 |
| on | mem | soft 1 | 1 | 101.6 | 101.6 |
| on | mem | timer | 1 | 94.0 | 94.0 |
| on | mem | call_function | 1 | 82.9 | 82.9 |

## What the probes met beside each long window, in the probes runs

A memory probe chases dependent loads through 64 MiB on a spare cpu of each CCD, and a register probe multiplies beside it, each timed continuously; a probe stalled with a window where it kept a gap overlapping it.

| Side | Window | Windows | Probes |
| --- | --- | ---: | --- |
| off | alu | 1 | both CCDs' memory probes stalled 1 |
| off | mem | 40 | both CCDs' memory probes stalled 40 |
| on | alu | 1 | both CCDs' memory probes stalled 1 |
| on | index | 5 | both CCDs' memory probes stalled 5 |
| on | mem | 42 | both CCDs' memory probes stalled 41; no probe stalled 1 |

## The probes' own gaps

| Run | Probe | Seconds | Gaps past its bound | a second | past 50 µs | past 100 µs | Longest, µs | With the other CCD's memory probe |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| r10-off-probes | alu on 10 | 43 | 25 | 0.59 | 2 | 1 | 349 | - |
| r10-off-probes | alu on 7 | 43 | 8 | 0.19 | 1 | 0 | 85 | - |
| r10-off-probes | mem on 6 | 42 | 349 | 8.24 | 296 | 34 | 252 | 287 |
| r10-off-probes | mem on 9 | 42 | 387 | 9.13 | 317 | 40 | 291 | 291 |
| r10-on-probes | alu on 10 | 42 | 38 | 0.90 | 0 | 0 | 43 | - |
| r10-on-probes | alu on 7 | 42 | 2 | 0.05 | 0 | 0 | 29 | - |
| r10-on-probes | mem on 6 | 42 | 312 | 7.38 | 294 | 26 | 215 | 287 |
| r10-on-probes | mem on 9 | 42 | 447 | 10.57 | 325 | 45 | 219 | 287 |
| r2-off-probes | alu on 10 | 42 | 47 | 1.11 | 2 | 0 | 88 | - |
| r2-off-probes | alu on 7 | 42 | 5 | 0.12 | 1 | 0 | 88 | - |
| r2-off-probes | mem on 6 | 42 | 299 | 7.07 | 283 | 17 | 309 | 268 |
| r2-off-probes | mem on 9 | 42 | 399 | 9.42 | 296 | 22 | 351 | 268 |
| r2-on-probes | alu on 10 | 42 | 73 | 1.72 | 7 | 0 | 69 | - |
| r2-on-probes | alu on 7 | 42 | 4 | 0.09 | 0 | 0 | 22 | - |
| r2-on-probes | mem on 6 | 42 | 210 | 4.97 | 204 | 12 | 944 | 196 |
| r2-on-probes | mem on 9 | 42 | 247 | 5.84 | 216 | 17 | 1385 | 196 |
| r6-off-probes | alu on 10 | 42 | 21 | 0.49 | 0 | 0 | 34 | - |
| r6-off-probes | alu on 7 | 42 | 30 | 0.71 | 4 | 0 | 92 | - |
| r6-off-probes | mem on 6 | 42 | 320 | 7.57 | 298 | 35 | 206 | 279 |
| r6-off-probes | mem on 9 | 42 | 400 | 9.46 | 321 | 46 | 205 | 283 |
| r6-on-probes | alu on 10 | 42 | 31 | 0.73 | 2 | 0 | 69 | - |
| r6-on-probes | alu on 7 | 42 | 1 | 0.02 | 0 | 0 | 30 | - |
| r6-on-probes | mem on 6 | 42 | 348 | 8.24 | 274 | 40 | 433 | 280 |
| r6-on-probes | mem on 9 | 42 | 407 | 9.63 | 310 | 52 | 467 | 283 |

## Timer samples inside the long windows

| Side | Window | In the kernel | In user code | User code's functions, most sampled first |
| --- | --- | ---: | ---: | --- |
| off | alu | 0 | 4 | <glommio::task::raw::RawTask<shoal_core::server::spike::control::{closure#0}, () 3; [vdso] 1 |
| off | mem | 1 | 25 | <glommio::task::raw::RawTask<shoal_core::server::spike::mem_control::{closure#0} 25 |
| on | alu | 0 | 2 | [vdso] 1; <glommio::task::raw::RawTask<shoal_core::server::spike::control::{closure#0}, () 1 |
| on | index | 0 | 8 | libc.so.6 3; <shoal_core::server::tables::storage::fs::order_index::key::OrderValue>::as_entr 1; <shoal_core::server::spike::Polled<<shoal_core::server::tables::storage::fs::ord 1; <shoal_core::server::tables::storage::fs::order_index::OrderIndex>::merge_due::{ 1; shoal_core::server::tables::storage::fs::order_index::filter::key_hash 1; <shoal_core::server::tables::storage::fs::order_index::run::RunWriter>::try_push 1 |
| on | mem | 0 | 34 | <glommio::task::raw::RawTask<shoal_core::server::spike::mem_control::{closure#0} 34 |

## The APU's clocks each second

| Run | Readings | Changes of the memory or SoC clock | Memory clock | SoC clock |
| --- | ---: | ---: | --- | --- |
| r1-off-events | 42 | 1 | 2600Mhz 40, 1600Mhz 2 | 1200Mhz 40, 400Mhz 2 |
| r1-on-events | 42 | 1 | 2600Mhz 40, 1600Mhz 2 | 1200Mhz 40, 400Mhz 2 |
| r10-off-probes | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |
| r10-on-probes | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |
| r2-off-probes | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |
| r2-on-probes | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |
| r5-off-events | 42 | 1 | 2600Mhz 40, 1600Mhz 2 | 1200Mhz 40, 400Mhz 2 |
| r5-on-events | 42 | 1 | 2600Mhz 40, 1600Mhz 2 | 1200Mhz 40, 400Mhz 2 |
| r6-off-probes | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |
| r6-on-probes | 43 | 0 | 2600Mhz 43 | 1200Mhz 43 |
| r9-off-events | 42 | 1 | 2600Mhz 40, 1600Mhz 2 | 1200Mhz 40, 400Mhz 2 |
| r9-on-events | 42 | 1 | 2600Mhz 40, 1600Mhz 2 | 1200Mhz 40, 400Mhz 2 |

## SMIs

- r1-off-events: 0 SMIs counted on the shards' cpus, in 0 cpu-seconds
- r1-on-events: 0 SMIs counted on the shards' cpus, in 0 cpu-seconds
- r5-off-events: 0 SMIs counted on the shards' cpus, in 0 cpu-seconds
- r5-on-events: 0 SMIs counted on the shards' cpus, in 0 cpu-seconds
- r9-off-events: 0 SMIs counted on the shards' cpus, in 0 cpu-seconds
- r9-on-events: 0 SMIs counted on the shards' cpus, in 0 cpu-seconds

## The index's long polls' gaps by phase

24 long polls over every run; their longest gap 91 µs at the median, 147 at most; by the phase the gap ended in: 4: 18, 5: 6
