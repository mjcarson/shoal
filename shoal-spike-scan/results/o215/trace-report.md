# O215's attribution: traced

`TRACE=1 SIDES=on DEPTHS=256 ROUNDS=8 NAME=traced sh shoal-spike-scan/results/o215/inproc.sh` at `d244f07a`, read by
`python3 -I shoal-spike-scan/results/o215/trace-report.py <inproc> traced`. The data is
`../shoal-benchmarks/shoal-spike-scan/results/o215/inproc/traced.jsonl` and `traced.trace`.

8 runs, 464 P lines.

## The runs

| Side | Depth | Round | Merge polls past 1 ms | Kept whole, a merge's | Joined | Dropped | Every job's kept, joined | Huge-page faults | Compactions | Reclaims | Collections |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| on | 256 | 1 | 163 | 163 | 163 | 0 | 163, 163 | 2000 | 2408 | 786 | 58 |
| on | 256 | 2 | 22 | 22 | 22 | 0 | 22, 22 | 174 | 197 | 67 | 61 |
| on | 256 | 3 | 24 | 24 | 24 | 0 | 24, 24 | 176 | 61 | 21 | 61 |
| on | 256 | 4 | 14 | 14 | 14 | 0 | 14, 14 | 177 | 110 | 38 | 61 |
| on | 256 | 5 | 33 | 33 | 33 | 0 | 33, 33 | 264 | 465 | 158 | 66 |
| on | 256 | 6 | 7 | 7 | 7 | 0 | 7, 7 | 136 | 0 | 0 | 65 |
| on | 256 | 7 | 7 | 7 | 7 | 0 | 7, 7 | 158 | 0 | 0 | 58 |
| on | 256 | 8 | 8 | 8 | 8 | 0 | 8, 8 | 157 | 0 | 0 | 58 |

## What held a merge's polls past 1 ms: round 1, the session's first

163 joined polls over 1 run(s).

| Cause | Polls | A run | Longest cpu, µs | Its share of their cpu |
| --- | ---: | ---: | ---: | ---: |
| huge-page faults | 155 | 155 | 57,821 | 100% |
| collection | 6 | 6 | 1,466 | 86% |
| own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905 | 2 | 2 | 1,465 | 79% |

Their cpu summed, by share (µs):

| huge-page faults | other faults | madvise and munmap | other system calls | interrupts | softirqs | collection | own work | cpu |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,421,495 | 12,677 | 473 | 33 | 29,281 | 1,280 | 6,489 | 15,348 | 1,429,840 |

By phase (a poll counted under each phase it ran in):

| Phase | Polls | Kernel's or collection's | Own work | Compaction, µs | Reclaim, µs | Top softirq |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| read | 102 | 102 | 0 | 888,050 | 69,983 | TIMER 41, RCU 16 |
| load | 44 | 44 | 0 | 208,046 | 179,174 | TIMER 15, SCHED 6 |
| write | 5 | 5 | 0 | 16,598 | 12,927 | TIMER 1, SCHED 1 |
| settle | 5 | 5 | 0 | 15 | 6,436 | - |
| apply | 4 | 2 | 2 | 3 | 648 | TIMER 1 |
| sort | 3 | 3 | 0 | 8,366 | 1,232 | - |

## What held a merge's polls past 1 ms: every other run

115 joined polls over 7 run(s).

| Cause | Polls | A run | Longest cpu, µs | Its share of their cpu |
| --- | ---: | ---: | ---: | ---: |
| huge-page faults | 58 | 8.29 | 137,031 | 100% |
| collection | 30 | 4.29 | 1,648 | 91% |
| own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905 | 27 | 3.86 | 10,226 | 68% |

Their cpu summed, by share (µs):

| huge-page faults | other faults | madvise and munmap | other system calls | interrupts | softirqs | collection | own work | cpu |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 800,550 | 11,792 | 816 | 81 | 8,075 | 453 | 34,340 | 43,674 | 879,098 |

By phase (a poll counted under each phase it ran in):

| Phase | Polls | Kernel's or collection's | Own work | Compaction, µs | Reclaim, µs | Top softirq |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| read | 58 | 58 | 0 | 265,636 | 62,086 | TIMER 14, SCHED 4 |
| apply | 28 | 1 | 27 | 5,283 | 133 | TIMER 4, RCU 1 |
| write | 13 | 13 | 0 | 40,027 | 881 | TIMER 3 |
| load | 11 | 11 | 0 | 221,745 | 4,400 | TIMER 3, RCU 1 |
| settle | 2 | 2 | 0 | 137,291 | 105 | TIMER 1 |
| repoint | 2 | 2 | 0 | 0 | 0 | TIMER 1 |
| sort | 1 | 1 | 0 | 37,374 | 52 | RCU 1 |

## The ten longest merge polls past 1 ms, whole

| Round | Phases | cpu | wall | off | Items from, to | user, system (getrusage) | faults, µs | huge-page, µs | compaction | madvise, µs | syscalls, µs (top) | irq, softirq (top) | collection | Cause |
| ---: | --- | ---: | ---: | ---: | --- | --- | --- | --- | ---: | --- | --- | --- | --- | --- |
| 4 | settle | 137,031 | 137,064 | 19 | poll start to shoal-core/src/server/tables/storage/fs/index/mod.rs:1236 | 675, 136577 | 86, 136791 | 1, 136672 | 136121 | 1, 27 | 0 (read 0) | 471, 133 (TIMER 109) | 0, 0 | huge-page faults |
| 2 | load | 102,305 | 102,328 | 11 | poll start to shoal-core/src/server/tables/storage/fs/index/mod.rs:776 | 293, 102020 | 18, 102155 | 1, 102112 | 101682 | 0, 0 | 0 (read 0) | 487, 17 (RCU 8) | 0, 0 | huge-page faults |
| 3 | load | 76,933 | 76,943 | 0 | poll start to shoal-core/src/server/tables/storage/fs/index/mod.rs:776 | 0, 76955 | 86, 76701 | 1, 76555 | 75815 | 0, 0 | 0 (read 0) | 842, 5 (TIMER 3) | 0, 0 | huge-page faults |
| 3 | read | 62,859 | 62,889 | 21 | shoal-core/src/server/tables/storage/fs/compactor.rs:2463 to shoal-core/src/server/tables/storage/fs/compactor.rs:2463 | 227, 62648 | 2, 62842 | 1, 62818 | 61916 | 0, 0 | 0 (read 0) | 741, 85 (TIMER 68) | 0, 0 | huge-page faults |
| 1 | load | 57,821 | 57,887 | 54 | poll start to shoal-core/src/server/tables/storage/fs/index/mod.rs:776 | 311, 57574 | 90, 57687 | 1, 57560 | 56923 | 0, 0 | 0 (read 0) | 295, 5 (TIMER 5) | 0, 0 | huge-page faults |
| 1 | read | 52,059 | 53,194 | 1128 | shoal-core/src/server/tables/storage/fs/compactor.rs:2463 to shoal-core/src/server/tables/storage/fs/compactor.rs:2463 | 176, 51894 | 50, 53025 | 1, 52944 | 52463 | 0, 0 | 0 (read 0) | 288, 82 (TIMER 54) | 0, 0 | huge-page faults |
| 1 | read | 51,757 | 52,158 | 389 | shoal-core/src/server/tables/storage/fs/compactor.rs:2463 to shoal-core/src/server/tables/storage/fs/compactor.rs:2463 | 0, 51778 | 92, 51945 | 1, 51805 | 51375 | 0, 0 | 0 (read 0) | 264, 147 (TIMER 79) | 0, 0 | huge-page faults |
| 5 | read | 51,402 | 51,410 | 0 | shoal-core/src/server/tables/storage/fs/compactor.rs:2463 to shoal-core/src/server/tables/storage/fs/compactor.rs:2463 | 395, 51054 | 70, 51236 | 1, 51135 | 50801 | 0, 0 | 0 (read 0) | 213, 22 (TIMER 17) | 0, 0 | huge-page faults |
| 1 | load | 44,772 | 44,825 | 45 | poll start to shoal-core/src/server/tables/storage/fs/index/mod.rs:776 | 178, 44617 | 86, 44560 | 1, 44422 | 44026 | 0, 0 | 0 (read 0) | 205, 2 (TIMER 2) | 0, 0 | huge-page faults |
| 5 | load | 43,887 | 43,970 | 76 | poll start to shoal-core/src/server/tables/storage/fs/index/mod.rs:776 | 0, 43911 | 90, 43728 | 1, 43613 | 43337 | 0, 0 | 0 (read 0) | 206, 24 (TIMER 24) | 0, 0 | huge-page faults |

## What joined nothing

- P lines past 1 ms of cpu (wall less time off its cpu) that no kept poll joined: 42, 0 of them inside a run's window.
- Kept polls no P line joined: 0.
- Own work by the steps its item ran between: [('own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905', 29)]