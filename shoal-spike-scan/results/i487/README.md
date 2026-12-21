# Item 487: what an ordered read's long index steps spend their time on

[Resolved #487](../../../docs/src/appendix/resolved/ordered-index-steps-held-to-their-time.md). The records are in
`../shoal-benchmarks/shoal-spike-scan/results/i487/`.

## The lab branch

`i487-lab` (`target/lab/i487/wt`, never merged), at `4ecc9346`:

- `faults::i487` keeps, on each shard's thread, the wall time of the index hold being polled split into its parts:
  `begin` (`begin_range`), `fill` (`finish_range`'s fills that look past their page: a cache lookup, a page's
  `lower_bound`, a device read's submission and its copy), `merge` (the rest of `finish_range`), `hand`
  (`hand_out`), `draw`, `serialize` and `body` (a chunk's `place`), `pace`, and `rest`. It also keeps counts
  (maps, heads, entries copied, runs, page reads and hits, fills, ranges) and every allocator call inside a hold, by
  kind (`a` alloc, `z` zeroed, `f` free, `r` realloc) and size.
- `count_index_step` prints `I487HOLD` for each hold past 100 µs on its own cpu, with its tid, cpu, start on the
  monotonic clock, wall, cpu, keys, rows, bytes placed, faults, switches, parts, counts and allocator log, and
  `I487SUM` every 1,024 holds as the baseline.
- `ordered_steps.rs`'s `Chosen` allocator (`SHOAL_ORDERED_ALLOCATOR=mimalloc` or the system's) and `m27-node`'s
  `Counted` wrapper around mimalloc report their calls.

## The scripts

- `host.sh`: item 486's script with an allocator (`ALLOCS`) and a trace (`TRACE=1`): `what_an_index_step_costs`
  from release test binaries built for znver1, each at each log size and allocator, the binaries turned by round.
- `i487-kernel.bt`: every syscall, hardirq and softirq on the masked cpus past a length, on the monotonic clock
  (`s`, `h`, `q` lines), the calls a thread blocks in left out on the side cluster.
- `holds.py`: each `I487HOLD` joined by its thread and cpu to the kernel's lines inside it, with a verdict:
  `interrupts` when its cpu less its interrupts is under 100 µs, `allocator` when a `madvise`, `munmap` or
  `mremap` inside it is, a syscall's name likewise, or else `own <part>` by its largest part. The records keep every
  trace past 5 MB compressed (`*.bt.txt.xz`): `unxz -k` it beside its run before `holds.py`.
- `kinds.py`: `holds.py`'s table read back, a merge split by whether it resumed after a page read and a fill by
  whether it made a new page.
- `ab.py`: item 486's A/B report, reading this script's run names (`r<round>-<side>-<allocator>-<log>.txt`).

## In process

Titan, two rounds of the system allocator and mimalloc at 256 KiB and 16 KiB logs, the trace from 3 µs (`alog/titan`).
13 holds past 100 µs on their own cpu:

| Verdict | Holds | What they were |
| --- | ---: | --- |
| own merge | 7 | `merge` 71 to 107 µs; steps of 132 to 172 keys at 101 to 133 µs, `begin` 20 to 22 µs at about 230 maps; some counting no key, the middle holds of a step that resumed after a page read |
| allocator | 3 | a page read's `a4112` first, `madvise` 143 to 219 µs inside, mimalloc only |
| own fill | 1 | a page read's `a4112`, one minor fault and nothing traced, 220 µs |
| own serialize | 2 | after a restart, a 43 KiB root (`a44224`), 13 and 14 faults, 94 and 145 µs |

Europa (`alog/europa`), one round: one hold, a page read's `madvise` of 116 µs on mimalloc.

## On M27's side cluster

One quick round of `m27-exit-lab.sh` at `cd9b1726` (`i487-lab`), the units with `MIMALLOC_PURGE_BUDGET=50`, the
trace on titan and hyperion from 20 µs with the blocking calls left out (`side-quick`; `side-quick/holds` keeps the
journals' lines and the traces). 26 holds on titan and 47 on hyperion:

| Verdict | titan | hyperion | What they were |
| --- | ---: | ---: | --- |
| interrupts | 13 | 15 | net-rx, net-tx and timer softirqs of 20 to 150 µs inside steps whose own time was under 100 µs |
| allocator | 3 | 12 | a page read's `a4112` first, `madvise` 42 to 341 µs |
| own merge | 6 | 2 | `merge` 78 to 263 µs |
| own fill | 0 | 4 | a page read's `a4112` with 3 to 5 faults |
| own serialize | 0 | 2 | and about four more pushed past by a softirq: a 43 KiB root in 57 to 125 µs, no fault |
| own hand, own rest | 1 | 2 | |
| syscall `clock_gettime` | 3 | 1 | the step clock's `CLOCK_THREAD_CPUTIME_ID`, 44 to 85 µs: a softirq inside the call |

Every host was verified identical to its snapshot after the round.

## Before and after, in process

`what_an_index_step_costs` at `4ecc9346` against the fix (`8919b4d0`), built in `target/lab/i487/{before,after}` for
znver1 with one codegen unit, four rounds ABBA through `host.sh` (`BINS="before after"`, `LOGS="default 262144
16384"`, `ALLOCS=system`, `ROUNDS=4`), reported by `ab.py` (item 486's, reading this script's run names):
[`ab-titan.md`](ab-titan.md) (2026-12-20, 23:16 to 23:20 UTC) and [`ab-europa.md`](ab-europa.md) (2026-12-21, 03:43 to
03:47 UTC, after the side run).

| Host | Steps past 100 µs on their own cpu: before | after | Of them counting no key: before | after |
| --- | --- | --- | --- | --- |
| titan | 19 of 39,042 | 8 of 51,061 | 14 | 7 |
| europa | 2 of 30,857 | 2 of 42,602 | 0 | 2 |

Titan's whole steps of 104 to 206 keys (later resident reads at 16 KiB logs, 4 before) are gone; what is left counted
no key, mostly after a restart at the node's own log. A read at one map takes 477 or 478 steps where it took 331 or
332, a chunk of a quarter step ending its step sooner, and 5 to 10% more of its own cpu (O241).

## The criterion, on M27's side cluster

`m27-exit-lab.sh` at the fix, four rounds (`LAB=target/lab/i487/side4`, `BUILD=target/lab/i487/after`,
`OUT=…/i487/side4`, 2026-12-21 00:11 to 03:05 UTC), read by `../i468/steps.py`: [`side4-steps.md`](side4-steps.md).
**Not met**: 170 of 2,984,621 index steps on titan and hyperion past 100 µs on their own cpu (64 and 106), where 162 of
2,354,694 were at `43f82639`. Alone 0 to 3 a capture, after a restart 2 to 18, beside the cell 0 to 34, whole rows 2.

## Attributed again at the fix

The lab branch rebased onto the fix (`i487-lab-fix`, `target/lab/i487/wt2`, never merged), one quick round with the
trace on titan and hyperion from 20 µs (`LAB=target/lab/i487/side-fix`, `OUT=…/i487/side-fix-quick`, 2026-12-21
03:10 to 03:39 UTC): [`side-fix-quick-holds.md`](side-fix-quick-holds.md), its kinds by `kinds.py`.

| Kind | titan | hyperion |
| --- | ---: | ---: |
| interrupts (item 498) | 12 | 81 |
| syscall `clock_gettime`, a softirq inside the step clock's read | 0 | 8 |
| a page read into a cache not yet full (`a4112`, 1 to 5 faults; titan's held by a `madvise`) | 10 | 13 |
| own merge, 0.45 to 10 µs a key (resumed after a page read, from the cache) | 6 (2, 4) | 32 (14, 18) |
| own fill that read no page | 6 | 13 |
| own serialize (the 21,664-byte root) | 3 | 7 |
| own pace, hand, rest, begin, `read` | 4 | 16 |
| **holds past 100 µs on their own cpu** | **41** | **170** |

Europa held 2, both fills into a cache not yet full. The engine's own part is item 499; softirqs under the trace's
20 µs floor are not told apart from it.
