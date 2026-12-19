# 434. An order index's polls met stalls of about 100 µs inside a walk of entries: europa's memory, not the index

## Symptom

M27's first step judges an order index's polls by W12's step clause. No commit or merge poll may pass 100 µs of its
own cpu, or the longest stretch a control task met on the same threads, whichever is longer. The control is 20 µs of
dependent multiplies every millisecond. [O196](../optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)
planned each step's units by their learned costs, and its polls held 20 µs at the median in F162's timing on both
hosts.

On X21's writes leg on europa (four shards, a table of 1 KiB rows, inserts 256 in flight), 22 of the index's 523,567
polls over eight rounds still passed 100 µs, the longest 126 µs. The control passed 100 µs 5 times in 778,567
stretches and reached 114 µs, so the clause missed on that arm by 12 µs.

- Of the 22, 17 held their longest stretch inside the walk of entries: 16 entries between two reads of the step's
  clock, a few microseconds of work.
- None took a page fault, and 2 were switched out once.
- The index met them seven times as often a second of its own cpu as the control did: 2.30 against 0.33.

Titan's index polls passed 100 µs none of 119,196 times.

## Cause

**Europa's memory system stalls for 50 to 300 µs, about five to ten times a second, under X21's load.** Each stall
holds every load that misses its caches, on both CCDs at once, and nothing else. A poll of the index walks its
delta's leaves, its page and its filter, so a stall lands on it whenever one comes while it runs. The control's
multiplies live in registers and never miss, so the control meets one only through an interrupt handler that touches
memory during it. That is the seven times.

Nothing in the index causes them. The same stalls come at the same rate with the index off. They come at the same
moments to probes in other processes on other cpus, which share nothing with the node but its host's memory. No
kernel event explains them, and none of a host's settings reachable at runtime removed them. Europa is a Ryzen 9
7945HX, an APU whose memory and SoC clocks amdgpu manages, and titan, a Zen1 desktop part, meets none. Which part of
X21's load triggers them is not known. At idle they almost never come, and none of the loads tried alone or together
brought them (*Evidence* below).

## Evidence

**Established by measuring it**, on europa, 2026-11-22. The runs are M27's lab branch with a diagnostic of item 434's
own: `m27-index-lab-i434`, `91c1400a` and `9750b90b`, never merged.

That branch's diagnostic adds two things. A second control on every shard, the **memory control**: 160 dependent
loads through one 64 MiB ring of the process every millisecond, about 20 µs, past either CCD's 32 MiB of cache. And
the **window** of every long poll: its longest gap between two reads of its step's clock, with that gap's monotonic
times. X21's `insert256` arm ran with the index `on` and `off` in turn, under four kinds of round, ten rounds
interleaved:

- **events:** bpftrace beside the run on the shards' cpus, timing every hard and soft interrupt, interrupt vector,
  timer, task work, io_uring task work, IOMMU flush, NMI and syscall, with each cpu's SMIs counted every second;
- **probes:** four probes (`results/i434/probe.c`) on spare cpus, each timing a short stretch of fixed work
  continuously: a memory probe chasing loads through its own 64 MiB ring, and a register probe multiplying, one of
  each on each CCD;
- **samples:** bpftrace's timer samples, at 9,973 a second, of each shard's instruction pointer;
- **none:** nothing beside it, against which the others' observer effect is judged.

The [report](../../../../shoal-spike-scan/results/i434/report.md) holds every table. Its predictions were written
first ([predictions.md](../../../../shoal-spike-scan/results/i434/predictions.md)), and all six held.

| Over the ten rounds, `on` | Passed 100 µs | A second of its own cpu | Longest, µs |
| --- | ---: | ---: | ---: |
| The index's polls | 14 of 538,602 | 1.40 | 122 |
| The ALU control's stretches | 5 of 957,040 | 0.26 | 112 |
| The memory control's stretches | 108 of 957,034 | 5.28 | 144 |
| The memory control's, `off` | 100 of 960,247 | 4.87 | 135 |

- **No kernel event explains them.** None of the index's long windows in the events rounds was covered by an
  interrupt, softirq, vector, timer, task work or IOMMU flush, and no SMI was counted in any second of any run.
- **They are not the index's code.** Of the timer samples inside its long windows, 8 of 8 were in user code, in the
  walk's ordinary functions (`OrderValue::as_entry`, `key_hash`, `RunWriter::try_push`, libc's memcpy). For the memory
  control it was 59 of 60, each in its own chase.
- **They are memory's, on both CCDs at once.** Over the probes rounds and the pin rounds below, 54 of 54 of the
  index's long windows came at a moment when both CCDs' memory probes stalled together, and no register probe did. So
  did 18 of 18 long ALU-control stretches and 302 of 304 long memory-control stretches. The two memory probes' own
  gaps coincide 85 to 95% of the time.
- **They need the load, not the index.** Under X21's load each memory probe stalled past 50 µs 4 to 10 times a
  second, with the index `on` or `off`. At idle the probes met at most a few past 50 µs in 20 s, and so they did
  beside each of these loads at idle ([the idle loads](../../../../shoal-spike-scan/results/i434/idle-loads.md)): busy
  loops on six cpus or on every free one, four `dd` streams through 16 MiB buffers, fio's direct 128 KiB writes on the
  Optane, and all of them together. A probes round with `/proc/vmstat` read every second showed them steady through
  phases of page faulting, of huge page faults and of neither. Memory compaction's bursts (30,000 to 225,000 pages
  migrated a second) added more, 20 to 57 in such a second.
- **Nothing reachable at runtime pins them.** amdgpu cannot hold europa's memory clock. Under `high` and
  `profile_peak` it still moves between 1,600 and 2,600 MHz with the load, and `profile_min_mclk` and a level written
  under `manual` are refused. Holding `/dev/cpu_dma_latency` at 10 µs, so that no cpu entered C2 or C3, was run
  against no pin over six rounds ABBA: the memory probes still stalled past 50 µs 9.63 times a second against 10.68.
  The probes rounds' 1 Hz readings held the memory clock at 2,600 MHz throughout, so no switch of its was seen at
  that resolution.

**Judged against both controls, the clause holds.** The index's longest poll was 122 µs. The floor is the longer of
100 µs and the two controls' longest stretches over the same rounds, here 144 µs, the memory control's. In each of
the ten runs the memory control's longest stretch passed the index's longest poll.

## The fix

**No code changed: the stalls are europa's memory system's, and the index meets them less often than code that reads
memory as it does.** Decided with the user on 2026-11-22:

- **434 is resolved as the host's, unpinned.** No setting a lab script could hold removes it.
- **M27's exit judges the step clause against both controls.** An index poll past 100 µs counts only beyond the
  longer of the ALU control's and the memory control's longest stretch over the same rounds.
- **No closing rerun.** The trace and pin legs gave `insert256`'s rates with both controls beside them, and nothing
  in Shoal changed for a rerun to measure.

The diagnostic that found it is kept for M27's exit: the memory control and the long windows on the lab branch, and
the trace, pin and probe legs in `x21-host.sh`, with the report that reads them.

## Alternatives rejected

- **Reading each long poll's system time beside its user time** (`RUSAGE_THREAD`), as the item's fix direction had
  it. Europa's kernel accounts a thread's user and system time by its tick unless its cpu is `nohz_full`, which no
  lab cpu is, so the split cannot see 100 µs. The trace's events and samples took its place.
- **A shorter step.** A stall lands inside whatever unit runs, and a unit of 16 entries is already a few
  microseconds. Nothing a step plans can make a 100 µs stall shorter.
- **Sampling with perf.** In M27's first run, perf's hardware sampling seemed to hide the outliers that bpftrace's
  timer samples later caught. Every sampler here was a timer's, and the untraced rounds' rates matched the traced
  ones.
- **Pinning the APU's memory clock, or holding the cpus out of deep idle states, in the lab.** Both were tried, and
  neither removes the stalls (*Evidence*).
- **Judging the clause on titan alone.** That would leave europa's figures unjudged on the host where X21 measured
  W8's placement. Judging against a control that reads memory holds the index to what any such code meets there.

## Invariants to uphold

- **A tail clause on europa is judged against a control that reads memory.** A control of multiplies in registers
  sees none of these stalls but through an interrupt, so judging against it alone charges the host's memory to the
  code under test.
- **The memory control does the step's work in a stretch.** 160 dependent loads is about 20 µs on europa, the index's
  step. A longer stretch would raise the floor it sets.
- **A trace's windows are lined up on the monotonic clock.** bpftrace's `nsecs`, the probes' reads and the long
  windows' times are all CLOCK_MONOTONIC, and the report joins them on it alone.
- **Every host change a trace makes is put back on every way out.** The APU's DPM level, a latency pin's holder,
  every tracer and probe, and the governor, timers and tmdb node X21 already held. `verify` diffs the DPM level against
  the snapshot.

## Still open

- **What in X21's load triggers the stalls on europa.** No load tried at idle reproduced them. BIOS settings, amdgpu
  unbound, compaction and huge page defrag off, or the node's memory faulted in at its start are untried. Each is a
  reboot, a driver unbind or a run of its own. [O218](../optimizations.md#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds)
  (2026-12-19) ran a harness of the same shape (four shards, 1 KiB partitions, inserts 256 in flight) with the host's
  THP `defrag` at `defer`, its page cache filled first (`shoal-spike-scan/results/o218/inproc.sh`), but measured a
  huge-page fault's compaction inside a merge's polls, tens of milliseconds in one thread, not these stalls of every
  core, and did not look for them: huge page defrag off is still untried against them.
- **Whether a deployed node on such a host meets them.** The lab's nodes run on titan and hyperion, Zen1 desktop
  parts, and europa runs the tmdb node. Nothing here measured a node beside its foreground on an APU.
- **M27's exit needs the memory control in whatever harness it runs.** It lives on the lab branch alone today.

## Tests

No test changed: no code of Shoal's did. What would break if the judgement were reverted is the step clause on
europa's `insert256`. It would miss against the ALU control alone, by 10 µs here, and by 12 in O196's run.

| What | Where | Shows |
| --- | --- | --- |
| The trace leg's report | `shoal-spike-scan/results/i434/report.md` | Every long window by what met it, the probes' coincidences, the rates and floors |
| The pin leg's report | `shoal-spike-scan/results/i434/pin/report.md` | A latency pin against none, six rounds ABBA |
| The idle loads | `shoal-spike-scan/results/i434/idle-loads.md` | No load tried at idle brings the stalls X21's load does |
| The predictions | `shoal-spike-scan/results/i434/predictions.md` | Six, written before the run, each judged |

## Related

[M27's first step on the lab](../../future-work/scans/m27-index-lab.md#item-434-traced),
[O196](../optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it),
[F162](../../features/order-index-storage.md), [W12](../../future-work/scans/performance.md#the-budgets),
[M27](../../future-work/scans/milestones.md#m27-ordered-scans-by-declared-order),
[O194](../optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations),
[O195](../optimizations.md#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds).
