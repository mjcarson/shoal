# M27's first step on the lab

**Run 2026-11-20 and 2026-11-21.** This is the record of [M27](milestones.md#m27-ordered-scans-by-declared-order)'s first
step judged: the order index redesigned as product code ([F162](../../features/order-index-storage.md)) and held again to
[W12](performance.md#the-budgets)'s declared-order line, rule 1 of [X21](declared-order-priced.md), on X21's four legs in
process on europa and titan, beside the same table placed by its whole key, as [Q40](contract.md#q40-how-a-declared-order-is-kept-2026-11-19)
asked.

**The answers.**

- **F162 holds W12's line on the index's own part everywhere but one arm's steps.** In the third run, with the
  allocator's two lab settings on every side, titan held every clause on every arm. Europa held the p99 and the
  saturation clause on the index's part, `on` against `off`, on every arm, and the step clause on three arms of four.
- **The step clause missed on europa's `insert100` by 10 µs.** 6 of the index's 126,635 polls passed 100 µs, at 104
  to 114 µs, at most one a run, where the control's 20 µs reached 104 µs over the same rounds. In five of the six
  rounds they came in, the control's longest was 55 to 63 µs, so the index's own step, longer than its 20 µs budget,
  is part of it. The second run missed the same arm by 4 µs. As [decided with the user](#decided-with-the-user), it is
  recorded as missed, and [O196](../../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)
  bounds the step's tail before the rest of M27 wires the index.
- **With O196's planned steps, the step clause held on seven arms of eight** ([below](#o196-on-the-lab)). Europa's
  `insert100` held, and titan's index polls passed 100 µs none of 119,196 times. Europa's `insert256` missed by 12 µs:
  every index poll past 100 µs there is a stall of about 100 µs inside a few microseconds of entries, which no plan of a
  step can shorten and which meets the index seven times as often as the control ([item 434](../../appendix/resolved/memory-wide-stalls.md)).
- **Those stalls are europa's memory system's, not the index's** ([below](#item-434-traced)). Memory probes in other
  processes on both CCDs stalled at the moment of every long index poll, no interrupt or SMI covered one, and a control
  that reads memory met them more often than the index. Judged against both controls, as
  [decided with the user](#decided-with-the-user), `insert256` held: 122 µs against 144.
- **Against X21's spike, the index's commits all but stopped holding a shard.** Under the same allocator settings
  as the spike, in the first run, a commit's longest poll fell from 63 to 1,460 µs at the median to 26 to 112 on
  europa, and from 68 to 540 to 37 to 89 on titan. Its polls past 100 µs fell from up to 958 a run at the median to
  at most 2. On the arms that merged, an entry was rewritten 0.89 to 2.29 times, where the spike rewrote it 3.36 to
  6.17 times. The indexed side's job cpu a write was 0.74 to 0.93 of the spike's.
- **The placement, not the index, is europa's cost against `placed`**, W8's as X21 found it. `off` was 0.944 of
  `placed`'s inserts a second at depth 256 and 1.060 of its insert p99 at depth 32. Against `placed`, `on` was 0.895
  and 1.122.
- **The longest polls were the allocator's, a node's, not the index's.** mimalloc's periodic collection held polls
  600 to 1,321 µs ([O194](../../appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations)),
  and its purge 230 to 1,359 µs in whichever poll freed as it came due
  ([O195](../../appendix/optimizations.md#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds)).
  The lab set both aside on every side. A deployed node keeps both until they are taken.
- **The ordered pages are X21's, but for a covering page's index reads.** Rule 2 was met on both hosts. A covering
  page read 3.7 to 8.9 of the index's pages cold, against X21's 2.5 to 3.1, since tiering keeps more runs
  ([O193](../../appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits)).
- **Of the thirteen predictions, four held, five held in part and four missed**
  ([below](#the-predictions-judged)).

## The question

Q40 kept a declared order by an index in each tablet, at apply, but X21's spike of it missed W12's line: its commits
held a shard past 100 µs of their own cpu, up to 1.5 ms, its merges rewrote an entry 4.7 to 6.2 times in 40 s, and an
indexed table's inserts a second at depth 256 were 0.918 of the whole key's on europa. Does F162, a delta of B+ trees
whose nodes are pooled, slotted pages walked in place and runs merged by tiering in steps of 20 µs of the wall, hold the
line where the spike missed it? And what do its runs cost the ordered pages X21's rule 2 read?

## How it was judged

By X21's rule 1, unchanged, on X21's records' sides: `placed`, the table partitioned by its whole key; `off`, the table
placed by its declared order with no index; `on`, the same with F162's index; and `probe`, `on` with each insert's
encoding looked up in memory first. Its three clauses, at the median over the rounds:

- **p99.** The insert p99, and the get p99 on `rw50`, at depth 32 within `max(1.10 × placed, placed + 0.1 ms)`, the
  ranges overlapping. Judged on the index's part, `on` against `off`, as [decided with the user](#decided-with-the-user)
  once the first run showed the placement alone past it on europa; `on` against `placed` is recorded beside it.
- **Saturation.** Inserts a second at depth 256 within 10% of `placed`'s, the ranges overlapping. Judged on the
  index's part too, `on` against `off`, as decided with the user once the third run showed the placement alone 0.944
  of `placed` on europa; `on` against `placed` is recorded beside it.
- **Steps.** No poll of the index's commits or merges past 100 µs of its own cpu. Judged against the host's floor, as
  decided with the user: the index's longest poll over an arm's rounds against 100 µs or the longest stretch a control
  task of fixed work saw over the same rounds, whichever is longer. Each round's reading against its own run's control
  is recorded beside it.

Rule 2, X21's pages rule, is read again on the pages leg, and the step's predictions were written before any run
([predictions.md](../../../../shoal-spike-scan/results/m27-index/predictions.md)).

## What was run

### The build and the hosts

- **The index** is F162 on ScanSupport at `c66538c6`, wired to no table.
- **The lab branch** is `m27-index-lab` in `target/lab/m27-index/wt`, never merged: X21's spike's four commits
  cherry-picked onto F162, the spike's own index deleted and its hooks pointed at F162's. A compaction job commits
  `Through::Generation(g)` once, after `write_partition` or in its empty branch and before it marks its partitions
  evictable, and runs every merge due after it; a fold commits `Through::All`. Every poll of a commit and of a merge is
  timed by its own cpu (`Polled`, `CLOCK_THREAD_CPUTIME_ID`), and its phases (seal, create, filter, step, page, meta, sync,
  install, drain, reap, the merge's plan, steps, finish and install) are marked, so a long poll names the phase that held
  it. Since the first run the branch also carries a **control task**: on every shard, in the compactor's queue, a fixed
  stretch of arithmetic every millisecond that allocates nothing and does no I/O, its stretches timed the same way.
  It is 16,000 multiplies in the first diagnostics and 23,000 since `f3d200d3`, about 20 µs on europa, the index's step.
- **The hosts**: europa (Ryzen 9 7945HX, Zen 4, four shards, its Optane at `/optane/x21` and its disk, the client on
  cpus 12–15, 6 GiB) and titan (Ryzen Embedded V1756B, Zen1, two shards, its 970 EVO at `/xfs/x21` and its disk, the
  client on cpus 6–7, 4 GiB), each in a unit of its own with locked memory unlimited, the tmdb node, the maintenance
  timers and the governor held and put back, every change in the run's `x21-host-changes.txt`.

The scripts are X21's, [x21-lab.sh](../../../../shoal-spike-scan/results/x21-lab.sh) and
[x21-host.sh](../../../../shoal-spike-scan/results/x21-host.sh), with `HDIR` keeping each run's records apart, and the
tables come from [x21-report.py](../../../../shoal-spike-scan/results/x21-report.py), which sets each `on` beside X21's
spike's own records.

### The three runs

| Run | Lab commit | Legs | The allocator | Records |
| --- | --- | --- | --- | --- |
| First, 2026-11-20 06:22 to 11:43 | `305193b9` | writes, mixes, timed, pages | the purge at 100 ms, the periodic collection at its default | [m27-index/x21](../../../../../shoal-benchmarks/shoal-spike-scan/results/m27-index/x21), [report](../../../../shoal-spike-scan/results/m27-index/report.md) |
| Second, 2026-11-20 18:59 to 20:57 | `f3d200d3` | writes, mixes | the collection at its ceiling ([O194](../../appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations)) | [m27-index/again](../../../../../shoal-benchmarks/shoal-spike-scan/results/m27-index/again/x21), [report](../../../../shoal-spike-scan/results/m27-index/again/report.md) |
| Third, 2026-11-21 04:13 to 06:11 | `be1959d4` | writes, mixes | the collection at its ceiling and the purge off ([O195](../../appendix/optimizations.md#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds)) | [m27-index/purge-off](../../../../../shoal-benchmarks/shoal-spike-scan/results/m27-index/purge-off/x21), [report](../../../../shoal-spike-scan/results/m27-index/purge-off/report.md) |
| O196's, 2026-11-21 21:05 to 23:04 | `15afe71a` | writes, mixes | as the third | [m27-index/o196](../../../../../shoal-benchmarks/shoal-spike-scan/results/m27-index/o196/x21), [report](../../../../shoal-spike-scan/results/m27-index/o196/report.md) |

Each run is X21's legs as X21 ran them: the writes leg's four sides rotated by round, eight rounds of `insert100` and
`insert256`, four of `rw50` and `update100`, every arm a 10 s warmup and a 30 s window; the timed leg's four rounds of
an entry's index work timed at apply; and the pages leg's four layouts, its check of 50 sensors' ranges and four rounds of
pages. The writes legs' figures below are the third run's, which the step is judged on; the timed and pages legs are the
first run's, which nothing after it changed. O196's run is judged in [a section of its own](#o196-on-the-lab).

## The writes legs

The third run's figures, medians over the rounds with their ranges in brackets; latencies in microseconds. Each
arm's every figure and every side are in [its report](../../../../shoal-spike-scan/results/m27-index/purge-off/report.md).

### The p99 and saturation clauses

| Host | Arm | Figure | `placed` | `off` | `on` | `on` ÷ `off` | `on` ÷ `placed` | Judged |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| europa | insert100 | insert p99 | 2,092 [1,972, 2,167] | 2,217 [2,128, 2,314] | 2,348 [2,218, 2,415] | 1.059 | 1.122 | held on the index's part (bound 2,439); past `placed`'s bound of 2,301 |
| europa | insert256 | inserts a second | 131,444 [110,489, 138,031] | 124,148 [107,454, 127,664] | 117,669 [110,666, 122,025] | 0.948 | 0.895 | held on the index's part; past 10% of `placed`'s at the median, the ranges overlapping |
| europa | rw50 | insert p99 | 2,193 [1,990, 2,253] | 2,311 [2,286, 2,345] | 2,373 [2,257, 2,419] | 1.027 | 1.082 | held on the index's part (bound 2,542); within `placed`'s bound, the ranges disjoint by 4 µs |
| europa | rw50 | get p99 | 592 [472, 645] | 599 [559, 609] | 598 [562, 622] | 0.999 | 1.010 | held both ways |
| europa | update100 | update p99 | 941 [869, 986] | 975 [950, 978] | 1,002 [945, 1,034] | 1.028 | 1.065 | held both ways |
| titan | insert100 | insert p99 | 16,794 [16,744, 16,908] | 16,757 [16,671, 16,925] | 16,826 [16,663, 16,925] | 1.004 | 1.002 | held both ways |
| titan | insert256 | inserts a second | 20,128 [19,958, 20,627] | 20,325 [19,875, 20,794] | 19,874 [19,782, 20,086] | 0.978 | 0.987 | held both ways |
| titan | rw50 | insert p99 | 17,048 [16,941, 17,531] | 17,220 [16,908, 17,564] | 17,179 [16,974, 17,383] | 0.998 | 1.008 | held both ways |
| titan | rw50 | get p99 | 537 [488, 553] | 531 [515, 556] | 545 [516, 551] | 1.027 | 1.015 | held both ways |
| titan | update100 | update p99 | 13,816 [13,795, 13,885] | 13,857 [13,722, 13,902] | 13,844 [13,738, 13,894] | 0.999 | 1.002 | held both ways |

Europa's `placed` at depth 256 ran in two groups this run, 110,489 to 118,000 in rounds 1, 4 and 7 and 130,297 to
138,031 in the other five, where the first two runs' `placed` was 116,214 and 117,126 at the median and `on` held
0.962 and 0.936 of it.

### The step clause

The index's longest commit or merge poll over an arm's rounds of `on`, against 100 µs or the control's longest stretch
over the same rounds, whichever is longer.

| Host | Arm | Rounds | The index's longest µs | The control's longest µs | Index polls past 100 µs | Control stretches past 100 µs | Rounds past their own run's control | Judged |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| europa | insert100 | 8 | 114 | 104 | 6 of 126,635 | 1 of 887,184 | 6 | **missed** by 10 µs |
| europa | insert256 | 8 | 114 | 125 | 35 of 490,234 | 4 of 781,292 | 6 | held |
| europa | rw50 | 4 | 103 | 106 | 1 of 43,697 | 1 of 440,261 | 1 | held |
| europa | update100 | 4 | 32 | 72 | 0 of 2,746 | 0 of 450,042 | 0 | held |
| titan | insert100 | 8 | 54 | 108 | 0 of 3,691 | 2 of 269,210 | 0 | held |
| titan | insert256 | 8 | 115 | 169 | 2 of 98,763 | 7 of 380,989 | 2 | held |
| titan | rw50 | 4 | 48 | 128 | 0 of 3,589 | 2 of 217,436 | 0 | held |
| titan | update100 | 4 | none | 107 | 0 of 0 | 1 of 221,122 | 0 | held, no commit in its window |

### Against X21's spike

The indexed side's medians: X21's spike under the allocator's defaults, F162's first run under the same, and its
third run with the collection at its ceiling and the purge off.

| Host | Arm | Longest commit poll µs, spike / first / third | Commit polls past 100 µs a run, spike / first / third | Rewrites an entry, spike / third | Job cpu ns a write, spike / third |
| --- | --- | --- | --- | --- | --- |
| europa | insert100 | 547 / 85 / 106 | 39 / 0 / 1 | 4.74 / 1.04 | 2,844 / 2,122 |
| europa | insert256 | 1,460 / 112 / 111 | 442 / 2 / 5 | 6.17 / 2.24 | 3,601 / 2,518 |
| europa | rw50 | 438 / 69 / 97 | 29 / 0 / 0 | 4.74 / 1.00 | 2,753 / 2,001 |
| europa | update100 | 63 / 26 / 25 | 0 / 0 / 0 | 1.14 / 0.00 | 508 / 405 |
| titan | insert100 | 68 / 37 / 36 | 0 / 0 / 0 | 0.00 / 0.00 | 2,632 / 2,166 |
| titan | insert256 | 540 / 89 / 91 | 958 / 0 / 0 | 3.36 / 0.89 | 6,939 / 5,103 |
| titan | rw50 | 328 / 40 / 40 | 98 / 0 / 0 | 2.50 / 0.00 | 7,395 / 5,352 |

At depth 256 the spike's `on` was 0.973 of its `off` on europa and 0.962 on titan. F162's was 0.975 and 0.991 in
the first run, and 0.948 and 0.978 in the third, whose `off` gained the most from the purge's absence. The index's
part of a job's cpu a write at depth 256, `on` less `off`, was 1,174 ns on europa and 2,595 on titan in the spike,
343 and 510 in F162's first run, and 376 and 582 in its third.

## The timed and pages legs

The first run's, under the allocator's defaults; nothing after it changed the index's reads.

### An entry's cost at apply

`insert100` with each apply's index work timed, two clock reads an entry, and the probe looking each insert's
encoding up in memory alone.

| Host | ns an entry, `on` | X21's spike | ns an entry, `probe` | Probes that would read a page | X21's spike |
| --- | ---: | ---: | ---: | ---: | ---: |
| europa | 1,077 [1,066, 1,090] | 920 | 1,380 [1,365, 1,394] | 1.34% | 0.6 to 1.5% |
| titan | 2,334 [2,302, 2,360] | 2,835 | 2,708 [2,687, 2,715] | 0.26% | 0.6 to 1.5% |

### Ordered pages

Pages of 100 days of a sensor, archived after two restarts, one in flight; the index's pages a covering page read,
cold. Every arm, both states and 16 in flight are in [the first run's report](../../../../shoal-spike-scan/results/m27-index/report.md).

| Host | Layout | Covering, partitions a second | Index pages a page | Each, partitions a second | Planned, partitions a second |
| --- | --- | ---: | ---: | ---: | ---: |
| europa | day-major, ssd | 641,893 | 4.2 | 133,419 | 137,306 |
| europa | day-major, mixed | 650,218 | 4.1 | 401 | 401 |
| europa | day-major, disk | 30,438 | 3.7 | 364 | 415 |
| europa | sensor-major, mixed | 683,814 | 3.7 | 4,710 | 6,628 |
| titan | day-major, ssd | 73,039 | 8.8 | 29,507 | 30,154 |
| titan | day-major, mixed | 67,246 | 8.8 | 455 | 438 |
| titan | day-major, disk | 62,492 | 3.8 | 333 | 352 |
| titan | sensor-major, mixed | 79,912 | 7.6 | 2,616 | 6,402 |

Rule 2 was met on both hosts: the pages it judges, each partition read and planned, with their archives on a disk,
were slow, 333 to 455 partitions a second at one in flight, where X21's were 299 to 429. The pages leg's check passed on both: 50 sensors' ranges in
order with their covers, and every one of 13 deleted days gone.

## The long polls

The first run missed the step clause on both hosts, as X21's spike did, though by far less: the longest index poll was
107 to 921 µs in 1 to 6 rounds of four arms, at most two polls past 100 µs a run, where the spike's commits passed it
29 to 958 times a run, up to 1.5 ms. Each kind of long
poll was traced to its cause on europa before anything was run again, with the lab branch's phase marks, the control,
bpftrace and the allocator's own options. Every diagnostic ran `insert256` alone on europa in a unit of its own, as the
legs run; their samples, hundreds of megabytes a round, are not kept, and their figures are quoted here.

**Polls of 600 to 1,321 µs, mimalloc's periodic collection ([O194](../../appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations)).**
No page fault and no switch came inside them, the control never met one, and `perf`'s hardware sampling, on the
driver's threads or its cpus, made them stop coming. bpftrace's timer, at about 10 kHz on the driver's threads, caught
three: every sample inside them was `mi_heap_collect_ex` or `_mi_page_free_collect`. mimalloc v2 collects a thread's
whole heap from its slow path every 10,000 slow allocations, and a uprobe counted each shard's 1,823 to 2,048 of them a
run of about a minute, 577 to 612 µs on average and up to 3.8 ms. At its ceiling of 1,000,000 a shard collected 21 or 22
times a run, and `on`'s inserts a second at depth 256 rose from 105,383–110,745 to 111,291–117,084, four rounds each.
The collection is a node's, not the index's: it lands in whatever poll allocates.

**Polls of 230 to 1,359 µs in the reap and the sync, mimalloc's purge ([O195](../../appendix/optimizations.md#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds)).**
The second run, the collection at its ceiling, met these in 3 of the 8 rounds of `on` at depth 256 and 2 of `probe`'s.
bpftrace on the driver's `madvise` caught one of 1,359 µs in a run's sync holding 31 `MADV_DONTNEED`s back to back, one of
10 MiB for 203 µs, the timer's samples in the kernel's freeing of pages. Every shard returned 0.5 to 3.4 GiB in 42 s, in
bursts of which 24 to 55 held its thread past 100 µs and the longest 1.3 to 3.7 ms. A burst comes in whichever poll
frees as the purge's 100 ms delay runs out; the index's reap and sync free a run's directory and its writer's buffers,
so some come in them. With the purge off against 100 ms, four rounds each in ABBA order, no index poll passed 117 µs,
against 230, 335 and 628 µs in three rounds of four.

**Polls of 100 to 122 µs, the host's floor.** With both settings taken, a few polls still passed 100 µs, at 2 to 31 µs
past the control's longest stretch in about a third of europa's rounds and one of titan's. Every sample bpftrace's timer
took inside 22 of them, the log's bound set to 90 µs, was the index's ordinary work, `RunWriter::try_push`,
`PageView::check` and libc's copies; and their wall matched their cpu, so they were not a thread waiting. Lined up
against every softirq, device interrupt, timer tick, IPI and irq work past 30 µs on their cpus, 20 of the 22 held none.
What the trace did show is that every kind of kernel event on the shards' cpus that ran long fell in two groups, 30 to
59 µs and a sharp second at 80 to 109 µs with almost nothing between, the mark of a fixed stall of about 50 µs landing
on whatever runs. Neither host's kernel accounts interrupt time apart (`CONFIG_IRQ_TIME_ACCOUNTING` unset), so a thread's
own cpu counts whatever lands on it. The control's 20 µs stretch reached 56 to 119 µs a round. The index's polls are not
all 20 µs: its longest in F162's own timing is up to 50 µs on europa and 65 on titan, so the same stall makes 100 to
120 µs of its longest where it makes 70 of the control's. No SMI was counted at idle (`ls_smi_rx`),
though none was counted under load; the stall itself is not named.

**The third run's.** With both settings taken on every side, the index's polls past 100 µs were 102 to 115 µs on
`on`: 6 of 126,635 on europa's `insert100`, 35 of 490,234 on its `insert256` and 1 of 43,697 on its `rw50`, and 2 of
98,763 on titan's `insert256`. Every one spent its longest stretch in a commit's or a merge's step or in a page's seal
and write into its run's stream. None faulted, and none on `insert100` was switched out, where a few on `insert256`
were, once each. Over the same rounds the control's longest was 104, 125, 106 and
169 µs. On `insert100`, where it was 104, five of the six rounds with an index poll past 100 µs had the control's
longest at 55 to 63 µs, while the index's reached 104 to 111. A stall that makes 60 µs of the control's 20 µs makes
more than 100 of a step that already runs past its 20, which is what
[O196](../../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it) is
to bound.

## The predictions, judged

The [predictions](../../../../shoal-spike-scan/results/m27-index/predictions.md) were written before any run, each
against the clause as written and the index's own figures. The writes legs' predictions are judged on the third run,
which the step is judged on; the timed and pages legs' on the first.

| # | Prediction | Measured | Judged |
| ---: | --- | --- | --- |
| 1 | No index poll past 100 µs in any round, the longest under 60 µs on europa and 85 on titan | 114 µs on europa, polls past 100 µs on three of its arms; 115 on titan's `insert256` | **missed** |
| 2 | Saturation held, `on` 0.92 to 0.95 of `placed` on europa and 0.97 to 1.00 on titan | 0.895 on europa, where `placed` ran in two groups (0.962 and 0.936 in the first two runs); 0.987 on titan | **held in part**: titan |
| 3 | Europa's `insert100` p99 the closest call, `on` within 2% of `off` | `on` 1.059 of `off`, past `placed`'s bound by 47 µs; its `rw50` missed against `placed` too, the ranges disjoint | **missed** |
| 4 | The p99 held on titan on every arm, `on` within 1% of `off` | Held on every arm; within 1% on three figures, the `rw50` get p99 at 1.027 | **held in part** |
| 5 | An entry's apply, timed, 250 to 450 ns on europa and 700 to 1,300 on titan | 1,077 and 2,334 ns | **missed** |
| 6 | The index's part of a job's cpu a write at depth 256 under 350 ns on europa and 900 on titan | 376 and 582 ns (343 and 510 in the first run) | **held in part**: titan |
| 7 | An entry rewritten 1.5 to 2.5 times on `insert100` and 2 to 3 on `insert256` | 1.04 and 2.24 on europa; none and 0.89 on titan, whose arms commit 2 and 18 times | **missed**, but for europa's `insert256` |
| 8 | No index past 9 runs, none past 3 open generations | At most 8 runs and 1 open generation | **held** |
| 9 | The delta's peak within 25% of X21's 12.3 MiB at depth 256 on europa | 14.8 MiB, 1.203 of it | **held** |
| 10 | A covering page reads 3 to 8 index pages cold | 3.7 to 4.2 on europa; 3.8 to 8.9 on titan, its day-major layouts' 8.8 to 8.9 past it | **held in part** |
| 11 | A non-covering page on a disk within 10% of X21's 299 to 429 partitions a second | 333 to 455 | **held** |
| 12 | A probe finds a new key unknown 1 to 4 times in 100 | 1.34 on europa; 0.26 on titan | **held in part**: europa |
| 13 | The pages leg's check passes on both hosts | Passed on both | **held** |

The predictions that missed were of the index's cost on a host, not of its shape:

- **Prediction 1** took F162's own timing, 48 to 65 µs, for the longest poll, and the host's stall lands on top of it.
- **Prediction 5** took F162's put alone, 217 to 225 ns by the wall in process, where the timed apply holds the
  harness's hook around it, as X21's 920 ns did.
- **Prediction 7** counted every level for every entry. An arm's last commits are merged fewer times than its first,
  and titan's arms commit only 2 and 18 times.

## What was found on the way

- **[O194](../../appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations)**,
  a shard's allocator walking its whole heap every 10,000 slow allocations, filed optional: deployed nodes keep the
  default until a node's memory beside the cell is measured at the ceiling.
- **[O195](../../appendix/optimizations.md#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds)**,
  a shard returning what it freed in bursts of milliseconds, filed optional: a node may not run its purge off, since its
  budget is judged on its resident set.
- **[O196](../../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)**,
  an order index's step running past its 20 µs where its host stalls it, filed to be taken before the rest of M27
  wires the index, as decided with the user; applied the same day ([below](#o196-on-the-lab)).
- **[Item 434](../../appendix/resolved/memory-wide-stalls.md)**,
  an order index's polls meeting stalls of about 100 µs inside a walk of entries, found on O196's run and filed to be
  traced before M27's exit judges the step clause again; traced to europa's memory system and resolved
  ([below](#item-434-traced)).
- **perf's hardware sampling hid the collections it was run to find**, on the threads and on the cpus alike; bpftrace's
  timer sampling found them, and a uretprobe's `hist()` would not load on europa's kernel (`EACCES`), so the uprobe that
  counted them kept its own sums. A timer's sample never lands inside a hard interrupt, which runs with interrupts off,
  so a stall there shows as the instruction it returned to.
- **Titan's kernel, too, leaves interrupt time to the thread it lands on**, as europa's does: every step clause read on
  either host by `CLOCK_THREAD_CPUTIME_ID` counts it.

## What it says for the design

- **F162's shape stands for the rest of M27.** A delta whose nodes are pooled, pages walked in place and runs merged
  by tiering in budgeted steps took the index's commits off the list of what holds a shard. Under the allocator's
  defaults, its polls past 100 µs fell from up to 958 a run at the median to at most two. With the allocator's lab
  settings, every one left came where the host stalls a step.
- ~~**What is left of the step clause is the step's tail**, a poll that runs past its 20 µs. O196 bounds it before the
  rest of M27 wires the index, and M27's exit judges the clause again on the product.~~ O196 bounded the step's tail, and
  what is left of the step clause is a stall of about 100 µs inside a unit on europa, ~~which follows the index's own
  work~~ europa's memory's ([item 434](../../appendix/resolved/memory-wide-stalls.md)). M27's exit judges the clause again on the product, against a control that
  reads memory too.
- **The allocator's long polls are a node's, and M27's exit meets them.** Its judging runs on a node, which keeps
  mimalloc's periodic collection and its purge at their defaults. Unless
  [O194](../../appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations) and
  [O195](../../appendix/optimizations.md#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds)
  are taken first, its step clause will meet polls of 0.6 to 3.7 ms that the index does not cause.
- **The placement's cost is W8's, as X21 found and Q40 accepted.** On europa, `off` against `placed` was 0.944 of
  the inserts a second at depth 256 and 1.060 of the insert p99 at depth 32, against X21's 0.943 and 1.084.
- **Rule 2 is the archives' and is unchanged.** What F162 changed is a covering page's index reads, which grow with
  its runs ([O193](../../appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits)).

## O196 on the lab

**Run 2026-11-21 21:05 to 23:04**, the writes and mixes legs a fourth time on europa and titan at once, on
`m27-index-lab-o196` (`15afe71a`, never merged). That is the third run's lab branch with [O196](../../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)'s planned steps
cherry-picked onto it and its phase marks kept, every side under the third run's allocator settings. Its predictions
were written first ([predictions.md](../../../../shoal-spike-scan/results/m27-index/o196/predictions.md)), each against the third run's figures. The records are
[m27-index/o196](../../../../../shoal-benchmarks/shoal-spike-scan/results/m27-index/o196/x21) and [its report](../../../../shoal-spike-scan/results/m27-index/o196/report.md); both hosts were identical to their snapshots after it.

### The step clause again

The index's longest commit or merge poll over an arm's rounds is set against its floor: 100 µs or the control's
longest stretch over the same rounds, whichever is longer. Beside it are the index's polls past 100 µs of their own
cpu, in µs:

| Arm | Third run: longest, floor | O196: longest, floor | Polls past 100 µs, third run | O196 | Judged |
| --- | ---: | ---: | ---: | ---: | --- |
| europa `insert100` | 114, 104 | 110, 115 | 6 of 126,635 | 3 of 139,215 | **held**, missed in the third run |
| europa `insert256` | 114, 125 | 126, 114 | 35 of 490,234 | 22 of 523,567 | **missed** by 12 µs, held in the third run |
| europa `rw50` | 103, 106 | 101, 110 | 1 of 43,697 | 1 of 48,284 | held |
| europa `update100` | 32, 100 | 49, 100 | 0 of 2,746 | 0 of 2,843 | held |
| titan `insert100` | 54, 108 | 63, 131 | 0 of 3,691 | 0 of 4,026 | held |
| titan `insert256` | 115, 169 | 98, 124 | 2 of 98,763 | 0 of 119,196 | held |
| titan `rw50` | 48, 128 | 60, 111 | 0 of 3,589 | 0 of 3,919 | held |
| titan `update100` | no commit, 107 | no commit, 1,332 | none | none | held |

- **On titan the index's own tail is gone.** A commit's longest poll a round at `insert256` fell from 91 µs at the
  median [77, 115] to 78 [62, 98], and no index poll passed 100 µs.
- **On europa what passes 100 µs is not the step's length.** Of `insert256`'s 22 long polls, 17 held their longest
  stretch inside the walk of entries, up to 118 µs; 3 in a page's write into its run's stream, up to 96; and 2 in a
  drain, up to 105. None took a page fault. A walk between two clock reads is 16 entries, a few microseconds of work, so
  each is a stall of about 100 µs inside a unit. The control, on the same threads in the same rounds, meets them far
  less often:

  | europa, the `on` side | Third run | O196 |
  | --- | ---: | ---: |
  | `insert256`, index polls past 100 µs a second of their own cpu | 3.54 | 2.30 |
  | `insert256`, the control's stretches past 100 µs a second of its own cpu | 0.26 | 0.33 |
  | `insert100`, index polls past 100 µs a second of their own cpu | 2.47 | 1.20 |
  | `insert100`, the control's | 0.06 | 0.23 |
  | `insert256`, an index poll's mean own cpu, µs | 20.2 | 18.3 |

  The planned steps cut the index's rate by a third to a half. What is left is met about seven times as often by the
  index as by the control, ~~so it is tied to the index's own work and not to the host's alone~~ which made it look tied
  to the index's own work. It is [item 434](../../appendix/resolved/memory-wide-stalls.md), ~~to be traced before M27's exit~~ traced since to europa's memory
  system, which a control that reads memory meets more often than the index ([below](#item-434-traced)).
- **Judged against the control's longest, the clause is close to a coin's toss on europa.** Its `insert256` held in the
  third run by the control's 125 µs and missed here by its 114, and its `insert100` went the other way.

### The rest of rule 1

- **The p99 and the saturation clauses on the index's part** held on every arm of titan, and on europa's `insert256`
  (0.958 of `off`'s inserts a second), `rw50` and `update100`. Europa's `insert100` p99 missed on its ranges. `on`'s
  2,404 µs at the median [2,353, 2,482] is within its bound of 2,459, but no longer overlaps `off`'s 2,235
  [2,191, 2,324]. In the third run it did: 2,348 [2,218, 2,415] against 2,217 [2,128, 2,314].
- **The index's part of a job's cpu a write at depth 256**, `on` less `off`, was 422 ns on europa and 651 on titan,
  against 376 and 582 in the third run. That passes the acceptance's 10%, 414 and 640, by 8 and 11 ns. `off`, the
  same build with no index, moved 265 ns on europa between the two runs (2,142 to 2,407) and `on` moved 311 (2,518 to
  2,829). On titan `on` moved 18 ns up and `off` 51 down. In F162's timing the index's cpu an entry rose about 5% on
  titan.
- **The index took more polls for the same entries**: 4 to 10% more on europa's arms, and 9 to 21% on titan's.

### O196's predictions, judged

| # | Prediction | Measured | Judged |
| ---: | --- | --- | --- |
| 1 | The step clause holds on every arm of both hosts, europa's `insert100` at or under its control's | `insert100` 110 µs against 115; `insert256` 126 against 114 | **held in part**: every arm but europa's `insert256` |
| 2 | Fewer index polls past 100 µs: europa's `insert100` 3 or fewer, its `insert256` 15 or fewer, titan's `insert256` 1 or none | 3, 22 and 0 | **held in part**: all but europa's `insert256` |
| 3 | The longest commit poll a round falls at the median, by 3 to 10 µs on europa's `insert256` and 5 to 15 on titan's | 111 to 110 on europa; 91 to 78 on titan | **held in part**: titan |
| 4 | 15 to 35% more index polls on every arm that commits | 4 to 10% more on europa's arms, 9 to 21% on titan's | **missed**, but for titan's `insert256` |
| 5 | The index's part of a job's cpu at depth 256 376 to 414 ns on europa and 582 to 640 on titan | 422 and 651 | **missed**, by 8 and 11 ns |
| 6 | The p99 and saturation clauses hold on the index's part as they did | Held on every arm but europa's `insert100` p99, missed on its ranges | **held in part** |

Prediction 4 took F162's timing, where the planned steps took 31% more polls on titan, for the lab's. Why the lab's
commits, of about 35,000 entries each, took fewer more polls than that was not measured.

## Item 434 traced

**Run 2026-11-22 02:36 to 03:19**, on europa alone, on `m27-index-lab-i434` (`91c1400a` and `9750b90b`, never merged):
O196's run's lab branch with a second control on every shard and every long poll's window kept. The memory control is
160 dependent loads through one 64 MiB ring every millisecond, about 20 µs. The window is the poll's longest gap between
two reads of its step's clock, with its monotonic times. Two legs ran X21's `insert256` arm, both with the allocator's
lab settings:

- **The trace leg**: the index `on` and `off` in turn, ten rounds of four kinds interleaved. Events rounds had bpftrace
  timing every interrupt, softirq, vector, timer, task work, IOMMU flush, NMI and syscall on the shards' cpus, with
  their SMIs counted. Probes rounds ran four probes on spare cpus, a chase through memory and a run of multiplies on
  each CCD. Samples rounds had timer samples of the shards' instruction pointers, and none rounds had nothing.
- **The pin leg**: `on` alone, six rounds ABBA, with `/dev/cpu_dma_latency` held at 10 µs against no pin, probes on
  both sides.

Its predictions were written first ([predictions.md](../../../../shoal-spike-scan/results/i434/predictions.md)) and all
six held. The records are under [results/i434](../../../../shoal-spike-scan/results/i434), with
[the trace leg's report](../../../../shoal-spike-scan/results/i434/report.md) and
[the pin leg's](../../../../shoal-spike-scan/results/i434/pin/report.md). Europa was identical to its snapshot after
both.

| The trace leg, `on` | Passed 100 µs | A second of its own cpu | Longest, µs |
| --- | ---: | ---: | ---: |
| The index's polls | 14 of 538,602 | 1.40 | 122 |
| The ALU control's stretches | 5 of 957,040 | 0.26 | 112 |
| The memory control's stretches | 108 of 957,034 | 5.28 | 144 |
| The memory control's, `off` | 100 of 960,247 | 4.87 | 135 |

- **The stalls are europa's memory system's.** All 54 of the index's long windows in the probes and pin rounds came
  at a moment when the memory probes on both CCDs stalled together, and no register probe did. So did 18 of 18 long
  ALU-control stretches and 302 of 304 long memory-control stretches. The probes run in processes of their own, so
  they share nothing with the node but its host's memory.
- **Nothing else covers them.** No interrupt, softirq, vector, timer, task work or IOMMU flush covered an index window
  in the events rounds. No SMI was counted, and the timer samples inside the windows were in user code, 8 of 8 for
  the index, each in its walk's own functions.
- **The load brings them, with or without the index.** Under X21's load the memory probes stalled past 50 µs four to
  ten times a second, `on` or `off`; at idle almost never, and beside each load tried at idle none.
- **Nothing a lab script can hold removes them.** amdgpu cannot hold the APU's memory clock, and the latency pin
  changed the probes' rate from 10.68 to 9.63 a second.
- **Against both controls the step clause holds.** The index's longest poll, 122 µs, sat under the memory control's
  longest, 144, and in each of the ten runs the memory control's longest passed the index's.

The control of multiplies met these stalls only through an interrupt handler that touched memory during one, which is
why the index met them seven times as often a second as that control. The memory control met them nearly four times
as often as the index, 5.28 against 1.40, since it misses its caches on every load. The whole account is
[Resolved #434](../../appendix/resolved/memory-wide-stalls.md).

## Decided with the user

**2026-11-20**, on the first run's verdict:

- **The step clause is judged against the host's floor**: an index poll past 100 µs counts only beyond the longest
  stretch the control saw in the same run. The 20 µs step stays, and the record shows both readings.
- **The outliers are chased first**: traced, fixed if they are the index's, and the writes and mixes legs run again on
  both hosts.
- **The p99 clause is judged on the index's part**, `on` against `off`, which held on both hosts; the placement's own
  cost on europa is recorded as W8's, which X21 measured and Q40 accepted.
- **mimalloc's periodic collection is raised to its ceiling in the lab**, on every side, and filed as O194 for deployed
  nodes, to be taken with a memory A/B of its own.

**2026-11-21**, on the second run's:

- **The purge is turned off in the lab**, on every side, and filed as O195 for deployed nodes, which may not run it off
  ([Resolved #149](../../appendix/resolved/node-memory-budget.md)); the writes and mixes legs run a third time on both
  hosts.
- **The step clause is judged per arm**: the index's longest poll over an arm's rounds against the control's longest over
  the same rounds, beside 100 µs, the round-by-round reading recorded beside it. A per-round reading holds the index's
  longest poll of one run against the control's longest of the same run, two maxima drawn from different counts of
  samples, and the index's steps run longer than the control's 20 µs; over an arm both take every stall the arm met.

**2026-11-21**, on the third run's:

- **The step clause's miss is recorded and O196 filed.** It missed on europa's `insert100` alone, by 10 µs, and is
  recorded as missed. The index's step tail past its 20 µs is bounded before the rest of M27 wires the index, and
  M27's exit judges the clause again on the product. The step is marked done.
- **The saturation clause is judged on the index's part**, `on` against `off`, as the p99 is: 0.948 on europa and
  0.978 on titan, both held. `on` against `placed`, 0.895 on europa, is recorded beside it, with the placement's own
  0.944 as W8's.

**2026-11-21**, on O196's run:

- **O196 is committed as built.** Its criteria in process and titan's were met. Europa's `insert256` step clause, and
  the job cpu's bound on both hosts, are recorded as unmet with their figures.
- **The stalls inside a unit are [item 434](../../appendix/resolved/memory-wide-stalls.md)**, to be traced on europa's `insert256` before M27's exit judges the step clause
  again: the lab branch's long-poll log at 100 µs, and bpftrace on the shard's cpu beside it.

**2026-11-22**, on item 434's trace:

- **Item 434 is resolved as europa's memory system's, unpinned.** No DPM level holds the APU's memory clock, and
  holding the cpus out of deep idle states did not remove the stalls. No code changed.
- **M27's exit judges the step clause against both controls**: an index poll past 100 µs counts only beyond the
  longer of the ALU control's and the memory control's longest stretch over the same rounds.
- **No closing rerun.** The trace and pin legs gave `insert256`'s rates with both controls beside them, and nothing in
  Shoal changed for a rerun to measure.

## Limitations

- **In process alone.** Every leg ran a cluster of one in the driver's process, as X21's did; no side cluster ran, since
  the step was held to the line in process, and replication's own costs are X21's record.
- **The allocator's settings are the lab's, not a node's.** Every side of the third run ran mimalloc's collection at its
  ceiling and its purge off, ~~which no deployed node does; a node's polls meet both until O194 and O195 are taken~~
  the first of which every deployed node runs since O194 was applied (2026-12-09); a node's polls meet the purge's
  bursts until O195 is taken.
- ~~**The floor is measured, not named.** The control shows a stall of about 50 µs on both hosts that no kernel event
  traced explains; judged per arm, the clause holds the index's longest poll to the control's longest, not to a cause.~~
  **On europa the floor is named, not its trigger.** It is a stall of the host's memory, met on both CCDs at once
  ([Resolved #434](../../appendix/resolved/memory-wide-stalls.md)). What in the load brings it is not known, and titan's floor of about 50 µs in the control is
  not traced.
- ~~**The index's own longest poll is up to 50 µs on europa and 65 on titan in F162's timing**, past its 20 µs
  budget. A stall landing on one of those is what passes 100 µs, and where a step's time goes past its budget is not
  yet found ([O196](../../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)).~~ Since O196 a step holds
  20 µs at the median in F162's timing on both hosts. ~~**What passes 100 µs on europa's lab is not attributed**: a stall
  of about 100 µs inside a unit, with no page fault, met seven times as often a second by the index as by the control.~~
  What passes 100 µs on europa's lab is its memory's stall inside a unit ([Resolved #434](../../appendix/resolved/memory-wide-stalls.md)).
- **Short arms**: a 30 s window an arm, as X21's, short of the 970 EVO's change of flush, and a merge of an index of at
  most a few hundred commits: an index of thousands holds more runs ([O193](../../appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits)).
- **The timed and pages legs are the first run's**, under the allocator's defaults; neither judges a poll.

## Related

[M27](milestones.md#m27-ordered-scans-by-declared-order), [F162](../../features/order-index-storage.md),
[X21](declared-order-priced.md), [W8](declared-order.md), [W12](performance.md#the-budgets),
[Q40](contract.md#q40-how-a-declared-order-is-kept-2026-11-19),
[O193](../../appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits),
[O194](../../appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations),
[O195](../../appendix/optimizations.md#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds),
[O196](../../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it),
[Resolved #434](../../appendix/resolved/memory-wide-stalls.md).
