# M27's exit on the lab

**Run 2026-11-22.** This is the record of [M27](milestones.md#m27-ordered-scans-by-declared-order)'s exit: the declared
order as built ([F163](../../features/declared-order.md) to [F169](../../features/shql-ordered-scan.md)) judged as its
first step was ([M27's first step on the lab](m27-index-lab.md)), on X21's legs in process on europa and titan against
[W12](performance.md#the-budgets)'s declared-order line, and then on a side cluster beside the reference cell, by
[W7's budget](isolation.md#the-budget), with titan's A/B of the reference cell before M27 and at its exit.

**The answers.**

- **The index holds W12's line on its own part, but for one get p99 on titan by 8 µs.** `on` against `off`, every
  insert p99, every saturation figure and every step held on both hosts. Titan's `rw50` get p99 was 551 µs against
  `off`'s 518, inside the clause's bound of 618 but its range above `off`'s by 8 µs. The step clause held on every arm
  against the longer of the ALU and memory controls, by 7 to 37 µs where the index's polls passed 100 µs at all.
- **An entry's index work at apply is 1,197 ns on europa and 2,471 on titan**, and a write's job cpu `on` against `off`
  1.08 to 1.21.
- **Ordered reads of whole rows are held by their devices' share, a read a partition.** An ordered page walks each
  partition alone ([O197](../../appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone)),
  so the scans' share of 75 ms a second binds read by read: in process 12 to 14 partitions a second on a disk, where
  X21's rule 2 asked 250 to 500, and on the side cluster 1,315 rows a second alone after a restart and 210 beside the
  cell. A read of entries from the index alone read 54,370 to 345,687 entries a second at one in flight on europa's SSD
  and mixed layouts and 47,713 to 64,014 on titan's mixed, but 83 to 123 on a disk layout and 5,742 on titan's SSD,
  each index page there a read the share pays for.
- **Beside an ordered read of entries the cell keeps W7's budget**: its read p99 3.03 ms against 3.01 before, its insert
  p99 33.1 ms against 31.9, every round within both, every stream's every sequence handed out once, 4,194,304 entries
  in 30.8 s.
- **Beside an ordered read of whole rows its insert p99 held and its read p99 did not**: 1.41 ms against 0.84 before,
  1.67 times. The cost is the read's first minutes: a device's cost a byte is learned from nothing, slowly, from reads of
  one small record each, and the scans held titan's SSD busy 272 to 377 ms a second in the first 120 s. The cell's read
  p99 was 2.96 ms over the read's first 300 s and 0.92 after them, the medians of its seconds
  ([item 449](../../appendix/resolved/scan-cost-taught-by-device-bytes.md)).
- **What a read of whole rows teaches a device holds every scan after it.** After each round's read of rows, ordered
  scans alone read 429 entries a second and 2.13 rows a second, where after a restart they read 284,585 and 1,315; and
  an ordered read of entries teaches its device nothing, so on a device nothing else scans it is held to no share at all
  (item 449).
- **The reference cell is unchanged by M27** on titan, every figure of three arms within before and after.
- **Of the fifteen predictions, nine held and six missed** ([below](#the-predictions-judged)), and the exit found
  nine defects, three of them fixed in the exit's own changes ([below](#what-was-found-on-the-way)). ~~M27 is not
  delivered until the user has decided on the misses and the open items~~ M27 was delivered on 2026-12-30, once the
  user had decided on the misses of [its exit run again](m27-exit-again.md#decided-with-the-user-2026-12-30)
  ([below](#before-m27-is-delivered)).

## The question

M27's first step showed the index held W12's line where X21's spike did not. Does it hold it wired into the product, at
apply on every copy, committed by every job and merged beside the compactor, with an ordered page and a client's
ordered scan reading it? Does the reference cell keep W7's budget beside a client's ordered read of a declared table,
of its entries and of its whole rows? And how fast does a cluster read a placement value in order, alone?

## How it was judged

**In process**, as the first step was: X21's rule 1 on its sides `placed` (the table partitioned by its whole key),
`off` (placed by its declared order, the index never opened) and `on` (the product's index), at the median over the
rounds, on the index's part, `on` against `off`, with `on` against `placed` recorded as W8's placement plus the index,
[as decided with the user](m27-index-lab.md#decided-with-the-user):

- **p99**: the insert p99, and the get p99 on `rw50`, within `max(1.10 × off, off + 0.1 ms)`, the ranges overlapping;
- **saturation**: inserts a second at depth 256 within 10% of `off`'s, the ranges overlapping;
- **steps**: no poll of the index's commits, its merges or a merge's following of its partitions past the longer of
  100 µs and the longer control's longest stretch over the arm's rounds, the ALU control's and the memory control's
  ([Resolved #434](../../appendix/resolved/memory-wide-stalls.md)).

X21's rule 2 is read again on the pages leg. Every side ran under the allocator's two lab settings, its periodic
collection at its ceiling and its purge off ([O194](../../appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations),
[O195](../../appendix/optimizations.md#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds)),
~~which no deployed node takes~~ the first of which every deployed node takes since O194 was applied on 2026-12-09, and
the second none.

**On the side cluster**, by W7 as M25's and M26's rounds were: the cell's read and insert p99 over a whole read's own
seconds within `max(1.10 × before, before + 0.1 ms)` of the window before it, at the medians; no eviction pass begun by
the process's memory; no scan step past 100 µs. Every ordered read is held to `Series`: 64 streams of 65,536 sequences,
every one handed out once.

The predictions were written before any run
([predictions.md](../../../../shoal-spike-scan/results/m27-exit/predictions.md)) and not amended.

## What was run

### The build and the hosts

- **In process**: the lab branch `m27-exit-lab` in `target/lab/m27-exit/wt`, never merged, made at each run's commit
  by its apply script: X21's harness on the product's order index, its switches, the two controls on every shard and
  every poll timed by its own cpu, the `off` side leaving the index unopened, and X21's driver reading through the
  product's ordered scan. europa (Ryzen 9 7945HX, four shards, its Optane at `/optane/x21` and its disk, the client on
  cpus 12 to 15) and titan (Ryzen Embedded V1756B, Zen1, two shards, its 970 EVO at `/xfs/x21` and its disk, the client
  on cpus 6 and 7), each in a unit of its own with locked memory unlimited. The scripts are X21's,
  [x21-lab.sh](../../../../shoal-spike-scan/results/x21-lab.sh) and [x21-host.sh](../../../../shoal-spike-scan/results/x21-host.sh)
  (`SIDES="placed off on"`, `TIMED_SIDES=on`), and the tables come from
  [x21-report.py](../../../../shoal-spike-scan/results/x21-report.py).
- **The side cluster**: `m27` on the lab's three hosts, M23's cores, a factor of three, 6 GiB a node, every scan
  setting its default. europa runs six shards and leads by a weight of two; titan and hyperion run five each on their
  970 EVOs at `/xfs/shoal-m27`. The schema is shoal-spike-scan's `SeriesLab` (`src/serieslab.rs`): the scans spikes'
  cell beside `Series`, a stream's values by sequence, `#[shoal(partition, place)] stream`, `#[shoal(partition, order)]
  seq` and `#[shoal(cover)] value`, `spread = 4`, so each stream's partitions lie over four tablets. The driver is the
  bench's, `m27 bench run` on europa, its ordered reads a client's through its pages
  ([F168](../../features/bench-ordered-scans.md)). One znver1 build at `eb629510` in a clean worktree (`m27-node`
  sha256 `e2fb0b81…1ce137b`, `m27` `e0d93fc3…20f79cef`). The script is
  [m27-exit-lab.sh](../../../../shoal-spike-scan/results/m27-exit-lab.sh) and the tables come from
  [m27-exit-report.py](../../../../shoal-spike-scan/results/m27-exit-report.py).
- **The hosts**: the tmdb node stopped on each, the maintenance timers held, the governors at `performance`, all put back
  by every run, every change in the runs' host-changes files. Every host was identical to its snapshot after the side
  cluster's rounds.

### The runs

| Run, 2026-11-22 (UTC) | The product | Legs | Records |
| --- | --- | --- | --- |
| First, 10:08 to 11:49 | `8e9bcfde`, driver `10b04e5f` | writes, mixes, timed; the pages leg failed on its mixed layout (items 443, 444) | [x21](../../../../../shoal-benchmarks/shoal-spike-scan/results/m27-exit/x21), [report](../../../../shoal-spike-scan/results/m27-exit/report.md); the failed pages in [first-pages](../../../../../shoal-benchmarks/shoal-spike-scan/results/m27-exit/first-pages) |
| Pages, 13:21 to 18:33 | `ac512536`, items 443 and 444 fixed, driver `2219bc48` | pages, four layouts | `x21/<host>/pages-*` |
| Titan's A/B, 18:38 to 18:42 | `a26fb208` against `ac512536` | the reference cell, three arms, eight rounds | [m27-ab](../../../../shoal-spike-scan/results/m27-ab/3b4d4916) |
| The SSD layout again, 18:58 to 19:29 | `eb629510`, item 447 fixed, driver `bdb43c53` | pages, the SSD layout | [pages-ssd](../../../../shoal-spike-scan/results/m27-exit/pages-ssd), [report](../../../../shoal-spike-scan/results/m27-exit/pages-ssd/report.md) |
| The side cluster's quick pass, 19:32 to 20:02 | `eb629510` | one round, short arms | not kept |
| The side cluster's rounds, 20:07 to 22:52 | `eb629510` | four rounds | [captures](../../../../../shoal-benchmarks/shoal-spike-scan/results/m27-exit/captures), [side-report.md](../../../../shoal-spike-scan/results/m27-exit/side-report.md) |

The writes legs are the first run's: X21's sides rotated by round, eight rounds of `insert100` and `insert256`, four of
`rw50` and `update100`, every arm a 10 s warmup and a 30 s window. The pages leg's SSD layout is the run on item 447's
fix, which changes only how an index's runs merge; its other three layouts are the run at `ac512536`.

**The side cluster's rounds**, each on a cluster bootstrapped fresh and destroyed after:

- **load**: the cell's first 100,000 rows and every row of `Series` written, a few seconds of reads and a short arm of
  ordered scans;
- **a restart** of every node and a settle, so every row starts from its archives;
- **entries**: the cell (`rw50`) alone, then the cell beside an ordered read of every stream of `Series` in turn, its
  entries, each warmed 100 s past the 970 EVOs' change of flush
  ([Resolved #351](../../appendix/resolved/the-cells-fall-is-the-drives.md));
- **rows**: the cell beside an ordered read of every stream's whole rows, the read cut at the event's bound of 1,200 s;
- **alone**: ordered scans of one stream after another, entries and whole rows, 120 s each, nothing beside;
- **fresh**: a restart, and the same again.

**The quick pass** found that the alone step ran on a cost a byte the rows' walks before it had taught each device, so
`fresh` was added before the rounds: each device's cost learned again from its own scans. The predictions were not
amended, and prediction 13 is judged on `alone`, as written.

## The writes legs

Medians over the rounds with their ranges in brackets; latencies in microseconds. Every figure of every side is in
[the report](../../../../shoal-spike-scan/results/m27-exit/report.md).

### The p99 and saturation clauses, on the index's part

| Host | Arm | Figure | `placed` | `off` | `on` | `on` ÷ `off` | `on` ÷ `placed` | Judged on the index's part |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| europa | insert100 | insert p99 | 2,205 [2,132, 2,357] | 2,420 [2,249, 2,507] | 2,599 [2,501, 2,658] | 1.074 | 1.179 | held (bound 2,662) |
| europa | insert256 | inserts a second | 126,003 [117,909, 129,998] | 119,865 [107,374, 123,740] | 108,746 [106,192, 109,691] | 0.907 | 0.863 | held |
| europa | rw50 | insert p99 | 2,029 [1,522, 2,173] | 2,492 [2,394, 2,568] | 2,353 [2,243, 2,482] | 0.944 | 1.160 | held |
| europa | rw50 | get p99 | 530 [444, 591] | 647 [614, 672] | 586 [566, 622] | 0.906 | 1.106 | held |
| europa | update100 | update p99 | 924 [876, 961] | 1,002 [982, 1,042] | 1,040 [1,017, 1,089] | 1.038 | 1.126 | held |
| titan | insert100 | insert p99 | 16,933 [16,777, 17,154] | 16,892 [16,794, 17,105] | 17,023 [16,941, 17,252] | 1.008 | 1.005 | held |
| titan | insert256 | inserts a second | 20,068 [19,892, 20,345] | 20,085 [19,839, 20,265] | 20,195 [19,878, 20,374] | 1.005 | 1.006 | held |
| titan | rw50 | insert p99 | 16,990 [16,826, 17,154] | 17,031 [16,974, 17,465] | 16,998 [16,794, 17,089] | 0.998 | 1.000 | held |
| titan | rw50 | get p99 | 495 [488, 530] | 518 [511, 537] | 551 [545, 577] | 1.063 | 1.113 | **missed**: within the bound of 618, the ranges disjoint by 8 µs |
| titan | update100 | update p99 | 13,963 [13,910, 14,033] | 13,898 [13,697, 13,959] | 13,828 [13,787, 13,910] | 0.995 | 0.990 | held |

Europa's `insert256` lost 9.3% of `off`'s inserts a second to the index, inside the clause's 10%, the ranges
overlapping; against `placed` it was 0.863, the placement's own cost W8 records beside it.

### The step clause

| Host | Arm | Rounds | The index's longest µs | The ALU control's / the memory control's longest µs | Index polls past 100 µs | Judged |
| --- | --- | ---: | ---: | --- | ---: | --- |
| europa | insert100 | 8 | 113 | 110 / 150 | 10 of 245,537 | held by 37 µs |
| europa | insert256 | 8 | 119 | 106 / 129 | 44 of 635,761 | held by 10 µs |
| europa | rw50 | 4 | 117 | 65 / 124 | 5 of 84,720 | held by 7 µs |
| europa | update100 | 4 | 51 | 76 / 116 | 0 of 12,531 | held |
| titan | insert100 | 8 | 84 | 114 / 93 | 0 of 11,501 | held |
| titan | insert256 | 8 | 107 | 108 / 128 | 2 of 184,081 | held by 21 µs |
| titan | rw50 | 4 | 65 | 118 / 109 | 0 of 11,798 | held |
| titan | update100 | 4 | none | 113 / 101 | 0 of 0 | held, no commit in its window |

No poll past 100 µs named a merge's following of its partitions as its phase.

### An entry's cost at apply

The timed leg, four rounds of `insert100` on `on` with each entry's index work timed at apply: **1,197 ns** on europa
and **2,471 ns** on titan, against F162's lab's 1,077 and 2,334. A write's job cpu, `on` against `off`, was 1.08 to 1.21
across the arms of both hosts, the following's second put of each merged partition among it.

## The pages leg

Pages of 100 days of a sensor, archived after two restarts, one in flight, over loopback through the client's ordered
scan. `covering` is a page of entries from the index alone, `each` a page of whole rows, each partition walked from its
archives (O197), and `keys-ordered` X21's way: the index's keys in order, then a pipelined get of each, which a scan's
pace never holds. The device time a partition is the device's busy time over the partitions read, and the paced rate
what the scans' share of 75 ms a second lets through at it.

| Host | Layout | `covering`, entries a second | Index pages a page | `each`, partitions a second | Device ms a partition, `each` | Paced, `each` | `keys-ordered` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| europa | day-major, ssd | 54,370 [48,091, 57,608] | 4.2 | 2,765 [2,725, 2,799] | 0.008 | 8,985 | 88,094 |
| europa | day-major, mixed | 290,170 [271,478, 295,010] | 8.0 | 13 [9, 15] | 5.402 | 14 | 398 |
| europa | day-major, disk | 123 [111, 189] | 7.2 | 14 [14, 16] | 5.338 | 14 | 352 |
| europa | sensor-major, mixed | 345,687 [309,455, 385,520] | 5.9 | 89 [68, 112] | 0.742 | 101 | 4,542 |
| titan | day-major, ssd | 5,742 [4,598, 6,019] | 8.8 | 476 [473, 484] | 0.106 | 705 | 31,007 |
| titan | day-major, mixed | 47,713 [46,696, 49,258] | 11.8 | 11 [9, 15] | 5.560 | 13 | 503 |
| titan | day-major, disk | 83 [38, 188] | 10.4 | 12 [10, 14] | 6.007 | 13 | 322 |
| titan | sensor-major, mixed | 64,014 [61,869, 65,903] | 7.9 | 72 [22, 90] | 0.659 | 114 | 2,511 |

**A page of whole rows reads at its devices' share**, its partitions a read each: the paced figure is what the share
lets through at the device time a partition took, and every layout read at it or under it. On a disk that is 13 or 14
partitions a second, a seek each, where X21's rule 2 asked 250 to 500; `keys-ordered`, unpaced, read 322 to 503.

**A covering page reads at its index's device's share where its index pages are device reads.** On a disk layout the
index lies on the disk, and 7 to 10 index pages a page at a seek each held it to 83 and 123 entries a second. On titan's
SSD layout a page read 8.8 index pages, each from the SSD, and the pace held it to 404 to 525 index reads a second, the
SSD busy 3.7% to 4.7% of each arm; the same pages before the restart, before any whole row had taught the device a cost,
read 57,666 to 61,357 entries a second, the SSD busy 44% to 46% of the arm ([item 449](../../appendix/resolved/scan-cost-taught-by-device-bytes.md)).
Every archived page here ran after the driver's check, which reads 50 sensors' whole rows a partition at a time and so
teaches the device its cost. Europa's Optane reads an index page fast enough that the share leaves it 54,370.

Titan's SSD layout held 51 to 60 runs at the run at `ac512536`, where europa's held 15 to 20: a commit landing under a
merge stranded runs no merge took again ([Resolved #447](../../appendix/resolved/order-index-merges-strand-no-run.md)).
On the fix it held 14 or 15 and europa's 13, and its covering page read 8.8 index pages where it had read 45.

## The side cluster

Medians over the four rounds, the range in brackets. The whole set is
[side-report.md](../../../../shoal-spike-scan/results/m27-exit/side-report.md), from the slimmed captures in
[captures](../../../../../shoal-benchmarks/shoal-spike-scan/results/m27-exit/captures), with the inventory's host changes in
[m27-exit-host-changes.txt](../../../../../shoal-benchmarks/shoal-spike-scan/results/m27-exit/m27-exit-host-changes.txt).

### The cell beside an ordered read

| | Beside entries | Beside whole rows |
| --- | --- | --- |
| Read p99 before, ms | 3.01 [2.91, 3.04] | 0.840 [0.829, 1.01] |
| Read p99 during, ms | 3.03 [2.99, 3.03] | 1.41 [1.39, 1.43] |
| Read p99 after, ms | 3.38 [3.30, 3.40] | none: the read was cut at 1,200 s |
| Read p99 during / before | 1.00 [0.997, 1.04] | 1.67 [1.41, 1.70] |
| Read p99 during / mean of before and after | 0.953 [0.938, 0.959] | |
| Rounds within W7's read budget | 4 of 4 | 0 of 4 |
| Read p99, the read's first 300 s / after them, medians of its seconds, ms | | 2.96 [2.95, 2.99] / 0.92 [0.89, 0.96] |
| Insert p99 before / during, ms | 31.9 / 33.1 | 36.4 / 34.1 |
| Insert p99 during / before | 1.04 [1.03, 1.05] | 0.939 [0.900, 0.952] |
| Rounds within W7's insert budget | 4 of 4 | 4 of 4 |
| Reads a second before / during | 1,709 / 1,715 | 1,592 / 1,662 |
| Handed out | 4,194,304 entries in every round | 236,032 to 327,936 rows, cut at 1,200 s |
| Whole read, s | 30.8 [29.6, 31.4] | |
| Entries or rows a second during | 133,186 [131,072, 139,810] | 210 [196, 257] |
| Scan steps past 100 µs in the capture | 0, none counted (item 450, since resolved) | 7.5 [5, 10] |
| Longest scan step, µs | none counted | 196 [161, 249] |
| `Resident` evictions | 0 | 0 |

The cell alone, after the restart, ran 1,720 reads a second [1,702, 1,738], its read p99 3.58 ms [3.53, 3.60] and its
insert p99 32.3 ms [31.6, 32.9]. Its reads are of archived rows then, and of resident ones by the rows capture, which
follows with no restart: hence 3.01 ms before an ordered read of entries and 0.840 before one of rows.

**The read p99 beside whole rows is its read's first minutes.** In the two rounds read minute by minute, the cell's
read p99 was 0.8 to 0.9 ms before the read, about 3 ms in its first four minutes, and under 1 ms again within eight.
Those minutes are where the
devices' cost a byte was still climbing from nothing: each node's own figures show titan's scans holding its SSD busy
272 to 377 ms a second in the read's first 120 s, and hyperion's 78 to 267, against the share's 75, and 30 to 96 in the
180 s after. A device's cost is learned in windows of a mebibyte, each raising it at most 1.75 times, and a mebibyte of
`Series` rows walked one partition at a time is about 7,000 reads (item 449).

**The read of rows was cut, never wrong.** At 210 rows a second a read of 4,194,304 would take five and a half hours;
each cut read handed out its rows in order, its client refusing none. The read of entries handed out every stream's
every sequence once in every round.

**The long steps are captures preempted on the Zen1 hosts**: 3 to 6 a capture on titan and hyperion of about 100,000
steps, at 114 to 249 µs, most of them past 100 µs by the wall and not by their own cpu, with involuntary switches inside
them, the residual M23 found ([item 353](../../appendix/resolved/capture-allocations.md)) at 0.4 a 10,000 where
Big's was 11.4. Europa's longest was 23 to 33 µs. Beside entries no step was counted at all: an ordered page of entries
is in no class's figures ([item 450](../../appendix/resolved/ordered-index-steps-counted.md), since resolved: its pages are
counted and each hold of its core by a step of its index is a scan step, which [the exit again](m27-exit-again.md#the-scan-steps) reads).

### Ordered scans alone

| | After the rows' read (`alone`) | After a restart (`fresh`) |
| --- | --- | --- |
| Entries a second | 429 [395, 634] | 284,585 [276,378, 299,714] |
| A scan's first page of entries, s | 4.25 [2.91, 6.59] | 0.0056 [0.0055, 0.0060] |
| Whole streams of entries in 120 s | 0 [0, 1] | 520.5 [506, 548] |
| Whole rows a second | 2.13 in every round | 1,315 [1,094, 1,613] |
| A scan's first page of rows, s | 120, the arm's end | 7.07 [3.26, 7.50] |
| Whole streams of rows in 120 s | 0 | 2 |

Each node's scan pace over those arms, from its own figures a second:

| | Rows beside the cell | Entries `alone` | Rows `alone` | Entries `fresh` | Rows `fresh` |
| --- | --- | --- | --- | --- | --- |
| Titan's cost a byte at the end, ns | 5,426 [3,035, 6,200] | 4,996 [3,035, 5,652] | 2,235 [1,887, 4,576] | none learned | 276 [61, 825] |
| Hyperion's, ns | 6,345 [6,094, 7,322] | 6,345 [6,094, 7,322] | 7,102 [3,561, 7,322] | none learned | 324 [89, 883] |
| Europa's, ns | 85.7 [47.9, 98.3] | 85.7 [47.9, 98.3] | 75.2 [32.0, 122] | none learned | 11.7 [4.2, 76.2] |
| Titan's and hyperion's scan busy, ms a second | 61 and 71 | 0 and 0 | 3.3 and 0.16 | 0 and 0 | 73 and 80 |
| Titan's and hyperion's pages' takes waited, s | 495 and 601 | 45 and 76 of 120 | 177 and 45 of 120 | 0 | 25 and 71 of 120 |

An ordered read of entries counts no scan busy time and teaches its device no cost, alone or beside the cell: its index
reads take their bytes from the pace but are no scan read in flight. So after a restart it read with no cost to pay,
held by the byte ceiling alone, and after the rows' read it paid the cost their walks had taught, about 6 µs a byte, a
4 KiB index page 25 ms of the share. A cost is learned again only from a mebibyte of scan reads, which at that cost takes
80 s inside the share, and an ordered read of entries reads none. Its first page took 4.25 s.

**A bench gap**: the bench records an ordered page with no time and every page under its client's first member, so a
capture's ordered page times and member shares are not figures and the report prints neither
([item 451](../../appendix/resolved/ordered-pages-recorded-by-tablet.md), since resolved: an ordered read's pages are its tablets', each under the
member that answered it, and a client's page is given no time).

## The reference cell before and after

Titan, the Zen1 host (Ryzen Embedded V1756B), under the `performance` governor: `shoal-workload` built for znver1 at the
commit before M27 took the index up (`a26fb208`) and at the exit's (`ac512536`), each arm eight rounds, the first side
alternating, as M24's and M26's were ([m24-ab-host.sh](../../../../shoal-spike-scan/results/m24-ab-host.sh)). Item 447's
fix after it changes only a declared table's merges, which no arm here has.

| Arm | Figure | Before | After | After ÷ before | Ranges |
| --- | --- | ---: | ---: | ---: | --- |
| `macro/grid/unsorted/r50/1024` | operations a second | 8,003 [7,928, 8,254] | 8,109 [7,640, 8,233] | 1.013 | within |
| | read p99 µs | 398 [368, 414] | 399 [366, 413] | 1.004 | within |
| | write p99 µs | 14,837 [13,063, 16,502] | 14,957 [14,443, 17,528] | 1.008 | within |
| `macro/grid/unsorted/r100/1024` | operations a second | 70,709 [62,955, 73,538] | 70,918 [64,473, 73,336] | 1.003 | within |
| | read p99 µs | 839 [796, 898] | 833 [817, 889] | 0.994 | within |
| `macro/get_ephemeral` | operations a second | 64,492 [59,248, 68,471] | 62,523 [50,972, 65,912] | 0.969 | within |
| | get p99 µs | 417 [370, 539] | 439 [405, 466] | 1.051 | within |

Every figure of every arm is in [the report](../../../../shoal-spike-scan/results/m27-ab/3b4d4916/report.md), the
builds' hashes in its `builds.txt`.

## The predictions, judged

| Prediction | Result | Held |
| --- | --- | --- |
| 1. The p99 clause on the index's part on every arm on both hosts | Every arm but titan's `rw50` get p99: 551 against 518, inside the bound of 618, the ranges disjoint by 8 µs | **No** |
| 2. The saturation clause on the index's part on both hosts | europa 0.907, titan 1.005, the ranges overlapping | Yes |
| 3. The step clause on every arm on both hosts; no long poll in a merge's following | Every arm within the longer control, by 7 µs at the least; none in the following | Yes |
| 4. `on` against `placed`: europa 0.86 to 0.95 at depth 256, titan 0.93 to 1.02 | europa 0.863, titan 1.006 | Yes |
| 5. An entry's index work at apply 0.8 to 1.8 µs on europa, 1.8 to 3.5 on titan | 1,197 and 2,471 ns | Yes |
| 6. A write's job cpu `on` against `off` within 1.25 | 1.08 to 1.21 | Yes |
| 7. Rule 2: whole rows on a disk 250 to 500 partitions a second; entries at least 30,000 a second on every layout | Whole rows on a disk 14 and 12, held by the share; entries 83 and 123 on the disk layouts and 5,742 on titan's SSD | **No** |
| 8. W7's read clause beside an ordered read of entries | 3.03 ms against 3.01, every round | Yes |
| 9. W7's insert clause beside it | 33.1 ms against 31.9, every round | Yes |
| 10. Beside whole rows the insert clause holds and the read p99 is within 1.15 times | Inserts held; reads 1.67 times, in the read's first minutes | **No** |
| 11. No `Resident` eviction pass beside an ordered read | None | Yes |
| 12. Every ordered read hands out every stream's every sequence once | Entries every round; rows cut at 1,200 s with 6% to 8% handed out | **No** |
| 13. Alone, at least 200,000 entries and 20,000 whole rows a second | `alone` 429 and 2.13; `fresh` 284,585 and 1,315 | **No** |
| 14. No scan step past 100 µs beside an ordered read | Beside rows 5 to 10 a capture, preempted captures on the Zen1 hosts; beside entries none counted | **No** |
| 15. The reference cell differs by no disjoint range on any arm | Every figure within | Yes |

**Prediction 1** missed by the ranges alone: titan's get p99 rose 6.3% with the index, its median inside the bound by
67 µs, and `on`'s lowest round above `off`'s highest by 8 µs. Europa's same figure fell with it.

**Prediction 7** asked a whole row a disk's seek, as X21's spike read it, and an ordered page's entries from cached index
pages. The product paces both as a background scan: a read of whole rows pays its device's time a partition from a share
of 75 ms a second, 13 or 14 seeks a second on a disk, and a covering page pays for every index page its device reads.

**Prediction 10** missed in the read's first minutes, while each device's cost a byte climbed from nothing; once it had,
the cell's read p99 was back at its before. **Prediction 12** missed by the event's bound, not by what was handed out.
**Prediction 13** missed on `alone` by what the rows' read taught the devices, and on `fresh` by whole rows, each a read
the share pays for: 1,315 a second against 20,000. Its entries half held after a restart, at 284,585, but unpaced
(item 449). **Prediction 14** missed by the Zen1 hosts' preempted captures, at 0.4 a 10,000.

## What was found on the way

| Item | What | Where it stands |
| --- | --- | --- |
| [443](../../appendix/resolved/ordered-index-paced-by-its-own-device.md) | An ordered page's index reads were paced by its archives' device | Resolved at `ac512536` |
| [444](../../appendix/resolved/ordered-page-ends-short-when-paced.md) | An ordered page of whole rows never ended short for its device | Resolved at `ac512536` |
| [445](../../appendix/resolved/scan-map-reads-paced-by-their-device.md) | A scan's reads of its table's map are paced by its archives' device | ~~Open, Low~~ Resolved before the exit again: a page's map reads take their map's own device's pace |
| [446](../../appendix/resolved/scans-served-in-turn.md) | One principal's scans past a shard's places can starve | ~~Open, Medium, reproduced and its test ignored~~ Resolved before the exit again: a scan gives a free place way to another of its principal's that waited longer |
| [447](../../appendix/resolved/order-index-merges-strand-no-run.md) | A commit landing under an order index's merge stranded runs | Resolved at `eb629510` |
| [448](../../appendix/resolved/order-index-merges-a-level-at-once.md) | An order index merges one stretch at a time, so commits pile up past a manifest's 256 runs | ~~Open, High, modelled~~ Resolved before the exit again: one merge a level at once, and a commit at a full manifest waits |
| [449](../../appendix/resolved/scan-cost-taught-by-device-bytes.md) | A device's cost a byte is taught by a lone small record's read, the index's reads teach nothing, and it holds every later scan | ~~Open, Medium~~ Resolved before the exit again: a read charged and taught the pages it reads, at least 4 KiB each, and the index's reads holding places |
| [450](../../appendix/resolved/ordered-index-steps-counted.md) | An ordered page of entries is counted in no scan class's pages or steps | ~~Open, Low~~ Resolved before the exit again: a page of entries one of its class's pages, and each hold of its core by a step of its index a step of a kind of its own; its timing found [item 455](../../appendix/resolved/ordered-chunks-placed-apart.md) |
| [451](../../appendix/resolved/ordered-pages-recorded-by-tablet.md) | The bench records an ordered page with no time, under its client's first member | ~~Open, Low~~ Resolved before the exit again: each page its tablets read recorded under the member that answered it, and no client page given a time |
| [455](../../appendix/resolved/ordered-chunks-placed-apart.md) | An ordered page of entries' index step that places a chunk can hold its core past 100 µs | Found by item 450's timing; resolved before the exit again: each chunk placed in a step of its own after the core is offered up, its root serialized into a buffer reserved at its size |
| [461](../../appendix/resolved/ordered-entries-handed-out-in-place.md) | An ordered page of entries' step of 256 entries can hold its core past 100 µs on its own cpu | ~~Open, Low on europa: found by item 455's attribution, a step's own work at most once a read~~ Resolved before the exit again: a step's entries copied back to back into its chunk's kept buffers and the page's place taken once a step, a step's own cpu about halved on europa |
| [462](../../appendix/resolved/ordered-range-copy-held-to-its-answer.md) | A pool's first ordered range read can hold its core past 100 µs on its own cpu | ~~Open, Low on europa: found by item 461's attribution, a range read's own work in a run's first read, twice in 24 reads~~ Resolved before the exit again: a range's copy of each delta map held to what it can answer, a fifth of what it copied, and a page's range read and chunks kept by its shard from page to page |
| [463](../../appendix/resolved/scan-turn-after-asking-again.md) | A principal's new scan gives its place way to its own shed scans that never ask again | ~~Open, Medium: a regression of Resolved #446, found by Resolved #461's workspace run, `one_principals_waits_never_take_every_waiting_place` failing alone 6 of 20 runs at `b37d9285`~~ Resolved before the exit again: a scan holds a turn only once it has asked again since it was first shed |

[O197](../../appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone), an ordered page
of whole rows walking each partition alone, was measured here for the first time.

## What it says for the design

The index wired into the product is the index its first step measured: an entry's apply costs a microsecond or two, its
commits and merges hold no shard past the host's own floor, and an undeclared table pays nothing. Where the exit missed,
it is in what the product does with an ordered read once the index has answered: it reads as a background scan,
paced by a share of its devices' time, and that share is charged by a cost each device learns from the scans' own reads.
An ordered read meets that learning at both its ends. Its index's reads teach nothing, so a read of entries is held to
no share; and its whole rows are a read a partition, so a read of small rows teaches a cost of its whole latency a
record, climbing for minutes and then holding every scan after it. Item 449 is that learning's, not the index's; O197
is where a read of whole rows would stop paying a read a partition.

## Before M27 is delivered

**Run again on the fixes** on 2026-11-27 and 28 ([M27's exit again](m27-exit-again.md)): every item below fixed and
O197 applied, eight of its sixteen predictions held, six missed and two held in part, and it found items 467 and 468.
Its misses were put to the user [there](m27-exit-again.md#before-m27-is-delivered), and decided on 2026-12-30
([the decisions](m27-exit-again.md#decided-with-the-user-2026-12-30)): M27 is delivered, each miss recorded.

Six predictions missed and the exit left items open, and the plan asks for every miss to be taken to the user before
M27 is delivered. These are put to the user:

- **Prediction 1**, titan's get p99 by its ranges: record as missed, or run titan's `rw50` again.
- **Whether an ordered read is paced as a background scan**, which predictions 7, 10 and 13 rest on, and whether to take
  O197 within M27. Taken (decided on 2026-11-22), and applied since: a step of an ordered page's partitions is one walk
  of their keys in the index's order, its records read in one wave
  ([O197](../../appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone)).
- **Item 449**, the cost a byte's learning, which leaves a read of entries paced by nothing and holds every scan after a
  read of small rows: to fix before M27 is delivered, and then the side cluster's rounds again.
- **Item 448**, the merges one at a time, which within hours at the exit's loads would refuse a declared table's commits
  and end its compactor on a shard: to fix within M27. Fixed since ([Resolved #448](../../appendix/resolved/order-index-merges-a-level-at-once.md)).
- **Item 446**, scans past a shard's places: which of its two fixes. The turn among a principal's scans, chosen with the
  user on 2026-11-26 and built since ([Resolved #446](../../appendix/resolved/scans-served-in-turn.md)); the queue on the shard is [O198](../../appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard), ~~not taken~~ taken since (2026-12-10).
- **Prediction 14**, the Zen1 hosts' preempted captures, M23's residual: record as missed.
- **Item 461**, a step of 256 entries past 100 µs on its own cpu at most once a read on europa, found by
  [Resolved #455](../../appendix/resolved/ordered-chunks-placed-apart.md)'s attribution once no step placed a chunk:
  whether to fix it before M27 is delivered, and how (a cheaper hand-out, or fewer entries a step). Fixed since by the
  cheaper hand-out ([Resolved #461](../../appendix/resolved/ordered-entries-handed-out-in-place.md)), a step's entries
  as many as before.
- **Item 462**, a pool's first ordered range read past 100 µs on its own cpu, twice in 24 reads on europa, found by
  Resolved #461's attribution: its range read alone, in a run's first read, one with 32 minor faults. Whether it is to
  be fixed before M27 is delivered, and how (a page's buffers kept by its shard, or fewer entries a step while cold).
  Fixed since by the first and by a range's copy of each delta map held to what it can answer
  ([Resolved #462](../../appendix/resolved/ordered-range-copy-held-to-its-answer.md)), a step's entries as many as
  before.
- **Item 463**, #446's turn kept for 500 ms by a scan that never asks again, so a principal asking each page under a new
  scan's identity is shed by its own shed scans: #446 was to be fixed before M27 is delivered, so this is too, unless
  the user decides otherwise. Fixed since by a scan holding its turn only once it has asked again since it was first
  shed, chosen with the user on 2026-11-26, the principal's share left as it was
  ([Resolved #463](../../appendix/resolved/scan-turn-after-asking-again.md)).

## Limitations

- **One cluster, one declared table, one row size**: `Series`' rows are about 150 bytes, the worst case for a cost
  learned a record at a time, and its 64 streams of 65,536 sequences a read of whole rows could not finish beside the
  cell.
- **The writes legs ran on `8e9bcfde`**, before items 443, 444 and 447 were fixed. None of the three touches a write's
  apply or a commit, and 447 only which runs a merge takes: the writes legs' indexes held at most 1 to 8 runs over an
  arm's 40 s, where titan's pages leg's index, loaded far longer, held 51 to 60.
- **The writes report's delta peak is negative** (`-32.1` and `-85.9` MiB on europa's `on`): a lab figure's bug, its
  cause not traced, and nothing is judged on it.
- **Prediction 13 is judged on `alone`, after a read of rows**, as written; `fresh` was added after the quick pass found
  `alone` reading on what the rows' walks taught, and is set beside it.
- **The bench's ordered pages carry no time or member** (item 451, since resolved: a member, and no time, since a
  client's answer carries none), so no page time or member share of an ordered read is recorded, and an ordered page
  of entries no scan step (item 450, since resolved).
- **The cell's windows before a read of rows are of resident rows**, since the rows capture follows the entries capture
  with no restart, so its before is lower than the entries capture's, and its read clause is judged against that.
- **The in-process covering pages all ran after the driver's check**, whose whole rows taught each device its cost, so no
  archived covering page read on a device its own reads had taught; the resident ones before the restart read unpaced.

## Related

[M27](milestones.md#m27-ordered-scans-by-declared-order), [M27's first step on the lab](m27-index-lab.md),
[X21](declared-order-priced.md), [W8](declared-order.md), [W7](isolation.md#the-budget),
[W12](performance.md#the-budgets), [F162](../../features/order-index-storage.md) to
[F169](../../features/shql-ordered-scan.md), [F128](../../features/device-time-pace.md),
[M26's exit](m26-exit.md), [M25's exit](m25-exit.md).
