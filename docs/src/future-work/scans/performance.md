# W12. Performance, and the benchmarks that judge it

## Context

Performance is critical (R20), and scans and listings have to be benchmarkable by `shoaladm bench`
(R26). The two are one requirement: every choice on these pages is a claim about what something
costs, and a claim with no arm that would show the difference is not one this book accepts
([Optimizations](../../appendix/optimizations.md)). This page says what is compared with what, what
the driver has to gain, what a run records, which numbers are budgets, and what would make a number
wrong. The budgets are hypotheses until the spikes set them.

## What exists today

- **`shoaladm bench` runs a schema's own workload against a cluster of its own**, built from a copy of
  an inventory with every root, port and directory moved ([F66](../../features/dataset-benchmarks.md)).
  A table arm is `{mix}/b{bundle}[/{override}]/{event}`; an object arm
  `{mix}/s{size}/c{concurrency}[/{override}]/{event}` ([S15](../../object-storage/performance.md#an-arm)).
- **Events are cut into before, during and after.** A fault is cut at its marks and its recovery; a
  background operation from when it was asked for to when it was done (`cut_background`,
  `shoal-loadgen/src/events.rs:100`), and judged by `p99_ratio_permille`, the during p99 over the before
  (`:122`). The events today are none, kill, stop, rebalance, decommission, remove, repair, backup,
  device_fail, device_add, deep_scrub, device_drain and, since [F115](../../features/bench-scans.md),
  scan (`EventKind`, `shoal-loadgen/src/spec.rs`).
- **A scan arm and the `scan` event** ([F115](../../features/bench-scans.md)): whole scans of a table
  through every member's admin walk, the pages' partitions, rows, bytes and loop holds kept by member
  in each window.
- **A driver is handed kinds a schema supplies** and counts bytes both ways in every window
  ([F69](../../features/driver-operation-kinds.md)); a run keeps each host's device counters and each
  member's memory ([F71](../../features/bench-device-memory.md)), and since F104 the eviction passes by
  their cause ([F104](../../features/memory-in-a-capture.md)).
- **One table can be driven at an offered rate beside the main load** ([F72](../../features/bench-paced-stream.md)).
- **The lab's procedure** for a before and after: each side a clean worktree at its commit, built for
  `znver1`, the tmdb node stopped and the governor at `performance` for the run, rounds alternating, and
  a difference a result only when the two sides' intervals are disjoint
  ([Benchmarking](../../performance/benchmarking.md#before-and-after-on-the-lab)).

## The design

### What is compared with what

Every experiment is two arms that differ in one thing, in the manner of the workload grid's isolating
pairs.

| Experiment | Held constant | What it tells | Where |
| --- | --- | --- | --- |
| The reference cell alone, and beside a full scan | Hosts, the cell, the scanned table | **The budget**: what a scan costs a foreground | [X16](spikes.md#x16-the-walk-beside-the-foreground), every gate from M23 |
| The walk as it stands, and rebuilt | The table, the hosts | What each of W5's steps buys | [X17](spikes.md#x17-a-page-rebuilt) |
| Archive reads one at a time, and in runs | The table, larger than memory | What disk order buys a scan | X17 |
| Scan work in the medium queue, and in a scan queue | The table, the cell | Whether a get's loads wait behind a scan | X16, X17 |
| A fixed ceiling, and idle time with a ceiling and a trickle | The device | Which pace holds the foreground and how fast a scan goes | [X18](spikes.md#x18-table-reads-paced-by-idle-time) |
| A scan on followers, and on leaders | The table, the cluster | What preferring followers is worth to writes | M25; the bench's driver measured by [X38](copies-two-ways.md) (2026-11-14): followers then leaders against every voter alike read as fast and cost the cell and a paced stream the same, leading copies answering 0.36 of the pages against 0.48 |
| A scan dealt to lanes a member and taken by whoever is free, and read from a fixed copy a tablet | The table, the cluster | What a member's fixed share costs a scan where devices differ: on the lab 5.1 times beside the cell and 2.66 times alone on `Big`, 17.8 times on `Keyword`, the cell's figures overlapping | [X38's control](copies-two-ways.md#the-control-the-rotated-driver-at-the-same-commit) (2026-11-14) |
| Pages at `One`, and at `Quorum` | The scan | What one barrier a group costs | M25 |
| A scan unfiltered, filtered and projected | The table | What a filter and a projection save, and cost | M24: ✅ measured at [its exit](m24-exit.md#what-a-row-costs-a-scan-alone) (2026-11-12). Each reads every record at the unfiltered scan's rate; a filter keeping a row in a hundred puts 1% of the bytes on the wire, a projection of two fields 3.4% |
| A table larger than memory after a restart, and one resident | The scan | The archived path against the resident one | X16, X17 |
| A table placed by its whole key, and the same declaring an order | The workload | What an order index costs gets and writes, and buys ordered scans | [X21](spikes.md#x21-declared-order-priced), M27 |
| A listing of a bucket of inline objects, and of striped ones | The bucket's size | What inline bytes cost a listing | [X19](spikes.md#x19-the-edges), M26 |

### What the driver gains

[W1](prerequisites.md#the-benchs-scan-kind-and-scan-event) places these before the first gate:

- **A scan operation kind** ✅ ([F115](../../features/bench-scans.md)): one operation is a whole scan, timed
  page by page, its rows and bytes counted in every window, so an arm of scans alone measures a scan's
  own rate. Built as an arm of its own, `scan/{Table}[/c{n}]/none`, since a supplied kind is one query.
- **A `list` kind** for a bucket's arms, the same for a listing. ✅ Built at M26 ([F161](../../features/bench-listings.md)): `--list-buckets` makes an arm `list/{Bucket}[/c{n}]/none` of whole listings, each page recorded under its member, its entries counted as its rows.
- **An `order` kind** for a declared table's arms ✅ Built at M27 ([F168](../../features/bench-ordered-scans.md)): `--order-tables` makes an arm `order/{Table}[/rows][/c{n}]/none` of ordered scans of one placement value after another, each drawn from the preload's rows, in entries or with `--order-rows` whole rows, and the `scan` event reads a declared table `--event-table` names one value in order.
- **A `scan` event** ✅ for a table ([F115](../../features/bench-scans.md)), ~~a listing's at M26~~ and since M26 ✅ a listing's, `--event-table` naming a bucket ([F161](../../features/bench-listings.md)), appended to `EventKind`: a full scan of a named table or a listing of a named
  bucket is asked for at `--event-at` beside the main load, and the run is cut at its marks by
  `cut_background`, from when it was asked for to when it finished. The arm is
  `{mix}/b{bundle}/scan`, such as `rw50/b1/scan`.

```mermaid
flowchart LR
    warm["warm-up,<br>not measured"]
    before["before: the cell<br>alone"]
    ask["the scan is asked for<br>at --event-at"]
    during["during: the cell<br>beside the scan"]
    done["the scan's<br>last page"]
    after["after: the cell<br>alone again"]
    judge["judged: p99_ratio_permille,<br>the budget's rule"]
    warm --> before --> ask --> during --> done --> after --> judge
```

### What a run records

| Figure | Of | From |
| --- | --- | --- |
| Rows, partitions and MiB a second, a node | The scan | The driver's windows and the node's scan counters ([W10](api.md#node-counters)) |
| Time to its first page, and a page's latency | The scan | The driver |
| Read and write p99 before, during and after, and `p99_ratio_permille` | The foreground | The windows, cut by the event |
| Eviction passes by their cause | Each member | F104's counters; any `Resident` pass during a scan fails the budget |
| Pages shed, by cause, and short pages, by why they ended | Each member | The scan counters |
| The longest step a scan held a loop for | Each member | The scan counters; over 100 µs fails the budget |
| Device bytes read a byte handed out | Each host | F71's device counters against the scan's bytes |
| Cpu-seconds a GiB scanned | Each node | Samples of every thread beside the run, as the store comparison takes them |
| The scan budget's peak | Each member | The scan counters |

### The budgets

Hypotheses, each set by a spike before the gate that is judged by it:

- **The foreground**: beside one full scan a node at its default ceiling, the reference cell's read
  and write p99 within `max(1.10 × alone, alone + 0.1 ms)` at the median, intervals overlapping; no
  `Resident` eviction pass; no loop step over 100 µs ([W7](isolation.md#the-budget)). Set by X16 and
  X18; judged at M23 and at every gate after. X18 (2026-10-30, [its record](table-reads-paced.md))
  found the insert clause held on the lab's SSDs at 32 MiB a second a device and the read clause at
  no pace tried, its median held only with a page's runs in flight cut to two; ~~M23's plan sets the
  pace, or this budget, from it~~ M23's plan set the pace from it with the user on 2026-10-31, a share
  of each device's busy time at 75 ms a second ([F128](../../features/device-time-pace.md)), this budget
  loosened only if the exit misses the read clause. At M23's exit (2026-10-31, [its record](m23-exit.md))
  the read clause held at 1.07 times beside a whole scan of `Big`. The step clause missed, one step in
  460 past 100 µs, nine in ten of them a sorted table's large resident partitions'
  ([item 350](../../appendix/resolved/encode-copy-deadline.md)).
  Decided with the user the same day ([the decisions](m23-exit.md#decided-with-the-user-2026-10-31)):
  item 350 is fixed in M23, and the exit's rounds are run again with a cell whose feed does not wrap,
  a control beside them. The insert clause is read on them as defined, and the step clause on a
  step's own work, a step past 100 µs by the wall alone named as O147's, which follows M23. Item 350
  is fixed since 2026-11-01 ([Resolved #350](../../appendix/resolved/encode-copy-deadline.md)). A
  step's own cpu holds the interrupts its cpu takes on the lab's kernels, which ~~may be~~ were
  thought to be what its light steps past 100 µs are
  ([item 353](../../appendix/resolved/capture-allocations.md)). The rounds again ran on 2026-11-03
  ([their record](m23-exit.md#the-rounds-again)). The step clause missed on the remainders already
  placed after M23: europa's `Keyword` encode steps, `Big`'s long captures (O154) and steps past
  100 µs by the wall alone (O147, measured since 2026-11-10: moving the workers took those steps off and
  cost the cell a quarter of its inserts, so `own` was kept). The read clause beside `Big` missed at 1.14 times
  ([item 359](../../appendix/resolved/the-cells-own-climb.md)). ~~Both are the user's to decide.~~ The user decided on 2026-11-04
  ([the decisions](m23-exit.md#decided-with-the-user-2026-11-04)): the step clause met, its remainders apart, each after M23, and the read clause
  held against a twin of its arm, whose scan read almost nothing and whose cell rose as far. M23 closed.
  Six rounds attributed them on 2026-11-02: they are the steps' own work, the shard on the NIC's cpu
  passing no more often than the rest and passing as often once the NIC moved off it. Fixed in M23 on 2026-11-02 ([Resolved #353](../../appendix/resolved/capture-allocations.md)): timed by its parts, no part of a capture held them but the allocator inside its allocations, so every node's unit purges freed memory at 100 ms and a capture allocates each collection once; six rounds took the Zen1 hosts' long `Big` captures from 21.8 to 11.4 a 10,000, and the rest is [O154](../../appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop), optional, after M23.
  At M24, beside a client's scan over the wire ([its exit](m24-exit.md)), a resident scan filled the link until
  [F147](../../features/scan-link-pace.md) paced it. [Its confirmation](link-pace.md#the-confirmation) (2026-11-14) held
  the insert clause at the median beside every resident scan, and the read clause against a twin of its arm, a paced
  bulk flow of the scan's rate ([Resolved #391](../../appendix/resolved/paced-scan-reads-and-inserts.md)). The step
  clause was met with its remainder apart
  ([O180](../../appendix/optimizations.md#o180-a-paced-resident-scans-encode-steps-run-past-their-bound-on-their-own-cpu-about-once-in-ninety)),
  as decided with the user. That remainder was placed on 2026-11-30 ([the record](link-pace.md#the-encode-steps-long-tail-o180))
  and kept apart: the kernel's work inside the steps, a paced socket's sends from TCP's pacing timer on the shard's cpu
  and the allocator's purge, not the steps' own.
- **A scan's own rate**, idle: at least half of what its devices read sequentially, up to the ceiling.
  Set by X18; judged at M23, decided 2026-10-29 ([W42](scan-speed.md)): on the lab's SSDs the ceiling,
  100,800 of X16's `Big` partitions a second a node, where the walk reads 33,900. Since
  [F128](../../features/device-time-pace.md) the ceiling is the device's share of time as well,
  which binds idle or not: on a 970 EVO about 32 MiB a second, some 32,000 of `Big`'s partitions a
  second a node, and on the Optane the byte ceiling's 100,800. The idle check cannot tell a node with
  no foreground from one whose foreground is warm, so a scan alone is held to its share too. Since X17's reads
  half (2026-10-30) the walk with reads in flight reaches it, and in runs reads 3.6 to 6.6 times it
  unpaced ([its record](page-rebuilt.md#what-it-says-for-the-design)). Judged at M23's exit (2026-10-31): a scan of `Big` alone,
  loaded once, read 50,600 partitions a second, 19.8 MiB a second of a 970 EVO, its share binding;
  the share's 75 ms buys about 20 MiB, not the 32 its choice read off X18 ([the record](m23-exit.md)).
  Decided with the user the same day: the share stays at 75 ms and M23's rate is what it buys. The
  rate is read again at the segments
  [O149](../../appendix/optimizations.md#o149-larger-wal-segments-keep-a-tablets-records-together-four-times-longer)
  sets once it is done after M23, where the same share bought 35 MiB a second. **Read again**
  (2026-11-09, [O149](../../appendix/optimizations.md#o149-larger-wal-segments-keep-a-tablets-records-together-four-times-longer)): 40 MiB is the
  default, and in its rounds a scan of `Big` after a restart, beside the rounds' paced stream of 200
  inserts a second into `Keyword`, read 69,600 partitions a second for the cluster and 26.7 MiB a second
  of a Zen1 host's 970 EVO at the share's 75 ms, against 29,500 and 13.9 at 10 MiB in the same rounds.
  The exit's 50,600 and 19.8 were a scan of `Big` with nothing beside it, so the two pairs are not one
  series. **W12's rate is the share's at 40 MiB segments.**
- **A scan's cost**, alone at its rate: at least ten partitions a device read, and at most a fifth of
  X16's cpu a partition on the Zen1 hosts, about 15 µs, where X16 measured 0.99 reads and up to 73 µs.
  Set by [X17](spikes.md#x17-a-page-rebuilt) and [X37](spikes.md#x37-a-tablets-records-together-priced);
  judged at M23 ([W42](scan-speed.md)). Measured 2026-10-30: met by a walk in runs over merges in
  key order on a table loaded once, 11.1 partitions a device read and 5.6 µs a partition on the Zen1
  hosts, and by nothing over a hash map's order; after twenty minutes of churn 9.9 partitions a read
  (9.5 on the Zen1 hosts) and 6.0 µs, just under the reads' line, which M23's plan judges
  ([X37's record](tablet-records-together.md#after-churn)). Judged at M23's exit (2026-10-31): 10.5 partitions a device
  read on the Zen1 hosts loaded once and 10.6 after an hour's churn, both lines held; 22.6 µs of a
  Zen1 host's cpu a partition gross at its pace, past the 15, and 10.1 above its idle node; 12.2 gross
  at 40 MiB segments ([the record](m23-exit.md), O149); 37.5 partitions a device read on the Zen1 hosts at
  40 MiB, the default since 2026-11-09, and 28.2 µs gross beside the paced stream against 56.2 at 10 MiB,
  no idle sampled there ([O149](../../appendix/optimizations.md#o149-larger-wal-segments-keep-a-tablets-records-together-four-times-longer)). Decided with the user the same day: **the budget
  is a scan's own cpu, above its idle node**, so held at 10.1 µs. X17's figures, which set it, were
  gross at an unpaced rate, where the idle node came to under half a microsecond a partition; at a
  paced rate the gross figure is mostly the idle node's quarter core spread over the partitions the
  pace lets through.
- **An empty table**: one page a hosting shard. Set by [X19](spikes.md#x19-the-edges); ✅ set 2026-11-07
  ([its record](the-edges.md)): a tablet its counters call empty is skipped on the loop, a counter's read, as
  they are for a table never written and an unsorted table whose deletes were compacted. 4096 such tablets
  were about 12.5 ms of four shards' pages at one a tablet. A sorted table emptied by deletes is read until a merge
  rewrites its dead chains, 8,192 dead records in 1.9 s.
- **A listing**: entries a second a node, beside the same foreground budget. Set by X19; ✅ measured
  2026-11-07 reading whole rows, 901 entries a second a member at 16 KiB on titan at the pace and 9,823 at
  1 KiB, a page a tablet, each page about 0.3 ms of the device's 75 ms share and 1.2 ms a megabyte. With its
  fields kept apart, required before M26, M26's exit sets the line; ~~X19's estimate is about 350 device bytes an
  entry, 30,000 to 45,000 entries a second a member at the same pace~~ by that fit a dense bucket of 64 objects a
  tablet would list about 14,000 a second a member at the same pace, and a sparse one of four a tablet about
  1,000 either way, until M24's pages cover several tablets ([X19's record](the-edges.md#e3-a-listing-of-inline-objects)).
  The fields are kept apart since [F155](../../features/listing-fields-apart.md) (2026-11-17): in process on the Optane a page a tablet read 842 device bytes an
  entry for fields alone against 17,179 whole at 16 KiB, and its fields record is 320 bytes an entry whatever the
  object's size. On the lab ([F155's record](../../features/listing-fields-apart.md#performance)), a page a tablet of a
  bucket of sixty-four 16 KiB objects a tablet listed 4,987 entries a second a member for fields alone on titan and
  26,016 on europa, against 1,871 and 5,996 whole, at the product's pace; most of what it read beyond its records was
  the archive map, read ahead for a next tablet its driver never asked (O181, [built](map-ahead-own-tablets.md) on
  2026-11-30). ~~M26's exit sets the line.~~ ✅ Set by
  [M26's exit](m26-exit.md) (2026-11-18): a client's listing of a cluster of three, its pages over every executor's
  tablets, lists 26,463 entries a second [25,964, 27,201] of a bucket of 262,144 objects of 16 KiB held inline, every
  row archived, and 95,020 of one of 64 KiB objects held as stripes, at the product's pace, beside which the cell kept
  W7's budget at the medians. Inline's read 1,268 device bytes an entry on the 970 EVOs, three entries a read, its
  fields records lying in about one merge job's stretch a row
  ([O191](../../appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)).
- **A declared order**: what a get and an insert of a declared-order table may lose against the same
  table placed by its whole key. ~~Set by X21 before M27~~ Set by [X21](declared-order-priced.md) on 2026-11-19
  ([Q40](contract.md#q40-how-a-declared-order-is-kept-2026-11-19)): its insert and get p99 at 32 in flight within
  `max(1.10 × placed, placed + 0.1 ms)` at the median, the ranges overlapping; its inserts a second at 256 within 10% of
  the whole key's, the ranges overlapping; and no loop step past 100 µs the whole key's table does not take. X21's
  spike missed it, europa's p99 1.114 of the whole key's and both hosts' saturated rate 0.918 and 0.967, the index's own
  part 2.7 to 3.8%, so M27's first step redesigns the index and is judged by this line before the rest is built.
  **Judged on 2026-11-21** ([the record](m27-index-lab.md)): [F162](../../features/order-index-storage.md) held it on
  the index's part, `on` against `off`, as decided with the user, since the placement alone cost europa 0.944 of the
  whole key's rate and 1.060 of its p99. The step clause, held to the host's floor read by a control task, missed by
  10 µs on europa's `insert100` alone
  ([O196](../../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)),
  with mimalloc's collection and purge set aside on every side. With O196 applied
  ([its run](m27-index-lab.md#o196-on-the-lab)) it held on seven arms of eight and missed by 12 µs on europa's `insert256`, where the polls past
  100 µs are stalls inside a unit. Those are europa's memory system's, memory-wide under that load, so the clause is
  judged against a control that reads memory too, beside which it held, 122 µs against 144
  ([Resolved #434](../../appendix/resolved/memory-wide-stalls.md)).

### Where it runs

On the lab, by its procedure: titan and hyperion (Zen1, the 970 EVO), europa (the Optane), a disk on
each since 2026-10-06; every number labelled by host, cpu and governor; a side cluster of the bench's
own, never the tmdb cluster; eight rounds or more for the budget, the sides alternating.

### What would make a number wrong

- **A table smaller than memory**, or a scan run before a restart, measures the resident path alone.
  The budget's scan is of a table larger than memory, after a restart, so most partitions come from
  archives.
- **A driver on a node's cores.** On europa a loop leg's nodes and its driver share a host; the driver
  is pinned clear of every shard and object executor, as the lab's procedure says.
- **Pages shed most of the time.** A scan that was mostly refused looks gentle. Sheds are recorded,
  and a run with more shed than read pages is not a measurement of the budget.
- **A governor left at `performance`**, or the tmdb node left running: the procedure's first lines,
  and a stopped bench's leftovers checked after.
- **A comparison across datasets or inventories**, which `compare` refuses already.

### `shoal-bench`

No workload is added to `shoal-bench`'s macro layer, which is to be retired in favour of `shoaladm
bench` ([todos](../../appendix/todos.md)). A scan's figures live in `shoaladm bench` captures.

## Alternatives rejected

**A scan measured alone.** Its rate says nothing about R20; every gate is judged beside a foreground.

**Workloads in `shoal-bench`.** A second harness for something the first one is replacing.

**A synthetic benchmark of a page in process.** That is a spike's job, X17's, and its numbers decide a
design; they are never a capture.

## What it costs

A run of the budget is the cell's arms three times over, for three scans, on three hosts, eight
rounds: hours of the lab a gate.

## What it breaks

Nothing. A new kind and an appended event leave every existing arm's id and digest as they are.

## Invariants to uphold

- **Every gate's exit is a measurement beside a foreground**, labelled by host, cpu and governor.
- **An event is appended to `EventKind`, never interleaved**, so no arm's id moves.
- **A budget is stated before the work it judges.**

## Prerequisites

[W1](prerequisites.md#the-benchs-scan-kind-and-scan-event)'s bench row.

## How it would be measured

This page is how.

## Acceptance tests

| Test | Gate | Proves |
| --- | --- | --- |
| `a_scan_kind_times_a_whole_scan_page_by_page` | M22 | A scan arm's windows count its rows, pages and bytes |
| `a_scan_event_is_cut_at_its_marks` | M22 | The run is cut from the scan's asking to its last page |
| `an_arm_beside_a_scan_keeps_its_id` | M22 | `rw50/b1/scan` is a new arm and every other arm's id and digest are unchanged |
| `a_list_kind_drives_a_buckets_listing` | M26 | A bucket arm lists, counting entries |

## Related

[W7](isolation.md) for the budget's design; [S15](../../object-storage/performance.md), the page this
follows; [F66](../../features/dataset-benchmarks.md) and [F69](../../features/driver-operation-kinds.md)
for the bench; [Benchmarking](../../performance/benchmarking.md#before-and-after-on-the-lab) for the
lab's rules.
