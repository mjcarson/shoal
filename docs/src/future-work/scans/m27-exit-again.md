# M27's exit again, on its fixes

**Run 2026-11-27.** M27's exit ([the first run](m27-exit.md), 2026-11-22) missed six of its fifteen predictions and
left items open, and the user decided to fix them before M27 is delivered. This is the exit run again on those fixes,
judged as the first run was and set beside it:

- X21's legs in process on europa and titan against [W12](performance.md#the-budgets)'s declared-order line;
- the side cluster's four rounds beside the reference cell, by [W7's budget](isolation.md#the-budget);
- and titan's A/B of the reference cell, the first exit's build against this one's.

**The answers.**

- **The index holds W12's line on titan and misses three clauses on europa, each by a little.**
  - *Titan* held every p99, saturation and step clause, its `rw50` get p99 among them.
  - *Europa's depth-256 inserts* were 0.894 of `off`'s, past the clause's 10%, where the first run's were 0.907.
  - *Europa's `update100` p99* was inside its bound with its ranges disjoint by 13 µs.
  - *Europa's `insert100`*: its longest index poll was 141 µs against the longer control's 131.
  - *An entry's index work at apply* is 1,143 ns on europa and 2,372 on titan.
- **A page of whole rows is one walk, and reads three times as fast where its device is not a seek a partition.**
  - *In process*: 8,403 partitions a second on europa's SSD and 1,664 on titan's, 3.0 and 3.5 times the first run's.
    Sensor-major on the mixed layouts it read 282 and 242.
  - *Day-major on a disk* it is still a seek a partition, 11 to 18 a second.
  - *On the side cluster*: whole rows alone after a restart read 3,513 a second, 2.7 times the first run's 1,315.
- **Beside an ordered read of entries the cell keeps W7's budget in every round.** Its read p99 was 1.04 times its
  before and its insert p99 1.04, and every stream's every sequence was handed out once. The read is paced now: 18,283
  entries a second, 229 s for the whole read.
- **Beside a read of whole rows the first minutes no longer cost the cell, but its read clause missed in three rounds
  of four.** Its read p99 was 1.19 times its before over the whole read, the scans within their share throughout. The
  first run's was 1.67 times, with 2.96 ms in the read's first 300 s. Its inserts held.
- **What a read of whole rows teaches a device no longer holds the scans after it.**
  - *Alone after it*, ordered entries read 0.956 times as fast as after a restart, and whole rows 1.36 times.
  - *In any read's first minutes* no device's scans passed their share: 64.6 ms a second at most, where the first
    run's reached 377.
- **The fixes' own figures**:
  - no ordered page failed at sixteen in flight (item 446), where the first run's failed 28 to 31 of 33 to 36;
  - an index held at most 15 runs (item 448);
  - every ordered page is recorded under the member that answered it (item 451);
  - the index's steps are counted (item 450).
- **The reference cell is unchanged** on titan from the first exit's build to this one, every figure of three arms
  within.
- **Of sixteen predictions eight held, six missed and two held in part**, and the run found two items:
  - titan's covering pages on a mixed layout are paced far under their share (item 467, [since
    resolved](../../appendix/resolved/scan-cost-taught-by-device-wakes.md));
  - on the Zen1 hosts an index step passes 100 µs on its own cpu about once in a hundred (item 468, [since
    resolved](../../appendix/resolved/ordered-index-steps-by-their-cost.md)).

  M27 is not delivered until the user has decided on the misses ([below](#before-m27-is-delivered)).

## The question

What do the fixes change, run as the first exit ran? It asked six things again:

- whether the index still holds W12's line on its own part, titan's `rw50` get p99 among it, now that a declared table's
  queries name their keys ([Resolved #441](../../appendix/resolved/key-named-beside-its-identity.md)) and its merges
  run a level at once ([Resolved #448](../../appendix/resolved/order-index-merges-a-level-at-once.md));
- whether an ordered page of whole rows reads more than a partition a seek once a step of its partitions is one walk
  ([O197](../../appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone));
- whether the cell keeps W7's budget beside a read of whole rows once a device learns its cost from the blocks its
  scans read ([Resolved #449](../../appendix/resolved/scan-cost-taught-by-device-bytes.md));
- whether ordered scans alone read as fast after a read of whole rows as after a restart;
- whether any device's scans pass their share in a read's first minutes;
- and whether an ordered page of entries' steps, counted since
  [Resolved #450](../../appendix/resolved/ordered-index-steps-counted.md) and shortened by
  [#455](../../appendix/resolved/ordered-chunks-placed-apart.md),
  [#461](../../appendix/resolved/ordered-entries-handed-out-in-place.md) and
  [#462](../../appendix/resolved/ordered-range-copy-held-to-its-answer.md), stay inside 100 µs on the lab's hosts.

## How it was judged

As the first run was ([its rules](m27-exit.md#how-it-was-judged)):

- **In process**, X21's rule 1 on the index's part, `on` against `off`, at the median over the rounds: the p99 clause,
  the saturation clause and the step clause against the longer of the ALU and memory controls; X21's rule 2 on the pages
  leg.
- **On the side cluster**, W7's read and insert clauses over a whole read's seconds, no eviction pass begun by the
  process's memory, every ordered read held to `Series`.

Three figures are new, read where the fixes made them countable:

- **each member's scan busy time** over an ordered read's first 120 s and the 180 s after, from its own figures a
  second, against the share of 75 ms a second (item 449's fix);
- **an ordered read's pages by the member that answered them**, which the bench records since
  [Resolved #451](../../appendix/resolved/ordered-pages-recorded-by-tablet.md);
- **a capture's scan steps by kind**, the index's among them, by the wall and by their own cpu, over the capture alone.

The predictions were written before any run
([predictions.md](../../../../shoal-spike-scan/results/m27-exit-again/predictions.md)) and not amended. They are numbered
as the first run's, and 16 is new.

## What was run

### The build and the hosts

- **One commit, `f364a106`** (the predictions' own, on every fix), built for znver1 three ways:
  - in process, the lab branch `m27-exit-again-lab` in `target/lab/m27-again/wt` (never merged): the first exit's two
    lab commits cherry-picked onto it, its merge hook moved into each merge's own task, which
    [Resolved #448](../../appendix/resolved/order-index-merges-a-level-at-once.md) made of the compactor's loop, and
    each timed future keeping its own phase, since merges of several levels now poll in turn on one thread; driver
    `d8473e9f…`, node `3765eaa1…`;
  - the side cluster's `m27-node` and `m27` in a clean worktree at the commit (`ef0b9895…` and `eaa4359a…`);
  - titan's A/B's `shoal-workload` at `eb629510`, the first exit's side cluster's build (`bb5ec185…`), and at the commit
    (`d053112e…`).
- **The hosts are the first run's** ([its hosts](m27-exit.md#the-build-and-the-hosts)), with one change that is not a
  fix: titan and hyperion boot 7.0.0-44 since [X44](host-settings-priced.md) (2026-11-27), where the first run's ran
  7.0.0-34. europa ran 7.0.0-38 both times.
- **The scripts are the first run's**, unchanged: [x21-lab.sh](../../../../shoal-spike-scan/results/x21-lab.sh) and
  [x21-host.sh](../../../../shoal-spike-scan/results/x21-host.sh) in process (`SIDES="placed off on"`, `TIMED_SIDES=on`),
  [m27-exit-lab.sh](../../../../shoal-spike-scan/results/m27-exit-lab.sh) on the side cluster, on the first run's dataset,
  and [m24-ab-host.sh](../../../../shoal-spike-scan/results/m24-ab-host.sh) for titan's A/B. The reports read this run
  beside the first: [x21-report.py](../../../../shoal-spike-scan/results/x21-report.py)'s `--before` and
  [m27-exit-report.py](../../../../shoal-spike-scan/results/m27-exit-report.py)'s `--again --before`.

### The runs

| Run (UTC) | The product | Legs | Records |
| --- | --- | --- | --- |
| The quick passes, 2026-11-27 19:52 to 20:38 | `f364a106` | every in-process leg once on both hosts, then the side cluster's one round on short arms | not kept |
| In process, 2026-11-27 20:38 to 01:39 on europa and 03:10 on titan | `f364a106` on the lab branch (`693981ab`), driver `d8473e9f` | writes, mixes, timed, and pages on four layouts | [x21](../../../../../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again/x21), [report](../../../../shoal-spike-scan/results/m27-exit-again/report.md) |
| Titan's A/B, 2026-11-28 03:11 to 03:14 | `eb629510` against `f364a106` | the reference cell, three arms, eight rounds | [ab](../../../../../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again/ab), [report](../../../../shoal-spike-scan/results/m27-exit-again/ab/report.md) |
| The side cluster's rounds, 2026-11-28 03:14 to 06:06 | `f364a106` | four rounds | [captures](../../../../../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again/captures), [side-report.md](../../../../shoal-spike-scan/results/m27-exit-again/side-report.md) |

Every leg is the first run's, at its rounds: X21's sides rotated by round, eight rounds of `insert100` and `insert256`,
four of `rw50` and `update100` and of the timed leg, every arm a 10 s warmup and a 30 s window, and the pages leg's
four layouts four rounds each, the layouts' order rotated by round. Unlike the first run, every leg ran on one build,
so the pages leg's SSD layout ran beside its other three, where the first run's was run again on item 447's fix.

**Every host was put back.** Each host's hold and its restore are in its `host-changes.txt`, and every host matched its
snapshot after the in-process legs but europa, whose snap package had refreshed itself between them
(`snapd-27738` to `snapd-28332`), which nothing here does.

## The writes legs

Medians over the rounds with their ranges in brackets; latencies in microseconds. Every figure of every side is in
[the report](../../../../shoal-spike-scan/results/m27-exit-again/report.md), beside the first run's.

### The p99 and saturation clauses, on the index's part

| Host | Arm | Figure | `placed` | `off` | `on` | `on` ÷ `off` | The first run's | Judged on the index's part |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |
| europa | insert100 | insert p99 | 2,245 [1,981, 2,331] | 2,393 [2,245, 2,492] | 2,617 [2,443, 2,658] | 1.094 | 1.074 | held (bound 2,632) |
| europa | insert256 | inserts a second | 125,506 [108,874, 135,055] | 119,274 [114,331, 123,964] | 106,682 [102,140, 109,934] | 0.894 | 0.907 | **missed**: past 10%, the ranges disjoint |
| europa | rw50 | insert p99 | 2,243 [2,154, 2,374] | 2,451 [2,165, 2,554] | 2,591 [2,335, 2,677] | 1.057 | 0.944 | held (bound 2,697) |
| europa | rw50 | get p99 | 582 [552, 636] | 624 [550, 656] | 635 [580, 672] | 1.017 | 0.906 | held (bound 724) |
| europa | update100 | update p99 | 952 [854, 977] | 1,062 [1,050, 1,089] | 1,124 [1,102, 1,195] | 1.059 | 1.038 | **missed**: within the bound of 1,168, the ranges disjoint by 13 µs |
| titan | insert100 | insert p99 | 16,925 [16,794, 17,056] | 16,876 [16,794, 17,023] | 16,925 [16,859, 17,089] | 1.003 | 1.008 | held |
| titan | insert256 | inserts a second | 20,046 [19,880, 20,159] | 20,258 [19,915, 20,501] | 20,244 [19,931, 20,364] | 0.999 | 1.005 | held |
| titan | rw50 | insert p99 | 17,039 [16,908, 17,285] | 17,080 [16,908, 17,695] | 17,146 [16,843, 17,727] | 1.004 | 0.998 | held |
| titan | rw50 | get p99 | 565 [552, 590] | 549 [521, 582] | 588 [529, 609] | 1.072 | 1.063 | held (bound 649), the ranges overlapping |
| titan | update100 | update p99 | 13,885 [13,804, 13,976] | 13,984 [13,951, 14,049] | 13,935 [13,844, 13,959] | 0.996 | 0.995 | held |

**Titan's `rw50` get p99 held this time**, where the first run's missed by its ranges alone: `on` against `off` is
1.072 as it was 1.063, but `off`'s range now reaches 582 and `on`'s starts at 529.

**Europa missed twice, each by a little past what the first run held by.** At depth 256 `on` lost 10.6% of `off`'s
inserts a second, where the first run lost 9.3%, `on`'s best round 4,397 under `off`'s worst. `update100`'s p99 is
within its bound at the median and its ranges disjoint by 13 µs. Both declared sides moved there: `off`'s `update100`
p99 rose from 1,002 to 1,062 µs and its job cpu a write from 454 to 605 ns, which is where #441's key names fall,
on `off` and `on` alike as predicted; `on` against `off` moved from 1.038 to 1.059.

`on` against `placed` at depth 256, W8's placement and the index together, was 0.850 on europa and 1.010 on titan
(the first run's 0.863 and 1.006).

### The step clause

| Host | Arm | Rounds | The index's longest µs | The ALU control's / the memory control's longest µs | Index polls past 100 µs | Judged | The first run |
| --- | --- | ---: | ---: | --- | ---: | --- | --- |
| europa | insert100 | 8 | 141 | 105 / 131 | 18 of 244,011 | **missed by 9 µs** | 113, held by 37 µs |
| europa | insert256 | 8 | 117 | 112 / 211 | 48 of 637,026 | held by 93 µs | 119, held by 10 µs |
| europa | rw50 | 4 | 100 | 117 / 122 | 1 of 82,948 | held by 22 µs | 117, held by 7 µs |
| europa | update100 | 4 | 50 | 73 / 117 | 0 of 13,986 | held | 51 |
| titan | insert100 | 8 | 67 | 104 / 125 | 0 of 11,562 | held | 84 |
| titan | insert256 | 8 | 129 | 771 / 126 | 7 of 182,365 | held, by one round's ALU stretch | 107, held by 21 µs |
| titan | rw50 | 4 | 68 | 94 / 93 | 0 of 11,859 | held | 65 |
| titan | update100 | 4 | none | 1,816 / 92 | 0 of 0 | held, no commit in its window | none |

- **Europa's `insert100` passed its bound in two rounds of eight**, each against its own round's control too: round 5's
  longest poll 115 µs against 112, round 8's 141 against 115.
- **Titan's `insert256` held as the clause is written, and only so.** Its 129 µs is inside the ALU control's 771, a
  stretch of one round of eight, the control's median 105; against the memory control's 126 it is past by 3 µs, and in
  two rounds it passed its own round's control by 4 and 1 µs.
- **Where the long polls lay**, by the phase of each one's longest stretch:

  | Host | Arm | This run | The first run |
  | --- | --- | --- | --- |
  | europa | insert100 | unmarked 11, a commit's pages written 5, a merge's pages written 2 | a commit's pages written 3, a merge chosen and its run file made 6, a merge's pages written 1 |
  | europa | insert256 | unmarked 33, a commit's pages written 6, a commit's maps dropped 1, a merge's pages written 8 | a commit's pages written 7, a commit's maps dropped 2, a merge chosen and its run file made 32, a merge's pages written 3 |
  | europa | rw50 | a commit's maps dropped 1 | a merge chosen and its run file made 5 |
  | titan | insert256 | unmarked 5, a commit's pages written 1, a merge's pages written 1 | a merge chosen and its run file made 2 |

  "Unmarked" is where a merge's following of its partitions runs, since it marks no phase of its own, among whatever
  else of the commit set's polls began before its first mark. The first run named no long poll unmarked, and most "a
  merge chosen and its run file made". The two are not measured alike. Since Resolved #448 merges of several levels
  poll in turn on one thread, so the lab branch keeps each timed future's own phase across its polls. Before, the phase
  was the thread's, so a poll of the following could be named by the phase a merge's task had left there. So the
  following's long polls cannot be told apart here, and the first run's "none in the following" was likely mismeasured.

### An entry's cost at apply

The timed leg, four rounds of `insert100` on `on` with each entry's index work timed at apply: **1,143 ns** on europa
[1,135, 1,157] and **2,372 ns** on titan [2,348, 2,403], the first run's 1,197 and 2,471. A write's job cpu, `on`
against `off`, was 1.11 to 1.21 across the arms of both hosts (the first run's 1.08 to 1.21).

## The pages leg

Pages of 100 days of a sensor, archived after two restarts, one in flight, over loopback through the client's ordered
scan, as [the first run's](m27-exit.md#the-pages-leg): `covering` a page of entries from the index alone, `each` a
page of whole rows, a step of its partitions now one walk
([O197](../../appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone)), and
`keys-ordered` the index's keys then a pipelined get of each, which no pace holds.

| Host | Layout | `covering`, entries a second | The first run's | Index pages a page | `each`, partitions a second | The first run's | Device reads a partition, `each` | Paced, `each` | `keys-ordered` |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| europa | day-major, ssd | 64,228 [63,532, 65,414] | 54,370 | 4.2 | 8,403 [8,338, 8,486] | 2,765 | 1.11 | 19,588 | 95,228 |
| europa | day-major, mixed | 63,929 [63,005, 66,592] | 290,170 | 4.3 | 14 [8, 15] | 13 | 1.01 | 14 | 424 |
| europa | day-major, disk | 388 [340, 428] | 123 | 5.8 | 18 [14, 20] | 14 | 1.10 | 14 | 359 |
| europa | sensor-major, mixed | 72,745 [71,126, 72,900] | 345,687 | 3.8 | 282 [250, 291] | 89 | 0.35 | 278 | 4,400 |
| titan | day-major, ssd | 9,224 [9,063, 9,388] | 5,742 | 6.7 | 1,664 [1,624, 1,777] | 476 | 1.14 | 2,600 | 30,431 |
| titan | day-major, mixed | 624 [535, 1,344] | 47,713 | 6.8 | 11 [8, 13] | 11 | 1.00 | 11 | 463 |
| titan | day-major, disk | 518 [346, 639] | 83 | 4.2 | 18 [13, 27] | 12 | 1.08 | 12 | 283 |
| titan | sensor-major, mixed | 4,315 [3,104, 4,640] | 64,014 | 8.2 | 242 [230, 258] | 72 | 0.35 | 291 | 2,513 |

The index pages a page are its index's device's reads a page: the SSD's on the mixed layouts, where the index and the
maps lie and the archives do not.

- **A page of whole rows is one walk, and reads faster wherever its device is not a disk's seek a partition.**
  - *On the SSDs*: 8,403 a second on europa and 1,664 on titan, 3.0 and 3.5 times the first run's. They are the same
    reads, 1.11 and 1.14 a partition, in flight together.
  - *Sensor-major*, where a step's partitions lie together: a read covers about three, 0.35 a partition, so 282 and
    242 a second, 3.2 and 3.4 times.
  - *Day-major on a disk*, where each partition's record lies apart: still a seek a partition, 1.0 to 1.1 reads and
    5.3 to 6.7 ms of the disk's time a partition, so 11 to 18 a second, about what the share lets through. O197 reads
    them together and saves no seek.
- **A covering page pays for its index's pages on its device**, as since Resolved #449 every scan read does.
  - *On the disk layouts*: 4.2 to 5.8 index pages a page where the first run's read 7.2 to 10.4, so 388 and 518 entries
    a second, three and six times the first run's.
  - *On titan's SSD layout*: 9,224, 1.6 times, at about 620 index reads a second.
  - *On europa*: about 64,000 on the SSD and day-major mixed layouts alike, and 72,745 sensor-major. Before #449 the
    mixed layouts' SSD was taught nothing by the index's reads, and read 290,170 and 345,687.
- **Titan's day-major mixed covering page read 624 entries a second, a fifteenth of the same page on its SSD layout**
  ([item 467](../../appendix/resolved/scan-cost-taught-by-device-wakes.md), since resolved).
  It read about as many index pages a page from the same SSD, 6.5 to 7.2, so 39 to 92 of them a second, ~~the SSD busy 8
  to 14 ms a second against the share's 75~~ the whole drive's busy time 8 to 14 ms a second, its root's I/O with it,
  where the share is 75.
  - *Its rounds' resident covering pages*, before the restarts, read 5,367 a second [3,836, 9,020], where the SSD
    layout's read 8,340.
  - *The archived covering pages* run ~~last in a round~~ after the index's check of whole rows, and in most rounds
    after `each`, `keys-ordered` and `keys-placed` read the disk with the maps and the index on the SSD.
  - *Sensor-major*, whose `each` reads the disk a third as often a partition, read 4,315, between.
  - *Europa*, the same layouts in the same order, shows none of it.
  - So the SSD's cost a byte was learned high on that layout; ~~the cause is not traced~~. **The cause, found since**
    (2026-12-11): the 970 EVO sleeps when left idle and takes about 14 ms to answer the read that wakes it, and the
    check's pages of whole rows left it idle between their disk seeks, so a third of their index and map reads were
    wakes. The first window after the restart taught the SSD 942 ns a byte, and the covering pages paced at it read too
    slowly to unlearn it. Since [Resolved #467](../../appendix/resolved/scan-cost-taught-by-device-wakes.md) a read that
    may be waking a solid state device teaches it nothing.

## The side cluster

The first run's rounds, steps and dataset ([its side cluster](m27-exit.md#the-runs)), `fresh` among them from the start.
Medians over the four rounds, the range in brackets. The whole set is
[side-report.md](../../../../shoal-spike-scan/results/m27-exit-again/side-report.md), every figure beside the first run's,
from the slimmed captures in [captures](../../../../../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again/captures),
with the inventory's host changes in
[m27-exit-host-changes.txt](../../../../../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again/m27-exit-host-changes.txt).
Every host matched its snapshot after the rounds but europa, by the same snap refresh.

### The cell beside an ordered read

| | Beside entries | The first run's | Beside whole rows | The first run's |
| --- | --- | --- | --- | --- |
| Read p99 before, ms | 3.14 [3.00, 3.42] | 3.01 | 0.834 [0.764, 0.870] | 0.840 |
| Read p99 during, ms | 3.27 [3.22, 3.37] | 3.03 | 0.962 [0.948, 1.04] | 1.41 |
| Read p99 during / before | 1.04 [0.985, 1.08] | 1.00 | 1.19 [1.11, 1.26] | 1.67 |
| Rounds within W7's read budget | 4 of 4 | 4 of 4 | 1 of 4 | 0 of 4 |
| Read p99, the read's first 300 s / after them, medians of its seconds, ms | | | 0.842 [0.792, 0.905] / 0.875 [0.862, 0.960] | 2.96 / 0.92 |
| Insert p99 before / during, ms | 31.8 / 32.8 | 31.9 / 33.1 | 33.3 / 34.5 | 36.4 / 34.1 |
| Insert p99 during / before | 1.04 [1.02, 1.06] | 1.04 | 1.03 [1.01, 1.07] | 0.939 |
| Rounds within W7's insert budget | 4 of 4 | 4 of 4 | 4 of 4 | 4 of 4 |
| Reads a second before / during | 1,720 / 1,720 | 1,709 / 1,715 | 1,710 / 1,700 | 1,592 / 1,662 |
| Handed out | 4,194,304 entries in every round | the same | 880,728 to 1,273,160 rows, cut at 1,200 s | 236,032 to 327,936 |
| Whole read, s | 229 [223, 255] | 30.8 | | |
| Entries or rows a second during | 18,283 [16,448, 18,725] | 133,186 | 891 [733, 1,060] | 210 |
| `Resident` evictions | 0 | 0 | 0 | 0 |

The cell alone, after the restart, ran 1,700 reads a second [1,680, 1,750], its read p99 4.11 ms [3.66, 4.47] and its
insert p99 32.5 ms [32.1, 33.1], where the first run's read p99 was 3.58 ms.

**Beside entries the cell keeps W7's budget, and the read is paced now.** Since Resolved #449 each index page a read
of entries reads is a scan read, charged and taught at its 4 KiB. Beside the cell, titan's and hyperion's SSDs learned
218 and 197 ns a byte, about seven times what the same reads taught them alone, since the cell's writes and reads share
the drives. Their scans were busy 54.5 and 44.6 ms a second against the share's 75, and their pages' takes waited 126
and 93 s of the read's 229. So the read handed out 18,283 entries a second, a seventh of the first run's unpaced
133,186, and took 229 s.

**Beside whole rows the read's first minutes no longer cost the cell, and the read clause still missed in three rounds
of four.**
- *The first minutes.* The cell's read p99 in the read's first 300 s, the median of its seconds, was 0.842 ms, where
  the first run's was 2.96. After those 300 s it was 0.875, against a before of 0.834.
- *The whole read.* Over all of it the p99 was 0.962, past the budget of `max(1.10 × 0.834, 0.834 + 0.1)` = 0.934 ms
  by 0.028. Round 3 alone was within.
- *The share held throughout.* In any round's first 300 s the scans were busy at most 62 ms a second on titan and 45 on
  hyperion, where the first run's titan was 269 to 377 in the first 120 s.
- *The read.* It handed out 891 rows a second, 4.2 times the first run's 210, and was cut at the event's bound of
  1,200 s with 21% to 30% of its rows handed out, in order and none refused.

### Ordered scans alone

| | After the rows' read (`alone`) | After a restart (`fresh`) | `alone` ÷ `fresh` | The first run's `alone` / `fresh` |
| --- | --- | --- | ---: | --- |
| Entries a second | 124,393 [123,280, 148,932] | 130,086 [126,077, 145,305] | 0.956 | 429 / 284,585 |
| A scan's first page of entries, s | 0.0225 [0.0212, 0.0230] | 0.0214 [0.0202, 0.0234] | | 4.25 / 0.0056 |
| Whole streams of entries in 120 s | 227 [225, 272] | 238 [230, 266] | | 0 / 520.5 |
| Whole rows a second | 4,765 [3,973, 6,107] | 3,513 [2,986, 4,565] | 1.36 | 2.13 / 1,315 |
| A scan's first page of rows, s | 0.969 [0.880, 1.01] | 1.06 [1.02, 1.06] | | 120 / 7.07 |
| Whole streams of rows in 120 s | 8 [7, 11] | 6 [5, 8] | | 0 / 2 |

Each node's scan pace over those arms, from its own figures a second:

| | Entries beside the cell | Rows beside the cell | Entries `alone` | Rows `alone` | Entries `fresh` | Rows `fresh` |
| --- | --- | --- | --- | --- | --- | --- |
| Titan's cost a byte at the end, ns | 218 [156, 265] | 31.8 [28.4, 34.1] | 31.4 [28.8, 31.9] | 6.21 [5.67, 9.53] | 29.4 [25.7, 34.8] | 7.54 [5.91, 8.51] |
| Hyperion's, ns | 197 [147, 221] | 26.9 [22.3, 35.8] | 30.7 [28.2, 33.7] | 9.94 [6.52, 40.5] | 31.0 [27.8, 33.1] | 9.21 [7.75, 10.7] |
| Europa's, ns | 7.12 | 1.36 | 6.77 | 1.26 | 6.67 | 1.25 |
| Titan's and hyperion's scan busy in the first 120 s, ms a second | 62.5 and 43.8 | 30.4 and 33.6 | 56.0 and 52.3 | 43.9 and 39.6 | 54.2 and 55.0 | 35.8 and 49.0 |
| The same over the 180 s after | 47.0 and 45.3 | 50.2 and 27.0 | | | | |
| Titan's and hyperion's pages' takes waited, s | 126 and 93 | 722 and 417 | 36 and 34 of 120 | 60 and 53 of 120 | 35 and 36 of 120 | 48 and 70 of 120 |

**What a read of whole rows teaches a device no longer holds the scans after it.**
- *Each device's cost.* It is learned from the blocks its scans read, an index page among them (Resolved #449). Titan's
  and hyperion's SSDs settled at 26 to 35 ns a byte for a read of entries alone and 6 to 10 for one of whole rows,
  after the rows' read and after a restart alike. The first run's had climbed to 2,235 to 7,102 and held every scan
  after it. Those are medians; one round's hyperion learned 40.5 for whole rows alone.
- *What that left the scans.* Ordered scans of entries alone read at 0.956 of `fresh`'s rate. Each read in its share,
  at most 60 ms a second on any member in any round, and an ordered read of entries is paced after a restart too.
- *Whole rows alone* read 1.36 times as fast after the rows' read as after a restart, which no fix predicted. Its
  cause is not traced.

**Whole rows alone after a restart read 3,513 a second, 2.7 times the first run's 1,315** (the node's fifth
criterion), a step's partitions now one walk and their records one wave
([O197](../../appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone)).

**An ordered read's pages are their tablets' own** ([Resolved #451](../../appendix/resolved/ordered-pages-recorded-by-tablet.md)).
Each member answered 23% to 47% of a read's pages at the median, at most a few percent of them from a leader's copy,
where the first run's recorded every page under europa.

### The scan steps

An ordered page's index steps are counted since [Resolved #450](../../appendix/resolved/ordered-index-steps-counted.md):

| | Beside entries | Beside whole rows | Entries and rows `alone` | Entries and rows `fresh` |
| --- | --- | --- | --- | --- |
| Index steps in the capture | 95,100 [92,600, 96,400] | 47,000 [39,000, 55,700] | 290,000 [284,000, 339,000] | 293,000 [288,000, 319,000] |
| Past 100 µs by the wall | 895 [476, 1,020] | 17 [10, 29] | 2,090 [1,800, 2,780] | 1,560 [1,220, 1,780] |
| Past 100 µs on their own cpu | 742 [392, 907] | 10 [3, 19] | 2,030 [1,770, 2,710] | 1,520 [1,190, 1,750] |
| Captures' and encodes' steps past 100 µs on their own cpu | 0 | 0 | 0 | 0 |

**The index's long steps are the Zen1 hosts' own**
([item 468](../../appendix/resolved/ordered-index-steps-by-their-cost.md)).
- *Where.* On titan and hyperion 0.35% to 1.9% of a capture's index steps passed 100 µs on their own cpu, on europa
  under 0.015%: 11 at most of 53,274 to 99,709 a capture.
- *Why it is no preemption.* Nearly every one past 100 µs by the wall passed it on its own cpu too.
- *What was measured before.* Resolved #461 and #462, which shortened a step, were measured on europa alone, and an
  entry's index work at apply is 2.1 times as dear on titan.
- *What else held a core.* The captures and encodes beside them passed 100 µs by the wall once in sixteen captures, the
  first run's 5 to 10 a capture beside whole rows. The longest scan step by the wall was 590 µs at the median
  [443, 3,300]; in round 1 two passed 1 ms.

## The reference cell before and after

Titan, under the `performance` governor: `shoal-workload` built for znver1 at the first exit's last commit
(`eb629510`, which its side cluster and its SSD layout ran on) and at this run's (`f364a106`), each arm
eight rounds, the first side alternating, as the first run's A/B was. Between them are every fix named above; the one
that touches an undeclared table's queries is #441, whose key names an undeclared table writes as `()`.

| Arm | Figure | Before | After | After ÷ before | Ranges |
| --- | --- | ---: | ---: | ---: | --- |
| `macro/grid/unsorted/r50/1024` | operations a second | 8,089 [7,835, 8,249] | 8,215 [7,954, 8,499] | 1.016 | within |
| | read p99 µs | 395 [363, 417] | 385 [374, 412] | 0.976 | within |
| | write p99 µs | 14,724 [13,669, 17,417] | 14,705 [13,464, 16,817] | 0.999 | within |
| `macro/grid/unsorted/r100/1024` | operations a second | 68,196 [58,537, 72,905] | 67,868 [65,139, 73,654] | 0.995 | within |
| | read p99 µs | 883 [799, 1,199] | 890 [800, 1,525] | 1.009 | within |
| `macro/get_ephemeral` | operations a second | 66,731 [59,294, 68,528] | 63,033 [54,716, 68,414] | 0.945 | within |
| | get p99 µs | 403 [369, 449] | 435 [368, 468] | 1.078 | within |

Every figure of every arm is in [the report](../../../../shoal-spike-scan/results/m27-exit-again/ab/report.md), the
builds' hashes in its data's `builds.txt`.

## The predictions, judged

| Prediction | Result | Held |
| --- | --- | --- |
| 1. The p99 clause on the index's part on every arm on both hosts, titan's `rw50` get p99 among them | Every arm on titan, its get p99 among them; europa's `update100` inside its bound, the ranges disjoint by 13 µs | **No** |
| 2. The saturation clause on both hosts: europa 0.88 to 0.98 of `off`, titan 0.97 to 1.03 | titan 0.999; europa 0.894, inside its range but past the clause's 10%, the ranges disjoint | **No** |
| 3. The step clause on every arm on both hosts; no long poll in a merge's following; a merge's polls timed by its own task's phase | Every arm but europa's `insert100`, past by 9 µs; titan's `insert256` held only by one round's ALU stretch; 5 to 33 long polls unmarked, where the following runs | **No** |
| 4. `on` against `placed` at depth 256: europa 0.82 to 0.93, titan 0.95 to 1.02 | europa 0.850, titan 1.010 | Yes |
| 5. An entry's index work at apply 1.0 to 1.8 µs on europa, 2.0 to 3.5 on titan | 1,143 and 2,372 ns | Yes |
| 6. A write's job cpu `on` against `off` within 1.25 on both hosts | 1.11 to 1.21 | Yes |
| 7. Rule 2's line met on neither host's disk. Whole rows a second: on a disk day-major 20 to 100; on the SSDs 8,000 to 30,000 (europa) and 1,000 to 5,000 (titan). Entries a second: 100 to 400 on the disk layouts; 40,000 to 120,000 on europa's SSD and 6,000 to 30,000 on titan's; on the mixed layouts 50,000 to 200,000 (europa) and 4,000 to 20,000 (titan) | Met on neither. Within their ranges: whole rows on the SSDs 8,403 and 1,664; entries on the SSDs 64,228 and 9,224, and on europa's mixed 63,929 and 72,745. Outside them: whole rows on a disk 11 to 18; titan's entries on its disk layout 518, and on its day-major mixed 624 (item 467) | **In part** |
| 8. W7's read clause beside an ordered read of entries; the read 40,000 to 140,000 entries a second, 30 to 110 s | 3.27 ms against 3.14, every round; the read 18,283 a second, 229 s | **In part** |
| 9. W7's insert clause beside it | 32.8 ms against 31.8, every round | Yes |
| 10. Both W7 clauses beside an ordered read of whole rows | Inserts held; reads 1.19 times, past the budget in three rounds of four | **No** |
| 11. No `Resident` eviction pass in a capture with an ordered read | None | Yes |
| 12. Every ordered read of entries hands out every stream's every sequence once; whole rows 700 to 3,500 a second beside the cell, cut at 1,200 s | Entries every round; rows 891 a second, cut, in order | Yes |
| 13. Alone within 0.80 to 1.25 of `fresh`; entries 30,000 to 150,000 a second, whole rows 2,000 to 10,000 | Entries 0.956, at 124,393 and 130,086; whole rows 1.36, at 4,765 and 3,513 | **No** |
| 14. No scan step past 100 µs on its own cpu in a capture with an ordered read; by the wall 1 to 15 a capture | Index steps on their own cpu 742 a capture beside entries and 10 beside whole rows, the Zen1 hosts' (item 468); by the wall 895 and 17 | **No** |
| 15. The reference cell differs by no disjoint range on any arm | Every figure within | Yes |
| 16. No device's scans busy past 80 ms a second in an ordered read's first 120 s or the 180 s after | At most 64.6 ms a second, titan's beside entries | Yes |

**Predictions 1 and 2** missed on europa, each a little past where the first run held. `update100` missed by its
ranges, its median inside the bound; depth 256 missed by 0.6% past the clause's 10%. Between the runs both declared
sides slowed on europa where #441's key names fall: `off`'s `update100` job cpu a write rose by a third. Whether the
index's part grew with them, or the run moved, two runs cannot say.

**Prediction 3** missed by europa's `insert100`, past its bound in two rounds of eight. Titan's `insert256` held only
by one round's ALU stretch. Its second half, no long poll in a merge's following, cannot be judged here: the following
marks no phase, and since #448 the lab names a poll by its own future's phase, so an unmarked long poll may be the
following or not.

**Prediction 7** asked O197 to lift a disk's whole rows past a seek a partition. Day-major each partition's record lies
apart, and a step's records read in one wave are still a seek each. Titan's disk layout read 4.2 index pages a page,
where the first run's read 10.4, so its entries read more than the range. Titan's day-major mixed layout read a
seventh of its floor (item 467, [since resolved](../../appendix/resolved/scan-cost-taught-by-device-wakes.md)).

**Prediction 8** held its clause and missed its rate: beside the cell, the Zen1 SSDs teach a scan's reads seven times
the cost they teach alone, and the share binds.

**Prediction 10** missed by less than the first run, and at another time. The read's first minutes, which #449's
teaching by blocks fixed, no longer cost the cell. The whole read did, 0.028 ms past the budget, the scans within their
share throughout.

**Prediction 13** missed the other way: whole rows read faster after the rows' read than after a restart. Its
entries held. **Prediction 14** missed on the Zen1 hosts' index steps (item 468). Europa's held, and so did every
capture's and encode's on its own cpu.

## What was found on the way

| Item | What | Where it stands |
| --- | --- | --- |
| [467](../../appendix/resolved/scan-cost-taught-by-device-wakes.md) | A covering page on titan's day-major mixed layout reads 624 entries a second, a fifteenth of the SSD layout's, its SSD busy 8 to 14 ms a second | ~~Open, Low: its cause not traced~~ Resolved (2026-12-11): the 970 EVO's wakes taught its pace, and no longer do |
| [468](../../appendix/resolved/ordered-index-steps-by-their-cost.md) | An ordered page's index step holds a Zen1 host's core past 100 µs on its own cpu, 0.35% to 1.9% of its steps | ~~Open, Low: which part of a step is not known~~ Resolved (2026-12-11): a range's merge searched every run's page for every entry it took, and a step now takes what 50 µs holds at what a key has cost. This side cluster at the fix, four rounds: 162 of 2,354,694 index steps on the Zen1 hosts past 100 µs on their own cpu where 16,995 of 2,259,855 had, 1 to 18 a capture of a read of entries left ([item 487](../../appendix/resolved/ordered-index-steps-held-to-their-time.md)) |

The lab branch's phases of the index's long polls are not measured as the first run's were, since each timed future
now keeps its own ([above](#the-step-clause)).

## What it says for the design

The fixes did what each was for:
- **A device learns its cost from the blocks its scans read** (#449). A read of whole rows no longer holds every scan
  after it, and the cell's first minutes beside it cost nothing.
- **A principal's scans are served in turn** (#446). No page starved at sixteen in flight.
- **An index's merges run a level at once** (#448). Its runs stay bounded.
- **A step of a page's partitions is one walk** (O197). Whole rows read three times as fast wherever their device is
  not a seek a partition.

The index's own part of a write is where the first run left it, at the clauses' edge on europa.

Three costs are left, and each is the product's pace or the lab's slower hosts:
- **The share's cost to the cell beside a long read of whole rows**: 1.19 times its read p99, 0.028 ms past W7's
  budget, the scans busy within their share.
- ~~**An index step of 256 entries on a Zen1 core**, past 100 µs about once in a hundred (item 468).~~ A range's merge
  that searched every run's page for every entry it took, cheaper since
  [Resolved #468](../../appendix/resolved/ordered-index-steps-by-their-cost.md), its steps held to 50 µs at what a key
  has cost. On this side cluster its steps past 100 µs on their own cpu went from 135 to 1,357 a capture of a read of
  entries to 1 to 18, ~~which are not attributed~~ attributed since
  [Resolved #487](../../appendix/resolved/ordered-index-steps-held-to-their-time.md), which held a range to its step's
  time and took a page read's allocation out of a full cache. At its fix this side cluster still counted 170 of
  2,984,621 past it, 0 to 34 a capture, about half softirqs on the shard's cpu
  ([item 498](../../appendix/known-issues.md#498-softirqs-on-a-zen1-shards-cpu-hold-an-ordered-reads-index-step-past-100-µs-on-its-own-cpu))
  and the rest the hold's own work
  ([item 499](../../appendix/known-issues.md#499-an-ordered-reads-index-holds-on-a-zen1-host-still-spend-100-µs-of-their-own-on-m27s-side-cluster)).
  The same run read whole rows beside the cell at 250 rows a second where this run read 891, its devices' cost a byte
  never taught down from the read of entries before it
  (item 488, [since resolved](../../appendix/resolved/scan-cost-unlearned-past-a-wake.md): Resolved #467's wake rule
  took every read the share spaced apart for a wake, and a wake is now judged by its time).
- ~~**What titan's SSD is taught on a mixed layout** (item 467).~~ Its wakes, which teach it nothing since [Resolved #467](../../appendix/resolved/scan-cost-taught-by-device-wakes.md).

## Before M27 is delivered

Seven predictions missed in whole or in part, and the run filed two items. The plan asks for every miss to be taken to
the user before M27 is delivered. These are put to the user:

- **Predictions 1 and 2**: europa's `update100` p99 by its ranges and its depth-256 saturation by 0.6%. Record them
  as missed, or run europa's writes legs again.
- **Prediction 3**: europa's `insert100` step by 9 µs in two rounds of eight. Record it, or trace it from the lab's
  long-poll log, which names each poll's gaps and phase.
- **Prediction 10, the node's second criterion**: the cell's read p99 beside a read of whole rows at 1.19 times its
  before over the whole read, the scans inside their share. Accept W7's read clause as missed by the share's own cost,
  or take a smaller share beside the foreground, which [W43's latency levels](latency-levels.md) would decide.
- **Items 467 and 468**: fix them before M27 is delivered, or after it. Both were fixed before it, on 2026-12-11.
- **Predictions 7, 8, 13 and 14** are ranges the pace and the hosts answered otherwise: record them as missed.

## Decided with the user, 2026-12-30

**M27 is delivered**, each miss recorded as it is:

- **Predictions 1, 2 and 3**, europa's `update100` p99, its depth-256 saturation and its `insert100` step, are recorded
  as missed, and each is to be traced after the delivery and fixed where it can be, in the filesystem plan's *Scan
  fixes, after the filesystem*: [item 553](../../appendix/known-issues.md#553-a-declared-tables-update-p99-and-its-inserts-at-depth-256-on-europa-miss-w12s-line-by-a-little) for the
  first two and [item 554](../../appendix/known-issues.md#554-a-declared-tables-index-step-on-europa-passes-w12s-step-clause-by-9-µs-in-two-rounds-of-eight) for the step.
- **Prediction 10**, W7's read clause beside an ordered read of whole rows, is recorded as missed under the scan pace
  this run measured, and the latency levels decide it. Since [M40](milestones.md#m40-latency-levels-a-request-names)
  an ordered scan is Standard unless it names Bulk
  ([Q63](contract.md#q63-the-latency-levels-a-request-names-2026-12-25)), so no budget holds the foreground beside one
  by default; a client that wants the cell's budget kept names Bulk, whose gate kept the cell at 1.02 times its before
  beside a whole scan on [M40's exit](m40-exit.md). A run of the cell beside an ordered read of whole rows at Bulk is
  filed as optional, in the filesystem plan's *Scan optimizations, after the filesystem*.
- **Items 467 and 468** were fixed before the delivery, on 2026-12-11, and items 487 and 488 after them. What they
  left, items [498](../../appendix/known-issues.md#498-softirqs-on-a-zen1-shards-cpu-hold-an-ordered-reads-index-step-past-100-µs-on-its-own-cpu),
  [499](../../appendix/known-issues.md#499-an-ordered-reads-index-holds-on-a-zen1-host-still-spend-100-µs-of-their-own-on-m27s-side-cluster) and
  [500](../../appendix/known-issues.md#500-a-wakes-opening-scan-read-is-judged-by-its-own-bytes-alone-though-the-reads-placed-beside-it-share-its-device), all Low, is fixed after the delivery, in
  the filesystem plan's *Budgets on Zen1*.
- **Predictions 7, 8, 13 and 14** are recorded as missed.

The other choices put to the user were to run europa's writes legs again, or trace prediction 3, before delivering; to
measure an ordered read at Bulk beside the cell first; to fix items 498 and 499 first; and to run the side cluster's
rounds again.

## Limitations

- **The kernel moved on titan and hyperion** between the runs (7.0.0-34 to 7.0.0-44, X44's), which is not a fix;
  europa's did not. Any figure of theirs beside the first run's carries it. The cell alone's read p99 was 4.11 ms
  against the first run's 3.58.
- **The phases of the index's long polls are measured otherwise** than the first run's
  ([above](#the-step-clause)), so prediction 3's following is not judged.
- **One cluster, one declared table, one row size**, as the first run's: a read of whole rows beside the cell still
  cannot finish within 1,200 s, 21% to 30% of its rows handed out.
- **The in-process archived covering pages run after the arms that read whole rows**, as in the first run, so their
  pace is what those arms taught (item 467 on titan, [since resolved](../../appendix/resolved/scan-cost-taught-by-device-wakes.md)).
- **The writes report's delta peak is negative still** (`-31.9` and `-85.3` MiB on europa's `on`), the first run's lab
  figure's bug; nothing is judged on it.
- **Two runs on two days** set the declared sides' figures beside each other on europa, so a change of a few percent
  in `off` is the run's as much as #441's.

## Related

[M27's exit](m27-exit.md), [M27](milestones.md#m27-ordered-scans-by-declared-order),
[M27's first step on the lab](m27-index-lab.md), [X21](declared-order-priced.md), [W8](declared-order.md),
[W7](isolation.md#the-budget), [W12](performance.md#the-budgets), [X44](host-settings-priced.md),
[Resolved #441](../../appendix/resolved/key-named-beside-its-identity.md),
[#446](../../appendix/resolved/scans-served-in-turn.md), [#448](../../appendix/resolved/order-index-merges-a-level-at-once.md),
[#449](../../appendix/resolved/scan-cost-taught-by-device-bytes.md), [#450](../../appendix/resolved/ordered-index-steps-counted.md),
[#451](../../appendix/resolved/ordered-pages-recorded-by-tablet.md), [#455](../../appendix/resolved/ordered-chunks-placed-apart.md),
[#461](../../appendix/resolved/ordered-entries-handed-out-in-place.md),
[#462](../../appendix/resolved/ordered-range-copy-held-to-its-answer.md),
[O197](../../appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone).
