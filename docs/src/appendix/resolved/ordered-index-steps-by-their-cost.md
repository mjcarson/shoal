# 468. An ordered page's index step held a Zen1 host's core past 100 µs on its own cpu about once in a hundred

## Symptom

An ordered page of entries reads its tablet's order index a step at a time, ~~256 entries a step~~ (32 for whole
rows), each hold of its core timed as an index step since [item 450](ordered-index-steps-counted.md).
[M27's exit again](../../future-work/scans/m27-exit-again.md#the-scan-steps) (2026-11-28) counted those steps on the
side cluster `m27`, four rounds. On titan and hyperion 0.35% to 1.9% of each capture's index steps passed W12's 100 µs
on their own cpu:

- **alone**, after a read of rows, 674 to 1,360 of 99,656 to 128,065 a member;
- **after a restart**, 429 to 1,040 of 100,559 to 126,235;
- **beside the cell's read of entries**, 135 to 729 of 30,110 to 43,125.

Europa's were 11 at most of 53,274 to 99,709 a capture, under 0.015%. Nearly every step past 100 µs by the wall
passed it on its own cpu too, so they were the core's own work, not preemption.
[Resolved #461](ordered-entries-handed-out-in-place.md) and [#462](ordered-range-copy-held-to-its-answer.md), which
had shortened a step, were measured on europa alone.

## Cause

**A range's merge searched every run's page for every entry it took.** `OrderIndex::finish_range` merges a step's
copy of the delta with a cursor on each run, taking the least encoding at their heads, entry by entry. After each entry
it took it called `fill` on **every** run's cursor, and `fill` searched the cursor's page for the range's lower bound
(`PageView::lower_bound`, a binary search of about six key reads and compares) before it looked whether the cursor had
stepped past its page. So each entry cost every run a binary search and a call, whether or not that run's cursor had
moved: a range of 256 over three runs searched 737 times, over five 1,204. Only a cursor's first page can hold an entry
below the lower bound, and only a cursor that moved can have stepped past its page.

**A Zen1 core pays about three and a half times what europa's does for that work**, a binary search's unpredictable
branches dearest. In process (*Evidence*) a key's merge cost about 40 ns a run on europa and 130 to 160 on titan, beside
20 and 48 ns with no run at all. So a step of 256 entries over three runs held titan's core about 147 µs, every time it
read its whole range in one hold, its pages cached. Most of a read's holds are shorter only because a page read off
the device, or a chunk's placement, splits a step's work into holds of its own.

## Evidence

**Read from the side cluster's own captures first**, each arm's last server sample less its first, since the samples
are cumulative (the run's slimmed captures in `../shoal-benchmarks/shoal-spike-scan/results/m27-exit-again/captures`):

| Arm | Host | Mean index step on its own cpu, µs | Keys a step | Cost a key on its own cpu, ns | Steps past 100 µs on their own cpu: keys each, µs each |
| --- | --- | ---: | ---: | ---: | --- |
| `alone`, entries | europa | 9.4 to 9.7 | 65 | 145 to 150 | 2 to 10 a capture |
| `alone`, entries | titan | 29.1 to 31.2 | 53 to 55 | 535 to 563 | 1,038 to 1,357: 216 to 244 keys, 136 to 153 µs |
| `alone`, entries | hyperion | 30.4 to 32.8 | 53 to 56 | 563 to 589 | 673 to 1,339: 236 to 244 keys, 143 to 153 µs |
| `fresh`, entries | titan | 28.8 to 31.3 | 53 to 55 | 537 to 570 | 429 to 818: 214 to 241 keys, 135 to 145 µs |
| `fresh`, entries | hyperion | 29.3 to 32.2 | 52 to 56 | 549 to 579 | 419 to 1,039: 228 to 244 keys, 133 to 153 µs |
| beside the cell, entries | titan | 27.3 to 29.3 | 38 to 40 | 686 to 754 | 227 to 729: 31 to 38 keys, 114 to 128 µs |
| beside the cell, entries | hyperion | 28.6 to 30.6 | 39 to 42 | 685 to 769 | 135 to 219: 28 to 37 keys, 110 to 125 µs |

- **The long steps alone and after a restart were full steps**, at the cost a key every step paid. A key cost the Zen1
  hosts 3.7 to 4 times what it cost europa, where an entry's index work at apply had cost 2.1 times.
- **Beside the cell they were not**: about 30 keys a long step. Those are taken up under *Still open*.

**Attributed in process** (2026-12-11) by `what_an_index_step_costs` (`shoal/tests/ordered_steps.rs`, release,
built for znver1 and run on titan and on europa, each host's tmdb node, timers and governor held). It now takes
`SHOAL_ORDERED_LOG`, the intent logs' size, so the index commits often and has runs. A throwaway lab branch
(`i468-lab` in `target/lab/i468/wt`, never merged) timed each range read in one hold by its parts on the thread's cpu
clock and counted its page searches. The runs' records are in `../shoal-benchmarks/shoal-spike-scan/results/i468/parts`.
Each read's ranges of 256 that were read whole in one hold, their means over a read, from its second and third reads
(the first reads pages off the device, which splits its ranges into holds):

| Host | Index | Runs | Page searches a range | Copy and sort, µs | Seeks, µs | Merge, µs | Hand-out, µs | Merge a key, ns | Steps past 100 µs on their own cpu, of about 330 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| europa | resident, no run | 0 | 0 | 5.2 to 6.3 | 0.4 | 4.9 to 5.0 | 2.4 to 2.5 | 19 to 20 | 0 to 1 |
| europa | resident, 256 KiB logs | 3 | 670 | 3.6 to 3.7 | 0.7 | 35.5 to 36.1 | 2.4 to 2.5 | 139 to 142 | 0 |
| europa | after a restart, 256 KiB logs | 4 | 926 | 0.5 | 0.8 to 0.9 | 44.7 to 44.8 | 2.3 | 175 to 176 | 0 |
| europa | after a restart, 16 KiB logs | 5 | 1,204 | 0.5 | 0.9 | 59.1 to 59.2 | 2.4 | 232 | 0 |
| titan | resident, no run | 0 | 0 | 12.5 to 12.6 | 0.6 | 12.3 to 12.4 | 5.1 | 48 to 49 | 0 |
| titan | resident, 256 KiB logs, third read | 2 | 481 | 12.0 | 1.3 | 97.7 | 6.3 | 383 | 178 |
| titan | after a restart, 256 KiB logs | 3 | 737 | 0.9 | 1.5 to 1.6 | 130.6 to 130.7 | 6.3 | 512 | 187 |
| titan | after a restart, 16 KiB logs | 6 | 1,458 | 0.7 to 0.8 | 1.8 to 2.2 | 205.8 to 255.6 | 5.0 to 6.1 | 807 to 1,002 | 195 |

- **The merge held the core, and its cost a key grew with the runs**: titan's at three runs, 512 ns a key, is the
  side cluster's 535 to 590, and a step there of 256 entries was 147 µs. The copy, the seeks and the hand-out together
  were a tenth of it.
- **A range searched its pages about once an entry a run**, 737 times for a range of 256 over three runs.
- **A resident index of many open generations is another cost**, the delta's copy, met in each first read right after
  its load. A print of each hold past 100 µs (records in `holds3`) found titan's at 256 KiB logs, with 6 to 9 open
  generations, were ranges' first holds that copied 1,644 entries on average in 223 µs, then waited for a run's page
  off the device; with 16 KiB logs and 223 to 276 open generations a range copied 16,000 to 23,500 entries, 1.1 to
  1.3 ms on europa and 2.9 to 3.9 ms on titan. Filed as
  ~~[item 486](../known-issues.md#486-a-range-over-an-index-of-many-open-generations-copies-every-maps-share-past-100-µs-a-step-from-a-few-maps-on-a-zen1-core)~~ item 486, [resolved](ordered-range-merged-over-its-maps.md) by merging a range's copy over its maps.

**Reproduced first** by two tests run against the tree before the fix:

```text
test server::tables::storage::fs::order_index::tests::a_ranges_merge_positions_each_page_once ... FAILED
thread 'server::tables::storage::fs::order_index::tests::a_ranges_merge_positions_each_page_once' (3252694) panicked at shoal-core/src/server/tables/storage/fs/order_index/tests.rs:561:9:
a range of 256 over eight runs searched their pages 2056 times for 8 pages taken

test an_index_steps_entries_follow_what_a_key_has_cost ... FAILED
thread 'an_index_steps_entries_follow_what_a_key_has_cost' (3253852) panicked at shoal/tests/ordered_steps.rs:508:5:
21 index steps for 3000 entries at 25 a step
```

The second ran with only its fault's setter added (`faults::fix_index_key_cost`), read by nothing yet, and the first
with only its count of page searches (`lower_bounds`, a test's).

## The fix

**A range's merge searches a run's page once, as its cursor takes it** (`OrderIndex::fill`, `finish_range`,
`shoal-core/src/server/tables/storage/fs/order_index/mod.rs`).
- `fill` searches a page for the lower bound when it takes it, the run's first page or its next, and never again.
- After an entry is taken, only the cursors that moved past it are filled.
- A range takes the same entries in the same order: the bound only ever moved a run's first page's cursor, and a
  cursor that did not move cannot have stepped past its page.

**An index step takes as many entries as 50 µs holds at what a key has cost its index** (`KeyCost`, `INDEX_STEP_TIME`,
`INDEX_STEP_LEAST`, `shoal-core/src/server/shard/scan.rs`).
- Each step that read its range teaches its index what a key cost: its holds' own cpu together, from the step's
  first hold to the one that finished its range, never its waits for its devices between them (`StepTally::held`,
  `count_index_step`, `OrderIndex::learn_key_cost`). So a range read cold, split into holds by its page reads,
  teaches as a range read in one hold does. A step of fewer than 16 keys teaches nothing.
- ~~Only a hold that read its whole range, no page of it off a device, taught.~~ So the fix first stood (`0d6ab693`),
  and its side cluster's quick pass found a read after a restart, its pages cold, taking 256 a step until they were
  cached: 11 steps past 100 µs on titan's and 4 on hyperion's in 20 s. Its steps learn over all their holds since.
- The first such hold says the cost, each after moves it a quarter of the way, and a slow one counts at most four
  times what it was, as an encode step learns its rows' cost ([Resolved #347](encode-steps-by-rows.md)).
- A step takes `INDEX_STEP_TIME`, 50 µs, over that cost, at least 16 entries and at most 256 (32 for whole rows), and
  256 before any hold has taught it.
- The cost lives on the index, one a table and executor, since a key's cost follows the index's runs and maps.
- A test fixes it with `faults::fix_index_key_cost`.

No archived byte, frame or figure moved.

**Measured** (2026-12-11) by the same timing at the fix as it stands (`43f82639`) and at the commit before it
(`3db44109`, with only the timing's harness added, the lab branch `i468-before`), each built for znver1 in a worktree of
its own, four rounds ABBA on titan and on europa, each host's tmdb node, timers and governor held. Medians over the
rounds, the range in brackets; a first read reads its pages off the device, and a later read is each run's second and
third. The records are in `../shoal-benchmarks/shoal-spike-scan/results/i468/ab2`, the whole report in
[ab2-report.md](../../../../shoal-spike-scan/results/i468/ab2-report.md):

| Host | Index, read | Runs | Cost a key, ns: before / fix | Mean step on its own cpu, µs: before / fix | Steps a read: before / fix | Steps past 100 µs on their own cpu: before / fix |
| --- | --- | ---: | --- | --- | --- | --- |
| titan | after a restart, 256 KiB logs, first | 2 to 3 | 752 [629, 851] / 366 [364, 374] | 45.1 [38.0, 50.4] / 18.8 [18.7, 19.0] | 834 / 975 | 29 [7, 44] / **0** |
| titan | after a restart, 256 KiB logs, later | 2 to 3 | 640 [513, 720] / 284 [278, 292] | 97 [78, 108] / 36.2 [36.0, 36.7] | 331 / 390 | 186 [178, 187] / **0** |
| titan | after a restart, 16 KiB logs, first | 4 to 5 | 1,072 [985, 1,087] / 449 [424, 477] | 65.0 [60.6, 66.3] / 21.1 [20.6, 21.7] | 822 / 1,064 | 254 [166, 257] / **0** [0, 1] |
| titan | after a restart, 16 KiB logs, later | 4 to 5 | 956 [837, 1,063] / 382 [352, 403] | 144 [126, 160] / 39.0 [38.2, 39.4] | 331 / 490 | 195 / **0** |
| titan | resident, 256 KiB logs, first | 2 to 5 | 923 [844, 1,353] / 680 [434, 941] | 56.3 [51.1, 82.0] / 25.6 [20.6, 29.5] | 822 / 1,316 | 140 [99, 167] / **1** [0, 1] |
| titan | resident, 256 KiB logs, later | 2 to 5 | 624 [496, 892] / 344 [338, 422] | 74.8 [34.2, 97.9] / 37.9 [19.0, 38.1] | 332 / 455 | 178 [34, 183] / **0** [0, 1] |
| titan | resident, no run, later | 0 | 146 [142, 151] / 148 [144, 154] | 22.1 [21.5, 22.8] / 22.3 [21.3, 23.3] | 331 / 331 | 0 / 0 |
| europa | after a restart, 256 KiB logs, later | 2 to 3 | 180 [161, 201] / 75.5 [71, 82] | 27.0 [24.3, 30.3] / 11.4 [10.8, 12.4] | 331 / 331 | 0 / 0 |
| europa | after a restart, 16 KiB logs, later | 7 | 254 [243, 262] / 94 [91, 100] | 38.2 [36.8, 39.6] / 14.2 [13.8, 15.0] | 331 / 331 | 0 / 0 |
| europa | resident, no run, later | 0 | 59.5 [53, 64] / 59.5 [57, 64] | 9.0 [8.1, 9.7] / 9.0 [8.6, 9.6] | 331 / 331 | 0 / 0 |

- **No step of titan's reads passed 100 µs on its own cpu after a restart**, first or later, where 29 to 254 a read
  had, and in its resident reads one at most. A key cost 0.40 to 0.49 of what it did, and its steps took fewer entries
  than 256, 390 to 1,316 steps a read where a read took 331 to 834.
- **Europa's steps stayed at 256**, 331 a read, a key costing 0.37 to 0.42 of what it did over runs.
- **With no run nothing moved**: titan's 148 ns a key against 146 and europa's the same.
- **The first read after a load** passed 100 µs once at most on titan, where 140 a read had: its steps' copies of the
  delta's few open maps are in what a key costs since a step learns over all its holds.
- **The fix as it first stood** (`0d6ab693`, learning only from a hold that read its whole range) made the same later
  reads as clean, and left a first read's steps at 256 until its pages were cached: 124 steps past 100 µs in the first
  resident read on titan (the first A/B's records, `ab`, [ab-report.md](../../../../shoal-spike-scan/results/i468/ab-report.md)).

**What it costs on an index of hundreds of open generations.** At 16 KiB logs, resident, the timing's index held 223
to 276 open generations ([item 486](ordered-range-merged-over-its-maps.md)). Its steps learned their fewest entries, 16, and each still copied sixteen of every
map:

- *Its holds shortened*: titan's mean step went from 2,292 µs to 347 in a later read and from 1,702 to 360 in a first.
- *But more of them passed 100 µs*: on titan 2,842 of about 3,300 steps a read against about 200 of 350 to 500, on
  europa about 2,100 of 3,200 against 192 of 350 to 550.
- *And a read cost more*: about 1.4 times the cpu on titan and 2.1 on europa, from the medians of steps and their means.

A step's copy there is its maps times its limit, so a smaller limit buys a shorter hold at more copies an entry. ~~Item
486's fix, one copy over the maps together, removes it.~~ [Resolved #486](ordered-range-merged-over-its-maps.md) copies the maps merged, about what
the range can answer whatever its maps.

**On M27's exit side cluster** (2026-12-11, 19:47 to 22:38 UTC), the criterion's own measure: the side cluster `m27`
built at `43f82639` by `m27-exit-lab.sh` on M27's exit's dataset, four rounds, each host's tmdb node, timers and
governor held. Each arm's last server sample less its first, from
`../shoal-benchmarks/shoal-spike-scan/results/i468/side/captures`, set beside the table above; the whole report is
[side-steps.md](../../../../shoal-spike-scan/results/i468/side-steps.md), and M27's exit report over the same captures
[side-report.md](../../../../shoal-spike-scan/results/i468/side-report.md):

| Arm | Host | Mean index step on its own cpu, µs | Keys a step | Cost a key on its own cpu, ns | Steps past 100 µs on their own cpu a capture: keys each, µs each |
| --- | --- | ---: | ---: | ---: | --- |
| `alone`, entries | europa | 6.5 to 6.8 | 63 to 64 | 104 to 105 | 0 to 1 |
| `alone`, entries | titan | 15.1 to 15.7 | 48 to 51 | 309 to 319 | 1 to 2: 0 to 170 keys, 78 to 148 µs |
| `alone`, entries | hyperion | 14.9 to 15.7 | 47 to 50 | 310 to 322 | 1 to 2: 0 to 86 keys, 80 to 492 µs |
| `fresh`, entries | titan | 15.3 to 15.7 | 47 to 53 | 299 to 322 | 4 to 16: 35 to 94 keys, 132 to 170 µs |
| `fresh`, entries | hyperion | 14.9 to 15.5 | 49 to 50 | 307 to 312 | 2 to 13: 36 to 200 keys, 133 to 169 µs |
| beside the cell, entries, three rounds | titan | 15.6 to 16.9 | 28 to 33 | 498 to 552 | 10 to 13: 43 to 82 keys, 111 to 242 µs |
| beside the cell, entries, two rounds | hyperion | 16.1 to 16.5 | 30 to 31 | 542 to 544 | 15 to 18: 40 to 58 keys, 94 to 166 µs |

- **162 of 2,354,694 index steps on titan and hyperion passed 100 µs on their own cpu, 0.0069%**, where 16,995 of
  2,259,855 had, 0.75%. A capture of a read of entries had 1 to 18 a member (median 9) where it had 135 to 1,357
  (median 736.5); one of whole rows 0 to 2 where 0 to 17.
- **A key cost the Zen1 hosts 299 to 322 ns** on reads of entries where it cost 535 to 589, and a step 15 µs on its
  own cpu where 29 to 33. Europa's key cost 102 to 105 ns where 145 to 150. Most steps there are still split by a page
  read off the device or a chunk's placement: about 50 keys a step, where 50 µs at 310 ns a key would take about 160.
- **The criterion is not met.** Every capture of a read of entries had a step past 100 µs on its own cpu on each Zen1
  member that read it. They averaged 35 to 200 keys and 94 to 242 µs a capture, and some counted no key at all,
  a hold that finished no range: a range's first hold before it waited for a page, a chunk's placement, which is timed as an index step too, or a hand-out after the pace's wait. The longest, after a restart on titan,
  looked at 160 keys in 242 µs on its own cpu, 1.5 µs a key, five times the mean a step is sized by, with no fault and
  no switch. What else such a step does is not in the
  captures: filed as
  [item 487](ordered-index-steps-held-to-their-time.md), since attributed and resolved: a range's merge past its step's time, a page read's
  allocation, a chunk's serialize, and softirqs on the shard's cpu, the last [item 498](../known-issues.md#498-softirqs-on-a-zen1-shards-cpu-hold-an-ordered-reads-index-step-past-100-µs-on-its-own-cpu).
- **Beside the cell the member that read the ordered read's tablets differed by round**: both Zen1 hosts in round 4,
  titan alone in rounds 1 and 2 and hyperion alone in round 3, where the first run had both in every round.
- **Beside the read of entries the cell did a little better**, every round's range apart from the first run's: its
  read p99 during the read 3.10 ms [3.04, 3.15] where 3.27 [3.22, 3.37], its insert p99 over the mean of before and
  after 1.01 where 1.04, and 1,740 inserts and reads a second where 1,710 and 1,720.
- **Beside the cell, the ordered read of whole rows was slower**: 250 rows a second [168, 410] where it read 891
  [733, 1,060], and so fewer steps of every kind in the capture. Its devices' cost a byte, carried over from the read of
  entries before it, was never taught down (item 488). #468 changes neither the pace nor a step of whole rows, 21.3
  keys a step there against 22.8; the first run is about forty commits before `43f82639`, Resolved #467's among them.
- **Every other figure apart from the first run's** is an index step's own count, or a device's scan pace, most of them
  beside that rows read, or europa's leaders answering no page of the ordered kind alone where 17 to 195 a capture had (which member
  answers is the client's choice at `One`).
- **The fix as it first stood** (`0d6ab693`), one quick round there of shorter arms, had 11 steps past 100 µs
  on titan and 4 on hyperion in the read after a restart, of 22,935 and 17,108, and 12 on titan beside the cell: the
  records are `side-quick`, the table [side-quick-steps.md](../../../../shoal-spike-scan/results/i468/side-quick-steps.md).

## Alternatives rejected

- **A smaller fixed step.** 64 entries would have held titan's step of three runs under 50 µs, and every host would
  have paid four times the seeks and copies a step for it, europa among them, while an index of more runs, or a slower
  host, would still have passed it. The cost a key is the host's and the index's, so it is learned.
- **A step ended by its clock alone**, the item's other direction: the merge reading the time every sixteen entries
  and stopping where its time ran out. It bounds the merge but not the copy and seeks before it, which a learned
  cost a key counts; and the merge's searches would still have cost every run a search an entry.
- **A heap of the cursors' heads** in place of a look at every head an entry. With a handful of runs a heap's
  upkeep costs about what the look does; the searches were the cost.

## Invariants to uphold

- **A run's page is searched for the lower bound only as its cursor takes it.** Every entry of a run's page after its
  first lies above the bound, and a cursor only moves up, so the search can never move it again; searching again for
  each entry is what made a key cost every run a search. `a_ranges_merge_positions_each_page_once` fails.
- **Only a cursor that moved past the entry taken is filled.** A cursor that did not move is on an entry above it, in
  its page.
- **A step teaches a key's cost from all of its holds, never its last alone, and never its waits.** A range that
  read pages off its device is split across holds and its keys are counted in its last, which alone would teach a cost
  too low; a wait is not its core's work. `a_step_teaches_a_keys_cost_over_all_its_holds` fails.
- **A step takes at least 16 entries.** A step seeks every run and copies every map once, so a step of a few would
  spend a page on them, and a hold that a stall stretched would teach every step after it to stay small.

## Still open

- **On M27's exit side cluster, 1 to 18 index steps a capture of a read of entries still pass 100 µs on their own cpu
  on the Zen1 hosts**, the longest at five times what a key costs on average, so I468's criterion, none in any round,
  is not met. ~~Not attributed~~ Attributed and resolved by
  [Resolved #487](ordered-index-steps-held-to-their-time.md), but for the softirqs on the shard's cpu, [item 498](../known-issues.md#498-softirqs-on-a-zen1-shards-cpu-hold-an-ordered-reads-index-step-past-100-µs-on-its-own-cpu).
- ~~**Beside the cell's read, the Zen1 hosts' long steps had about 30 keys each**, 110 to 128 µs: not full steps.~~
  Beside the cell 10 to 18 a capture remain, 40 to 82 keys each at 94 to 242 µs, where 135 to 729 had: item 487 with
  the rest. The side cluster's declared table had no write while it read, so they are not the delta's copy, and a
  range's keys are counted in its last hold, so a hold that merged before waiting for a page counts none.
- ~~**A resident index of many open generations** copies every map's share a step, past 100 µs on titan from a few maps
  in the first read after a load~~
  ~~([item 486](../known-issues.md#486-a-range-over-an-index-of-many-open-generations-copies-every-maps-share-past-100-µs-a-step-from-a-few-maps-on-a-zen1-core)).~~ **Resolved** by [#486](ordered-range-merged-over-its-maps.md): a range's copy merges its maps, the newest
  map's entry of each encoding, until it holds what the range can answer.
- ~~**On an index of hundreds of open generations a read costs more cpu**, 1.4 to 2.1 times, in more steps past 100 µs,
  each shorter (*Evidence*), until item 486 is fixed.~~ Item 486 is fixed ([Resolved #486](ordered-range-merged-over-its-maps.md)).
- ~~**No side-cluster figure yet.**~~ Measured on M27's exit side cluster, four rounds (*Evidence*).
- **Beside the cell, M27's ordered read of whole rows reads 250 rows a second where it read 891**, its devices'
  learned cost a byte never taught down from the read of entries before it
  ([item 488](../known-issues.md#488-an-ordered-read-of-whole-rows-beside-the-cell-keeps-the-cost-a-byte-a-read-of-entries-taught-its-devices-and-reads-a-quarter-of-its-rows)).
  Not this fix's, by what it changes; found by its side cluster.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_ranges_merge_positions_each_page_once` (`shoal-core/src/server/tables/storage/fs/order_index/tests.rs`) | A range of 256 over eight runs searches their pages once an entry a run (2,056 times) rather than once a page taken (8) |
| `an_index_steps_key_cost_is_learned_a_quarter_at_a_time` (`order_index/tests.rs`) | A key's cost is taught by a hold of fewer than 16 keys, moves more than a quarter of the way, rises past four times, or a step takes other than its time over the cost between its fewest and its most |
| `a_step_teaches_a_keys_cost_over_all_its_holds` (`shoal-core/src/server/shard/scan.rs`) | A step teaches from its last hold alone, from a step that read no range, or carries a placement's hold into the next step's |
| `an_index_steps_entries_follow_what_a_key_has_cost` (`shoal/tests/ordered_steps.rs`) | A page's steps take 256 entries whatever a key costs (21 steps for 3,000 entries at 2 µs a key), fewer than 16, or not 256 when a key is cheap |
| `a_range_is_its_live_entries_in_order_wherever_they_lie`, `a_range_stops_at_its_share_and_resumes`, `a_range_over_a_newer_maps_removals_answers_the_whole_range` (`order_index/tests.rs`) | A range filled only where its cursors moved answers other entries than the model's, or stops without moving on |
| `ordered_pages.rs`, `ordered_page_sheds.rs`, `ordered_scans.rs`, `ordered_steps.rs`, `ordered_index.rs` (`shoal/tests/`) | A page of fewer entries a step hands out its entries out of order, or other than its rows' |
| `what_an_index_step_costs` (`ordered_steps.rs`, ignored) | A timing: an index step's cost a key and its holds, resident and after a restart, over an index of as many runs as `SHOAL_ORDERED_LOG` makes |

## Related

- [Item 450](ordered-index-steps-counted.md), whose figures count an index step's holds, and
  [M27's exit again](../../future-work/scans/m27-exit-again.md#the-scan-steps), which found the item.
- [Resolved #461](ordered-entries-handed-out-in-place.md) and [#462](ordered-range-copy-held-to-its-answer.md), which
  shortened a step's hand-out and its copy.
- [Resolved #347](encode-steps-by-rows.md), an encode step's rows learned from what a row has cost, and
  [O196](../optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it), the index's
  own commits and merges planned by their units' costs.
- [F162](../../features/order-index-storage.md), the index and its range read, and
  [F166](../../features/ordered-pages.md), the ordered page.
- [Item 486](ordered-range-merged-over-its-maps.md) (resolved),
  [item 487](ordered-index-steps-held-to-their-time.md)
  and [item 488](../known-issues.md#488-an-ordered-read-of-whole-rows-beside-the-cell-keeps-the-cost-a-byte-a-read-of-entries-taught-its-devices-and-reads-a-quarter-of-its-rows),
  filed by it, and [Resolved #467](scan-cost-taught-by-device-wakes.md), the wake rule item 488 may be.
