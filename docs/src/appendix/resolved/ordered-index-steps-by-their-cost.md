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
  [item 486](../known-issues.md#486-a-range-over-an-index-of-many-open-generations-copies-every-maps-share-past-100-µs-a-step-from-a-few-maps-on-a-zen1-core).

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
- Each hold of a page's core that read its whole range, no page of it off a device, teaches its index what a key cost
  on its own cpu (`count_index_step`, `OrderIndex::learn_key_cost`). That is the hold that read, merged and handed out
  the step's entries, so a key's cost is all of the step's work. A hold of fewer than 16 keys teaches nothing.
- The first such hold says the cost, each after moves it a quarter of the way, and a slow one counts at most four
  times what it was, as an encode step learns its rows' cost ([Resolved #347](encode-steps-by-rows.md)).
- A step takes `INDEX_STEP_TIME`, 50 µs, over that cost, at least 16 entries and at most 256 (32 for whole rows), and
  256 before any hold has taught it.
- The cost lives on the index, one a table and executor, since a key's cost follows the index's runs and maps.
- A test fixes it with `faults::fix_index_key_cost`.

No archived byte, frame or figure moved.

**Before the commit**, a build of the fix against the lab branch's before (titan, znver1, the same timing, one run a
side, its second and third reads; records in `../shoal-benchmarks/shoal-spike-scan/results/i468/wip`):

| Index on titan | Runs | Cost a key, ns: before / fix | Mean step on its own cpu, µs: before / fix | Steps a read: before / fix | Steps past 100 µs on their own cpu: before / fix |
| --- | ---: | --- | --- | --- | --- |
| after a restart, 256 KiB logs | 3 | 612 to 613 / 283 to 285 | 92.5 / 36.3 to 36.4 | 331 / 388 to 393 | 187 / 0 |
| after a restart, 16 KiB logs | 5 to 6 | 889 to 1,104 / 400 to 402 | 134.3 to 166.7 / 39.5 to 39.6 | 331 / 505 to 509 | 195 / 0 |
| resident, no run | 0 | 171 to 172 / 148 to 151 | 25.8 to 26.0 / 22.3 | 331 / 332 to 337 | 0 / 0 |

The first read after the load still held 136 holds past 100 µs at 256 KiB logs, each a range's first hold that copied
the delta's maps and then waited for a page off the device (item 486).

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
- **Only a hold that read its whole range teaches a key's cost.** A range that read a page off its device is split
  across holds, and its keys are counted in its last: it would teach a cost too low.
- **A step takes at least 16 entries.** A step seeks every run and copies every map once, so a step of a few would
  spend a page on them, and a hold that a stall stretched would teach every step after it to stay small.

## Still open

- **Beside the cell's read, the Zen1 hosts' long steps had about 30 keys each**, 110 to 128 µs: not full steps. Not
  attributed: the side cluster's declared table had no write while it read, so they were not the delta's copy, and a
  range's keys are counted in its last hold, so a hold that merged before waiting for a page counts none.
- **A resident index of many open generations** copies every map's share a step, past 100 µs on titan from a few maps
  in the first read after a load
  ([item 486](../known-issues.md#486-a-range-over-an-index-of-many-open-generations-copies-every-maps-share-past-100-µs-a-step-from-a-few-maps-on-a-zen1-core)).
- **No side-cluster figure yet.** The criterion is judged on M27's exit side cluster, four rounds.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_ranges_merge_positions_each_page_once` (`shoal-core/src/server/tables/storage/fs/order_index/tests.rs`) | A range of 256 over eight runs searches their pages once an entry a run (2,056 times) rather than once a page taken (8) |
| `an_index_steps_key_cost_is_learned_a_quarter_at_a_time` (`order_index/tests.rs`) | A key's cost is taught by a hold of fewer than 16 keys, moves more than a quarter of the way, rises past four times, or a step takes other than its time over the cost between its fewest and its most |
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
