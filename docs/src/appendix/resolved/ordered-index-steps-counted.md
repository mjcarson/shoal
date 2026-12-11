# 450. An ordered page of entries was counted in no scan class's pages or steps

## Symptom

M27's exit's captures said nothing of an ordered read of entries but how many pages it answered. Beside one, and alone
after a restart, every member's scan class counted 0 pages and 0 steps, while its client figures counted 959 to 14,100
ordered pages a capture. So the record's capture beside entries reported "0, none counted" scan steps past 100 µs, and
prediction 14, no scan step past 100 µs in a capture with an ordered read, held beside entries by default
([the record](../../future-work/scans/m27-exit.md)). An ordered page reads its index in steps on its page's task, each
offering its core up after it, but if a step held the core past 100 µs no figure of a running node would show it.

## Cause

Both counters were fed by walks alone.

- **A class's pages and steps were counted by walks.** `Walks::count_answer` counts a page of the scan class when a
  walk's page is answered on its loop, and `count_step` counts a capture or an encode step as the loop takes it
  ([F130](../../features/loop-steps-by-kind.md)). A client's scan of rows reads its tablets through walks, and a page
  of whole rows walks its step's partitions
  ([O197](../optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone)), so both were counted.
  An ordered page of entries reads its tablet's order index on its page's task in the scan queue and walks nothing
  ([F166](../../features/ordered-pages.md)). Only `handle_scan_served` counted it, among the client figures
  (`ordered_pages`, `entries_ordered`).
- **No step clock timed the scan queue's work.** F130 timed the two steps a walk holds its shard's loop for and left
  the scan queue's work untimed, since a unit of it awaits reads between its yields and a clock across it would count
  a wait as its wall ([todos](../todos.md#the-scan-queues-steps-timed)). A step of an ordered page's index is that
  kind of work: a range of 256 entries read and merged, then handed out into chunks, awaiting its index's pages, its
  pace and its budget between its offers.

## Evidence

**Reproduced before the fix** by `an_ordered_page_of_entries_is_counted_with_its_index_steps`
(`shoal/tests/ordered_steps.rs`, new), in a first form that asserted only the figures that existed, on the tree at
`bb80a240`. A standalone node holds two sensors' 200 days, sensor 2 less every seventh from day 3, and sensor 2 is read
in ordered pages of 17 entries:

```text
pages 0 steps 0 for 11 pages
thread 'an_ordered_page_of_entries_is_counted_with_its_index_steps' (2351427) panicked at shoal/tests/ordered_steps.rs:246:5:
assertion `left == right` failed: an ordered page of entries is one page of its class
  left: 0
 right: 11
```

Eleven pages answered, none among the class's pages and no step among its steps. The item was filed by reading M27's
exit's captures and the page's source (2026-11-22).

## The fix

**Each step of the index is timed a poll at a time.**

- `StepPolls` (`shoal-core/src/server/step_clock.rs`) is a future each of whose polls runs under a `StepClock` and
  hands its time to a count as the poll ends. A poll is the task's work from where it took its core up to where an
  await of it waited or it ended, so no step is timed across a wait, and an await that was ready at once counts as the
  work it was. This is what [todos](../todos.md#the-scan-queues-steps-timed) named as the way ("counting each poll as
  a step").
- In `PageTask::read_ordered` each step is one such future: its checks, its range read, the page's work and the
  index's pace and, for a page of entries, its entries handed out into chunks and its resume. ~~Where a page of entries
  ends in the step, its last chunk is placed inside the same future (`place_last`), so the hold that ends the page is
  one step and is never split in two.~~ Since [Resolved #455](ordered-chunks-placed-apart.md) every chunk, the page's last among them, is placed in a step of
  its own after the core is offered up, each such step one more future of the same kind, so no hold both reads a range
  and places a chunk. A page of whole rows walks its step's partitions after the future, and their
  steps are counted on the loop as captures and encode steps, as before.
- `faults::stretch_step(StepKind::Index)` lengthens the hold that read the step's range, for a test.

**The steps are a kind of their own, counted on the shard's loop.**

- `StepKind::Index`, `WalkClassFigures::indexes` and `ShardScanSteps::indexes` (`shoal-proto`'s `stats.rs`, both
  `#[serde(default)]`). An index step counts among the class's `steps`, `steps_past` and `longest_step_us` as every
  kind does, so the three kinds' steps sum to `steps`. Its `keys` are the live entries and removals its range looked
  at; its `rows` and `bytes` are the entries it handed out and their bytes, which a page of whole rows' steps leave at
  none.
- The task counts its holds into figures of its own, with what each looked at and handed out since the hold before it
  (`StepTally`), and logs a hold past 100 µs at DEBUG, naming its table, tablet, shard and cpu, never an encoding. The
  figures reach the loop with the page's outcome (`Scanned::ordered`, an `OrderedCounts`), and `handle_scanned` adds
  them to the scan class whatever the page came to, an abandoned or refused page's too, since each held the core.

**An ordered page of entries answered is one page of its scan class** (`WalkClassFigures::count_ordered`), counted by
why it ended as a walk page is: its range's end as `ended_range`, its rows as `ended_limit`, its answer bytes as
`ended_bytes`, anything else as `ended_short`. Its entries are among the class's `rows`, as the client figures count
them, and its body's bytes among its `bytes`. A page whose one tablet was refused counts `refused`, as a walk refused
does. A page of whole rows stays counted by its walks.

**Its readers.** The stats view's *scan steps past 100 µs on their cpu* adds the index steps, and its help texts name
them. `m23-report.py` reads the index steps as a kind of their own where a capture counts them, and its reports of
captures from before the fix are byte for byte unchanged.

**What it costs and what it found.** A hold reads three system calls, as every step does since
[item 353](capture-allocations.md): about 1.25 µs on europa and 1.65 on a Zen1 host. The timing
`what_an_index_step_costs` (ignored, `ordered_steps.rs`) reads a sensor's 50,000 days in pages of 4,096 entries, three
times with the entries in the index's delta and three after a restart, from the index's runs. It ran four times on
europa in release, the node's shards on cpus 12 to 15, the governor at powersave and the index on the Optane:

| Read | Holds a read | Mean hold by the wall, µs | Past 100 µs on its own cpu, a read | Longest, µs |
| --- | ---: | ---: | ---: | ---: |
| Resident, 12 reads | 196 to 220 | 49.0 to 88.3 | 0 to 40 | 135 to 239 |
| After a restart, 12 reads | 196 to 581 | 15.1 to 51.1 | 0 to 2 | 106 to 231 |

So the clock is 1.4 to 2.5% of a resident step and 2.4 to 8% of one reading the runs, whose waits for the index's
pages split a step into more holds: 5 to 15 ns an entry. And a resident page's steps do pass 100 µs. A throwaway
timer around each chunk's placement inside a step, not kept, measured 144 placements of about 1,425 entries each at
47.8 µs on average and 117 µs at most: a step that fills a chunk serializes and places it before it offers its core
up, and runs to about 100 µs. That was filed as item 455, since fixed
([Resolved #455](ordered-chunks-placed-apart.md)).

## Alternatives rejected

- **One clock across each step.** It would count the step's waits for its index's pages, its pace and its budget as
  its wall, which F130's first invariant forbids.
- **A clock stopped before each await inside the step and started after it.** It would touch every await of the step,
  the index's own reads inside `OrderIndex::range` among them, and split a hold at every await that was ready at once.
  A poll is the same measure taken from outside.
- **Each poll of the page's whole task as a step.** A page of whole rows' polls include its handling of its walks'
  answers, which are not the index's, and a poll runs on past an offer that nothing took, so several steps of the
  index would be timed as one hold.
- **The last chunk placed after the step, as before.** Its placement follows the step's last poll on the core with
  nothing between, so timing it apart would split one hold into two shorter steps and hide the longer. ~~Rejected
  outright~~ Taken since [Resolved #455](ordered-chunks-placed-apart.md), with the core offered up between the two: with an offer between them they are two
  holds, which is what makes them two steps.
- **Every ordered page counted once in `pages`.** A page of whole rows is counted by its walks, and counting it again
  would count it twice. A class's pages count reading units, and a page of entries' read of its index is its one.
- **A page of entries' entries among the class's `partitions`.** An entry names a partition but hands none out.
- **Carrying the figures in the page's answer.** They are the node's, as every scan step's are, and an answer's head
  has no room for them.

## Invariants to uphold

- **Everything a step of the index does on the page's task, but a page of whole rows' walks, is inside the future
  whose polls are its steps.** Work moved out of it holds the core untimed. ~~A page of entries' last chunk is placed
  inside the step that ends the page.~~ A chunk of entries, the page's last among them, is placed in a future of the
  same kind of its own, and only after the core is offered up ([Resolved #455](ordered-chunks-placed-apart.md)): never moved out of every future, and never
  timed apart without an offer between.
- **A step clock is started and stopped inside one poll** (`StepPolls`), so it never spans a wait.
- **An index step is counted once, among every step and among its kind's, from one sample**, so the three kinds' steps
  are `steps`.
- **A page's index steps are counted whatever it came to**, and a page of entries is counted once, on the shard that
  read it, as a page only when it was answered and not given up.
- **`pages` counts walks for every other page.** A page of whole rows is never counted beside its walks.
- **Every new figure is `#[serde(default)]` and a fixed field**, so a build on either side reads the other's figures
  and a capture from before reads as no index step.

## Still open

- **The scan queue's other work is untimed**: a page's merge, its folds, and a page in rows' handling of its walks'
  rows ([todos](../todos.md#the-scan-queues-steps-timed)).
- **A page of whole rows that walks nothing**, the last of a range, which found its end, counts in no page, as a
  scan's page over tablets that hold nothing counts no walk. Its index step is counted.
- **A step split by a wait counts what it looked at and handed out in the hold that did it**: a step that waited for
  an index page counts its keys in the hold its range ended in.
- ~~**Index steps that place a chunk pass 100 µs**, measured in process above
  (item 455).~~
  Fixed since: every chunk is placed in a step of its own ([Resolved #455](ordered-chunks-placed-apart.md)).
- ~~**No lab figure yet.** [M27's exit again](../../future-work/scans/m27-exit.md#before-m27-is-delivered) reads the
  index steps on the lab for the first time, and its ordered entries' rate with the clock in it.~~ **Read on the lab**
  by [M27's exit again](../../future-work/scans/m27-exit-again.md#the-scan-steps) (2026-11-28): 95,100 index steps a capture beside the cell's read of
  entries, 290,000 alone. On titan and hyperion 0.35% to 1.9% of them passed 100 µs on their own cpu, on europa under
  0.015% ([item 468](../resolved/ordered-index-steps-by-their-cost.md), [resolved](ordered-index-steps-by-their-cost.md) since: a range's merge searched every run's page for every entry it took, and a step now takes what 50 µs holds at what a key has cost). The ordered entries' rate, 124,393 a second alone, is held by the pace, so it does not show what the clock costs.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `an_ordered_page_of_entries_is_counted_with_its_index_steps` (`shoal/tests/ordered_steps.rs`) | A page of entries is not one page of its class by its end, its entries are not among the class's rows, or its index steps are not counted with what they looked at and handed out; a page of whole rows' index steps are not counted beside its walks; the three kinds do not sum to `steps` |
| `an_index_steps_hold_is_timed_on_its_own_cpu` (`shoal/tests/ordered_steps.rs`) | An index step spun 300 µs is not past 100 µs by the wall and on its own cpu, or one slept 1 ms is not past it by the wall alone and switched: its hold is not timed where it runs |
| `each_poll_of_a_future_is_a_step` (`shoal-core/src/server/step_clock.rs`) | A future's work before and after an await that waited is not two steps, or a step holds the wait |
| `an_index_step_is_counted_beside_captures_and_encodes` (`shoal-proto/src/shared/protocol/stats.rs`) | An index step is not counted among its own kind's and every step's, shards' do not add up, a shard's are not kept by shard, or figures from before do not read as none |
| `an_ordered_page_is_counted_by_its_end` (`shoal-proto/src/shared/protocol/stats.rs`) | A page of entries is not counted once by its end, with its entries and bytes |
| `a_nodes_scan_steps_are_kept_by_shard` (`shoal-core/src/server/control/stats.rs`, item 450's assertion) | A shard whose only scan steps are index steps is not kept by shard |
| `what_an_index_step_costs` (`shoal/tests/ordered_steps.rs`, ignored) | A timing: what an index step holds its core for, resident and after a restart |

## Related

- [F130](../../features/loop-steps-by-kind.md), the step clock and the kinds this adds the index to, and
  [item 353](capture-allocations.md), its kernel counts.
- [F166](../../features/ordered-pages.md), the ordered page, and
  [O197](../optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone), its whole rows' walks.
- [F157](../../features/scan-cpu-by-part.md), a page's task's own cpu across its polls, which `StepPolls` times as
  steps.
- [M27's exit](../../future-work/scans/m27-exit.md), which found it, and
  [item 451](ordered-pages-recorded-by-tablet.md), found beside it.
- [Resolved #455](ordered-chunks-placed-apart.md), what the figures found.
