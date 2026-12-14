# 479, 493. An aggregate's page ended at an answer bound it held nothing of, and a filtered page cut inside a partition as if its deadline had passed

Two defects of one arm, `PageTask::walk_span`'s handling of a walk that comes back `full`
(`shoal-core/src/server/shard/scan.rs`), fixed in one change.

## Symptom

**479: an aggregate's page over a tablet past its answer bound ended there.** A client's aggregate
([F156](../../features/shard-aggregates.md)) over a tablet whose partitions pass 1 MiB took a page for about every
mebibyte of it, where its work allows four. Each such page ended `ScanEnded::AnswerBytes`, a bound an aggregate's
page holds nothing of, with three quarters of its 4 MiB of work left. It met this two ways:

- **Before a partition that did not fit.** About 2.1 MiB of sales of 365 bytes in one tablet were counted in four
  pages, two of them ended `AnswerBytes`, where the work of one page holds them all. An archived count of 400,000
  ticks in four tablets took 14 pages a run where it took 4 before
  [O186](../optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions), whose walks met their bytes
  before their bound of partitions.
- **Inside a sorted partition it cut.** A sensor of 2,000 readings of a kibibyte, about 2 MiB, was folded in pages
  cut at each mebibyte, each ended `AnswerBytes`.

Every total was right. The pages were only more, and named for the wrong bound.

**493: a filtered page cut inside a partition was labelled `Deadline`.** A page in rows whose spec filters or
projects, held to it on the loop since
[O188](../optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond), that cut
a sorted partition ended there, as [F142](../../features/split-partitions.md) says it must, but labelled
`ScanEnded::Deadline`, as if its time on its shard or its device had stopped it. Its rows were right. The node's
figures (`ScanPageFigures::ended`) counted such pages among those that ran out of time.

## Cause

A scan's page sizes each walk of a tablet by `ScanAsk::read_chunk`: the fewer of what it has left of its answer's
bytes and of its work. A walk whose next partition does not fit what it has left (`Fit::Ends`), or that cuts a sorted
partition too large for it (`Fit::Cut`), comes back `full` (`WalkPage::full`, `shoal-core/src/server/tables/walk.rs`,
`page_fit`).

- **An aggregate's walk was sized by its answer bound.** An aggregate's page answers no body, so its answer's bytes
  stay at nothing, and every walk was sized by the whole answer bound, 1 MiB unless asked. The client never asks
  another: an aggregate's page is sent with no answer bound (`ScanBuilder::start`, `shoal-client/src/client/scans.rs`).
- **A full walk ended its page.** The arm after the walk ended the page `full` unless its rows were held to its spec
  on the loop, and labelled it `Work` only where its work had less left than its answer. An aggregate's page met its
  answer bound first, so it ended `AnswerBytes`.
- **A held page read on past a full walk, but never from inside a partition.** O188 let a held page read on past a
  walk full of its bytes alone, its work not the bound, through `WalkPage::can_read_on_held`, which is false inside a
  partition. So a held page whose walk cut a partition was neither marked full nor read on. `read_tablet` handed the
  tablet back left part way, and the page's loop, finding no bound met and the page not full, named it `Deadline`,
  its name for a walk its device held back (item 493).

[Item 429](sub-walks-to-the-pages-bound.md) rejected reading on after a full walk because its next partition would
be handed out whole past the page's answer bound. An aggregate's page has no answer to pass.

## Evidence

**479, established by reproducing it.** Two rows of `shoal/tests/scan_aggregates.rs`, written first and run against
the unfixed tree (`54e87946` with the change's tests):

```text
---- an_aggregates_page_reads_on_past_its_answer_bound stdout ----
panicked at shoal/tests/scan_aggregates.rs:937:5:
assertion `left == right` failed: resident count: pages ended [0, 2, 0, 2, 0, 0]
  left: 2
 right: 0
---- an_aggregate_reads_on_inside_a_partition_it_cut stdout ----
panicked at shoal/tests/scan_aggregates.rs:937:5:
assertion `left == right` failed: resident None: pages ended [0, 2, 0, 2, 0, 0]
  left: 2
 right: 0
```

Each took four pages, a node's ends counted in `ScanEnded`'s order: two `AnswerBytes`, two `Tablets`. Their first
versions asked pages of 64 KiB of answer through the client and passed on the unfixed tree, since the client sends
an aggregate's page with no answer bound at all. The rows that reproduce it pass a tablet past the default 1 MiB.

**493, established by reproducing it.** `a_filtered_page_cut_inside_a_partition_ends_by_its_bound`
(`shoal/tests/scan_rows.rs`) on the same tree, each page as `(ended, cut, work)`:

```text
a page ended as if its deadline had passed: [(Deadline, true, 96272), (Deadline, true, 71312),
(Deadline, true, 87240), (Deadline, true, 93816), (Deadline, true, 72600), (Deadline, true, 75624),
(Tablets, false, 165336)]
```

**Measured in process** (`what_a_count_of_small_partitions_costs`, as O186 measured it): 400,000 ticks in four
tablets, about 100,000 a tablet, on europa's Optane XFS. The node's shards were on cpus 8 and 9, the client under
`taskset -c 12-14`, and the release build was run once a side, each way the median of three runs. Both sides ran on
2026-12-13, the commit before (`54e87946` with the tests) and then the fix:

| State | Way | Side | Seconds | Pages | Walks | Walks a page | Walks ended short |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| archived | count | before | 0.121 | 14 | 16 | 1.14 | 12 |
| archived | count | after | 0.122 | 4 | 18 | 4.50 | 14 |
| archived | sum | before | 0.454 | 14 | 16 | 1.14 | 12 |
| archived | sum | after | 0.451 | 4 | 18 | 4.50 | 14 |

- **Resident ways.** Each took 4 pages and 43 walks either side: their walks meet O186's capture bound of
  partitions first.
- **Rows.** The scan of rows took 401 pages either side.
- **Time.** In process a page is a round trip of a loopback socket, so 10 fewer pages a run moved no time. Across a
  network each is a round trip, which this did not measure.
- **Walks.** The two more walks a run are the tablets' reads on: four pages of four walks and two of five, against
  fourteen pages of one or two. Each full walk is still counted short (the reef note
  `full-walks-count-as-short`).

## The fix

**An aggregate's page reads on past a full walk while its work has room**:

- **Its full walks.** A full walk ends an aggregate's page only where the page's work sized it, its work left no
  more than its answer bound. That page ends `Work`.
- **Reading on.** Any other full walk is read on from where it stopped: past the partition it left whole, or
  inside the partition it cut, from the position it was cut at (`WalkPage::can_read_on_inside`).
- **Inside a cut.** `read_tablet` keeps where the last walk of the tablet left it inside its partition, beside its
  key. It hands that position to the next walk as `resume`, the way the scan's next page would go on inside it
  (F142), and counts a walk as moved when it reached a later key, or the same key at another position.

Its page then ends at its work, its deadline, the budget or its tablets' end.

**A page in rows cut inside a partition always ends there, by the bound that sized its walk**, held to its spec or
not: `AnswerBytes`, or `Work` where its work had less left than its answer (item 493).

Nothing else in the arm moved. A page in rows or partitions not held to its spec still ends at a full walk,
labelled as before, and a held one still reads on past a walk full of its bytes alone.

## Alternatives rejected

- **Size an aggregate's walk by its work** ([O204](../optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer)).
  A walk would then rarely be full short of its page's work. But a walk's draw is sized by the same `read_chunk`,
  so one walk would draw up to 4 MiB of a shard's default 8 MiB scan budget. Its draw would have to be judged
  apart first. Reading on keeps each walk's draw at a mebibyte, let go once its partitions are folded, and leaves
  O204 to what it still saves: walks. **Taken since by
  [O204](../optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer) for a page that counts its rows
  alone**, which holds almost nothing of what it walks: its walk is sized by its work, its draw judged apart and still
  `read_chunk`. A sum's walk holds what it reads until it is folded, and keeps its answer bound.
- **Keep a cut partition ending an aggregate's page**, as the item's first sketch had it. A sorted partition past a
  mebibyte would still take a page a mebibyte, each ended `AnswerBytes`, the same defect in a partition rather than
  a tablet. F142's rule holds either way: a page goes on inside a cut partition from its position, never past it.
- **Relabel the page and end it all the same.** That puts the right name on the wrong behaviour, as item 429 found
  for a filtered page. It is what 493 does need: a page in rows cannot read on inside a partition, so the label is
  the defect.
- **Read a page in rows on inside a cut partition too.** Its answer would hold two pieces of one partition, which
  its body and the client's reader take as one partition handed out part way at most.

## Invariants to uphold

- **An aggregate's page holds nothing of its answer bound.** A full walk ends it only where its work sized the walk.
  It is read on from every other full walk, from inside a partition it cut too.
- **A walk read on from inside a partition starts at the cut's position** (`resume`), never past the partition. The
  scan's next page goes on inside it the same way (F142).
- **A page in rows cut inside a partition ends there**, labelled by the bound that sized its walk, held to its spec
  or not.
- **Every further walk moves the page**: to a later key, or further into the partition at the same key. A walk
  that leaves the tablet where the last one did ends the page (item 429).
- **Each walk's draw is still sized by `read_chunk`**, so an aggregate's walk draws at most its answer bound however
  far its page reads on. Since [O204](../optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer) a
  count's walk reads past that draw to its work, and draws more only for what it holds, as it holds it.

## Still open

- ~~**O204's walks.** An aggregate's page now takes about four walks of a tablet where its work would allow one, each
  a round trip of its shard's loop and a draw.~~ Since
  [O204](../optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer) a page that counts its rows
  alone walks by its work. **A sum's or a filtered count's page still takes about four walks** of a tablet where its
  work would allow one, since it holds what it walks until it folds it.
- **A held page cut inside a partition ends at a fraction of its answer.** It is labelled `AnswerBytes`, the bound
  its walk was sized by, though its filter may have kept little of the cut piece. Its next page goes on inside the
  partition. Reading it on would need a body of two pieces of one partition.
- **Not measured across a network**, where each page an aggregate no longer takes is a round trip.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `an_aggregates_page_reads_on_past_its_answer_bound` (`shoal/tests/scan_aggregates.rs`) | About 2.1 MiB of sales in one tablet, counted and folded resident and archived, takes four pages, two ended `AnswerBytes`, where one page of each executor reads them to their end |
| `an_aggregate_reads_on_inside_a_partition_it_cut` (same) | A sensor of about 2 MiB, folded filtered and not, resident and archived, ends pages `AnswerBytes` at each cut |
| `a_filtered_page_cut_inside_a_partition_ends_by_its_bound` (`shoal/tests/scan_rows.rs`) | Every filtered page that cut a document of 500 lines ends `Deadline` (item 493) |

The rows that guard what did not move stay green:

- `a_page_reads_its_shards_tablets_in_order_until_a_bound` and `a_resident_partition_past_a_page_is_split_across_pages`
  (`scan_pages.rs`): a page in partitions still ends `AnswerBytes` at a full walk.
- `a_sorted_partition_split_over_pages_is_counted_once` (`scan_aggregates.rs`): an aggregate in pages of 256 KiB of
  work still ends `Work` at each cut.
- `a_filtered_page_reads_its_tablet_to_its_work` (`scan_rows.rs`) and `scan_loop_spec.rs`: a held page still reads
  on past a walk full of its bytes.

## Related

- [F156](../../features/shard-aggregates.md), aggregates pushed to the shards, whose pages these are.
- [O186](../optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions), whose in-process A/B found 479.
- [O204](../optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer), an aggregate's walk sized
  by its work, which ~~would save~~ saves a count the walks this keeps.
- [Item 429](sub-walks-to-the-pages-bound.md), a page reading a tablet on a walk at a time, whose rule for a full
  walk this narrows for an aggregate.
- [O188](../optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)'s side C,
  a held page's read on, whose cut 493 was.
- [F142](../../features/split-partitions.md), a partition handed out part way, whose resume a read on inside a cut
  takes.
