# F156. Aggregates pushed to the shards

A client can ask a table for a total instead of its rows. The table answers with a count of the rows a scan
keeps, and up to sixteen sums, leasts and greatests of fields marked `#[shoal(aggregate)]`. Every page of the scan
reads what a scan of rows reads and holds each row to the filter where it lies. It then answers its part of the
total in its own frame: no rows, and no body. The client folds the parts of the pages it accepts, once each, at
the place a scan of rows hands a page out. An average is the client's: a sum over the rows that had a value.

```rust
let total = client
    .aggregate(MovieScan::new(), Aggregates::new().avg(MovieAggregate::VoteAverage).min(MovieAggregate::Year))
    .start()
    .await?
    .total()
    .await?;
// and as text
let total = client.aggregate_text("SCAN COUNT(*), AVG(vote_average) FROM Movie WHERE year = 1979")?.start().await?;
```

Resident in process, a count of 200,000 rows took 0.120 s where a scan handing them out took 0.174 s, and since
[O184](../appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy) 0.069 s
against the commit before's 0.116, its resident partitions counted where they lie. It took 19
pages of no body, where the scan took 202 pages and 73 MB of answers. Archived, the scan class's pace through the
device bounds both, and the count saved 4%. On the lab's cluster the 970 EVOs' share of device time held both. A count
of three million archived rows ran at 1.53 times a rows scan's rate, its pages a quarter as many and its nodes' cpu
0.63 of the rows scan's, and the cell beside it kept its budget. A count of small records was no faster.

**Since [O185](../appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows)** a count
of an unsorted table reads none of its archived records, each partition's one row taken from its index entry. In
process an archived count of 200,000 sales took 0.064 s against 2.561. On the lab the count of those three million
rows read only its maps, at 7.74 times the rate before it. A sorted table's count still reads its records.

## Context

The scans plan placed this after [M25](../future-work/scans/milestones.md#m25-scans-across-a-cluster), once scans run
across a cluster: "a count or a sum answered by each page as a partial, as ScyllaDB's parallelized aggregation does"
([milestones](../future-work/scans/milestones.md#beside-the-gates), [W3](../future-work/scans/prior-art.md#scylladb)).
ScyllaDB runs `COUNT(*)` on every node and shard at once since 5.1, through a coordinator that splits the ranges by
owner. Here the client's scan driver already splits them, by tablet, over every member's copies (F153). So the work
left was a page that answers a partial, and a client that folds it.

Before this, a count drained every row to the client: the TMDB example counted its tables by reading them. Every row
crossed its link, at a quarter of a gigabit on the lab's Zen1 hosts ([F147](scan-link-pace.md)), and was decoded.

Four things were decided with the user before the code:

- **What a page computes:** a count, sums, leasts and greatests of integers and of floats.
- **How a field opts in:** `#[shoal(aggregate)]`, named on the wire by its position.
- **The gate:** wire 20 and a capability of its own.
- **What measures it:** a timing in process, the reference cell on titan, and a lab leg of `Big`.

Two defects were found and fixed on the way, each reproduced first:

- [Resolved #429](../appendix/resolved/sub-walks-to-the-pages-bound.md): a page's walk that stopped at its own bound
  ended the page, so a filtered page read a megabyte of its 4 MiB of work.
- [Resolved #430](../appendix/resolved/empty-answers-hold-their-place.md): an answer with no body gave its
  connection's place back before it was written.

## What it does

### On the wire

A page asks for an aggregate with a body of its own, `ScanBody::Aggregate`. Its terms go in a section between the
cursors' positions and the spec, counted in the head's reserved bytes 66..68. Each term is 4 bytes, `[op][0][field
u16]`, and the section is padded to sixteen. The answer has no body. Its count is the head's `rows_out`, the rows
its filter kept. Each term's value takes 32 bytes, in a section between the map and the position, counted at 76..78:

| Bytes | What |
| --- | --- |
| 0..16 | the value: an `i128`, or an `f64`'s bits in the low eight and zeros above |
| 16..24 | the rows that had a value for the field, which an option's empty rows do not |
| 24 | flags: bit 0, it has a value; bit 1, the value is a float |
| 25..32 | reserved, zero |

**What makes a page malformed:** more than sixteen terms, an op it does not know, a reserved byte or flag set,
terms on a page that is not an aggregate's, or a body on an answer that is. Each is judged before anything is sized,
and ends the connection.

**What is refused by name:** a bound on rows or answer bytes, which an aggregate never hands out, and a term asked
twice. A page's body bound is zero, so a body a hostile node declares is refused unassembled.

A connection is granted aggregates by `CLIENT_CAP_SCAN_AGGREGATES` (bit 6), beside scans alone:

- a standalone node grants it always;
- a cluster grants it only once `AGGREGATE_WIRE_VERSION` (20) is activated, judged once at a connection's accept,
  as F151 judges scans.

A node of an older build would end the connection on such a page. So no client sends one on a connection it was not
granted, and a node's read relay ends a connection that does.

### Which fields

A field opts in with `#[shoal(aggregate)]`. Its type must implement `AggregateField`, which covers:

- `u8` to `u64` and `i8` to `i64`;
- `f32` and `f64`;
- an `Option` of any of them;
- an alias of any of these.

A field of any other type fails to compile at its type. The derive makes `{Row}Aggregate`, an enum of the marked
fields implementing `AggregateFields`, and a field is named on the wire by its position among its row's fields.
`ShoalTableSupport` gains:

- `type Aggregates`, `NoAggregates` for a row with no field marked;
- `aggregate_value`, a field's value where it lies archived;
- `aggregate_kind`.

**The attribute reaches no fingerprint.** The row's fingerprint already mixes in each field's name, type and
position, so a position names the same field on both peers. A client built with a field marked reads a node built
without it, and that node refuses the field by name.

### On the shard

An aggregate's page is admitted, routed, waited for and paced as a scan's page is ([F141](scan-pages-over-tablets.md),
[F152](cluster-scan-pages.md)).

**What is refused at admission:**

- a spec that projects, or none;
- a term naming a field its table does not aggregate;
- a term asked twice;
- on a cluster, a page below wire 20.

`judge_scan` judges the terms before anything is drawn, and `start_scan` judges them again for every page.

**How a page reads.** It reads its tablets as a page of rows does, a tablet on past one walk of it
([Resolved #429](../appendix/resolved/sub-walks-to-the-pages-bound.md)). ~~The rows bound and the answer bytes do not
end it; its work and its deadline do.~~ The rows bound does not end it; its work and its deadline do. ~~The answer bound
does too, though the page fills none of it: each walk is sized by it, and a walk whose next partition passes it ends
`full`, which ends the page there~~
~~Each walk is still sized by the answer bound, 1 MiB, which the page fills none of~~ Since
[O204](../appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer) a page that counts its
rows alone, no filter and no term, sizes each walk by its work left, up to 4 MiB: it holds almost nothing of what it
walks, its resident partitions counted where they lie and its archived ones from their entries. Its walk still draws
what it always drew, the fewer of its answer and its work left (`ScanAsk::read_chunk`), and whatever it does hold past
that is drawn as it is held. Any other aggregate's walk, a sum's or a filtered count's, holds what it walks until it is
folded, and is still sized by the answer bound, 1 MiB, which the page fills none of. Since
[Resolved #479](../appendix/resolved/aggregate-pages-read-on-to-their-work.md) a
walk full of it no longer ends the page: the page reads on from where it stopped, past the partition that did not fit
or inside the sorted one it cut, from the position it was cut at as its next page would go on (F142), and ends `Work`
only where its work sized the walk, which a count's always did.
Since [O186](../appendix/optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions) each walk asks up to
65,536 partitions (`AGGREGATE_WALK_LIMIT`) where a page of rows's asks at most `WALK_MAX_LIMIT`'s 10,000. Its capture
still takes at most 10,000 resident keys (`CAPTURE_KEYS_MAX`) in its step of the loop, so only archived partitions run
on past 10,000. `take` folds each walk's partitions (`tables/walk/aggregate.rs`): every live
row held to the filter where it lies, then counted and folded into every term. Every row read is a step's work, and
the core is offered up after every row held to a filter or folded into a term.

**A count alone reads no row.** With no filter and no term, the count is each partition's live rows as the walk
counted them, which a page in partitions hands out as its rows too. Since
[O184](../appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy) its
walk counts a resident partition's live rows at its capture, on the loop, rather than having it encoded in steps
only to count the copy (`WalkAsk::counts`, `Captured::Counted`). Which resident partitions are counted there:
- **An unsorted partition, always**: it holds one row.
- **A sorted one**, loaded or as its archive's bytes, while the capture's rows stay within `COUNT_ROWS` (1,024,
  tombstones among them). The allowance is read from each partition's length, so the count's hold of its loop is
  bounded. A sorted partition past what is left is planned and encoded as a page of rows's is.

A sorted partition written before it was read holds only its new rows (`check_disk`), which is every sorted
partition a write made until a read loads it. Its rows are counted at the capture too, as an overlay. The merge
hands an overlay out by that count only where the page's view of its archive, taken in the same step, holds no
record of it: there its new rows are the whole partition. One whose archive holds a record is planned and encoded
over it, as is a counted partition the page goes on inside, of which only the rows past its position count. An
encode step takes the counted overlays after its partition as it takes planned ones ([F137](encode-steps-together.md)).
So a count's overlays take no more steps than a page of rows's did. Where the merge then finds one with no archived
record, it hands out the count, lets the step's answer go, and gives back what the step drew for it.

~~A counted partition is handed out by its rows alone, no bytes.~~ Since
[O231](../appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow) a
counted partition is handed out as no partition at all: the walk adds its live rows to a running count on its page
(`WalkRows::counted`, `CountedPartitions`), which the aggregate folds as it folded each such partition, read and its
rows counted (`AggregateBody::fold_counted`). The walk's bound of partitions counts it as any. So a walk of 65,536 of
them allocates nothing for them, where it grew a vector of about 8 MiB. A page answered in rows or partitions never
counts a partition by its rows, and one handed any is refused as internal. Its archive is never read. It stands in
the page's bounds and work at the size its table counts, as its encoded copy did.

**An unsorted table's archived partition is counted from its index entry.** Since
[O185](../appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows) a count's
walk takes such a partition's one row from the entry its page's view holds, with nothing resident over it
(`EntryRows`, `ReadState::Counted`). An unsorted partition is one row, never fragments or pieces. A merge prunes one
whose row was deleted and never archives its tombstone, so every entry the map names is one live row. The entry
goes into no wave: nothing is drawn, paced or read for it. It is ~~handed out by its row, no bytes~~ counted into the
walk's running count, as a partition counted at its capture is (O231), and stands in its page's bound at its
record's size, so a count's pages end where they did. Its index pages are read as before. A
sorted table's archived partitions are still read, since no slot keeps a chain's rows
([O203](../appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)).

**The answer** carries the partial in its frame, sent whole and never paced, and holds its connection's place until
it is written. Its pages are counted `in_aggregates`, and as handing no row out.

### In the client

`client.aggregate(scan, aggregates)` takes a `{Row}Scan` with no projection and `Aggregates` of the row's fields:
`count` is always asked, and `sum`, `min`, `max` and `avg` each term once, an average sharing its field's sum. Its
pages carry the terms and bound no rows or answer bytes. Each answer is read by `PageReader::Aggregate`, which holds
its count and values to the terms its page asked and the table's field kinds before anything is folded
(`Partial::from_answer`): a term counts no more rows than the page kept, has a value exactly when it counted a row,
holds a least or greatest that is a value of its field, and a sum no further from zero than its rows could add to.

**One `Partial` a page, at the one place a scan of rows hands a page out.** So a page dropped below a floor, refused
or asked again is never folded, and a checkpoint covers exactly what was folded. `Scan::total` folds every page left.
A caller that resumes (`resume_aggregate`) keeps its total beside the checkpoint, whose digest covers the terms, so a
token of other terms is refused `WrongSpec`. A limit or partitions are refused at the start, and `split` parts fold
to the whole. On a cluster nothing in the driver changed: its lanes, floors, barriers and refusals are a scan's
([F153](cluster-scan-driver.md)).

### SHQL, shoalctl and the bench

`SCAN COUNT(*), SUM(f), MIN(f), MAX(f), AVG(f) FROM <table> [WHERE …]` is an aggregate.

- **How it parses.** An aggregate is known by the parenthesis after its first name, so a table named `Count` still
  parses. LIMIT is refused.
- **How it binds.** The generated binder binds each aggregate to the table's fields (`ShqlAggregate::bind`).
  `ShqlAggregate::row` draws a total as the statement's columns, `NULL` where a term counted no row.
- **Entry points.** `aggregate_shql` and `aggregate_text` ask it. `scan_shql` and `scan_text` refuse it by name, as
  `aggregate_shql` refuses a statement of rows.
- **shoalctl** draws an aggregate's total as one row under its headings.
- **The bench.** `shoaladm bench`'s `--scan-path count` has a scan arm or the scan event count a table through client
  pages, recorded as a scan of rows is, each page's rows those it counted.

## Design choices

**A page's partial, not a coordinator's total.** Each page is the client's to accept or drop, as its rows are, so
the floors, barriers, refusals and moves M25 holds a scan to hold an aggregate with no new rule. A node folding pages
into a total would need its own failure handling, which is [Q42](../future-work/scans/contract.md)'s coordinated scan.

**A field named by its position, opted in.** A position is already in the fingerprint. An attribute keeps which fields
aggregate explicit, and the trait it names makes a type alias work and anything else a compile error. Marking a field
moves no fingerprint and needs no new cluster.

**Integers exact, floats as floats.** An integer's sum is folded in 128 bits, checked, so it is exact or an error,
never wrapped. A float's sum is an `f64`'s, whose last bits depend on the order pages arrive in, which is stated. A
least and a greatest of floats skip NaN as `f64::min` and `f64::max` do, and a NaN makes a sum NaN, as IEEE does.

**No body, so no stream.** A partial is at most 528 bytes. It rides the answer's own frame, which is written whole,
paced on no link and never held for a client's assembly.

**A count alone reads nothing it does not need.** With no filter and no term, the walk's own count of each
partition's live rows is the answer. No row is validated, and a page in partitions trusts that count too. Since
O184 a resident partition's count is taken where it lies, at the page's capture. The other choice was a step that
counts rather than copies. A count at the capture needs no message, no step and no lookup again. Its cost on the
loop is bounded by the allowance, and a partition past the allowance keeps the steps it had.

**A wire version.** Activation makes every member answer one, so a cluster in a rolling upgrade never leaves a
tablet whose voters cannot. A capability alone would leave the client to route around old members, and a tablet held
only by them unreadable.

## Alternatives rejected

**The aggregate in the scan's archived spec.** `ScanSpec` is covered by the table's fingerprint through its filter
and projection types, and changing its layout moves every peer's reading of it. The terms ride the page's head and a
section of their own, which a node of this build reads with no schema in hand.

**A field named by its name.** A name is longer on every page, and resolving it costs a lookup a page. A position is
fixed by the fingerprint both peers hold.

**Every numeric field, with no attribute.** The derive sees only how a type is spelled, so an alias or a newtype would
be left out without a word.

**A total folded on the node and answered once.** That is a coordinator, its own failure rules and its own wait for
every member, which the scans plan places after this as Q42.

**Floats left out until an exact sum exists.** The user chose floats with their rounding stated: an average rating is
the first thing a caller asks.

## Limitations

- **A count reads every row.** It is cheaper than a scan of rows by what it does not send or decode, not by what it
  reads. A count kept as a row is still the way to count often ([tradeoffs](../future-work/scans/tradeoffs.md)).
- **Where its devices' share holds a scan, a count gains little.** On the lab both a rows scan and a count of archived
  rows took the 970 EVOs' whole share of device time. A count ran at 1.53 times the rate on `Big`, from larger reads
  and europa's pages, and at 1.02 times on `Keyword`'s small records ([on the lab](#on-the-lab)). ~~Since O185 that
  holds of a sorted table's count alone, such as `Keyword`'s: an unsorted table's reads only its maps, and `Big`'s
  ran 7.74 times as fast again.~~ Since O185 an unsorted table's count reads only its maps, and `Big`'s ran 7.74 times
  as fast again; since [O203](../appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot) so does a sorted table's, but for a partition with new rows or a
  fragment over its records.
- ~~**A resident partition is still copied on the loop to be counted.** A count's resident pages pay the encode steps a
  page of rows does
  ([O184](../appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy)).~~
  Since O184 a count's resident partitions are counted at their capture, except three kinds:
  - a sorted partition past what is left of a capture's 1,024 rows;
  - new rows over an archive that holds a record of their partition;
  - one the page goes on inside.

  Each of these is still encoded in steps to be counted. The second is any sorted partition written into after it
  was archived and not read since. Folding it needs its archive.
- ~~**An archived count reads every record.** No archive keeps a record's row count beside its key
  ([O185](../appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows)).~~
  Since O185 a count of an unsorted table reads none of its archived records, each entry its one row. ~~**A sorted
  table's archived count still reads every record**, since no slot keeps a chain's live rows (O203).~~ Since
  [O203](../appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot) a sorted table's reads none of a partition whose slot keeps its live rows either. It still
  reads a partition with a fragment over its records, one written before its map counted rows, and, on a cluster, one
  rewritten only in some pieces since (a piece merge has no count to carry where the old chain had none).
- **A count no longer verifies an unsorted record it counts.** It reads none, so a record changed under its map is
  counted as its merge wrote it. Examples are the fixture's `ERASE` (a tombstone written as a record) and `CORRUPT`.
  A scrub finds them, as it always did; a count never was the check.
- ~~**A walk hands a page at most 10,000 partitions**, so a table of small partitions ends a count's walk there and
  reads on in another walk of the same page
  ([O186](../appendix/optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions)).~~ Since O186 an
  aggregate's walk asks up to 65,536 partitions, which its bytes end first. A tablet dense with resident partitions
  still walks 10,000 at a time, its capture held to them.
- ~~**Each walk of an aggregate's page is held to its answer bound, 1 MiB by default**~~ **Each walk of a sum's or a
  filtered count's page is held to its answer bound, 1 MiB by default**, which it never fills: a page
  sizes every walk by the fewer of its answer and its work left
  ([O204](../appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer)), and since O204
  only a page that counts its rows alone sizes it by its work. ~~**And a walk that
  meets it ends its page**, `AnswerBytes`, with three quarters of its work left
  (item 479).
  An aggregate over tablets past 1 MiB takes about four times the pages its work allows: since O186 a count of small
  partitions too, 14 pages where it took 4.~~ Since
  [Resolved #479](../appendix/resolved/aggregate-pages-read-on-to-their-work.md) its page reads on past such a walk to its work, so a
  page takes about four walks of a tablet where its work would allow one: O186's archived count of small partitions
  takes 4 pages a run again, and 18 walks, ~~and~~ a sum the same, and since O204 a count fewer.
- **A count's walk can hold up to 4 MiB of the scan budget** where its partitions are not counted where they lie: new
  rows over an archive, a partition it goes on inside, a sorted resident partition past the capture's `COUNT_ROWS`, and
  a sorted chain whose slot keeps no count. It draws past its 1 MiB as it holds them, never past `SCAN_MAX_BYTES`, as a
  page in rows asking its largest answer may
  ([O204](../appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer)).
- **A resident count's capture runs on to 10,000 keys** (`CAPTURE_KEYS_MAX`) where its 1 MiB ended it at about 2,200
  sales, so each holds its loop for more keys, within the bound O186 kept for a capture of small partitions.
- ~~**No grouping, no distinct count, no `COUNT(field)`.** A term is a sum, a least or a greatest of one field over
  every row kept.~~ All three are asked since [F191](grouped-aggregates.md) (2026-12-23), by a page whose answer has a
  body of groups. A term here is still of every row kept.
- **A float's sum is not reproducible bit for bit**, its pages folded in the order they arrive.
- **An aggregate is not resumable by the token alone:** its caller keeps the total beside the checkpoint.
- ~~**shoalctl folds an aggregate whole before it draws it**, with no running total.~~ Since 2026-12-23 shoalctl folds the pages itself and
  draws [the total at each](../operations/shoalctl.md#an-aggregates-running-total). Since 2026-12-22 it says how long the
  fold has run, and `Ctrl-c` [stops it](../operations/shoalctl.md#what-a-tab-is-running).

- **Its `WHERE` tests a field for a value too** since [F196](null-tests.md) (2026-12-25), and a count under a test reads its rows, where one of the whole
  table reads none.
- ~~**Only a scan is folded.**~~ A `SELECT`'s rows are too since [F195](partition-totals.md) (2026-12-25), in one answer with no pages.

## Invariants to uphold

- **A page's partial is folded once, where its rows would be handed out**, never earlier: a page dropped, refused or
  asked again contributes nothing, and a checkpoint covers exactly the pages folded.
- **A client folds no partial its page could not have come to.** `Partial::from_answer` before any fold, every fold
  checked, ending in an error and never a panic.
- **Every live row a page's walks hand out is counted once or dropped by its filter**, a cut partition's rows up to
  its cut alone, as a page of rows hands them out.
- **No connection is sent an aggregate's page it was not granted**, and a cluster grants none before wire 20.
- **An answer of no body holds its connection's place until it is written** ([Resolved #430](../appendix/resolved/empty-answers-hold-their-place.md)).
- **A field's position is its declaration order**, which the fingerprint pins; a derive that reorders positions
  without moving the fingerprint would fold the wrong field.
- **A count alone trusts the walk's live-row count**, which must count exactly the rows a page in rows would hand out.
- **A partition counted at its capture counts what its encode step would have handed out** (O184). Never
  handed out by its count:
  - new rows over an archive whose record the page's view holds;
  - a partition the page goes on inside, past a position.

  Each is planned at the merge. A sorted one past what is left of `COUNT_ROWS` is planned at the capture.
  Counting a sorted partition costs its loop a step through every row, so its allowance is judged by its length
  before anything is counted.
- **An overlay's count is the whole partition only where the page's view of its archive, taken in the same step as
  the count, holds no record of it**. Its tombstones then shadow nothing, and its live rows are every row.
- **A counted partition stands in its page's bounds at the size its table counts**, as its encoded copy did, so a
  count's pages end where they did, and is never cut, since it holds nothing.
- **An archived partition is counted from its entry only where the entry holds exactly the live rows a read would
  hand out** (O185). For an unsorted table that is every whole record, one row, and it holds only while a merge
  prunes a deleted partition rather than archiving its tombstone. For a sorted table it is a chain whose slot keeps the
  live rows of its base and pieces, with no fragment over them (O203): a merge removes a deleted row outright and
  prunes an emptied piece, so its records hold no tombstone. A counted chain in pieces past the page's bytes is counted
  whole and never cut. A table names its count only for a page that
  counts alone (`with_entry_rows`), after its capture and never inside its closure. A counted entry stands in its
  page's bound at its record's size, and nothing is drawn, paced or read for it.
- **Keep a count's branch out of the unsorted capture's closure.** With one inside it, the compiler called the
  closure out of line for every key. That cost every page's capture, not only a count's, about a third of its own
  cpu: 8.6 to 9.0 µs a capture against 6.4 to 6.5 on europa. An unsorted count turns its planned partitions into
  counted ones in a pass after the capture instead (`PersistentUnsortedTable::walk`).

## Performance

### In process

`what_an_aggregate_costs_beside_a_scan_of_rows` (`shoal/tests/scan_aggregates.rs`, ignored), europa, the Optane on
XFS, two shards (on cpus 16 and 1, beside europa's tmdb node, which no `taskset` moves:
[Resolved #472](../appendix/resolved/timings-placed-off-pinned-cores.md); the figures stand as europa's), every scan setting its default, 200,000 sales of about 365 bytes, the median of three runs
(2026-11-17):

| State | Way | Seconds | Rows a second | Pages | Answer bytes |
| --- | --- | ---: | ---: | ---: | ---: |
| resident | rows handed out | 0.174 | 1,150,000 | 202 | 73,031,296 |
| resident | count | 0.120 | 1,670,000 | 19 | 0 |
| resident | sum of two fields | 0.116 | 1,720,000 | 19 | 0 |
| resident | count of a filter | 0.116 | 1,720,000 | 19 | 0 |
| archived | rows handed out | 2.771 | 72,200 | 202 | 73,031,296 |
| archived | count | 2.652 | 75,400 | 19 | 0 |
| archived | sum of two fields | 2.658 | 75,200 | 19 | 0 |
| archived | count of a filter | 2.607 | 76,700 | 19 | 0 |

**Resident, a count is 1.45 times as fast** as a scan handing every row out, and two sums or a filter cost what the
count does. So the fold is not the cost: the walk's copy of each resident partition is (O184). **Since O184** a
count's capture counts its resident partitions where they lie. Four rounds a side against the commit before, the
shards placed on cpus 8 and 9 (2026-12-02):
- a resident count took 0.069 s [0.066, 0.072] against 0.116 [0.108, 0.116];
- it took no encode step against 4,193 a run;
- every other way, and every archived one, was within its ranges
  ([the figures](../appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy)). **Archived, the
scan class's pace through the device binds both**, about 27 MB a second at the defaults, and an aggregate saves 4%.
~~A count of archived rows reads them all.~~ **Since O185** a count of an unsorted table reads none of its archived
records. Four rounds a side against the commit before, as O184's (2026-12-02):
- an archived count of 200,000 sales took 0.064 s [0.063, 0.064] against 2.561 [2.554, 2.567], as fast as a
  resident one;
- its archive reads a run fell from 61,060 to none, its map reads and pages unmoved;
- a filter's count, two sums, a rows scan and the sorted table's count were within their ranges
  ([the figures](../appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows)).

**Since [O203](../appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)** a sorted
table's count reads none either, where its slots keep its partitions' rows. Four rounds a side against the commit
before (2026-12-13): an archived count of 10,000 sensors took 0.0195 s [0.018, 0.022] against 1.977 [1.971, 1.988],
its archive reads over three runs 33 against 24,450; and on the lab a count of `Keyword` alone read 3,220,000 partitions
a second against 426,000, 7.56 times, `Big`'s and the cell's figures unmoved.

**Since [O186](../appendix/optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions)** an aggregate's
walk runs past 10,000 archived partitions. `what_a_count_of_small_partitions_costs` packs 400,000 ticks, a `u64` key and
a `u32`, into four tablets. Four rounds a side against the commit before, as O184's (2026-12-02):
- an archived count took 0.1235 s [0.121, 0.126] against 0.1335 [0.132, 0.135], and a sum 0.4485 [0.441, 0.456]
  against 0.4895 [0.469, 0.495], both disjoint;
- their walks a run fell from 43 to 16, and their pages rose from 4 to 14, each ending at its answer bound (item 479),
  4 again since [Resolved #479](../appendix/resolved/aggregate-pages-read-on-to-their-work.md), with 18 walks;
- every resident way, and a rows scan in both states, were within their ranges, a count's capture of 10,000 resident
  partitions holding its loop 1.2 ms of its own cpu on both sides.

**Since [O204](../appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer)** a count's walk
is sized by its work. The same harness, which since O204 also packs 44,000 sales into four tablets, ran four rounds a
side against the commit before, again at one codegen unit, and six more with its devices' waits (2026-12-14,
[the record](../../../shoal-spike-scan/results/o204/README.md)):
- the archived tick count took 10 walks a run against 18 and the same median time, 0.121 s against 0.1215, but its
  slowest run of three 1.107 times side A's, ~~not placed and~~ waiting on no device, placed since by
  [O231](../appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow);
- the archived sales count took 6 walks against 18 and 0.70 times as long, 0.014 s against 0.020, disjoint;
- the resident sales count took 11 walks against 20, each capture 358 µs of its own cpu against 197, its time
  unmoved;
- every sum kept its walks, and every other way its walks, captures and time.

**Since [O231](../appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow)**
a counted partition is folded into its walk's running count, no partition made for it. The same harness, which since
O231 prints every run with its shards' cpu and faults, ran twelve rounds a side of the commit before O204 (A), the
harness at the tip (B) and the fix (C), on the system's malloc and on mimalloc (2026-12-24,
[the record](../../../shoal-spike-scan/results/o231/README.md)):
- the archived tick count's slow run is each round's first, and on its shards' cpu: on the system's malloc B's shards
  fault about 23,560 pages a run against none on A, two allocations of a walk's 65,536 entries faulted in again every
  walk;
- on mimalloc C's slowest run is 0.125 s [0.124, 0.127] against A's 0.127 [0.125, 0.128], its median 0.958 times A's,
  disjoint, and its shards' cpu A's again, 0.867 times B's, disjoint;
- on the system's malloc C's slowest run is 0.136 s [0.135, 0.148] against A's 0.129 [0.128, 0.131], disjoint, at
  half of B's excess: every fault left is a wave's look-ahead
  ([O248](../appendix/optimizations.md#o248-a-counts-wave-looks-ahead-through-every-partition-its-entries-count));
- a count's fold costs its task 0.07 ms a run against 2.4, and a resident tick count runs 0.927 times as long as B's,
  disjoint; every other way is within B's range.

### The reference cell on titan

The engine's query path before F156 (11c2344e) and after it (e27e8cdc), M24's procedure
(`m24-ab-host.sh`): each side a znver1 `shoal-workload` built in a worktree of its own, eight rounds, the sides
alternating first by round, the performance governor and the tmdb node stopped (2026-11-17,
[the runs](../../../shoal-spike-scan/results/f156-ab/e8db6c68/report.md)). Every figure of every arm is within
its ranges either side:

| Arm | Operations a second, before | After | After over before |
| --- | --- | --- | --- |
| The reference cell, `macro/grid/unsorted/r50/1024` | 8,154 [8,047, 8,285] | 8,074 [8,014, 8,167] | 0.990, within |
| The same cell reading alone, `r100` | 69,080 [60,060, 72,714] | 70,494 [63,346, 73,729] | 1.020, within |
| The storage-free control, `macro/get_ephemeral` | 66,073 [62,230, 67,999] | 67,167 [63,346, 68,985] | 1.017, within |
| The cluster overhead arm, `nodes/1` | 5,804 [5,756, 5,845] | 5,785 [5,658, 5,836] | 0.997, within |

Its read and write p99s are within too, the largest change the cluster arm's write p99, 1.042, within its ranges.

### On the lab

Big's capture on M23's harness and its side cluster `m23`: europa on the Optane at `lead_weight: 2`, titan and
hyperion on their 970 EVOs, every row read from its archives after a restart. Side A scans `Big` through client pages
(`--scan-path pages`, M25's default). Side B counts it the same way (`--scan-path count`, `SCAN COUNT(*)`). Both run
from one worktree at e27e8cdc, over eight side-rounds ABBA twice, every scan setting at its default (2026-11-17).
The predictions were written before the run
([predictions](../../../shoal-spike-scan/results/f156-lab/predictions.md); [the report](../../../shoal-spike-scan/results/f156-lab/big/report.md)
and [each device's pace](../../../shoal-spike-scan/results/f156-lab/big/pace.md)). Medians and ranges of four rounds
a side:

| Figure | A, rows | B, count | B over A | Disjoint |
| --- | --- | --- | --- | --- |
| `Big` alone, partitions a second | 61,456 [61,300, 61,560] | 94,128 [93,609, 94,395] | 1.53 | yes |
| The whole scan of `Big` beside the cell, s | 98.3 [82.1, 106.9] | 72.1 [63.4, 72.4] | 0.73 | yes |
| Every node's cpu ms a 1,000 partitions, `Big` alone | 92.2 [91.7, 92.4] | 58.1 [58.0, 58.7] | 0.63 | yes |
| Pages a million partitions, `Big` alone | 1,007 [1,005, 1,007] | 256 [254, 256] | 0.25 | yes |
| Europa's share of the pages, `Big` alone | 0.431 [0.430, 0.433] | 0.550 [0.547, 0.558] | 1.28 | yes |
| The Zen1 hosts' partitions a device read, `Big` alone | 23.5 [23.4, 23.5] | 33.4 [33.1, 33.6] | 1.42 | yes |
| `Keyword` alone, partitions a second | 91,681 [81,580, 92,821] | 93,496 [89,460, 93,832] | 1.02 | no |
| The cell's inserts a second beside the scan | 1,640 [1,610, 1,701] | 1,695 [1,647, 1,720] | 1.03 | no |
| The cell's read p99 beside the scan, ms | 4.14 [3.28, 4.58] | 3.52 [3.24, 3.80] | 0.85 | no |
| The cell's insert p99 beside the scan, ms | 34.9 [32.5, 36.0] | 33.1 [32.2, 34.7] | 0.95 | no |
| The cell alone, inserts a second | 1,626 [1,597, 1,711] | 1,679 [1,651, 1,683] | 1.03 | no |
| The Zen1 hosts' steps past 100 µs by the wall alone a 10,000, the cell beside `Big` | 5.9 [3.7, 8.9] | 2.4 [0, 3.5] | 0.40 | yes |

**On the lab both sides are held by the same thing: the scan class's share of the 970 EVOs.** Over `Big` alone
titan's and hyperion's scans took their whole 75 ms of device time a second on both sides (`scans.device_time`). They
read about 19 MiB a second each on side A and 22 on side B. That is under the 30 MiB a second each link's share
allows, so the rows scan was held by its devices, not its links. A count gains only what it reads more cheaply in
the same share:
- **More partitions a device read:** 33.4 against 23.5, its reads 40 KiB against 28. Its pages read to their work,
  four times as far as a page of rows reads before its answer's megabyte.
- **More of the pages answered by europa,** whose device was not at its share.

Over `Keyword` the share binds harder. Titan's reads of its small records cost about 31 ns of device time a byte, against
Big's 3.3 to 3.9. So 75 ms of device time buys about 2.3 MiB a second, and a count gains nothing.

In process, where nothing paces a resident scan, a count was 1.45 times as fast. Archived, it was within 4%, as here.

**Since [O185](../appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows)** a count
of `Big` reads none of its records, each archived partition's one row taken from its index entry. The same harness,
both sides counting, the commit before against O185, eight side-rounds (2026-12-02,
[the record](../../../shoal-spike-scan/results/o185/README.md)):
- `Big` alone was counted at 836,600 partitions a second against 108,050, 7.74 times. The 970 EVOs' share no longer
  held it: the Zen1 hosts read their maps alone, and europa answered 0.73 of the pages.
- The whole count beside the cell took 9.75 s against 47.05, and every node's cpu a 1,000 partitions fell to 0.15.
- The cell kept its budget, its read p99 3.10 ms against 3.32.
- `Keyword`'s sorted count was unmoved, as O185 leaves it
  ([O203](../appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)).

The predictions, held or missed on these figures:

1. **Held: every row is counted once.** The whole scan beside the cell handed out 3,000,000 partitions in every
   side-A round and counted 3,000,000 in every side-B round, by its event's done mark. The arm of `Big` alone keeps no
   count for each whole scan, so the event decides it.
2. **Missed: a count of `Big` alone was 1.53 times the rows scan's rate**, the ranges disjoint, but under the 1.8
   times and the 95,000 a second predicted. The prediction assumed titan and hyperion were held by their links on
   side A. They were held by their devices' share, as above. The walk's 131,000 a second (X38) had europa answer
   0.69 of its pages. A count had it answer 0.55, its device below its share and its byte ceiling, its takes waiting
   all the same
   ([O187](../appendix/optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages)). O187 found
   europa at its byte ceiling while it read and idle for each scan's tail, held in the Zen1 members' pages of 64
   tablets, which the arm's averages put under its ceiling ([the record](../future-work/scans/batch-by-reach.md#the-cause)).
3. **Missed: a count of `Big` beside the cell took 0.73 of the rows scan's time**, 72.1 s against 98.3, disjoint, but
   not under half nor under 55 s, for the same reason.
4. **Held: europa answered 0.550 of a count's pages** with `Big` alone, against 0.431 of a rows scan's. That is
   disjoint, and inside the 0.40 to 0.70 predicted.
5. **Held: the cell keeps W7's budget beside a count as beside a scan of rows.** Beside a count its read p99 was
   3.52 ms and its insert p99 33.1 ms, each median inside side A's ranges and the cell's inserts a second no fewer.
   Its steps past 100 µs by the wall fell to 0.40 of side A's, disjoint.
6. **Held: a count's pages carry no body.** Every side-B capture's scan bytes were zero, alone and beside the cell. A
   count took a quarter of the pages: 256 a million partitions against 1,007, and 770 to 791 a whole scan against
   3,025 to 3,035.
7. **Missed: a count of `Keyword` alone was 1.02 times its rows scan's rate**, the ranges overlapping, not the 1.2 to
   1.8 times predicted. Its rows scan sent 8.8 MiB a second, under a third of one link's share. On both sides titan's
   and hyperion's scans took 72 to 75 ms of their 75 ms of device time a second, reading about 2.3 MiB of small
   records. The prediction put the bound at the encode steps' copy of resident overlays. It was the devices' share,
   which a count does not change.
8. **Held: the cell alone is the same on both sides.** Its inserts were 1,626 against 1,679 a second, its read p99
   5.09 against 4.69 ms and its insert p99 35.7 against 34.4 ms, none disjoint.

Every round's first arm, the cell alone after the restart, had a few `NotLeader` writes while its groups elected.
That was 6 to 15 in a warmup and up to 2 in a measured window, on both sides, as in M25's and X38's legs of the same
capture. No scan arm of any round had one.

## Tests

| Test | What breaks if it is reverted |
| --- | --- |
| `an_aggregates_page_and_answer_are_pinned_by_their_bytes` (`shoal-proto` frame tests) | The terms' and values' sections move, or an aggregate's answer streams a body |
| `an_aggregates_frame_that_cannot_be_right_is_refused` (`shoal-proto` frame tests) | A page of seventeen terms, an op nothing reads, a body on an aggregate's answer, is read |
| `a_hostile_answer_is_refused_before_it_is_folded` (`shoal-proto` aggregates tests) | A node's partial that counts more rows than its page kept, or a sum past them, is folded |
| `an_integer_sum_past_128_bits_is_an_error_never_wrapped` (`shoal-proto` aggregates tests) | An integer sum wraps |
| `a_scan_names_its_aggregates_before_from`, `an_aggregate_list_that_cannot_be_read_says_where` (`shoal-proto` parser tests) | SHQL's aggregates do not parse, or a malformed one is read |
| `marking_a_field_to_aggregate_moves_no_fingerprint` (`shoal/tests/fingerprint.rs`) | Marking a field moves a fingerprint |
| The `compile_fail` doctest of `shoal::aggregates` | A field that is not a number compiles as one an aggregate names |
| `an_aggregate_page_answers_its_partial_in_its_frame` (`shoal/tests/scan_frames.rs`) | A page answers rows, or its count or terms are wrong, over raw sockets |
| `an_aggregate_page_that_cannot_be_folded_is_refused_by_name` (`scan_frames.rs`) | A projection, a field that does not aggregate, a term twice or a rows bound is answered |
| `an_aggregate_page_on_a_connection_not_granted_one_ends_it` (`scan_frames.rs`) | A node serves an aggregate's page on a connection it never granted one |
| `an_aggregates_answer_holds_its_place_until_it_is_written` (`scan_frames.rs`) | A client that reads nothing queues aggregates' answers without bound |
| `a_count_and_its_terms_are_every_row_resident_archived_and_overlaid` (`shoal/tests/scan_aggregates.rs`) | A count misses or doubles a row resident, archived or under deletes, or a term is wrong |
| `a_count_of_resident_partitions_takes_no_encode_step` (`scan_aggregates.rs`) | O184: a count's resident partitions, sorted ones written and never read among them, are encoded in steps again, or a count at the capture misses a tombstone, or a sorted partition past `COUNT_ROWS` is counted whole on the loop or twice across pages |
| `a_count_over_archives_counts_overlays_deletes_and_rows_read_back` (`scan_aggregates.rs`) | O184: a count at the capture takes an overlay without its archive, or a row read back as its archive's bytes is counted otherwise than a scan hands it out |
| `a_counted_partition_is_handed_out_by_its_rows_and_hides_its_archive` (`shoal-core` `walk/reads.rs` tests) | O184: a counted partition's archive is read, it stands otherwise in its page's bound, or it is asked of an encode step |
| `a_counted_partition_a_page_goes_on_inside_is_planned_again` (`walk/reads.rs` tests) | O184: a partition a page goes on inside is counted whole again at its capture |
| `a_counted_overlay_over_an_archived_record_is_planned_again` (`walk/reads.rs` tests) | O184: new rows over an archived record are handed out by their own count, never folded over the record |
| `an_archived_partition_counted_from_its_entry_is_never_read` (`walk/reads.rs` tests) | O185: a count's archived partition its table counts from its entry is read, drawn or paced, hands out bytes, or stands otherwise in its page's bound |
| `an_archived_partition_its_entry_does_not_count_is_read` (`walk/reads.rs` tests) | O185: an entry the table's count refuses, one a resident copy shadows, or a page of rows is counted from the entry rather than read |
| `a_count_of_archived_unsorted_rows_reads_no_record` (`scan_aggregates.rs`) | O185: a count of archived sales reads their records, before or after deletes are merged, or a filter's count or a sum reads none; since O203, a sorted table's count reads them |
| `an_archived_sorted_partition_counted_from_its_entry_is_never_read` (`walk/reads.rs` tests) | O203: a sorted count's chain its slot counts, whole or in pieces past the page's bytes, is read, drawn, cut, or stands otherwise in its page's bound, or one nothing counted is not read |
| `a_count_of_archived_sorted_rows_reads_no_record` (`scan_aggregates.rs`) | O203: a count of archived readings, some in pieces, reads their records, or comes to other than a scan's rows beside new rows and deletes, or after they are merged |
| `a_count_past_walk_max_limit_in_one_tablet_is_every_row` (`scan_aggregates.rs`) | O186: a count or a sum over a tablet of more partitions than a walk holds, resident or archived, misses or doubles a partition where a walk stops and the page reads on |
| `a_capture_takes_no_more_keys_than_its_most_whatever_its_limit` (`shoal-core` `tables/walk.rs` tests) | O186: an aggregate's capture takes more than 10,000 resident keys in its one step of the loop, or its walk runs past the last it took |
| `only_a_scan_pages_walk_asks_past_walk_max_limit` (`shoal-core` `shard/walk.rs` tests) | O186: a driver's or an admin read's walk is admitted past `WALK_MAX_LIMIT`, or an aggregate's refused past it |
| `a_nan_makes_a_sum_nan_and_is_skipped_by_a_least_and_a_greatest` (`scan_aggregates.rs`) | A float's NaN is folded otherwise |
| `a_sorted_partition_split_over_pages_is_counted_once` (`scan_aggregates.rs`) | A partition cut across pages is counted twice or partly |
| `an_aggregates_page_reads_on_past_its_answer_bound` (`scan_aggregates.rs`) | [Resolved #479](../appendix/resolved/aggregate-pages-read-on-to-their-work.md): a page over a tablet past its 1 MiB answer bound ends there `AnswerBytes`, short of its work, or a sale is counted twice or missed where it reads on |
| `a_counts_walk_is_sized_by_its_work` (`scan_aggregates.rs`) | [O204](../appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer): a count of about 2.1 MiB of sales in one tablet takes three walks of it where its work holds it whole, resident or archived, or a sum's walks pass its answer bound, or a sale is counted or folded twice or missed |
| `a_counts_walk_is_sized_by_its_work_and_draws_its_answer` (`shoal-core` `shard/scan.rs` tests) | O204: a count's walk is sized by its answer bound, or draws past it before it holds anything, or a sum's or a page in rows's walk is sized other than it draws |
| `an_aggregate_reads_on_inside_a_partition_it_cut` (`scan_aggregates.rs`) | Resolved #479: a page ends `AnswerBytes` at each cut of a sorted partition past its walk, or a reading is folded twice or missed where it goes on inside it |
| `an_aggregate_resumed_or_split_folds_to_the_whole` (`scan_aggregates.rs`) | A resumed or split aggregate folds to another total, or a token of other terms resumes |
| `an_aggregate_with_a_limit_or_in_partitions_is_refused_at_its_start` (`scan_aggregates.rs`) | A limit cuts partials, or partitions are asked |
| `an_aggregate_is_held_to_its_principals_share_beside_a_scan` (`shoal/tests/scans.rs`) | An aggregate's pages escape F148's share |
| `shql_aggregates_bind_to_their_tables_fields_and_draw_a_total` (`scans.rs`) | SHQL's aggregates bind or draw wrong, or are asked as rows |
| `an_aggregate_counts_every_note_once_across_a_cluster` (`shoal/tests/cluster_fixture.rs`) | A cluster's aggregate counts a tablet twice or from one member alone |
| `an_aggregate_survives_a_copy_killed_under_a_page` (`cluster_fixture.rs`) | An aggregate loses or doubles rows when a copy dies under its page |
| `aggregates_are_answered_only_once_their_wire_version_is_activated` (`cluster_fixture.rs`) | A cluster answers an aggregate below wire 20 |
| `a_clients_scan_is_driven_and_recorded_a_page_at_a_time` (`examples/bench_dataset/tests/scans.rs`) | `--scan-path count` counts the table other than a scan reads it |
| `a_client_scans_its_tables_without_an_engine` (`shoal-client-check/tests/client_half.rs`) | The aggregate API needs the engine to compile |

## Related

- [F141](scan-pages-over-tablets.md), [F143](scan-rows.md) and [F144](scan-pages-on-the-wire.md), the page an
  aggregate's is; [F145](scan-driver.md) and [F153](cluster-scan-driver.md), the driver that folds it.
- [F146](shql-scan.md), SHQL's `SCAN`, which names aggregates now.
- [F148](scan-shares.md) and [F147](scan-link-pace.md): a principal's share holds an aggregate's pages, and its
  answers ride no link's pace.
- [F151](scan-wire-version.md), whose gate wire 20 follows.
- [Resolved #429](../appendix/resolved/sub-walks-to-the-pages-bound.md) and
  [Resolved #430](../appendix/resolved/empty-answers-hold-their-place.md), found and fixed with it.
- [Resolved #479, #493](../appendix/resolved/aggregate-pages-read-on-to-their-work.md), its page read on past a walk full
  of its answer bound.
- [O204](../appendix/optimizations.md#o204-an-aggregates-walk-sized-by-its-work-not-its-answer), a count's walk sized
  by its work, and [O231](../appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow),
  the slow tail it left on a count of small archived partitions, placed and taken out on mimalloc, and
  [O248](../appendix/optimizations.md#o248-a-counts-wave-looks-ahead-through-every-partition-its-entries-count), what
  is left of it on the system's malloc.
- [The scans plan](../future-work/scans/whats-left-todo.md#aggregates-pushed-to-the-shards), where its steps are
  drawn.
