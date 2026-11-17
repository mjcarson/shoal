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

Resident in process, a count of 200,000 rows took 0.120 s where a scan handing them out took 0.174 s. It took 19
pages of no body, where the scan took 202 pages and 73 MB of answers. Archived, the scan class's pace through the
device bounds both, and the count saved 4%.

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
([Resolved #429](../appendix/resolved/sub-walks-to-the-pages-bound.md)). The rows bound and the answer bytes do not
end it; its work and its deadline do. `take` folds each walk's partitions (`tables/walk/aggregate.rs`): every live
row held to the filter where it lies, then counted and folded into every term. Every row read is a step's work, and
the core is offered up after every row held to a filter or folded into a term.

**A count alone reads no row.** With no filter and no term, the count is each partition's live rows as the walk
counted them, which a page in partitions hands out as its rows too.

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
partition's live rows is the answer. No row is validated, and a page in partitions trusts that count too.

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
- **A resident partition is still copied on the loop to be counted.** A count's resident pages pay the encode steps a
  page of rows does
  ([O184](../appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy)).
- **An archived count reads every record.** No archive keeps a record's row count beside its key
  ([O185](../appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows)).
- **A walk hands a page at most 10,000 partitions**, so a table of small partitions ends a count's walk there and
  reads on in another walk of the same page
  ([O186](../appendix/optimizations.md#o186-an-aggregates-walk-past-walk_max_limit-partitions)).
- **No grouping, no distinct count, no `COUNT(field)`.** A term is a sum, a least or a greatest of one field over
  every row kept.
- **A float's sum is not reproducible bit for bit**, its pages folded in the order they arrive.
- **An aggregate is not resumable by the token alone:** its caller keeps the total beside the checkpoint.
- **shoalctl folds an aggregate whole before it draws it**, with no running total.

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

## Performance

### In process

`what_an_aggregate_costs_beside_a_scan_of_rows` (`shoal/tests/scan_aggregates.rs`, ignored), europa, the Optane on
XFS, two shards, every scan setting its default, 200,000 sales of about 365 bytes, the median of three runs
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
count does. So the fold is not the cost: the walk's copy of each resident partition is (O184). **Archived, the
scan class's pace through the device binds both**, about 27 MB a second at the defaults, and an aggregate saves 4%.

### The reference cell on titan

The engine's query path before F156 (e1e5f847) and after it (e8db6c68), M24's procedure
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

<!-- filled from the lab leg -->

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
| `a_nan_makes_a_sum_nan_and_is_skipped_by_a_least_and_a_greatest` (`scan_aggregates.rs`) | A float's NaN is folded otherwise |
| `a_sorted_partition_split_over_pages_is_counted_once` (`scan_aggregates.rs`) | A partition cut across pages is counted twice or partly |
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
- [The scans plan](../future-work/scans/whats-left-todo.md#aggregates-pushed-to-the-shards), where its steps are
  drawn.
