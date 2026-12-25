# F175. Counts by group, distinct counts and a field's count

A client can ask how a table's rows fall by the values of a field, how many distinct values a field has, and how many
rows have a value for one. The shards fold each page's rows into groups where the rows lie, and the client folds the
groups of the pages it accepts by value.

```sql
SCAN COUNT(*), AVG(vote_average) FROM Movie GROUP BY status
SCAN COUNT(DISTINCT original_language), APPROX_COUNT_DISTINCT(title) FROM Movie WHERE year = 1979
SCAN COUNT(price, note) FROM Sale
```

```rust
let groups = client
    .aggregate_groups(MovieScan::new(), Grouped::new().by(MovieGroup::Status).avg(MovieAggregate::VoteAverage))
    .start()
    .await?
    .total()
    .await?;
for (status, group) in groups.largest(None) {
    println!("{status}: {} rows", group.rows);
}
```

## Context

[F156](shard-aggregates.md) folds a scan into one total. It left out grouping, distinct counts and `COUNT(field)`
([todos](../appendix/todos.md#an-aggregates-grouping-distinct-count-and-count-of-a-field)), so all three took a scan
that sent every row to the client. shoalctl needed them, and the user decided their shape on 2026-12-23 (Q65): folded on
the shards, a page's groups bounded, and the client's not.

## What it does

| Statement | Typed | Answers |
|---|---|---|
| `GROUP BY f` | `.by(RowGroup::F)` | every aggregate named, once for each value of `f` |
| `COUNT(f)` | `.count_of(RowGroup::F)` | the rows with a value for `f`, and beside them those with none |
| `COUNT(a, b)` | `.count_of(..)` twice | each field counted by itself |
| `COUNT(DISTINCT f)` | `.distinct(RowGroup::F)` | the distinct values of `f`, exact |
| `APPROX_COUNT_DISTINCT(f)` | `.approx_distinct(RowGroup::F)` | the distinct values of `f`, estimated |

- **Any field whose type fits is a key, with no attribute**: integers, floats, `bool`, `String`, `Uuid`, shoal's times,
  and an `Option` of any of them. `COUNT(f)` takes a field of any type. `SUM`, `MIN`, `MAX` and `AVG` still take fields
  marked `#[shoal(aggregate)]` alone. The derive makes a `{Row}Group` of every field.
- **A row with no value is in a group of its own**, drawn `NULL`. A distinct count skips it, as SQL's does.
- **`-0.0` and `0.0` are one key, and so is every NaN.**
- **`COUNT(a, b)` counts no pair.** It draws `COUNT(a)`, `a NULL`, `COUNT(b)` and `b NULL`. How many rows have both is not
  asked by it, ~~nor by a `WHERE` yet, since a filter only matches values~~ but by a `WHERE` since [F180](null-tests.md) (2026-12-25):
  `SCAN COUNT(*) FROM t WHERE a IS NOT NULL AND b IS NOT NULL`.
- **An estimate is within about 0.8%** (one standard error, [`SKETCH_ERROR`](code:shoal-proto/src/shared/groups/sketch.rs::SKETCH_ERROR)),
  from a sketch of at most 16 KiB. It is written `~1234`.
- **A statement's groups are drawn largest first**, those of one size in their values' order, with the group's column first.
- **A `WHERE` keeps rows as it does for any scan**, and there is no `LIMIT`, as for any aggregate.
- **A grouped scan is split, checkpointed and resumed** as an aggregate is, with its caller keeping the groups beside the token.
- **shoalctl draws a group a row [as the count runs](../operations/shoalctl.md#a-count-by-group)**, and since 2026-12-23
  [a histogram of them](../operations/shoalctl.md#a-columns-histogram) beside those.

### On the wire

A grouped page is an aggregate's page ([F156](shard-aggregates.md)) that sets a bound on its answer's bytes, which no
aggregate's page did. Its spec's bytes open with an 80-byte ask: the field grouped by, if any, and up to sixteen columns,
each an operation and a field's position. One of several fields is a second version of it, in the same bytes
([F178](group-by-several-fields.md)). Its answer has a body, of chunks of a new kind 6, each a run of whole groups:
a key, its rows, each term's value and each column's.

A cluster answers one from wire 29 (`GROUP_WIRE_VERSION`), and a standalone node always. One below it refuses
`WireVersion` by name.

### On the shard

- **Each kept row is looked up by its key where it lies**, so a group already met copies nothing.
- **A page ends when its groups reach its answer's bound** (1 MiB unless asked), `AnswerBytes`, and the next goes on from
  its key and position, inside a sorted partition too. A group met on both pages is folded into one by the client.
- **A walk reads only as much as its rows could add to the groups.** The shard works out the most a byte of a row could add, and
  cuts the walk by it ([`grouped_walk_bytes`](code:shoal-core/src/server/shard/scan.rs::ScanAsk::grouped_walk_bytes)). What
  the walk drew from the scan budget then covers what the groups grow by, and the page keeps that much drawn until its
  answer is written.
- **The body is encoded 64 KiB a step**, the core offered up between steps.

## Design choices

- **An older node refuses a grouped page by name, with no capability bit.** The hello's byte has none left
  ([todos](../appendix/todos.md)). A build before this one refuses an aggregate's page that bounds its answer's bytes before it
  reads the spec, and keeps the connection. That was checked on the build at `2dabdb1d`, which answered `InvalidRequest`,
  *an aggregate's page bounds rows or answer bytes it never hands out*, and went on serving.
- **The field's own type says whether it is a key.** The derive sees a type's name and not what an alias stands for, so it asks
  the compiler by trait resolution on the concrete type. A type that is no key compiles, and grouping by it is refused by name.
- **Groups are a type of their own beside `Partial`**, so a plain count or sum does what it did.
- **The client holds every group** (the user's, 2026-12-23), with no limit, so every count is exact.
- **Both distinct counts are offered** (the user's, 2026-12-23): an exact one holds every value, and an estimate holds 16 KiB.
- **`COUNT(a, b)` is each field by itself** (the user's, 2026-12-23).
- **A sketch is sparse until it is smaller dense**, so a group of a few values costs a few bytes for each.

## Alternatives rejected

- **Folding groups in the client over a scan's rows.** Every row crosses the network to be counted once.
- **A limit on the client's groups**, or pooling those past one as "other". Which groups got a row would depend on which were
  read first.
- **An attribute on each field that may be grouped by.** A schema would have to foresee every question, and nothing is
  stored for the field either way.
- **Dropping the groups past a page's bound.** A page ends early instead.
- **A new message or body kind.** A build that does not know one ends the connection, taking its other scans with it.

## Limitations

- **Grouping a large table by a unique field, or counting its distinct values exactly, can exhaust the client's memory.** This was
  accepted (Q65).
- ~~**`GROUP BY` takes one field.** Several are refused by name.~~ It takes up to six since
  [F178](group-by-several-fields.md) (2026-12-25).
- **No `HAVING`, `ORDER BY` or `LIMIT` over groups.** A client takes the largest with `Groups::largest`.
- **One group's exact distinct values are archived in one step**, so a page with a single group of many holds its executor for
  up to its answer's bound, 1 MiB unless asked.
- **A grouped page's filter has 80 bytes less room**, since the ask shares the spec's 64 KiB.
- **`{Row}Group` is generated beside every table's row**, so a schema that has a type of that name must rename it.
- **A float's sum is not reproducible bit for bit**, as F156's is not.
- **Its cost is unmeasured**, [below](#performance).

## Invariants to uphold

- **A page ends only between walks, with every row it folded in its answer.** Dropping a group to fit would lose its count for good, since
  the next page starts past it.
- **A page's groups are folded once, where its rows would be handed out**, as a partial is.
- **A client folds no groups its page could not have come to**: `Groups::from_answer` holds each to its ask, its terms' kinds and the rows
  the answer's head counts, before any fold.
- **What a page's groups hold stays drawn from the scan budget until its answer is written**, and a page that is short of
  room ends `Budget` and never waits while it holds its groups.
- **The sketch's hash, its seed and its registers never change** while a cluster may hold two builds: a client folds registers from
  every node, and two hashes would count one value twice. `a_sketchs_hash_is_pinned` holds them.
- **A key's canonical form is one a value**: `-0.0` and every NaN are made one before they are looked up, hashed or sent.
- **No aggregate's page but a grouped one ever bounds its answer's bytes**, since that is what tells the two apart.
- **A field's position is its declaration's**, on the wire as `#[shoal(aggregate)]`'s is.

## Performance

**Unmeasured, and no speed is claimed.** It was built on jove, which is no lab host. A plain aggregate's page gains a check or two
a page and a branch a row. The before and after the lab owes (a plain count and sum against the commit before, and what a grouped count costs beside them) is
the node `group-counts-lab` in reef's `shoalctl` plan.

## Tests

| Test | What fails if this is reverted |
|---|---|
| `scan_groups.rs` `a_count_by_group_is_each_groups_rows` | each group's rows, sum, least, average and counts against the test's own arithmetic, resident, archived and filtered, the rows of no value a group |
| `scan_groups.rs` `every_kind_of_key_groups_its_rows` | integers, booleans, UUIDs, dates, and floats whose zeros and NaNs are one key each |
| `scan_groups.rs` `a_page_past_its_groups_is_continued` | every one of 6,500 groups met once at three answer bounds, pages cut inside one sorted partition among them, and a group on many pages one |
| `scan_groups.rs` `distinct_counts_are_exact_and_estimates_near` | an exact count of 6,000 values met on many pages, alone and by group, and an estimate within four standard errors |
| `scan_groups.rs` `a_statement_draws_its_groups` | SHQL's headings and rows, `COUNT(a, b)`, largest first, `~`, and counts of no row |
| `scan_groups.rs` `groups_resumed_or_split_fold_to_the_whole` | a token resumed on another client, one of another ask refused `WrongSpec`, and four parts folded |
| `scan_groups.rs` `what_cannot_be_grouped_is_refused_by_name` | a field that is no key, one that does not exist, and each way of asking refusing the others' statements |
| `cluster_fixture.rs` `grouped_aggregate_refused_below_wire_29` | a cluster below the wire refusing by name, and answering past it |
| `shoal-proto` `groups::tests` (9), `protocol::scan::groups` (2) | the fold, the order, a hostile page refused, the ask's bytes, the sketch's error and its hash |
| `shoal-proto` `frame_tests` (2), `parser::tests` (1) | a grouped page's and answer's frozen bytes, one that cannot be read refused, and the statements |
| `shoal-core` `a_grouped_walk_is_sized_by_what_its_rows_could_add` | a walk's size near and far from its page's bounds |
| `shoalctl` `scan_pages.rs` (2), `grid.rs` (1) | the running and final draw, a cancelled and a refused count keeping their groups, a text `NULL` told from no value |

## Related

- [F156](shard-aggregates.md), the aggregates this adds to, and [F143](scan-rows.md), whose bodies its chunks ride
- [F146](shql-scan.md), SHQL's scans, and [what shoalctl draws](../operations/shoalctl.md#a-count-by-group)
