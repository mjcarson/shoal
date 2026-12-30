# F195. Totals of a partition, folded on its shard

A `SELECT` of aggregates counts and sums the rows of the partitions it names, on the shards that hold them, and answers with one total
and no rows.

```sql
SELECT COUNT(*) FROM Credit WHERE person = 'Peter O''Toole'
SELECT COUNT(*), MAX(at), AVG(value) FROM Reading WHERE sensor IN (7, 8) AND at >= 100 AND kind = 2
```

```rust
let total = client
    .total(MovieGet::new(vec![1999]), Aggregates::new().sum(MovieAggregate::Revenue))
    .await?;
println!("{} movies earned {:?}", total.rows, total.sum(MovieAggregate::Revenue));
```

## Context

[F156](shard-aggregates.md) folds aggregates where the rows lie, but for scans alone. Counting or summing one partition meant reading
every row of it to the client. A count is a statement the server answers, and a shoalctl key only writes and runs it (the user's,
2026-12-23), so `f c` on a partition key had nothing to run.

## What it does

- **It takes `COUNT(*)`, `SUM`, `MIN`, `MAX` and `AVG`**, the last four of fields marked `#[shoal(aggregate)]`, over exactly the rows the same `SELECT *`
  answers with: its partition key, sort bounds and filters all hold.
- **Several partitions answer one total**, folded on each shard and then together where the query came in.
- **No rows count 0**, whether the partition is missing, emptied or filtered out, and the other totals are `NULL`.
- **It is a read.** `read` admits it where a scan's aggregate needs `scan`, and it is served at the levels a `SELECT` is.
- **What it leaves out is refused by name**: `LIMIT`, `GROUP BY`, `COUNT(f)`, `COUNT(DISTINCT f)` and `APPROX_COUNT_DISTINCT(f)`.
- **A partition that cannot be read fails the whole total** with its error, and so does an integer sum past 128 bits.
- **The typed call is [`Shoal::total`](code:shoal-client/src/client/totals.rs::Shoal::total)**, over a table's own `{Row}Get`. A statement is asked by
  `total_shql` or `total_text`. Each has a form that takes `SendOptions`.
- **shoalctl** draws the total as one row, completes and colours the statement, exports, watches, explains and scripts it, and
  [`f c`](../operations/shoalctl.md#from-a-value-to-a-query) on a partition field writes and runs the partition's `SELECT COUNT(*)`.

### On the wire

The query is a new last variant of `SortedQuery` and `UnsortedQuery`: the get itself, and an operation and a field's position a term. The answer is a
new last variant of `ResponseAction`, `Total`: the rows counted, the terms, and each value in the 32 bytes a scan's aggregate gives it. Its
size does not depend on how many rows were folded.

A cluster answers one from wire 37 (`TOTALS_WIRE_VERSION`), and a standalone node always.

### On the shard

`fold_by` stands beside each `get_by` in `tables/partitions.rs` and makes the same selections, check of names and filters, into a `Partial` instead
of a list of rows. A resident row is folded as it is and an archived one from its archive. A partition that may have rows on disk is
read first, as a get's is, and a total waiting on some keeps what it has in a `PendingTotal`.

## Design choices

- **A get with terms, not a scan of one partition.** The routing, the sort bounds, the filters and the parking are a get's, so
  they cannot differ from the `SELECT` it totals.
- **Both new payloads are boxed**, so no archived enum grows and an older peer's bytes read as they did.
- **Gated on both sides.** A node below 33 cannot decode the variant and ends the connection, and every query on it. So the client reads the
  activated wire before the first total, and keeps a yes. The coordinating shard refuses `WireVersion` before it forwards anything.
- **`QuerySupport::parse` refuses one and names `total_shql`**, so text cannot go round the client's half of the gate.
- **On a partition field `f c` counts the partition**, also where the field is a filter too.

## Alternatives rejected

- **`f c` as a scan filtered to the partition.** It reads the table to count one partition, and asks for `scan`.
- **A capability bit in the hello.** None is left.
- **Counting on the client.** It is what this replaces: every row crosses the network.
- **`GROUP BY` and distinct counts here.** Their answers have a body of groups, which a response does not carry
  ([todos](../appendix/todos.md#groups-and-distinct-counts-of-a-partition)).

## Limitations

- **The fold walks the partition on the shard's loop**, as a get does, so a large one holds the loop as a get of it would.
- **A float's sum may differ in its last bits** between runs over several shards, since their shares are folded as they arrive.
- **A field is totalled only if marked `#[shoal(aggregate)]`**, as in a scan.
- **Its cost is unmeasured**, [below](#performance).

## Invariants to uphold

- **`fold_by` and `get_by` select the same rows.** A change to one is a change to both.
- **Each partition is folded once.** A replay is for one partition, and `PendingTotal` says which are still waited for.
- **A failed read is kept until no partition is waited for**, or a later replay would answer a total that is short with no error, as
  [item 566](../appendix/known-issues.md#566-a-get-of-several-partitions-can-lose-one-that-could-not-be-read) has a get do.
- **The variants stay last and boxed.** `a_total_grows_no_answer` holds the answer's size.
- **Nothing is forwarded below wire 37.**
- **An answer is held to its terms** before the client hands it on.

## Performance

**Unmeasured, and no speed is claimed.** It was built on jove, which is no lab host. A query that is no total gains a comparison at the
coordinating shard. Its before and after is owed by the node `partition-totals-lab` in reef's `shoalctl` plan.

## Tests

| Test | What fails if this is reverted |
|---|---|
| `partition_totals.rs` `a_total_is_a_fold_of_the_rows_its_get_answers_with` | totals of both kinds of table held to a fold of the same get's rows: resident and archived, by key, by range, filtered and over several partitions |
| `partition_totals.rs` `a_totals_answer_carries_no_rows` | the answer being a `Total` of one size whatever it counted |
| `partition_totals.rs` `a_partition_with_no_rows_counts_none` | a missing, an emptied and a filtered out partition counting 0 |
| `partition_totals.rs` `a_statement_asks_for_a_total` | the statement's row, and what is refused by name |
| `partition_totals.rs` `an_unreadable_partition_fails_the_total`, `one_unreadable_partition_of_several_fails_the_total` | a lost archive answered by name, whichever partition's read ends first |
| `cluster_fixture.rs` `partition_totals_refused_below_wire_37` | a cluster at wire 36 refusing one by name on a connection that lives, and answering past it |
| `shoal-proto` `totals::tests` (4) | malformed terms and values refused, shares folded, an overflow failing the whole, and the answer's size |
| `shoal-proto` `parser::tests` and `complete::tests` | the list read before `FROM`, and each position of the statement walked |
| `shoalctl` `drill.rs` `a_partition_is_counted` | `f c` on a partition field, a composite key named whole |
| `tmdb-dataset` `shoalctl_partitions.rs`, `shoalctl_scripts.rs`, `shoalctl_exports.rs` | the key, a script and an export against a real node |

## Related

- [F156. Aggregates folded on the shards](shard-aggregates.md), whose terms and fold these are
- [F191. Counts by group](grouped-aggregates.md)
- [F193. A table's largest and busiest partitions](hot-partitions.md)
- [What shoalctl draws](../operations/shoalctl.md#from-a-value-to-a-query)
