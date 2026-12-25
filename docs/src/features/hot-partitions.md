# F177. A table's largest and busiest partitions

A SHQL statement names the partitions of a table that take the most bytes, or that its queries name most:

```sql
SHOW LARGEST PARTITIONS OF Movie LIMIT 5
SHOW BUSIEST PARTITIONS OF Movie OVER 30s
```

Each partition is a row of its key's fields and its figures. shoalctl draws them as
[any other rows](../operations/shoalctl.md#a-tables-largest-and-busiest-partitions), and a partition is opened from its row.

## Context

This is shoalctl's `ctl-hot-partitions`. The [cluster's figures](cluster-stats.md) stop at tablets and groups. They show that one
node holds or serves more than the rest, and not which partition makes it so. A partition lives on one shard, so a single one can be the
whole of the unevenness, and moving tablets does not cure it. `nodetool toppartitions` and `redis-cli --bigkeys` answer this elsewhere.

What was there:

- **The archive map** holds the bytes of every record of every partition, by the partition's identity, and is walked
  a tablet at a time.
- **A resident partition keeps the count of its bytes** as it changes.
- **An admin request to every member**, folded by the client ([F176](running-operations.md)).

Three things were decided with the user on 2026-12-25: queries are counted only while somebody asks, the largest are found by a pass over the
index when asked, and both are asked by a SHQL statement.

## What it does

| Statement | What it ranks by | Its columns after the key |
| --- | --- | --- |
| `SHOW LARGEST PARTITIONS OF <table> [LIMIT n]` | The bytes of one copy | `bytes` |
| `SHOW BUSIEST PARTITIONS OF <table> [OVER <time>] [LIMIT n]` | The queries that named it, from when it is asked | `queries`, `reads`, `writes`, `per_second` |

`LIMIT` is 20 unless it is written, and 1,000 at most. `OVER` is 10s unless it is written, and from 1s to 60s. A program asks by
`Shoal::show_shql`, or by `Shoal::partitions` without a statement:

```rust
let ask = PartitionsAsk { table: TableId::of("Movie"), by: PartitionsBy::Bytes { within_ms: 60_000 }, limit: 20 };
let found = client.partitions(ask).await?;
```

**A partition's bytes** are what one copy of it takes: its records in the archives, and what is in memory over them. One wholly in memory
takes its size there. A partition with nothing left but deletes is not shown.

**A partition's queries** are the reads and writes that named it, counted once each on the shard that ran them. A read of many
partitions is one of each. A write is counted where it is proposed, and not again on its other copies.

**Over a cluster**, every member is asked. Copies of a partition are one row, as large as the largest of them. Its queries are every member's
added together, since a query is served by one.

**What is missing is said** beside the rows:

- a member or a shard that did not answer;
- the tablets a pass had no time for, which is 60 seconds unless the session has a deadline;
- the most queries a partition may have beyond those shown;
- partitions that hold no row, by their identities. One that is read and not there has no key to show, so its key is null.

**Who may ask.** Whoever may [`scan`](authorization.md) the table, since the answer names keys of it. A bucket's generated tables are refused
`GeneratedTable`, as every query of them is.

**The wire.** `AdminKind::Partitions` is an admin request, answered by the member asked and never committed. A cluster is asked only once wire 31
is activated, and a client of one below it is refused `WireVersion` with nothing sent. A standalone node always answers.

## Design choices

- **Counted while asked, not always.** A count kept always would be paid for by every query, to answer a question few ask. Not asked, a
  query pays one look at whether a list is empty.
- **A sketch of bounded size.** A shard counts 4,096 partitions a count at most
  ([`Counts`](code:shoal-core/src/server/partitions.rs::Counts), Misra and Gries's). Past that it takes one from each, and keeps how many it took. So a
  busy partition is always found, and how far short its count may be is known and said.
- **The archive map is read, and no row.** The bytes of a table are in its map already. The pass reads it on a task, a tablet at a time, at its
  device's pace for scans. Only the partitions the answer names have a record read, for the key in it.
- **What is in memory is sized on the shard's loop, a tablet a message**, as nothing else may read it.
- **Named last.** Shards say identities and figures, and the shard asked puts them together. Then the owners of the few that are left are asked
  for their keys.
- **A statement, and not a tab of shoalctl's.** Its rows are sorted, exported, watched, scripted and opened by what does so already.
- **An admin request, and not a scan.** A scan's pages are rows of a tablet in order, which can be gone on with. This is one answer, with an order
  of its own.

## Alternatives rejected

- **A count kept for every partition.** It is a map as large as the table.
- **A sampled count.** It costs a query less while it is asked, and says less of a partition queried a few times a second. The window is short
  enough to count everything.
- **The sizes kept in order as they change.** Every merge would maintain an order nobody reads.
- **A pass over the rows.** It reads the table to say what the map says.
- **`SCAN ... ORDER BY bytes`.** SHQL has no order but a declared one, and size is not a field.

## Limitations

- **Nothing from before the ask is known.** The busiest are counted from then on.
- **Scans are not counted**, since they name no partition.
- **A copy's bytes in memory and in its archives are not the same measure.** In memory it is the size rows take there, and archived, the size
  of the records. Two partitions of the same rows can differ by where they are.
- **Rows written over archived ones are counted with them** until a merge puts them together, so a partition just overwritten may look up to twice
  its size.
- **One pass at a time on a shard, and four counts.** More are refused `Shedding`.
- **A pass or a count given up on goes on** until its time is up, while its client's connection is open. A closed connection ends it within half a second.
- **A query sent on by a member with an old map may be counted on both.**
- **It is not listed by [F176](running-operations.md)**, and cannot be stopped from another client.
- **Each member says at most its own top**, for queries four times the `LIMIT` and 100 at least. A partition that every member serves a little of can be
  missed. What each left out is in what is said of the count.

## Invariants to uphold

- **Only [`Shard::handle_query`](code:shoal-core/src/server/shard.rs::Shard::handle_query) counts a query**, after it is narrowed to its shard. One parked for a read or a
  barrier runs again past it.
- **Nothing is awaited on the loop**, and no message of a pass does more there than one resident tablet or sixteen resident keys.
- **The list of counts is empty when nobody asks**, which is what keeps a query's cost at one look.
- **A pass is dropped with its guard** ([`Passing`](code:shoal-core/src/server/shard/partitions.rs::Passing)), or the shard refuses every pass after it.
- **One function says who may read a table whole**, for a scan and this alike
  ([`judge_table`](code:shoal-core/src/server/shard/scan.rs::Shard::judge_table)).
- **The admin kind is not sent to a cluster that has not activated wire 31.**

## Performance

**Not measured.** A query pays one branch on an empty list when nobody asks. The lab's before and after that a change to a query's path calls for
has not been run, as the lab's hosts could not be reached from where this was built (2026-12-25). It is
`ctl-hot-partitions-ab` in shoalctl's plan.

## Tests

| Test | Where | What fails if the feature is reverted |
| --- | --- | --- |
| `the_largest_partition_is_named_first` | `shoal/tests/partitions.rs` | A partition ten times larger than the rest is not first: in memory, in the archives alone, after a restart, or with rows over archived ones. A deleted one is shown |
| `the_busiest_partition_is_named_first` | `shoal/tests/partitions.rs` | A parked or a split read is counted twice, another table's are counted, or a count outlives its window |
| `a_partition_with_no_row_has_no_key` | `shoal/tests/partitions.rs` | A partition read and not there is left out, or is given a key |
| `a_client_that_goes_takes_its_counts` | `shoal/tests/partitions.rs` | A fifth count is taken, or a gone client's counts keep the next out |
| `only_who_may_scan_is_answered` | `shoal/tests/partitions.rs` | A principal that may read and not scan is told keys, or a generated table is shown |
| `a_clusters_partitions_are_put_together` | `shoal/tests/cluster_fixture.rs` | Three copies are said as three times the bytes, a write sent on to its leader is counted twice, or a lost member goes unsaid |
| `a_tables_partitions_are_said_only_once_their_wire_version_is_activated` | `shoal/tests/cluster_fixture.rs` | A cluster at wire 30 is sent the request, which a member built before ends the connection on |
| Three of the sketch and the top | `shoal-core/src/server/partitions.rs` | A count is short by more than it says, or a partition left out had more than one kept |
| `the_shards_shares_are_one_answer`, `a_shard_that_did_not_look_refuses_the_answer` | `shoal-core/src/server/shard/partitions.rs` | Shards' answers are not one pass's, or a part of the table is taken for all of it |
| `copies_are_one_partition`, `queries_are_added_over_the_members` | `shoal-client/src/client/partitions.rs` | Members' answers are folded wrongly |
| Three of the wire's types | `shoal-proto/src/shared/protocol/partitions.rs` | An answer does not decode as it was encoded, or an ask out of bounds is taken |
| `a_show_names_its_table_window_and_limit`, `walks_a_show` | `shoal-proto/src/shared/queries/parser/` | The statement does not parse, or a refusal points elsewhere |
| `a_show_offers_its_rankings_and_tables` | `shoalctl/tests/completion_statements.rs` | The menu does not offer it |
| `a_tables_largest_partition_is_shown_and_opened` | `examples/tmdb_dataset/tests/shoalctl_partitions.rs` | The rows are not drawn, a partition does not open from its row, or a script does not write them |

## Related

- [F176. What a cluster is running, listed and stopped](running-operations.md), the other admin request every member answers
- [F52. The cluster's figures](cluster-stats.md), which stop at a tablet
- [F119. Scans paced by their device](scan-pacing.md), whose pace the pass keeps to
- [SHQL's `SHOW`](../api/shql.md#show)
