# F178. `GROUP BY` several fields

A count by group takes up to six fields, and answers a group for each run of values its rows have for them.

```sql
SCAN COUNT(*) FROM Movie GROUP BY year, status
SCAN COUNT(*), AVG(vote_average) FROM Movie WHERE year = 1979 GROUP BY status, original_language
```

```rust
let groups = client
    .aggregate_groups(MovieScan::new(), Grouped::new().by(MovieGroup::Year).by(MovieGroup::Status))
    .start()
    .await?
    .total()
    .await?;
for (key, group) in groups.largest(None) {
    // a group's values, in the order the fields were asked in
    let [year, status] = key.fields() else { continue };
    println!("{year} {status}: {} rows", group.rows);
}
```

## Context

[F175](grouped-aggregates.md) grouped by one field and refused a second by name, so rows could not be counted by a pair such as year
and status. [Its todo](../appendix/todos.md#group-by-several-fields) said that the ask's 80 bytes had no room for another. They had: ten bytes of its head were reserved, and
always zero.

## What it does

- **`GROUP BY a, b` answers a group for each pair of values met**, and none for a pair no row has. A row with no value for a
  field is grouped under `NULL` there, as it is by that field alone.
- **At most six fields** ([`MAX_GROUP_FIELDS`](code:shoal-proto/src/shared/groups/mod.rs::MAX_GROUP_FIELDS)), each of a type
  [that is a key](grouped-aggregates.md#what-it-does). A seventh, a field named twice and one that is no key are each refused by name.
- **A statement's rows have a column a field**, in the order it names them, then its figures. The largest group is first, and those of one size are in
  the order of their first field's values, then the next's.
- **The typed `.by` adds a field.** ~~A second `.by` replaced the first.~~ One asked for twice counts once, and a seventh is refused as the scan starts.
- **[`GroupKey::fields`](code:shoal-proto/src/shared/groups/key.rs::GroupKey::fields) is a group's values**, one for a group of a single
  field. The key of several is `GroupKey::Several`.
- **A token is of its fields in their order.** One of `a, b` is refused `WrongSpec` by a scan of `b, a`.
- **shoalctl** draws a column a field, completes another after a comma, and has [`f h`](../operations/shoalctl.md#from-a-value-to-a-query) over a
  selection of several columns group by them all. [`H`](../operations/shoalctl.md#a-columns-histogram) draws the field the cursor is in.

### On the wire

The ask is still 80 bytes. For no field or one it is what it was, byte for byte, its version 1. For two to six its version is 2, byte 3 of its
head is how many, and bytes 4 to 16 are their positions, a `u16` each and zero past the last. A count out of range, a field twice and a byte set past
the last are refused.

A group's key in the answer is a new last variant of `GroupKey`, so the answer of one field keeps its bytes.

A cluster answers one from wire 32 (`GROUP_FIELDS_WIRE_VERSION`), and a standalone node always. One below it refuses `WireVersion` by name, and
goes on answering a group of one field from wire 29.

### On the shard

A row's values are looked up together where they lie, in an array on the stack, so a group already met still copies nothing. Each
value counts toward the page's bound, and toward the most a row could add to it, which sizes the walk.

## Design choices

- **Version 1 is kept for one field.** Tokens, nodes at wire 29 and the frozen bytes are as they were, and an older node refuses version 2 by name and
  keeps its connection.
- **The key is one variant appended, not a list for every group**, so `Groups` and its callers keep their shape.
- **Six fields**, since that is what the head has room for.
- **`f h` over several columns groups by them all** (the user's, 2026-12-25). One cell, one column or a selection of whole rows does what it did.
- **`H` draws the field the cursor is in, its rows summed over the others** (the user's, 2026-12-25), and the first field from a figure's column.

## Alternatives rejected

- **A longer ask.** It would take room from the filter, and change the bytes of an ask of one field.
- **The values joined into one text.** `"a, b"` and `"c"` would be one key with `"a"` and `"b, c"`, and no value would keep its type.
- **A histogram with a bar a pair.** Numbers could not be put in buckets, and a pair of large fields has too many bars to read.

## Limitations

- **The groups are as many as the pairs met**, up to the product of the fields' values, and the client holds every one, as
  [F175's](grouped-aggregates.md#limitations) does.
- **No subtotals**: no `ROLLUP`, `CUBE` or `GROUPING SETS`.
- ~~**Its cost is unmeasured**~~ Measured on 2026-12-25, [below](#performance).

## Invariants to uphold

- **An ask of no field or one keeps version 1's bytes**, and a group of one field keeps its key's. `a_group_of_one_field_is_pinned_by_its_bytes` holds the second.
- **`GroupKey::Several` stays the last variant, and holds two to six values, none of them a `Several`.** `Groups::from_answer` refuses any other, and
  a value that is not of its field's kind.
- **A key borrowed from a row hashes and compares as the one kept does**, or a group is met twice.
- **No field is grouped by twice.** What a row could add to a page counts each of its strings once for its key.

## Performance

~~**Unmeasured, and no speed is claimed.**~~ Measured on 2026-12-25 with [F175's](grouped-aggregates.md#performance), on the same host and by the same rounds
([the record](../../../shoal-spike-scan/results/group-counts/README.md)): the commit before (`d416b23d`) against F178 (`2a21af9d`).

**Two resident ways are a few percent slower, in both sets with disjoint ranges.** The rest overlap, archived ones among them.

| Resident way | Before, s | After, s | After / before | The second set |
| --- | --- | --- | --- | --- |
| sum, which F178 does not touch | 0.228 [0.218, 0.234] | 0.232 [0.221, 0.235] | 1.018 | 1.036 |
| by five integers | 0.237 [0.228, 0.254] | 0.244 [0.233, 0.250] | 1.031 | 1.041 |
| by five strings | 0.238 [0.231, 0.252] | 0.246 [0.236, 0.251] | 1.033 | 1.033 |
| by 100,000 UUIDs | 0.371 [0.365, 0.376] | 0.378 [0.373, 0.384] | 1.018 | 1.012 |
| **the exact distinct count of those** | 0.322 [0.321, 0.326] | 0.334 [0.327, 0.350] | **1.038, disjoint** | **1.058, disjoint** |
| **a sorted table's rows by four strings** | 0.102 [0.094, 0.104] | 0.105 [0.104, 0.105] | **1.026, disjoint** | **1.030, disjoint** |

The plain sum leans the same way with its ranges overlapping, so some of it may be the build's layout and not F178's
([O245](../appendix/optimizations.md#o245-a-group-by-one-field-a-few-percent-slower-since-it-may-be-by-several)).

**Two fields cost 1.10 times one of them resident** (0.269 s by five integers and five strings together, 25 groups, against 0.244 by the integers) **and 1.12 times archived** (2.936 s against 2.624).

## Tests

| Test | What fails if this is reverted |
|---|---|
| `scan_groups.rs` `a_count_by_two_fields_is_each_pairs_rows` | each pair's rows and distinct sessions against the test's own arithmetic, resident, archived and filtered, with no value for either field, both or neither, and a count by six fields |
| `scan_groups.rs` `a_page_past_its_groups_is_continued` | pairs met over many small pages each counted once |
| `scan_groups.rs` `a_statement_draws_its_groups` | a column a field, and the order of the rows |
| `scan_groups.rs` `groups_resumed_or_split_fold_to_the_whole` | a token of two fields resumed, and refused for the two the other way round |
| `scan_groups.rs` `what_cannot_be_grouped_is_refused_by_name` | a second field that is no key, and one named twice |
| `cluster_fixture.rs` `group_by_several_refused_below_wire_32` | a cluster at wire 31 answering one field and refusing two by name, and answering two past it |
| `shoal-proto` `groups::tests` (4), `protocol::scan::groups` (2) | the pair's fold and order, a hostile key refused, version 2's bytes, a repeated field, one field's frozen bytes, and the bound on what keys encode to |
| `shoal-proto` `parser::tests` and `complete::tests` | the list read, the seventh and the repeat refused, and another field offered after a comma |
| `shoalctl` `drill.rs` `several_columns_are_counted_by_together` | `f h` over columns and a block, whole rows keeping the cursor's column, and a list and a seventh refused |
| `shoalctl` `grid.rs` `a_total_by_two_fields_draws_each_in_its_column`, `histogram.rs`, `compare.rs` | a column a field, a histogram of the cursor's, and pairs compared by both values |

## Related

- [F175. Counts by group](grouped-aggregates.md), which this adds to
- [F156. Aggregates folded on the shards](shard-aggregates.md)
- [What shoalctl draws](../operations/shoalctl.md#a-count-by-group)
