# F180. Whether a field has a value, in a scan's `WHERE`

A `SCAN`, its aggregates and its groups keep only the rows that have a value for a field, or only those that have none, whether or not the
field is a filter.

```sql
SCAN Visit WHERE country IS NULL
SCAN COUNT(*) FROM Visit WHERE country IS NOT NULL AND took IS NOT NULL
SCAN COUNT(*), AVG(took) FROM Visit WHERE release IN (1, 2) AND referrer IS NOT NULL GROUP BY country
```

```rust
let both = client
    .aggregate(
        VisitScan::new().is_not_null(VisitGroup::Country).is_not_null(VisitGroup::Took),
        Aggregates::new(),
    )
    .start()
    .await?
    .total()
    .await?;
```

## Context

A scan's filter matches values, and only of fields marked `#[shoal(filter)]`. How many rows have both of two optional fields could not be asked:
[F175](grouped-aggregates.md)'s `COUNT(a, b)` counts each field by itself. The fields a caller counts are often not those it filters on, so this
was [filed](../appendix/todos.md#a-filter-on-whether-a-field-has-a-value) for any field.

## What it does

- **`f IS NULL` and `f IS NOT NULL` are conditions of a `SCAN`'s `WHERE`**, in any case, joined to the others by `AND`. They hold for rows, for every
  aggregate and for `GROUP BY`.
- **Any optional field is taken**, with no attribute. A field is optional by its type, so an alias of an `Option` is one.
- **The typed call** is [`TableScan::is_null`](code:shoal-proto/src/shared/queries/scan.rs::TableScan::is_null) and `is_not_null`, over the
  `{Row}Group` that names every field.
- **A field that always has a value is refused by name**, and so is one the table does not have. The error lists those that may have none.
- **A `SELECT` refuses one by name**, its rows and its totals both, and points at `SCAN`. So does an [ordered page](ordered-pages.md).
- **A field is tested once.** Joined again by `AND` or `OR`, it is refused.
- **shoalctl** completes, colours and hints the statement. [`f f` and `f c`](../operations/shoalctl.md#from-a-value-to-a-query) on an empty cell write
  `WHERE f IS NULL`, whatever the field's role.

### On the wire

A page's spec is its table's archived `ScanSpec`. One with tests is that archive followed by a trailer
([`NullTests`](code:shoal-proto/src/shared/queries/nulls.rs::NullTests)):

| Bytes | What |
|---|---|
| 2 a test | The field's position, little-endian, its top bit set for `IS NULL` |
| 2 | How many tests, 1 to 64 |
| 1 | The trailer's version, 1 |
| 5 | Zero |
| 16 | `0xFF` |

A cluster answers one from wire 34 (`NULL_TESTS_WIRE_VERSION`), and a standalone node always. Below it the page is refused `WireVersion`.

### On the shard

A walk's [`HeldSpec`](code:shoal-core/src/server/tables/walk/spec.rs::HeldSpec) holds the tests beside the filter, and a row is kept only by both. A resident
row is asked by `has_value_native` and an archived one by `has_value`, both made by the table's derive.

## Design choices

- **Beside the filter, not in it.** A filter is a struct of the marked fields' values. Tests are of every field, so they are named by position as a
  group's fields are, and no table's filter type changed.
- **A trailer an older build cannot validate.** An archive is read from its end, where a spec's last field is its projection's tag. No projection's tag
  is `0xFF`, so a build before this one refuses the page by name and keeps the connection. It can never drop the tests and answer too
  many rows. The hello had no capability bit left to say it with.
- **A scan with no test is archived as it was**, so no older client's or node's scan moved.
- **Refused where the answer is known** (the user's, 2026-12-25). `id IS NULL` of a field that is never null is a mistake more often than a question.

## Alternatives rejected

- **`f = NULL`.** It is a filter's value already, and of filter fields alone.
- **A new field of `ScanSpec`.** It moves every scan's bytes, and a spec of another shape may pass an older build's check.
- **The trailer in front of the archive.** An older build reads past what is in front, and would ignore it.
- **Rewriting `IS NULL` of a filter field to its filter.** Two ways to one answer, one of which only some fields have.

## Limitations

- **`SCAN` alone.** A `SELECT` has no place for a test: it needs a query variant and a wire of its own
  ([todos](../appendix/todos.md#a-filter-on-whether-a-field-has-a-value)).
- **An empty string or list is a value.** Only `None` is null.
- **No `OR` of two fields**, as with any condition.
- **An ordered scan takes none**, as it takes no `WHERE`.

## Invariants to uphold

- **The trailer is the spec's tail, and ends in sixteen bytes of `0xFF`.** That is what an older build trips on, and what tells a spec with tests from one
  without.
- **A scan with a test is not plain.** It is never answered in partitions, nor counted from row counts alone
  ([O184](../appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy),
  [O185](../appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows)), which read no row and would ignore it.
- **Whatever judges a row asks `HeldSpec`**, never the spec's filter alone.
- **The count is capped before anything is sized by it**, and every position is judged against the table's fields as the page is admitted.
- **A token is of its tests.** It digests the spec's bytes, trailer included.

## Performance

**Unmeasured, and no speed is claimed.** It was built on jove, which is no lab host. A scan with no test gains one check a row of an empty list. A
count under a test reads its rows, where a count of the whole table reads none. Its before and after is owed by the node `filter-on-null-lab` in reef's
`shoalctl` plan.

## Tests

| Test | What fails if this is reverted |
|---|---|
| `scan_nulls.rs` `a_null_test_keeps_exactly_its_rows` | rows, counts, a sum and groups under one test, two, and one beside a value, held to the test's own arithmetic, resident and archived |
| `scan_nulls.rs` `a_sorted_partitions_rows_are_each_tested` | the same of a sorted table, whose partitions hold rows of both kinds |
| `scan_nulls.rs` `a_null_test_is_part_of_its_scans_token` | a token resumed under other tests refused |
| `scan_nulls.rs` `what_cannot_be_tested_is_refused_by_name` | a field never null, one not there, a `SELECT`, and a scan in partitions |
| `client_half.rs` `a_scans_null_tests_are_refused_by_a_build_that_knows_none` | the check an older build runs refusing a spec with a trailer |
| `cluster_fixture.rs` `null_tests_refused_below_wire_34` | a cluster at wire 33 refusing one by name on a connection that lives, and answering past it |
| `shoal-proto` `nulls::tests`, `parser::tests` and `complete::tests` | the trailer round tripped and malformed ones refused, each spelling, and each position completed |
| `shoalctl` `drill.rs` `an_empty_cell_is_tested_for_no_value` | `f f` and `f c` on an empty cell of a filter field and of a plain one |
| `shoalctl` `completion_statements.rs` `a_scan_offers_null_tests_of_optional_fields` | the menu offering a test of optional fields alone |

## Related

- [F175. Counts by group](grouped-aggregates.md)
- [F156. Aggregates folded on the shards](shard-aggregates.md)
- [F146. SHQL's `SCAN`](shql-scan.md)
- [F174. A condition on any field of a row](conditions-on-any-field.md), the same reach for a write
