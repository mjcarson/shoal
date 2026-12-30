# F197. A `SCAN` of a projection in SHQL

A `SCAN` hands its rows out as one of the table's projections, built where the rows are.

```sql
SCAN MovieSummary FROM Movie
SCAN MovieSummary FROM Movie WHERE watched = true LIMIT 100
```

## Context

A typed scan has taken a projection since [F143](scan-rows.md), and a `SELECT` since [F2](projections.md). [F146](shql-scan.md) left it out of SHQL's
`SCAN`, since nothing there needed it. shoalctl did after: it browses a table by a `SCAN`, so it was sent every field of each row to show a
few, and a `SELECT` of a projection with no key [could be offered no `SCAN`](../api/shql.md#the-fix-a-refusal-carries).

## What it does

- **`SCAN <projection> FROM <table> [WHERE <filter fields and null tests>] [LIMIT n]`** scans a table as that projection. Its columns are the
  projection's. `SCAN <table>` is of whole rows, as it was.
- **The filter is the table's**, so a row may be kept by a field the projection leaves out.
- **A name that is no projection of the table is refused where it is written**, naming those it has, and one that is nearly one of them is offered that
  one. It is the refusal a `SELECT` gives, from one function
  ([`refused_projection`](code:shoal-proto/src/shared/queries/parser/fix.rs::refused_projection)).
- **A projection with no `FROM` says whose it is.** `SCAN MovieSummary` is refused as a projection of `Movie` and no table, and offered
  `SCAN MovieSummary FROM Movie`.
- **A `SELECT` of a projection with no partition key is offered the `SCAN` of that projection**, its other clauses as they were typed.
- **shoalctl** completes, colours and hints it. The line under the query names a table's projections before its fields, as
  `Film · as FilmTitle · filter title String`, until the scan names one or goes on to a clause. A projection's line in
  [the sidebar](../operations/shoalctl.md#the-schemas-sidebar) opens its scan.

Nothing changed on the wire or in a node: a page's [`ScanSpec`](code:shoal-proto/src/shared/queries/scan.rs::ScanSpec) has carried a projection since F143.
So it needs no wire of its own, and every node that answers a scan answers this one.

## Design choices

- **The projection stands where a `SELECT`'s does**, before a `FROM`, and a `SCAN` with no `FROM` keeps its shorter form. No statement that parsed before
  means anything else now: a name with a `FROM` right after it was refused as trailing input.
- **The `FROM` tells the two apart.** An ordered scan has a `FROM` too, but only after its `UNDER`, and an aggregate has a parenthesis after its name.
- **Each projection has a page reader of its own.** The binder picks
  [`shql_rows`](code:shoal-proto/src/shared/queries/scan.rs::shql_rows) for the projection's type as it picks its columns, so a page is validated as what it
  holds. A whole row is its own projection, so there is one reader and not two.
- **The sidebar's line opens the projection, and the hint names projections first** (the user's, 2026-12-25). A table with many filter fields
  would cut them off the end of the line.

## Alternatives rejected

- **`SCAN <table> AS <projection>`.** A second way to say what a `SELECT` says already.
- **`SCAN * FROM <table>`.** It would be a second spelling of `SCAN <table>`. It is refused, as it was.
- **A list of columns.** A projection is a named type, for [F2](projections.md)'s reasons.

## Limitations

- **An ordered scan takes none.** `SCAN P FROM T UNDER ..` is refused by name: it hands out [entries](shql-ordered-scan.md), which are its covered fields, or whole
  rows.
- **It saves what is sent and not what is read.** A projection changes what crosses the wire, as [a `SELECT`'s does](projections.md).
- **Which fields a projection has is not in the schema a client reads**, so the hint names a projection and not its fields.

## Invariants to uphold

- **A parsed scan's columns, spec and reader are of one type.** The binder takes all three from one match, or a page is read as rows it does not hold.
- **A scan's projection is part of its spec**, so [a token](scan-driver.md) of one is refused to another.
- **A lone projection is no unknown table.** shoalctl's live diagnosis waits for the `FROM` while it may still be typed
  ([`projection_scanned`](code:shoalctl/src/components/tab/diagnosis.rs::projection_scanned)).

## Performance

**Unmeasured, and no speed is claimed.** A node does what it did for a typed scan of the same projection.

## Tests

| Test | What fails if this is reverted |
|---|---|
| `scans.rs` `shql_scans_a_projection_of_its_table` | the projection's fields and no others from a node, whole, under a filter on a field it lacks, and under a limit |
| `shql.rs` `a_scan_of_a_projection_binds_to_it` | its columns, its spec's projection and its filter, on both kinds of table, and whole rows where none is named |
| `shql.rs` `a_scan_refuses_a_name_that_is_no_projection` | an unknown one, a misspelt one, another table's and one with no `FROM`, each refused where it is written |
| `shql.rs` `a_select_with_no_key_is_offered_its_scan` | the `SCAN` offered to a `SELECT` of a projection |
| `shoal-proto` `parser::tests` and `complete::tests` | the name and its span parsed, an ordered scan of one refused, and each position walked |
| `shoalctl` `completion_statements.rs` `a_scan_offers_projections_and_the_table_each_is_of` | projections offered after `SCAN`, and then only the table that has the one named |
| `shoalctl` `schema_hint.rs` `a_scan_names_its_tables_projections` | the line under the query naming them, and in which statements |
| `shoalctl` `diagnosis.rs` | a scan of a projection marked as a mistake while it is half typed, or a wrong one not marked |
| `shoalctl` `grid.rs` `a_scan_of_a_projection_draws_its_columns_alone` | the grid's columns, and its table's name for what a cell asks next |
| `shoalctl` `sidebar.rs` `opening_a_table_scans_it_and_a_bucket_lists_it` | a projection's line opening its scan |

## Related

- [F146. SHQL's `SCAN`](shql-scan.md)
- [F2. Projections](projections.md)
- [F143. A typed scan of rows](scan-rows.md)
- [F196. Whether a field has a value](null-tests.md), a condition such a scan takes too
