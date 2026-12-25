# F169. SHQL's ordered SCAN and shoalctl

M27's seventh step ([M27](../future-work/scans/milestones.md#m27-ordered-scans-by-declared-order)): SHQL reads a
declared order by name, `SCAN <table> UNDER <placement> [FROM <order>] [TO <order>] [ROWS] [LIMIT n]`, and shoalctl's
query tab pages one as it pages a `SCAN`. It binds the statement to [F167](client-ordered-scan.md)'s ordered scan.

## Context

[F146](shql-scan.md) made `SCAN` a statement of its own and [F160](shql-list.md) added `LIST`; both bind through a
generated function of the schema's client and page through the scan driver. M27's plan put the ordered scan in SHQL
and shoalctl so a person can browse a placement value as a program reads one.

## What it does

- **The statement.** `ParsedScan` gains `ordered: Option<ParsedOrdered>`: after the table's name, `UNDER` and its
  pairs, then optional `FROM` and `TO` pairs and `ROWS`, then the `LIMIT` a scan takes. A pair is a field once with
  `=`; another comparison, several values, a field twice, a `WHERE` or an aggregate is refused where it is written.
  `parser::is_ordered_scan` tells one apart by the word after its table.
- **The binding.** `QuerySupport::parse_ordered` matches the table's name; each unsorted table's arm calls
  `ShoalUnsortedTable::shql_ordered`, which refuses by name unless the row derive overrode it for a declared table.
  There `ShqlOrdered::bind` asks the row's `OrderedTable::shql_bind` for its placement value and bounds: `UNDER` names
  every placement field and nothing else, `FROM` and `TO` every order field where either names any, each value
  deserialized into its field's type (`ParsedOrdered::value_of`). It builds the table's `OrderedScan`, keeps each
  tablet's bounds and the scan's limit, and picks what reads a page: each entry's values under
  `OrderedTable::entry_headers` (its placement, order and covered fields), or with `ROWS` each row's under the table's
  headers.
- **The client.** `Shoal::ordered_shql(ShqlOrdered)` and `Shoal::ordered_text(query)` give an `OrderedBuilder` of each
  entry's or row's values; the builder holds each tablet's bounds rather than a typed scan, so a statement and a
  typed `client.ordered` build the same thing. `OrderedStream::next_page(n)` hands out up to `n` at once.
- **shoalctl.** The query tab tells an ordered `SCAN` apart, binds it, and shows it 200 entries or rows a page under
  its headers, the next page asked as the view scrolls to its end, as a `SCAN`'s.

## Design choices

- **The binding on the row's own traits**, since only the row derive knows its placement and order fields and their
  types; the schema's client only knows the table's name, so it reaches the row through `ShoalUnsortedTable`, whose
  default refuses.
- **A value is JSON deserialized into its field's type**, as a filter's is, so an integer, a string, a boolean or a
  uuid is written as SHQL writes any value.
- **A field's value shown as a row's are**, by its `Debug` form, so an entry's columns read as the row's would.

## Alternatives rejected

- **The ordered clauses as a `WHERE`**: a `WHERE` holds a scan to a filter, an ordered scan is a range of an index, and
  `<` would read as a bound on a field that is not the order's first.
- **Bounds by a prefix of the order fields**: an index range needs every order field's bound
  ([todos](../appendix/todos.md#m27-the-rest-of-the-order-index)).

## Limitations

- **Bounds name every order field**, `FROM` and `TO` alike.
- ~~**shoalctl completes no ordered clause**, and its paging has not been driven by hand.~~ It completes `UNDER`, `FROM`, `TO` and `ROWS` [since 2026-12-25](../operations/shoalctl.md#autocompletion). Its paging was driven by hand to its end on 2026-12-23, on a standalone node and a cluster of three.
- **Ascending only.**

## Invariants to uphold

- **An ordered `SCAN` names every placement field once**, and a bound every order field once.
- **A table that declares no order refuses one by name**, through `ShoalUnsortedTable::shql_ordered`'s default.
- **A table's `SCAN` refuses a statement naming `UNDER`**, never reads one as a whole table's scan, and **each row of a
  page of whole rows is held to its own identity** ([Resolved #440](../appendix/resolved/ordered-scan-review-edges.md)).
- **A keyword is sliced off where it was found** ([Resolved #437](../appendix/resolved/ordered-scan-keyword-whitespace.md)).

## Performance

A statement binds once, then reads as F167's scan does.

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `an_ordered_scan_names_its_placement_and_bounds` (`shoal-proto/src/shared/queries/parser/tests.rs`) | `UNDER`, `FROM`, `TO`, `ROWS` or a limit is read otherwise, a value converts wrong, or `is_ordered_scan` tells another statement for one |
| `an_ordered_scan_that_cannot_be_bound_is_refused_where_written` (`parser/tests.rs`) | A range, several values, a field twice, a `WHERE`, an aggregate or an empty clause is parsed |
| `shql_scan_under_reads_a_placement_value_in_order` (`shoal/tests/ordered_scans.rs`) | A statement's entries or rows differ from the model's in order, a limit or a spread's merge, or a field of another role, one left out, a value its field cannot hold or an unknown table is bound |
| `an_ordered_scans_keyword_after_unicode_whitespace_never_panics` (`parser/tests.rs`) | A keyword after an ideographic or no-break space panics the parser ([Resolved #437](../appendix/resolved/ordered-scan-keyword-whitespace.md)) |
| `an_integer_past_an_i64_is_a_u64` (`parser/tests.rs`) | A `u64` value past an i64 cannot be named ([Resolved #440](../appendix/resolved/ordered-scan-review-edges.md)) |

## Related

- [F167](client-ordered-scan.md), the scan it binds to; [F146](shql-scan.md) and [F160](shql-list.md), the statements
  beside it.
- [SHQL](../api/shql.md), the grammar.
