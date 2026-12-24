# 49. An unknown table was blamed on the whole query

This page is the part of item 49 that is fixed. A missing partition key and an unknown keyword still blame the whole query, and stay on
[Known Issues](../known-issues.md#49-the-coarsest-parse-errors-report-a-span-covering-the-whole-query).

## Symptom

`SELECT * FROM Nope WHERE id = 1` was refused with `Unknown table 'Nope'` and a span of the whole statement. shoalctl refuses to underline such a
span, since it says nothing about which part is wrong, so a misspelt table was named with no mark on it.

## Cause

The derive's unknown-table arms, in `parse`, `parse_scan` and `parse_ordered` (`shoal-derive/src/structs/client.rs`), passed `0, query.len()`. They had
nothing better to pass: `ParsedSelect` and `ParsedScan` kept the table's name and not where it was. A write kept its table's span already.

## Evidence

**Reproduced** on the tree before the fix (bd782460), by `an_unknown_table_is_blamed_where_it_is_written`, written first:

```text
  left: (0, "SELECT * FROM Nope WHERE id = 1")
 right: (14, "Nope")
```

## The fix

`ParsedSelect` and `ParsedScan` have a `table_span`, the bytes of the statement their table was named in, and the three arms pass it. It is taken from how much of
the input was left on either side of the name, as the parser's other offsets are.

shoalctl needs it to [mark a mistake as it is typed](../../operations/shoalctl.md#a-mistake-marked-as-it-is-typed), which is what the fix was made for.

## Alternatives rejected

- **Finding the name again in the query's text, in the binder.** The first `Nope` in a query need not be its table's.
- **Fixing all three spans at once.** A missing key's narrower span would be marked by shoalctl while the key is still to be typed, so it needs a rule of its
  own there. That is written on the open item.

## Invariants to uphold

- **`table_span` is measured in the statement as it was handed to the parser**, leading whitespace included.
- **An error that names one word of a query carries that word's span.** A span of the whole query is never underlined.

## Still open

A missing partition key and an unknown keyword, on [Known Issues](../known-issues.md#49-the-coarsest-parse-errors-report-a-span-covering-the-whole-query).

## Tests

| Test | What breaks without the fix |
| --- | --- |
| `an_unknown_table_is_blamed_where_it_is_written` (`shoal/tests/shql.rs`) | A `SELECT`, a `SCAN`, an aggregate or an ordered scan of no known table blames all of its statement |
| `a_statement_keeps_where_its_table_was_named` (`shoal-proto/src/shared/queries/parser/tests.rs`) | The span is off after leading whitespace, a projection or an aggregate |
| `what_cannot_be_watched_is_refused` (`shoalctl/tests/watch.rs`) | A watched statement's unknown table is not pointed at |

## Related

- [48. A query that does not parse was answered with silence](query-error-display.md)
- [shoalctl](../../operations/shoalctl.md#how-an-error-is-shown)
- [SHQL](../../api/shql.md)
