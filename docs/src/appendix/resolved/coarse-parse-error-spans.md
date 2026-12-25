# 49. The commonest parse errors were blamed on the whole query

Fixed in two parts: an unknown table on 2026-12-24, with [a mistake marked as it is typed](../../operations/shoalctl.md#a-mistake-marked-as-it-is-typed), and a
missing partition key and an unknown keyword on 2026-12-25.

## Symptom

Three of the errors a user hits first were refused with a span of the whole statement:

| Query | Span before | Span now |
| --- | --- | --- |
| `SELECT * FROM Nope WHERE id = 1` | `0..31` | `14..18`, `Nope` |
| `SELECT * FROM Movie WHERE title = 'a'` | `0..37` | `20..37`, the `WHERE` clause |
| `PICK * FROM Movie WHERE id = 1` | `0..30` | `0..4`, `PICK` |

shoalctl refuses to underline a span of the whole query, since it says nothing about which part is wrong, so each was named with no mark on it.

## Cause

Each passed `0, query.len()`, and none had anything better to pass:

- **An unknown table**: the derive's arms in `parse`, `parse_scan` and `parse_ordered` (`shoal-derive/src/structs/client.rs`). `ParsedSelect` and `ParsedScan` kept
  the table's name and not where it was. A write kept its table's span already. The arms that refuse a table a bucket generated did the same.
- **A missing partition key**: `shql_build_partition_keys` (`shoal-derive/src/traits/partition_key.rs`) was handed the conditions and not where their clause was.
- **An unknown keyword**: `ParsedSelect::new` (`shoal-proto/src/shared/queries/parser.rs`) blamed all of a `SELECT` that did not parse, since winnow's
  `ContextError` holds no offset. The offset was never the error's to give: what is left of the input says where parsing stopped.

## Evidence

**Reproduced**, each part by a test written first. The unknown table on bd782460, by `an_unknown_table_is_blamed_where_it_is_written`:

```text
  left: (0, "SELECT * FROM Nope WHERE id = 1")
 right: (14, "Nope")
```

The other two on 9350bcd0, by `the_commonest_errors_blame_the_part_that_is_wrong` and `a_failed_select_blames_the_word_it_stopped_at`:

```text
  left: ((0, 37), "SELECT * FROM Movie WHERE title = 'a'")
 right: ((20, 37), "WHERE title = 'a'")

assertion `left == right` failed: PICK * FROM Movie WHERE id = 1
  left: (0, "PICK * FROM Movie WHERE id = 1")
 right: (0, "PICK")
```

## The fix

- `ParsedSelect` and `ParsedScan` have a `table_span`, the bytes of the statement their table was named in, and every arm that refuses a table passes it.
- `ParsedSelect` has a `where_span`, from the `WHERE` keyword to the end of the last comparison. A missing key is blamed on it, of one field or of several,
  since that clause is what has to change.
- A `SELECT` that does not parse blames the word parsing stopped at: `PICK`, or the `FORM` of `SELECT * FORM Movie`, or the comma of a list of columns. One that only stops short
  blames an empty span at its end.
- **shoalctl holds a missing key back while a query is typed**, by a rule of its own (`lacks_its_key` in `shoalctl/src/components/tab/diagnosis.rs`): an error whose span is exactly the
  statement's `where_span`. Before, it was held back only because its span was the whole query. A wrong keyword is marked as it is typed.

## Alternatives rejected

- **Finding the name again in the query's text, in the binder.** The first `Nope` in a query need not be its table's.
- **Telling a missing key by its message in shoalctl.** A reworded message would then mark every `SELECT` as it is typed.
- **Blaming a missing key on the fields the clause does name.** Each of them may be right, and is wanted beside the key.
- **A kind on `ShqlParseError`.** Only one error needs telling apart so far, and its span does that.

## Invariants to uphold

- **`table_span` and `where_span` are measured in the statement as it was handed to the parser**, leading whitespace included.
- **An error that names one word of a query carries that word's span.** A span of the whole query is never underlined.
- **Only a missing partition key is blamed on exactly the `WHERE` clause.** shoalctl tells it by that, so another error given the same span would be held back until `Enter`.
- **`select_from` leaves the input where it stopped.** winnow's sequences do not backtrack on a failure, and the blamed word is read from there.

## Still open

- A `WHERE` clause written over several lines is named by its position and not underlined, since shoalctl underlines no span that holds a line break.
- The message of a wrong first keyword is still that of a `SELECT`, whatever the word was meant to be. It offers no fix either, though a missing key and an unknown table
  [do](../../operations/shoalctl.md#the-fix-an-error-offers) since 2026-12-25.

## Tests

| Test | What breaks without the fix |
| --- | --- |
| `the_commonest_errors_blame_the_part_that_is_wrong` (`shoal/tests/shql.rs`) | Any of the three queries blames all of itself |
| `an_unknown_table_is_blamed_where_it_is_written` (same) | A `SELECT`, a `SCAN`, an aggregate or an ordered scan of no known table blames all of its statement |
| `a_statement_keeps_where_its_table_was_named` (`shoal-proto/src/shared/queries/parser/tests.rs`) | The span is off after leading whitespace, a projection or an aggregate |
| `a_select_keeps_where_its_where_clause_was_written` (same) | The clause's span takes in the whitespace, the `LIMIT` or the `;` around it |
| `a_failed_select_blames_the_word_it_stopped_at` (same) | A misspelt keyword blames everything after it too |
| `shql_refuses_a_composite_key_named_in_part` (`shoal-client-check/tests/client_half.rs`) | A missing key of several fields blames the whole query |
| `client_half_with_a_bucket_links_no_engine` (same) | A table a bucket generated is refused with the whole statement blamed |
| `no_beginning_of_a_good_statement_is_a_mistake` (`shoalctl/tests/diagnosis.rs`) | Without the rule that holds it back, a `SELECT` is marked until its key is typed |
| `what_no_part_is_to_blame_for_is_not_marked` (same) | The same, of a whole statement, an `EXPLAIN` and a `WATCH`, wherever the cursor is |
| `a_mistake_is_marked_where_it_is` (same) | A wrong keyword is not marked as it is typed |
| `a_missing_key_and_an_unknown_keyword_are_underlined` (`shoalctl/tests/completion.rs`) | Neither is underlined on `Enter` |
| `what_cannot_be_watched_is_refused` (`shoalctl/tests/watch.rs`) | A watched statement's unknown table is not pointed at |

## Related

- [48. A query that does not parse was answered with silence](query-error-display.md)
- [shoalctl](../../operations/shoalctl.md#how-an-error-is-shown)
- [SHQL](../../api/shql.md)
