# F188. SHQL's INSERT, UPDATE and DELETE

A row is written by a statement, from shoalctl's query box or by any caller of the client. Here a `Movie` has an `id`, a
`title`, a list of `genres` and an optional `overview`:

```sql
INSERT INTO Movie (id, title, genres) VALUES (550, 'Fight Club', ['Drama', 'Thriller'])
UPDATE Movie SET overview = 'An insomniac meets a soap maker' WHERE id = 550
DELETE FROM MovieByKeyword WHERE keyword = 'alien' AND order = 'a'
```

## Context

SHQL parsed only reads, so no row could be written from shoalctl, a script or an import without a Rust program. The
client could already write every kind of row: a row is its own insert, `{Row}Update` sets the `#[shoal(update)]` fields,
and `{Row}Delete` removes one row. Nothing built any of them from text. The user decided on 2026-12-22 (Q64, in reef)
that shoalctl's writes are SHQL statements which generated code binds.

## What it does

**The statement.** [`ParsedWrite`](code:shoal-proto/src/shared/queries/parser/write.rs::ParsedWrite) is an insert, an
update or a delete: a table, and fields paired with values. `ParsedWrite::new` reads one from text, and one can be built
with no text at all. It prints as the statement it is.

```
write   := ws ( insert | update | delete ) [ws ";"] ws eof
insert  := "INSERT" "INTO" table "(" field {"," field} ")" "VALUES" "(" literal {"," literal} ")" [absent]
update  := "UPDATE" table "SET" field "=" literal {"," field "=" literal} "WHERE" key [held]
delete  := "DELETE" "FROM" table "WHERE" key [held]
key     := field "=" literal {"AND" field "=" literal}
absent  := "IF" "NOT" "EXISTS"
held    := "IF" field "=" literal {"AND" field "=" literal}
literal := value | "[" [literal {"," literal}] "]" | "{" [string ":" literal {"," string ":" literal}] "}"
```

`value` is a read's literal, and an `IF` is [F189](shql-conditions.md)'s. A field named twice, a map key written twice, a trailing comma, a count of values that
differs from the fields', and `IN`, `OR` or a range in a write's `WHERE` are each refused where they are written.

**The binding.** `QuerySupport::bind_write(&ParsedWrite)` is generated for a schema and dispatches on the table. Each
table's derive emits `shql_bind_insert`, `shql_bind_update` and `shql_bind_delete`
(`shoal-derive/src/traits/write_binder.rs`), which build the typed query field by field.
`QuerySupport::parse_write(text)` parses and then binds.

- An `INSERT` names every field that is not optional; the missing ones are named together. An optional field left out
  is `None`.
- A `SET` names update fields alone. Any other is refused by its role:
  `'title' is a filter field of Movie, and SET names update fields alone`.
- A write's `WHERE` names the whole key: every partition field, and a sorted table's sort fields. One that lacks a
  field is refused naming it. A composite key is written this way, ~~though a `SELECT` cannot name one~~ as a
  `SELECT` names one since [Resolved #41](../appendix/resolved/shql-composite-partition-key.md).
- A table with no update field refuses `UPDATE` by name, and so does a table a bucket generated refuse every write.

**Completion.** An empty query box offers `SELECT`, `INSERT`, `UPDATE` and `DELETE`, and `SCAN` and `LIST` [since 2026-12-25](../operations/shoalctl.md#autocompletion). Inside a write the menu offers only
fields the clause can take and has not named: every column in an insert's list, those it needs first; update fields
after `SET`; key fields after `WHERE`.

**shoalctl.** A write is bound on the first `Enter`, then previewed as the statement it is, and sent on the second.
`Esc` or an edit forgets the preview. A read-only session refuses it before the preview. The tab then says what it did
(`inserted one row into Movie`), and an update or a delete that found no row says so. See
[shoalctl](../operations/shoalctl.md#writing-rows).

## Design choices

- **`parse` still takes reads alone.** A write has methods of its own, so nothing that hands a person's text to
  `QuerySupport::parse` began to write when this landed.
- **The binder takes the statement, never its text**, so an import can fill one in and skip the text. That is why a
  [`WriteError`](code:shoal-proto/src/shared/queries/parser/write.rs::WriteError)'s span is optional.
- **Each field is read as its own type**, as a `WHERE`'s value is. The row needs no `Deserialize`, and one that has it
  for a dataset's CSV is not read by the CSV's rules.
- **A statement prints as what parses back to it**: quotes doubled, a whole float with its `.0`, never an exponent. The
  preview is that printed text, so it means what is sent.
- **Lists and maps are SHQL's own literals**, since without them no row with a list field, such as tmdb's `Movie`, could
  be inserted. They nest to 32 and no further
  ([`LITERAL_NESTING_CAP`](code:shoal-proto/src/shared/queries/parser/write.rs::LITERAL_NESTING_CAP)): the parser calls
  itself for each, so an uncapped literal would overflow its stack.
- **A write in flight is not replaced or cancelled.** `Enter` is refused until it answers. `Ctrl-c` stops waiting for it
  and says it may still be applied, which is all that is known.

## Alternatives rejected

- **`QuerySupport::parse` taking writes too.** One method, but every caller that passes on a person's query would have
  gained the power to write.
- **The row's own `Deserialize`.** Less to generate, but it would ask it of every row, and a dataset row's reads a CSV's
  spellings.
- **JSON inside a string for a list.** Quotes would nest in quotes, and the binder would guess when a string is JSON.
- **An `UPDATE` or `DELETE` by part of a key.** It would be a write of many rows, which Shoal has no operation for.

## Limitations

- ~~**No conditions.** `IF NOT EXISTS` and `IF field = value` are not parsed, so an `INSERT` replaces a row with the same
  key, which its preview says.~~ Both are since [F189](shql-conditions.md). An `INSERT` without one still replaces, and
  its preview says so.
- **One row a statement**, and no transaction over several.
- **A field whose type is not read from a string, a number, a boolean, a list or a map cannot be written.** A value is
  JSON read as the field's type.
- **shoalctl does not read a written row back.** The pane says what the write did, and a `SELECT` shows the row.

## Invariants to uphold

- **`QuerySupport::parse` never binds a write.**
- **A printed write parses back to itself.** A new literal or clause is printed in the change that parses it.
- **The nesting cap holds in the parser and in the binder**, since a statement built without text meets only the second.
- **shoalctl sends a write only through `guard::enter`**, and sends the statement it previewed.
- **A write's task handle is never kept**, so nothing that stops a tab stops a write already entered.

## Performance

No node does anything new: a statement binds on the client to the query a typed caller would send, byte for byte. No
benchmark was taken.

## Tests

| Test | What breaks if it is reverted |
| --- | --- |
| `a_write_binds_to_the_typed_query` (`shoal-client-check/tests/client_half.rs`) | A statement binds to other bytes than the typed query's, or needs an engine, or a row with a list is not inserted |
| `a_write_binds_without_text` (same) | A statement built with no text does not bind |
| `a_set_refuses_a_field_by_its_role` (same) | A `SET` takes a key or filter field, or does not name its role |
| `a_write_names_its_whole_key` (same) | A write by part of a key binds, or does not name the field it lacks |
| `an_insert_names_every_field_it_needs` (same) | A row lacking a field is inserted, or an optional one is demanded |
| `a_write_names_a_table_a_client_may_write` (same) | A write reaches a bucket's generated table or an unknown one |
| `a_printed_write_parses_back_to_itself` (`parser/write/tests.rs` in `shoal-proto`) | The preview means something else than what is sent |
| `a_literal_nested_past_the_cap_is_refused` (same) | A deep literal overflows the parser's stack |
| `each_write_parses_to_its_fields_and_values`, `a_write_is_as_loose_as_a_read`, `a_write_is_told_by_its_first_word`, `a_malformed_write_is_refused_where_it_is_wrong` (same) | The grammar, its case and spacing, how a write is told from a read, and where an error points |
| `walks_each_write`, `a_write_with_nothing_to_offer_expects_nothing` (`parser/complete/tests.rs`) | Completion inside a write |
| `offers_each_writes_own_fields` (`shoalctl/tests/completion.rs`) | The menu offers a field the clause refuses |
| `a_shql_write_is_sent_on_the_second_enter`, `a_read_only_query_box_sends_no_write`, `a_write_that_does_not_bind_is_never_previewed` (`shoalctl/tests/guard.rs`) | A write is sent unseen, by a read-only session, or previewed when it could not be sent |
| `a_cancelled_write_may_still_be_applied`, `a_write_outlives_its_tab` (`shoalctl/tests/cancel.rs`) | A cancel claims a write was stopped, or a closed tab drops one already entered |
| `a_write_in_the_query_box_is_read_back` (`examples/tmdb_dataset/tests/shoalctl_writes.rs`) | Any of the three, typed in the query box, does not reach a node's table |

## Related

[SHQL](../api/shql.md#writes); [shoalctl](../operations/shoalctl.md#writing-rows); [F68](conditional-writes.md) and
[F189](shql-conditions.md), the conditions a statement may end with; [F146](shql-scan.md) and [F160](shql-list.md), SHQL's other statements.
