# F189. Conditional writes in SHQL

A write typed as SHQL can be held to the row it was meant for. Here a `Movie` has an `id`, a `title` it can be filtered
on and an `overview` it may be updated in:

```sql
INSERT INTO Movie (id, title) VALUES (550, 'Fight Club') IF NOT EXISTS
UPDATE Movie SET overview = 'It''s about soap' WHERE id = 550 IF title = 'Fight Club'
DELETE FROM Movie WHERE id = 550 IF title = 'Fight Club'
```

## Context

[F68](conditional-writes.md) made a write conditional on the row stored under its key, as a typed query only.
[F188](shql-writes.md) then gave SHQL its writes with no condition. So an `INSERT` typed in shoalctl replaced whatever
had its key, and an `UPDATE` changed a row that was no longer the one its writer had read. shoalctl's edits, planned in
reef, need each write held to the row the grid showed.

It was filed in the [todos](../appendix/todos.md#conditional-writes-in-shql), whose sketch put a version in the `WHERE`:
`WHERE pk = .. AND version = ..`. It is an `IF` of its own instead, so a `WHERE` still means the key alone, and a write
that finds no row is told from one that finds another.

## What it does

**The clause.** It ends a statement, and is optional:

```
insert    := .. ["IF" "NOT" "EXISTS"]
update    := .. "WHERE" key ["IF" condition]
delete    := .. "WHERE" key ["IF" condition]
condition := field "=" literal {"AND" field "=" literal}
```

`IF NOT EXISTS` is `if_absent`, and an update's or a delete's `IF` is `if_matches` with one value a field. A field that
~~is not `#[shoal(filter)]`~~ is of the key and no filter is refused by its role: ~~`'overview' is an update field of
Movie, and IF names filter fields alone`. So is a table with no filter field.~~ `'id' is a partition field of Movie, which
the WHERE names, and IF names any other field`. Since [F190](conditions-on-any-field.md) an `IF` that names a field that is
no filter is `if_holds`, from wire 32. `IF NOT EXISTS` on an update or a delete, any other condition on an insert,
`OR`, `IN` and a range are each refused where they are written.

**The statement.** The condition is part of it: `ParsedInsert::if_absent`, and a `condition` on
[`ParsedUpdate`](code:shoal-proto/src/shared/queries/parser/write.rs::ParsedUpdate) and `ParsedDelete`. It prints and
binds with the rest, and a statement built with no text is held to the same rules.

**The binding.** Each generated binder answers a
[`BoundWrite`](code:shoal-proto/src/shared/queries/parser/write.rs::BoundWrite), the typed write alone or with its
condition, which `into_query` turns into the schema's query kinds.

**shoalctl.** The preview shows the condition, and says of an insert whether a row with its key is replaced or refuses it.
A refusal is shown by its kind:

```text
the insert was refused, RowExists: a row exists where none was expected
the update was refused, RowMissing: no row exists where one was expected
the delete was refused, RowMismatch: the row does not match the expected values
```

A cluster below wire 7 takes no condition, one below 32 none on a field that is no filter, and the refusal names the wire it needs.

## Design choices

- **An empty condition is no condition.** F68's empty filter matches any row, so an empty list that bound to one would
  turn a plain write into a conditional one. A statement with an empty `condition` binds to the plain write.
- **The binder answers the write and its condition together.** Were they two functions, a caller that used only the
  first would send the write with no condition, and nothing would fail.
- **One value a field.** A filter may take any of several, but no edit needs it, and `=` alone keeps an `IF` reading as
  the row it expects.
- **The menu offers `IF` only once a letter of it is typed**, and an `AND` after a whole condition too. An open menu
  takes `Enter`, so offering an optional word after a space would stop `Enter` from running a finished statement. Since 2026-12-25 `Ctrl-Space` offers
  them after a space too, and [every statement that runs](../operations/shoalctl.md#autocompletion) keeps the menu shut.

## Alternatives rejected

- **The condition in the `WHERE`.** A filter there would read as a search for rows, which no write does, and one
  misspelt key field would become a condition.
- **`IF EXISTS`.** An update or a delete of a missing row already does nothing and says so.
- **`IF field = value` on an insert.** The typed query has it, replacing only an expected row. An `UPDATE` with an `IF`
  says the same for the fields that can change.

## Limitations

- ~~**Filter fields and equality alone**, as F68's conditions are.~~ **Equality alone**
  ([todos](../appendix/todos.md#conditions-beyond-equality)). ~~An update field that is not a filter too can be written
  over unseen.~~ An `IF` names any field since [F190](conditions-on-any-field.md).
- **A refusal does not say what the row holds.** Read it again to see.

## Invariants to uphold

- **A condition that is parsed is printed**, since shoalctl previews the printed statement and sends the parsed one.
- **A binder never answers a write without the condition its statement had.**
- **Nothing optional is offered after a whole statement until it is begun**, or asked for with `Ctrl-Space`.

## Performance

No node does anything new: a statement binds on the client to the bytes a typed conditional write is sent as. No
benchmark was taken.

## Tests

| Test | What breaks if it is reverted |
| --- | --- |
| `an_if_refuses_a_field_by_its_role` (`shoal-client-check/tests/client_half.rs`) | An `IF` names a field its `WHERE` does, or does not say its role |
| `a_conditional_write_binds_to_the_typed_query` (same) | A condition is lost or changed between the text and the wire, or an empty one becomes one any row meets |
| `each_condition_parses_beside_its_write` (`parser/write/tests.rs` in `shoal-proto`) | The clause's grammar, its case and its spacing |
| `a_printed_write_parses_back_to_itself` (same) | The preview leaves out a condition that is sent, or shows another |
| `a_malformed_write_is_refused_where_it_is_wrong` (same) | An `IF` of the wrong statement, or an `OR`, `IN` or range in one, is taken or blamed in the wrong place |
| `walks_each_write` (`parser/complete/tests.rs`) | Completion inside an `IF` |
| `offers_a_condition_once_it_is_begun` (`shoalctl/tests/completion.rs`) | `Enter` takes a suggestion where it should run a whole statement, or the menu offers a field `IF` refuses |
| `a_condition_is_previewed_with_its_write` (`shoalctl/tests/guard.rs`) | A write's preview hides its condition, or says a row is replaced that would refuse it |
| `a_failed_write_says_why` (`shoalctl/src/app.rs`) | A refusal or a missing wire is shown as debug output |
| `each_refusal_is_shown_by_name` (`examples/tmdb_dataset/tests/shoalctl_writes.rs`) | A refusal is not named on a node, a refused write changes a row, or one whose condition holds does not |

## Related

[F68](conditional-writes.md), the conditions and where they are judged; [F190](conditions-on-any-field.md), any field; [F188](shql-writes.md), the statements;
[SHQL](../api/shql.md#writes); [shoalctl](../operations/shoalctl.md#writing-rows).
