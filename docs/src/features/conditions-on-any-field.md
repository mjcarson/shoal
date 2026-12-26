# F174. A condition on any field of a row

A conditional write can be held to a value of any of its row's fields, not only to its table's filter. Here `overview` is
an update field and no filter:

```sql
UPDATE Movie SET overview = 'It''s about soap' WHERE id = 550 IF overview = 'A man buys a sofa'
```

## Context

[F68](conditional-writes.md)'s conditions are the table's filter, so they name `#[shoal(filter)]` fields alone. An
[edited cell](../operations/shoalctl.md#editing-a-cell) in shoalctl is an update field's, which is often no filter. Two
people who edited one cell each had their update accepted, and the last to send wrote over the other without either being
told. Marking every such field a filter would put it in every get's filter type and in SHQL's `SELECT`, which is not what
its schema's writer meant.

It was filed in the [todos](../appendix/todos.md#conditions-beyond-equality), whose sketch holds: a predicate type of its
own beside `Filters`, judged in the same two functions. Its other half, a range such as `version < n`, is still open.

## What it does

**The type.** Both table derives write `{Row}Held`, every field of the row as an `Option` of its own type. `None` leaves a
field out of the condition, and an `Option` field is held to no value by `Some(None)`:

```rust
let update = MovieUpdate { partition_key: 550, overview: Some(new) };
let held = MovieHeld { overview: Some(old), ..MovieHeld::default() };
client.send_one(update.if_holds(held)).await?;
```

`if_holds` is on whatever has `if_matches`: the row, its `Update` and its `Delete`. One that names no field is met by any
row. A refusal is F68's, `RowMissing` or `RowMismatch`.

**The judgement.** `WriteCondition::Holds` is judged where the other two are, by
[`judge`](code:shoal-proto/src/shared/queries/condition.rs::WriteCondition) on a resident row and `judge_archived` on one
still in its archive. Apply, compaction and replay all go through those two, so none of them changed. The second reads
each field named out of the archive and compares it as the first does, by the field's own `==`.

**The wire.** A cluster takes one from wire 28 (`HELD_WIRE_VERSION`), since every replica judges a condition at apply.
Below it the node asked refuses the write before proposing it: `a write held to a field that is not a filter needs wire
version 28 activated`. `if_matches` and `if_absent` still need wire 7 alone. A standalone node takes all three. A build
from before this cannot validate the new variant's bytes, so it refuses the bundle that holds one rather than ignoring
its condition.

**SHQL.** An `IF` names any field that is not of the key, which the `WHERE` names already. One of filter fields alone still
binds to `if_matches`, so it works on a cluster at wire 7. Any other binds to `if_holds`.

**shoalctl.** An edited cell's `UPDATE` is held to the value the cell was shown holding, beside its row's filter fields.
The second of two people to edit one cell is refused `RowMismatch`, and their edit stays staged. On a cluster below wire
28 the edit is refused by that number and stays staged too. A `DELETE` of a row [from the grid](../operations/shoalctl.md#inserting-and-deleting-rows)
is held to every field shown that is not of its key, since 2026-12-25.

## Design choices

- **A type beside `Filters`, not more fields in it.** A get's filter is on every read's wire, so a field added there would
  move the bytes of reads that have nothing to do with a condition.
- **One value a field.** A filter takes any of several, which no writer comparing against what it read needs.
- **The archived row's field is deserialized, not compared in place.** Comparing an archived value with a live one needs
  an equality between the two types, which a schema's own types may not have and could define differently. Read out first,
  a row is judged alike resident or on disk. Only the fields named are read.
- **The variant is appended and boxed.** A box is a relative pointer in the archive, so the enum is no larger than its
  filter made it. A table with no filter is the exception: its condition grows from one byte to eight, which the padding
  before the write takes up. Every earlier query and intent therefore keeps its bytes, which a frozen test holds for both.
- **An edit below wire 28 is refused, not sent with a weaker condition.** Sent on its filter fields alone it would write
  over a change unseen, which is what the condition is for.

## Alternatives rejected

- **Marking every update field a filter in the derive.** It changes what every get may ask and every filter's bytes.
- **A hash of the whole row as a version.** It refuses an edit of one field for a change to another, and a new field added
  to a schema would change every row's.
- **An appended query and intent of their own**, as Resolved #453's named ones are. It was the way out had any byte moved,
  and none did.

## Limitations

- **Every field's type must be `PartialEq` with itself.** The row need not be. A schema with a field that is not stops
  compiling, with the error at that field.
- **Equality alone** ([todos](../appendix/todos.md#conditions-beyond-equality)).
- ~~**A `NaN` never equals itself**, so a write held to one is always refused. shoalctl holds none to one ([F184](shql-nonfinite-floats.md)).~~ Since
  [F185](conditions-on-a-nan.md) `if_holds` makes a condition of another kind of values with a `NaN` in them, from wire 35. A `Holds` is judged as it was.
- **An `Update` changes no field it is not given**, so a change somebody made to another field is neither refused nor
  written over. Name the field to hold it too.
- ~~**shoalctl's deletes are held to filter fields alone.** A row changed in any other field since it was shown is deleted,
  which its preview says.~~ They are held to every field shown since 2026-12-25.
- **shoalctl holds nothing to a value it cannot read back**, ~~such as a struct's~~ which few are since [F186](typed-grid-values.md), nor a delete to a field its answer does not
  show. The preview names the field.

## Invariants to uphold

- **What `is_held` answers never changes**, since a `Holds` in a log is judged again at replay ([F185](conditions-on-a-nan.md)).
- **`is_held` and `is_held_archived` judge every row alike**, or a replica holding the row resident and one holding it on
  disk part ways at the same log entry.
- **A cluster never proposes a `Holds` below wire 28.** `WriteCondition::wire` names what each kind needs, so a new kind
  gets an arm there.
- **A variant appended to `WriteCondition` adds nothing to its inline size**, a table with no filter included.

## Performance

No benchmark was taken. A plain write takes the path it did: its one check is whether the query is conditional, as before.
A `Holds` costs the read of the fields it names.

## Tests

| Test | What breaks if it is reverted |
| --- | --- |
| `an_update_held_to_an_update_field_follows_the_row` (`shoal/tests/conditional_writes.rs`) | An update held to a field's old value lands once the field has changed, in any kind of table |
| `a_held_condition_judges_rows_on_disk` (same) | A row on disk is judged unlike a resident one, or a refused write comes back at replay |
| `a_condition_names_a_field_of_any_kind` (same) | No value is taken for a field left out, or a list, a float or a field with no role cannot be named |
| `held_write_refused_below_wire_28` (`shoal/tests/cluster_fixture.rs`) | A cluster proposes a condition some member cannot read, or refuses a filter's at wire 7 |
| `an_older_build_refuses_a_held_conditions_bytes` (`shoal-core/src/server/tables/partitions.rs`) | A build before this reads the new condition as another |
| `a_filterless_tables_conditions_archive_to_frozen_bytes` (same) | A logged intent or a query of a table with no filter moves its bytes |
| `unsorted_compaction_folds_only_the_conditions_that_held` and its sorted twin (same) | A fold applies a write that apply refused |
| `a_conditional_write_binds_to_the_typed_query`, `an_if_refuses_a_field_by_its_role` (`shoal-client-check/tests/client_half.rs`) | An `IF` binds to the wrong kind of condition, or names a key |
| `the_second_edit_of_one_cell_is_refused` (`examples/tmdb_dataset/tests/shoalctl_edits.rs`) | The last of two edits of a cell writes over the first unseen. With the edit's hold taken out it answers `updated 1 row` |
| `an_edit_below_wire_28_is_refused_and_kept` (same) | An edit below the wire is lost, or sent held to less |
| `a_value_that_cannot_be_read_is_named_as_written_over` (`shoalctl/tests/edits.rs`) | The preview promises a hold the update does not have |
| `a_delete_of_a_row_changed_since_is_refused` (`examples/tmdb_dataset/tests/shoalctl_edits.rs`) | A row another client changed since it was shown is deleted from the grid. Before the fix it answered `deleted 1 row` |
| `a_selection_of_rows_is_a_delete_a_row` (`shoalctl/tests/rows.rs`) | A delete from the grid is held to less than what is shown |
| `a_delete_names_the_fields_it_is_not_held_to` (same) | The preview promises a hold the delete does not have |

## Related

[F68](conditional-writes.md), the conditions; [F185](conditions-on-a-nan.md), one held to a `NaN`; [F173](shql-conditions.md), the `IF`;
[rolling compatibility](rolling-compatibility.md), the wire versions; [shoalctl](../operations/shoalctl.md#editing-a-cell).
