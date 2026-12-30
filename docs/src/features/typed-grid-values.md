# F186. Grid values read back as what they are

A field that holds a struct, a variant with data or a map keyed by numbers is shown in shoalctl as the value SHQL takes for it, so its row is edited, copied, deleted
and opened as any other.

```text
{"name": "Ada", "paid": 5}     a struct
{"Held": 10}                   a variant that holds something
{"20": "high", "9": "low"}     a map keyed by a u64
```

**This breaks a schema whose field types lack `serde::Serialize`.** Every table's and projection's field type must now have it beside `serde::Deserialize`. One that does not
stops compiling, with the error at the field. The fix is one more derive on the type.

## Context

A row reaches shoalctl as text: rust's debug text of each archived field. That says what a number, a string or a list of them is, and it was read back into a value for an
edit's key, a delete's `IF` and a copy. It could not be read for a struct (`ArchivedPoint { x: 1 }`), a variant with data, a map keyed by numbers, a tuple or a `char`. A
row with one in its key or a filter field could be neither edited nor deleted, a copy asked for the value again, and a delete was not held to it, so another client's change to it was lost.

SHQL's writes took all of these since [F188](shql-writes.md). Its reads took neither a list nor a map, so a row keyed by one could not be read by its key.

## What it does

- **A row's field is shown as text that reads back as its value**
  ([`shown_value`](code:shoal-proto/src/shared/queries/parser/debug.rs::shown_value)). That is its debug text where that reads back, as it did for most fields, and
  otherwise the literal its type writes through serde, in the same notation. `TableRowFormat::row_values` and `values_of` go through it.
- **Text that would read as another value is not readable.** It goes under its type's name, `Id(7)`, which is refused.
- **shoalctl edits, copies, deletes and holds to these fields** as to any other. An export writes a struct as a JSON object and no longer as a string of debug text.
- **A read's `WHERE` takes lists and maps** in a `SELECT` and a `SCAN`, with `=`, `IN` and a range, nested 32 deep at most as in a write. The client parses them, so no wire version moved.
- **`f f` and `f c` over a list or a map** open a scan for it, where they were refused.

```sql
SELECT * FROM Seat WHERE house = [1, 2] AND spot = {'number': 7, 'row': 3}
SCAN Film WHERE genres = ['Horror']
```

## Design choices

- **`serde::Serialize` is asked of every field type** (the user's, 2026-12-26), so that no field is left unreadable because nobody noticed.
- **The grid shows the value as SHQL takes it**, not as rust's debug text. Rows stay text, and no second copy of a value is held.
- **A text is checked by reading it back**, by the same reader that will read it, as the field's own type. "The same" is [`HeldField`](conditions-on-a-nan.md)'s answer, so a `NaN` is itself.
- **A literal is written by a serializer of its own** ([`Literal::of`](code:shoal-proto/src/shared/queries/parser/literal/ser.rs)). `serde_json::Value` stops at 64 bits and makes a `NaN` null.
- **An `f32` goes by its shortest digits**, `0.1` and not `0.10000000149011612`.
- **Plain types skip the check**: strings, bools, integers and floats, alone, in an `Option` or in a `Vec`. Their debug text always reads back.

## Alternatives rejected

- **`Serialize` optional, by a probe.** A field without it would stay unreadable with nothing at compile time to say so.
- **Rows of literals beside their text.** Every row held would be held twice, and every reader of rows changed.
- **A reader of rust's struct notation.** Debug text is whatever a type prints: it need not name its fields, nor be what the type parses from.

## Limitations

- **What serde does not round trip stays unreadable**: a type with a `#[serde(skip)]` field whose value is not its default, `Some(None)`, a map keyed by a compound value,
  and a value nested past 32. A delete's preview names the field, as before.
- **So does a `NaN` inside a schema's own struct**, unless its type implements [`HeldField`](conditions-on-a-nan.md). A write held to it would always be refused.
- **A struct's fields and a map's keys are in the order of their names**, so a `u64`'s keys sort as text: `"20"` before `"9"`.
- **A partition field is still an `OrderedKey`**, which a schema's own struct is not. A struct in the key is a sort field, or a partition field is a list of bytes.
- **`f h` still groups by no list, map or struct.**

## Invariants to uphold

- **What a row shows reads back as its value or is refused.** `shown_value`, `read_debug` and `read_typed` are one file, and a change to one is held to the others by its tests.
- **`is_plain` lists only types whose debug text always reads back**, since they are not checked.
- **What reads a grid's text goes through `read_typed`** with the field's type.

## Performance

**Unmeasured, and no speed is claimed.** A plain field costs a comparison of type ids more than printing it. Any other is deserialized, and read back once or twice, for each row
shown. A node runs this for `SHOW PARTITIONS`' keys alone; the rest is the client's.

## Tests

On the tree before this both tests in `shoalctl_typed_values.rs` failed at their first read, `WHERE house = [1, 2]` being refused *Expected a value for field 'house', which must be a quoted
string, a number, a boolean, or null*. The unit tests are of functions that did not exist. The workspace was compiled and its test run was not made, for lack of disk. What was run is on
[Flaky tests](../appendix/flaky-tests.md).

| Test | What breaks if it is reverted |
|---|---|
| `a_value_of_any_type_is_shown_as_what_reads_back` (`shoal-proto` `debug.rs`) | A struct, a variant with data, a map keyed by a `u64`, a tuple, a `char` or a type with misleading debug text is unreadable, or reads as another value |
| `a_value_that_reads_back_keeps_its_debug_text` (same) | Every enum, time and set in a grid is drawn anew |
| `a_nan_is_never_a_null` (same) | A `NaN` in a struct, an option or a list is read as no value |
| `a_value_no_literal_says_is_not_read_back` (same) | A value serde leaves part of out is read as whole |
| `a_literal_of_a_value_is_its_json`, `a_literal_of_a_value_keeps_its_numbers` (`literal/tests.rs`) | The serializer parts from serde's own shapes, or loses an integer past 64 bits or a `NaN` |
| `a_where_takes_lists_and_maps` (`parser/tests.rs`) | A read's `WHERE` refuses a list or a map, or blames the wrong place |
| `a_read_is_walked_past_a_list_or_a_map` (`complete/tests.rs`) | Completion offers fields inside a list, or nothing after one |
| `a_struct_is_shown_and_named_as_shql_takes_it` (`shoal-client-check/tests/typed_values.rs`) | A client build links more to do this, or binds other bytes than the typed query |
| `a_list_is_scanned_for` (`shoalctl/tests/drill.rs`) | `f f` over a list is refused |
| `a_delete_names_the_fields_it_is_not_held_to` (`shoalctl/tests/rows.rs`), there before | A field that cannot be read is left out of a delete's `IF` unsaid |
| `a_row_keyed_by_a_struct_is_edited_copied_and_opened` (`examples/tmdb_dataset/tests/shoalctl_typed_values.rs`) | A row keyed by a struct is not found, edited or copied on a node |
| `a_row_whose_struct_was_changed_since_is_not_deleted` (same) | A row whose struct another client changed is deleted from the grid |

## Related

- [F188](shql-writes.md), the literals, and [F183](shql-wide-integers.md) and [F184](shql-nonfinite-floats.md), what else one says
- [F190](conditions-on-any-field.md) and [F185](conditions-on-a-nan.md), the conditions an edit and a delete are held by
- [The grid](../operations/shoalctl.md#the-grid), where the values are drawn
