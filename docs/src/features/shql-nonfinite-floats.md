# F184. Infinity and NaN in SHQL

SHQL reads, prints and binds an infinite float and a `NaN`.

```sql
SCAN Gauge WHERE low = -inf
UPDATE Gauge SET high = 9.5 WHERE id = 2 IF high = inf
INSERT INTO Gauge (id, low, high, readings) VALUES (3, -inf, NaN, [inf, 1.5])
```

## Context

A row's `f32` or `f64` may hold an infinity or a `NaN`, and the typed API writes either. SHQL had no literal for one, so shoalctl could not copy such
a row, a delete of it was not held to that field, and a row whose *filter* field held one could not be edited or deleted there at all.
[F183](shql-wide-integers.md) gave SHQL a literal of its own that holds these. This adds the words.

## What it does

- **`inf`, `-inf` and `NaN` are literals**, wherever a float goes: a key, a filter, a range, an `IF`, a value written, and an item of a list or a map. They
  are read in any case, `infinity` too, and an infinity may have a `+`. They are printed as shoalctl's grid shows them.
- **A field that is no float refuses each, naming its type**: `invalid type: floating point \`inf\`, expected u64`.
- **shoalctl reads them back from its grid by the field's type.** A row that holds an infinity is copied, and its edit and delete are held to it.
- ~~**No write of shoalctl's is held to a `NaN`.** The field is left out of the `IF` and the preview names it.~~ Such a row can now be edited and deleted whichever
  field holds the `NaN`, and each is held to it since [F185](conditions-on-a-nan.md).
- **A file has them as text**, `"inf"`, `"-inf"` and `"NaN"`, since JSON has no number for them. An [`IMPORT`](../operations/shoalctl.md#importing-rows) reads that text as the
  float where the field takes a float and no text.

Nothing changed on the wire or in a node, so it needs no wire of its own.

## Design choices

- **The words are bare, as `null` is, and whole.** No field's value was a bare word before, so none is taken from anybody. `infx` is refused, and a
  text field takes `'inf'` in quotes as ever.
- **`NaN` takes no sign.** Its sign says nothing, and the grid never shows one.
- **One function lists the words** ([`nonfinite`](code:shoal-proto/src/shared/queries/parser/literal.rs::nonfinite)). The parser, completion, the colours, shoalctl's
  grid and an import all ask it.
- **A grid's `inf` is a word first**, and a float only where the field's type refuses the word
  ([`read_typed`](code:shoal-proto/src/shared/queries/parser/debug.rs::read_typed)). An enum may have a variant of that name.
- **Two `NaN` literals are equal** ([`Literal`](code:shoal-proto/src/shared/queries/parser/literal.rs::Literal)), though two such floats are not. shoalctl sends a write
  only if it equals the one it previewed. Without this, one that held a `NaN` was previewed at every `Enter` and never sent.
- **Completion offers none of them**, or a menu would open over every float.

## Alternatives rejected

- ~~**Holding a write to a `NaN`.** It equals nothing, so the write would always be refused.~~ Built as [F185](conditions-on-a-nan.md), by a condition of its own kind.
- **Refusing `WHERE score = NaN`.** It matches no row, which is what `==` says of it, and the typed query does the same.
- **Exporting them as `null`**, as serde_json does. An import would then write no value, or refuse the row.
- **Reading `"inf"` as a float wherever it is found in a file.** A film may be called that.

## Limitations

- ~~**A condition on a `NaN` never holds**, so a change to a field that was shown as one is not seen by an edit or a delete.~~ One does since
  [F185](conditions-on-a-nan.md).
- **A number too large for an `f32` becomes an infinity in it**: `1e300` is one, as it is from JSON. One past an `f64`, `1e400`, is refused.
- **A type that takes both text and a float gets the text** from a file or the grid.

## Invariants to uphold

- **What prints a literal and what reads one agree on these.** An edit is sent as its printed text.
- **A literal equals itself**, a `NaN` too, since a preview is told from what is sent by it.
- ~~**Whatever makes an `IF` for the user leaves out a value that `holds_nan`.**~~ What makes a *filter* does, since a filter matches no row by one:
  [`fits_filter`](code:shoal-proto/src/shared/queries/parser/write.rs::fits_filter) and shoalctl's `WHERE`s ask
  [`holds_nan`](code:shoal-proto/src/shared/queries/parser/literal.rs::Literal::holds_nan).
- **What reads a grid's text as a value goes through `read_typed`** with the field's type, never `read_debug` alone.

## Performance

**Unmeasured, and no speed is claimed.** A client parses the text. A node does what it did.

## Tests

On the tree before this, the four `shoal-proto` tests failed: `inf` was refused as `Expected a value for this field`, and a list of the three was written to a file as
`[null,null,null]`. The whole workspace was compiled, and its test run was not made, for lack of disk on the machine this was built on. The whole suites of
`shoal-proto`, `shoal-client-check` and `shoalctl` were run, and `tmdb-dataset`'s five `shoalctl_` binaries nearest to this beside its own.
One test failed once, `rows_are_sent_again_as_fast_as_they_are_taken`, and fails as often on the tree before this ([item 515](../appendix/known-issues.md#515-an-import-into-a-node-that-loses-its-room-has-a-bundle-or-two-more-turned-away-than-its-test-allows)).

| Test | What fails if this is reverted |
|---|---|
| `shoal-proto` `write/tests.rs` `a_nonfinite_float_is_written_as_itself` | each parsed, printed and parsed back for an `f32` and an `f64`, in every spelling |
| `write/tests.rs` `a_nonfinite_float_is_refused_by_what_is_no_float` | the refusal that names the field's type |
| `literal/tests.rs` `a_nonfinite_float_is_written_as_its_text` | a file's text for each, and a `NaN` found in a list and equal to another |
| `complete/tests.rs` `a_nonfinite_float_is_a_value` | what completion offers after one, signed or not |
| `shoal-client-check` `nonfinite_floats.rs` | each bound to the typed query's bytes with no engine, and each refusal's type |
| `shoalctl` `edits.rs` `a_nonfinite_float_is_read_by_its_fields_type` | a grid's `inf` read as a float or as a word by the field |
| `shoalctl` `edits.rs` ~~`no_write_is_held_to_a_nan`~~ `a_write_is_held_to_a_nan` | ~~an update held to a `NaN`, which never lands~~ a `NaN` typed over a `NaN` staged as an edit |
| `shoalctl` `exports.rs` `a_value_keeps_its_kind` | an export that loses one as `null` |
| `shoalctl` `imports.rs` `a_nonfinite_float_is_read_by_its_fields_type` | a file's text read as a float, or left as text, by the field |
| `shoalctl` `diagnosis.rs`, `highlight.rs` | one marked as a mistake while it is typed, or not coloured as a value |
| `tmdb-dataset` `shoalctl_nonfinite_floats.rs` | over a node: a row copied and its delete held to its infinities, a row with a `NaN` edited and deleted, and each exported and imported back |

## Related

- [SHQL](../api/shql.md)
- [F183](shql-wide-integers.md), which gave SHQL its own literal
- [F174](conditions-on-any-field.md), the conditions an edit and a delete are held by
