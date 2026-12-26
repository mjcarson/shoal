# F183. Integers past 64 bits in SHQL

SHQL reads, prints and binds every integer a `u128` or an `i128` holds.

```sql
SELECT * FROM Account WHERE id = 340282366920938463463374607431768211455
UPDATE Account SET owes = -9223372036854775809 WHERE id = 18446744073709551616 AND entry = 1
```

## Context

A field may be a `u128` or an `i128`, and [either may be a key](../api/derive-macros.md) or a filter. SHQL carried a literal as a
`serde_json::Value`, whose integers stop at a `u64` and an `i64`. One past them was refused as `Expected a value`. So a row keyed by one could be
written by the typed API and shown in shoalctl, and could not be named, edited or deleted there.

## What it does

- **An integer literal is any an `i128` or a `u128` holds**, in every place a literal goes: a key, an `IN` list, a range, a filter, an `IF`, a value
  written, and an item of a list or a map.
- **One past what its field holds is refused where it is written, naming the field's type**: `invalid value: .., expected u64`.
- **One past every type is refused as such**: `it is larger than any integer type holds`.
- **A float's field takes a whole number of any size**, as the nearest float.
- **shoalctl reads such a value back from its grid**, so a row keyed by one is opened, edited, copied and deleted there.
- **An export writes every digit, and an [`IMPORT`](../operations/shoalctl.md#importing-rows) keeps them**, from CSV and JSON, inside a list or a map too.

Nothing changed on the wire or in a node. A statement is bound to typed keys and values by the client, so it needs no wire of its own.

## Design choices

- **SHQL has a literal of its own** ([`Literal`](code:shoal-proto/src/shared/queries/parser/literal.rs::Literal); the user's, 2026-12-26). It holds an
  `i128`, a `u128` past one, or an `f64`, beside a string, a bool, a null, a list and a map.
- **It is read into a field through serde, as a JSON value was.** Its deserializer gives an integer as the narrowest type that holds it, so any type that
  reads itself from JSON reads itself from a literal, and refuses one in the same words.
- **A `Uint` holds only what is past an `i128`**, so one number is one literal and two that are equal compare so.
- **An import reads a value again only where its text has 19 digits in a row**
  ([`read_json`](code:shoalctl/src/imports/rows.rs::read_json)), an item at a time. Every other value is read as it was.

## Alternatives rejected

- **serde_json's `arbitrary_precision`.** A feature is on for every crate in a build, so it would change how a user's own JSON is read. It has no infinity
  or `NaN` either, which [the grid's floats](../operations/shoalctl.md#editing-a-cell) may be.
- **A wide integer written as a string.** A `String` field and a number's would then be told apart by the schema alone, and serde reads no integer from a
  string.

## Limitations

- **A type serde reads through a buffer takes no integer past 64 bits**: an untagged or an internally tagged enum, and a struct with a flattened field. That
  is serde's own limit, and it refuses one by name.
- **An import takes a number past a `u128` as a float**, as it did, so a float's field takes it and an integer's refuses it.
- **A scan aggregates no field of 128 bits** ([F156](shard-aggregates.md)), as before.

## Invariants to uphold

- **A literal reads as its JSON would**, in value and in the words of a refusal, wherever JSON can hold it.
- **What prints a literal and what reads one agree on every integer.** An edit is sent as its printed text.
- **`Uint` is made by `From<u128>` alone.** One that an `i128` holds would not equal the same number parsed.
- **A new form of number is taught to an import too**, which reads JSON and not SHQL.

## Performance

**Unmeasured, and no speed is claimed.** A client parses the text. A node does what it did.

## Tests

| Test | What fails if this is reverted |
|---|---|
| `shoal-proto` `literal/tests.rs` `a_literal_is_read_as_its_json_is` | a type that reads a literal otherwise than its JSON, or refuses it in other words |
| `literal/tests.rs` `a_wide_integer_is_read_where_it_fits` | a wide integer read into each type that holds it, and refused by the rest |
| `literal/tests.rs` `a_literal_is_written_as_json` | an export's digits |
| `write/tests.rs` `a_wide_integer_is_written_as_itself` | a wide integer parsed, printed and parsed back, and one past its field refused naming its type |
| `parser/tests.rs` `rejects_an_out_of_range_integer` | an integer past every type refused whole |
| `shoal-client-check` `wide_integers.rs` | a wide key, range, filter and value bound to the typed query's bytes with no engine, and each refusal's place and type |
| `shoalctl` `edits.rs` `a_value_is_read_back_out_of_its_debug_text` | a wide value read back from the grid |
| `shoalctl` `imports/rows.rs` `a_wide_integer_keeps_its_digits` | an export's value read back by an import, nested too |
| `shoalctl` `diagnosis.rs` | an integer past its field's type, or past every type, marked as it is typed |
| `tmdb-dataset` `shoalctl_wide_integers.rs` | a row keyed by one imported, read, edited and deleted from shoalctl over a node, and the one beside it left alone |

## Related

- [SHQL](../api/shql.md)
- [Resolved #440](../appendix/resolved/ordered-scan-review-edges.md), which read a `u64` past an `i64`
- [Resolved #29](../appendix/resolved/shql-float-exponent.md), a float's exponent
- [F172](shql-writes.md) and [F174](conditions-on-any-field.md), the writes a cell's edit is sent as
