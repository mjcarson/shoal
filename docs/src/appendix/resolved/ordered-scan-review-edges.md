# 440. An ordered SCAN read as a table's scan, a u64 past an i64 refused, a row's group trusted, a field named as the derive's locals, and the pending marks saved out of order

## Symptom

Five edges of M27's declared order, each small, found together:

1. **An ordered statement was bound as a whole table's scan.** `client.scan_text("SCAN Reading UNDER sensor = 1 FROM
   day = 3")` parsed, and scanned the whole table, leaving its `UNDER`, `FROM` and `TO` unread.
2. **An integer past `i64::MAX` was refused** by every SHQL statement, so a `u64` placement or order field past it could
   not be named, `UNDER sensor = 18446744073709551615` among them.
3. **SHQL's reader of whole rows trusted each row's group** for the identity it made the row's encoding from, where the
   typed reader takes it from the row itself ([F167](../../features/client-ordered-scan.md)): a node could send a row
   under another partition's group.
4. **A declared table with a field named `reader`, `encoding` or `cover` did not compile**: the generated
   `decode_entry` bound each field to a local of its name, which shadowed its own reader and covered bytes.
5. **Two saves of a table's pending tablets could run at once** ([F165](../../features/order-index-carried.md)): each
   copied the set, wrote the one temp file and renamed it, so the last rename could be of the older set. A mark lost
   that way left a tablet whose entries were being made again unmarked, and a crash then started with its index
   unreconciled, to be found by its next scrub's check.

## Cause

`parse_scan` matched a statement by its table alone, and the ordered clause was new beside it. The integer literal was
parsed as an `i64` only. The SHQL reader was written from the page's keyed rows, whose key is the group's. The derive
named its locals as plainly as the fields. The pending saves were made one per caller, each awaited, with nothing
between them.

## Evidence

**Reproduced before the fix**, the first, second and fourth, found by M27's review (2026-11-22); the third and fifth
by reading the source.

```text
thread 'shql_scan_under_reads_a_placement_value_in_order' panicked at shoal/tests/ordered_scans.rs:369:18:
an ordered statement was bound as a table's scan
```

```text
thread 'shared::queries::parser::tests::an_integer_past_an_i64_is_a_u64' panicked at shoal-proto/src/shared/queries/parser/tests.rs:1164:104:
it parses: ShqlParseError { message: "Expected a value for field 'a', which must be a quoted string, a number, a boolean, or null", start: 17, end: 66, input: "SCAN T UNDER a = 18446744073709551615 FROM b = 9223372036854775808" }
```

```text
error[E0599]: no method named `set_desc` found for type `u64` in the current scope
  --> shoal/tests/declared_order.rs:79:57
note: there's an earlier shadowed binding `reader` of type `OrderedReader<'_>` that has method `set_desc` available
```

## The fix

1. **`parse_scan` refuses a statement naming `UNDER`** by name, pointing at `parse_ordered`'s path.
2. **An integer literal is an `i64`, or past it a `u64`**, refused only if it fits neither (`integer_number`). Since [F183](../../features/shql-wide-integers.md) it is an
   `i128`, or past it a `u128`.
3. **SHQL's reader holds each row's group to the row's own identity** and refuses a row under another's.
4. **`decode_entry`'s locals are `__shoal_`-named**, apart from any field.
5. **A table's pending tablets are saved one at a time** (`OrderIndex::save_pending`, a permit), each copying the set
   once its turn comes, so the last save is always of the newest set.

## Alternatives rejected

- **Reading an ordered statement through `parse_scan` as an ordered scan**: it returns a table scan's type, which an
  ordered scan is not ([F167](../../features/client-ordered-scan.md)'s two methods).
- **A temp file a save** for the pending marks: two renames could still land out of order.

## Invariants to uphold

- **A table's scan never reads a statement that names `UNDER`.**
- **A row's encoding is made from the row's own identity**, by every reader.
- **No local the derive makes can be a field's name.**
- **The pending marks are saved one save at a time, each of the set as it stands at its turn.**

## Still open

Nothing.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `shql_scan_under_reads_a_placement_value_in_order` (`shoal/tests/ordered_scans.rs`) | An ordered statement is bound as a table's scan |
| `an_integer_past_an_i64_is_a_u64` (`shoal-proto/src/shared/queries/parser/tests.rs`) | A literal past an i64 is refused, or one past a u64 taken ~~by any field~~ by a `u64`'s field |
| `fields_named_as_the_derives_locals_read_back` (`shoal/tests/declared_order.rs`) | A table with fields named `reader`, `encoding` and `cover` does not compile |
| `a_tablets_marks_survive_a_reopen_until_cleared` (`shoal-core/src/server/tables/storage/fs/order_index/tests.rs`) | A mark set or cleared is not what a reopen reads |

## Related

- [F163](../../features/declared-order.md), [F165](../../features/order-index-carried.md), [F167](../../features/client-ordered-scan.md),
  [F169](../../features/shql-ordered-scan.md).
- [Resolved #437](ordered-scan-keyword-whitespace.md), the same statement's parser.
