# 41. SHQL could not name a composite partition key

## Symptom

Every `SELECT` of a table with several `#[shoal(partition)]` fields was refused, however it was written:

```text
SELECT * FROM Release WHERE year = 1999 AND month = 3 AND id = 603
Failed to deserialize partition key: invalid type: integer `1999`, expected a tuple of size 3
```

A typed query reached such a table ([Resolved #92, #198](composite-partition-key.md)), and so did a SHQL write
([F172](../../features/shql-writes.md)) and a `SCAN`. So shoalctl could list its rows but never read one of its partitions.

## Cause

The key of such a table is a tuple of its fields. The `SELECT` arm that `#[shoal::db]` generates found *one* condition on a
partition field and deserialized its literal into the whole key, and no SHQL literal is a tuple. The macro could do no better
where it stood: it sees a table's type and never its fields.

## Evidence

**Reproduced** before the fix, by the two tests below in a client-only build on `b44721d4`:

```text
thread 'shql_reads_a_composite_key' panicked at shoal-client-check/tests/client_half.rs:370:37:
'SELECT * FROM Release WHERE year = 1999 AND month = 3 AND id = 603' was refused: Failed to deserialize partition key:
invalid type: integer `1999`, expected a tuple of size 3
```

A key named in part got the same message, about a tuple, and not the field it lacked.

## The fix

**The table's derive reads its partition key**, as it has read its sort key since [Resolved #42](sort-keys-of-any-type.md).
[`add`](code:shoal-derive/src/traits/partition_key.rs::add) generates `Row::shql_build_partition_keys`, and both `SELECT` arms
call it. A key of one field is read as it was, its messages included. A key of several is read a field at a time:

- [`composite_key_clauses`](code:shoal-proto/src/shared/queries/parser.rs::composite_key_clauses) finds each field's clause.
  A key named in part is refused, naming every field it lacks.
- [`composite_key_points`](code:shoal-proto/src/shared/queries/parser.rs::composite_key_points) reads a field's values as its
  own type, and refuses a range.
- [`check_key_product`](code:shoal-proto/src/shared/queries/parser.rs::check_key_product) counts the keys they name together,
  and refuses more than `PARTITION_KEY_PRODUCT_LIMIT` (10,000).

The values are then crossed into tuples in declaration order, the last field innermost. That order is the order the rows come
back in.

These were the sort key's helpers. They now take a [`KeyKind`](code:shoal-proto/src/shared/queries/parser.rs::KeyKind), which
holds what the two keys do not share: what an error calls them, why neither is named in part, and their limit. The generated
crossing is one function too ([`read`](code:shoal-derive/src/composite_key.rs::read)).

**shoalctl reads such a partition from a cell.** `f p` and `f n` refused a key of several fields by name. They now name every
field of it from the row under the cursor ([From a value to a query](../../operations/shoalctl.md#from-a-value-to-a-query)).

Nothing changed on the wire or in a node: the query sent is the one a typed get always sent, so no benchmark was taken.

## Alternatives rejected

- **A tuple literal**, `WHERE (year, month, id) IN ((1999, 3, 603), (2003, 5, 604))`. It can list keys that are not every
  pairing of their fields' values, which clauses cannot. But it is new grammar in the parser and the completion both, it makes
  the user know the declared order, and a write already names its key by a clause a field. It can be added later beside this.
- **A key in part read as a scan of what matches.** A partition is found by the hash of its whole key, so this would read the
  table whole for a statement that looks like a lookup. A `SCAN` says so by its name.
- **No limit**, as a single field's `IN` has none. That list grows as fast as it is typed, and crossed lists multiply: three
  lists of a hundred values are a million partitions to read.

## Invariants to uphold

- **A `SELECT` binds to what the typed get of the same keys does**, byte for byte: the keys' hashes, their names and their
  order. A key built in another order hashes to another partition, which reads as no rows and never as an error.
- **The keys are counted before any is built.**
- **The sort key's messages did not move** when its helpers came to serve both keys.
- **A single field binds as it always did.**

## Still open

- **A list of whole keys that is not every pairing** takes a query a key, as there is no tuple literal.
- Completion offers the key's fields first and does not say which are still to be named.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `shoal-client-check` `client_half::shql_reads_a_composite_key` | No `SELECT` of a composite key parses. It holds points in either order, crossed sets, an `OR`, and a sorted table's key beside its sort key to the typed get's bytes |
| `shoal-client-check` `client_half::shql_refuses_a_composite_key_named_in_part` | A key in part is refused with a message about a tuple, in place of the fields it lacks. It also holds the refusals of a range, of no key at all, and of one pairing list past the limit |
| `shoal` `composite_partition_keys::shql_reads_what_a_typed_get_reads` | The same, off a live node: the rows of a crossed get equal the typed get's on an unsorted and a sorted table, with a filter and a sort range beside the key |
| `shoalctl` `drill::a_key_of_several_fields_is_named_whole` | `f p` and `f n` refuse a key of several fields |
| `shoal` `shql.rs` and `sort_key_types.rs` | Unchanged, and passing: they hold the sort key's binding and messages |

**Run on `jove`, not by a workspace run**, which has neither the disk nor the `openraft` and `base2histogram` forks: the four
binaries above and `sort_key_types`, all of `shoal-proto`, `shoalctl` and `shoal-client-check`, and a check of `tmdb-dataset`,
`bench-dataset` and `shoal-bench`, built against the published crates without Shoal's patches.

## Related

- [A partition key of two or more fields did not compile](composite-partition-key.md), which made this reachable.
- [A sort key of any type](sort-keys-of-any-type.md), the sort key's half.
- [SHQL](../../api/shql.md#composite-partition-keys).
