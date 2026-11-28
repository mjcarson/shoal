# 365. A projection had to carry its table's partition key, which two pages said it need not

Since [F27](../../features/grouped-responses.md) a get's answer says which partition each run of its rows came
from, so the shard collecting a split get's shares never asks a row where it belongs. That was the only reason
a projection had to carry its table's partition key, and F2's page, the derive reference, O18 and
`ShoalProjection`'s own doc comment all said the requirement had gone with it. The derive had kept it.

The item was filed by reading the source on 2026-11-06, while Q35 settled what a scan's answer carries. It was
fixed on 2026-11-28, when the scans plan's *Found on the way* reached it.

## Symptom

- **A projection that marked no field `#[shoal(partition)]` did not compile.** The derive panicked with *A
  projection has to carry its tables partition key, so at least one of its fields must be marked
  #[shoal(partition)]*. A projection of a movie's title alone could not be written.
- **Two pages said the opposite.** F2's page said the requirement and its compile-time assertion were "both
  gone" since F27. The derive reference said "a projection of a title alone now compiles", and its own
  limitations list said "a projection has to name its table's partition key".
- **So every projection in the tree carried a key, needed or not.** A scan test's `FilmTitle`, "a film's
  title alone", carries an id. The two table tests' projections each had a doc comment saying every
  projection must carry one.

## Cause

- **F27 lifted the reason and left the rule.** It took `order_by_partitions`' `T: PartitionKeySupport`
  bound away, since a response's groups now say where its rows came from. The derive's
  `partition_fields.is_empty()` panic and its `assert_partition_key` assertion were never touched
  (`shoal-derive/src/projections.rs`).
- **The trait kept it too.** `ShoalProjection` listed `PartitionKeySupport` among its supertraits
  (`shoal-proto/src/shared/traits.rs`), so a projection that named no key would have had no impl to satisfy
  it, even with the panic gone.
- **The pages were written from F27's reasoning, not from the derive.** That nothing still needed the key was
  true. That the derive had stopped asking for it was never checked.

## Evidence

**Filed by reading the source** (2026-11-06) and **reproduced before the fix** by the tests below. Each test
file's schema gained a projection that names no partition key: `TestRecordData`, a payload alone, in
`shoal/tests/persistent_unsorted_table.rs`, and `TestRecordSorts`, a sort key alone, in
`shoal/tests/persistent_sorted_table.rs`. Built on the unfixed tree, neither binary compiled, 39 and 41 errors
behind the derive's panic:

```
error: proc-macro derive panicked
  --> shoal/tests/persistent_unsorted_table.rs:65:57
   |
65 | #[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalProjection, PartialEq, Eq)]
   |                                                         ^^^^^^^^^^^^^^^
   |
   = help: message: A projection has to carry its tables partition key, so at least one of its fields must be marked #[shoal(partition)]

error: proc-macro derive panicked
  --> shoal/tests/persistent_sorted_table.rs:75:57
   |
   = help: message: A projection has to carry its tables partition key, so at least one of its fields must be marked #[shoal(partition)]
```

**That nothing else needed the key was established by compiling, not by reading alone.** With the panic gone
and the supertrait dropped, `cargo check --workspace --all-targets` passes. Every schema in the tree that holds
a projection compiles and its tests pass: the two files above, `shql.rs`, `fingerprint.rs`,
`grouped_responses.rs`, `scans.rs`, `scan_rows.rs`, `shoal-client-check` and `shoal-derive`'s own. Every caller
that reads a partition key names the table's, never the projection's. `KeySteps` keys its steps on the table
`T` and reads its rows as `R`, and the scan paths bound only `P: ShoalProjection<Row = R>`.

## The fix

- **The derive no longer refuses a projection with no partition field** (`shoal-derive/src/projections.rs`).
- **A projection that marks one is handled as before.** It gets `PartitionKeySupport`, hashed the way its row
  hashes, and the assertion that its key's type is its row's. Both are emitted by `add_partition_key`.
- **A projection that marks none gets neither.** It has no partition key of its own, and none is invented for
  it.
- **`ShoalProjection` no longer requires `PartitionKeySupport`** (`shoal-proto/src/shared/traits.rs`). Its doc
  comment says so beside the struck paragraph that explained why it once did.
- **No fingerprint moved.** A projection's fingerprint is folded from its fields and the ones it marks
  partition (`row_expr`), exactly as before, so every projection that already marked its key is the same type
  on the wire. One that marks none has a fingerprint of its own.

## Alternatives rejected

- **Keeping the requirement and correcting the pages.** Nothing needs it. It made every projection carry and
  copy a key its caller did not ask for, and it kept a projection of a title alone unwritable, which was the
  case that motivated projections (F2's *Context*).
- **Dropping `#[shoal(partition)]` from projections altogether.** It would have been simpler, but the marked
  fields are folded into every existing projection's fingerprint, so every schema with a projection would have
  moved its fingerprint and refused its peers. A projection that marks its key can still ask for it, hashed as
  its row hashes it.
- **A stand-in `PartitionKeySupport` for a keyless projection**, with `PartitionKey = ()` and a hash of
  nothing. Keeping the supertrait would then have been free. But every such projection would have answered
  `get_partition_key` with the same number, a partition nothing came from, which is the wrong answer the
  assertion exists to rule out. Better that it has no answer and that asking for one does not compile.
- **Dropping the assertion along with the panic**, as the item's own *what* had it. A projection that marks
  fields claims they are its row's key. Without the check, one that marked part of a composite key, or a field
  of another type, would hash to a partition nothing came from, and nothing would say so.

## Invariants to uphold

- **Nothing generic over a projection may ask it for a partition key.** `P: ShoalProjection` does not imply
  `PartitionKeySupport`, and a bound that adds it back would make every keyless projection unusable there. A
  get's rows are put in their partitions' order by its answer's groups (F27). A scan's rows are put in order by
  its page's partitions.
- **A projection that marks a partition key marks its row's whole key, in order.** The assertion holds it to
  the key's type, which catches a part of a composite key and a field of another type, but not two fields of one
  type swapped.
- **A projection's fingerprint keeps folding the fields it marks partition**, so a projection that marks its key
  keeps the fingerprint it had.

## Still open

Nothing of this item. The derive's other limit stands, and is F2's: a marked key's fields in the wrong order
pass the assertion when they share a type.

## Tests

| Test | What fails if the fix is reverted |
| --- | --- |
| `a_projection_without_its_partition_key_answers_a_get` (`shoal/tests/persistent_unsorted_table.rs`) | Does not compile: the derive panics on `TestRecordData`. With the panic gone and the supertrait kept, the projection has no `PartitionKeySupport` to satisfy it. Asserts a get over twenty partitions, spread over shards and named backwards, answers their payloads in that order, and under a limit keeps the first three |
| `a_projection_without_its_partition_key_reads_an_archived_partition` (same) | The same compile failure. Asserts the archived scan builds the projection through `from_archived` |
| `a_projection_without_its_partition_key_keeps_its_partitions_order` (`shoal/tests/persistent_sorted_table.rs`) | Does not compile: the derive panics on `TestRecordSorts`. Asserts a sorted get over twenty partitions, named backwards, answers their sort keys partition by partition in that order, and under a limit keeps the first three |
| `a_projection_without_its_partition_key_reads_an_archived_partition` (same) | The same. Asserts three rows archived out of order come back as their sort keys in sort order |
| `shql_binds_a_projection_without_its_partition_key` (same) | The same. Asserts `SELECT TestRecordSorts FROM TestRecord ... LIMIT 2` binds and answers |

## Related

- [F2: Projections on get queries](../../features/projections.md): the feature, whose *Design choices* and
  *Limitations* recorded the requirement and its lifting.
- [F27: A get's answer carries its partitions](../../features/grouped-responses.md): what made the key
  unnecessary.
- [O18](../optimizations.md#o18-the-gathered-reorder-rehashes-every-rows-partition-key): the entry F27 took,
  which named this requirement as the one thing it blocked.
- [Derive Macros](../../api/derive-macros.md#projections): the reference this corrects.
