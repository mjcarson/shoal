# 441. A get, an update or a delete of a key refused as a collision reached the other key's partition

## Symptom

A table that declares an order gives each partition the identity of its placement's tablet over the low 52 bits of its
whole key's hash ([F163](../../features/declared-order.md)). So two keys of one tablet can share an identity; a tablet
of ten million partitions holds such a pair about one time in a hundred. [F164](../../features/order-index-at-apply.md)
refuses an insert of the second key `KeyCollision`. Every other query of it reached the first key's partition:

- a get of the refused key answered the first key's row;
- an exists answered true;
- an update changed the first key's row;
- a delete removed it.

Each did so without a word. A writer that deleted what it had just tried to insert, after the refusal, lost another
key's row.

## Cause

A get, an exists, an update, a delete and a conditional delete or update named their partition by its identity alone
(`UnsortedQuery::Get(UnsortedGet { partition_keys: Vec<u64>, .. })`, `Delete { key: u64 }`, `UnsortedUpdate {
partition_key, .. }`). The client's builders hashed the key's values to that `u64` and dropped them, and nothing after
that could tell the two keys apart. An insert was refused only because it carries its row, whose order encoding
`judge_insert` compares with the stored row's.

## Evidence

**Reproduced before the fix** (650fa1eb), with the frozen colliding pair (`COLLIDING`, two days of sensor 7) on a
standalone node. The row reports every query of the refused key before it judges, resident, after the first key was
evicted and archived, and after a restart:

```text
thread 'a_key_refused_as_a_collision_reaches_no_other_keys_row' panicked at shoal/tests/ordered_index.rs:599:5:
the refused key reached the other key's row:
a get of the refused day 117100463 answered Reading { sensor: 7, day: 25229672, value: 1, note: "n1", payload: "pppp…" }
an exists of the refused day answered true
an update of the refused day was applied
a delete of the refused day was applied
a conditional update of the refused day was refused RowMissing
a conditional delete of the refused day was refused RowMissing
the stored day 25229672 reads back as None
archived: a get of [(7, 117100463), (7, 25229672)] answered []
…
```

The refused key's delete removed the first key's row, so every later line reads nothing where the first key's row was.

## The fix

**Every query of a declared table names its key beside its identity, and every read and apply holds the partition's
live row to that name.**

- **The names** ([`shared/key_names.rs`](../../../../shoal-proto/src/shared/key_names.rs)):
  - `ShoalUnsortedTable::KeyNames` is `()` for a table that declares no order and `KeyEncodings` for one that does.
  - `KeyEncodings` holds each named key's identity and its order encoding, the bytes `order_key` writes for its row:
    its tablet's two bytes, then its placement and order fields'.
  - The encodings sit in three flat buffers, sorted by identity with exact repeats dropped, so a get of many keys
    allocates three times.
  - The new fields are `UnsortedGet.names`, `UnsortedExists.names`, `UnsortedQuery::Delete { key, names }`,
    `UnsortedUpdate.names`, `UnsortedWrite::Delete { partition_key, names }`, and the intent
    `UnsortedIntents::Delete { partition_key, names }`, which a replicated delete's every copy judges.
  - `for_partitions` and `to_blocked` keep every name of the partitions they keep.
- **The derive** emits `name_key` (a declared key's encoding written from its tuple of values) and the key-only
  `order_key` and `order_key_archived`, which `order_entry` now uses too. Every builder names its keys
  (`shared::key_names::{name_key, name_keys}`): the typed get, exists, update and delete, the conditional writes'
  `into_write`, and SHQL's get. A table that declares no order skips this at compile time.
- **The engine** asks `MaybeLoaded::is_named` everywhere a row is read or written. It encodes the live row's key
  where the row lies, into a buffer the thread keeps, and compares. A tombstone and an undeclared table are always
  named.
  - A get answers nothing for another key's row (`MaybeLoaded::get`, which the resident path, the in-place path and a
    blocked load's replay share).
  - An exists answers false.
  - A delete, an update, and a conditional delete or update (checked before its condition) are refused `KeyCollision`.
    On a standalone node that happens before anything is logged. On a cluster it happens on every copy at apply, where
    `groups.rs`'s exclusion of `Refused(KeyCollision)` frames, and of their retries, keeps them out of every archive.
  - Each refusal counts as a collision in `OrderStats`.
- **Malformed names are refused, never panicked on** (`UnsortedQuery::names_error`):
  - A query whose names do not cover its keys, or do not hold together, is refused `InvalidRequest`.
  - A write whose name passes `MAX_ORDER_KEY` is refused as a row past its bound is: `OrderEntry` on a standalone node,
    `InvalidRequest` at a cluster's coordinator.
  - At apply, a name that names nothing counts as a mismatch, so every copy refuses alike.
- **Compatibility.** An undeclared table's names are zero-sized, and rkyv 0.8 lays its archived structs out
  `#[repr(C)]`, so its queries' and intents' bytes are exactly what they were: lengths and hashes frozen on the tree
  before the fix (`undeclared_queries_and_intents_archive_to_frozen_bytes`). A declared table's bytes moved, so
  `DECLARED_LAYOUT_VERSION` (1) is mixed into a declared row's fingerprint after its spread. A client, a peer, a
  committed schema or a backup of a declared table from before the fix is then refused by name and never misread;
  no undeclared fingerprint moved.

## Alternatives rejected

- **A wire version and a capability**, as the item's fix direction had it. Declared tables are M27's, which is not
  delivered, and the hello has no free capability bit. Appended query and intent variants would double every match
  arm, and still would not keep old intents readable: the archived enum's size moves. The user chose the layout
  version (2026-11-23).
- **Names kept beside each key by its position.** A get's keys are de-duplicated by identity before a table reads them
  (`group_by_shard`, `PendingGet::rank`, the gather), so a get of `[B, A]` would judge A's row against B's name, fill
  the slot and skip A. Names kept by identity leave the keys, the slots and the gather as they were.
- **A second hash of the key** in place of its encoding: fixed in size, but probabilistic where `judge_insert` is
  exact, and an archived row has no hash of its key to compare with. The encoding is written where the row lies, by
  code the index already uses.
- **A mismatched delete or update answered "found no row"**: a compactor folds a frame by its identity
  (`apply_intents`), so a delete left in the log would remove the other key's archived row. A refusal is excluded from
  every archive by the exclusion that already keeps a colliding insert out.
- **The client filtering a get's answer by its keys**: it holds only a bundle's `u64`s by then, a limit would already
  have counted the wrong row, and an update or a delete cannot be filtered after it applied.
- **The undeclared tables too**, whose whole 64-bit hash can collide as well. Every table's queries' and intents'
  bytes, `CLIENT_WIRE_VERSION` and every fingerprint would move. Filed as item 453 instead, as the user decided.

## Invariants to uphold

- ~~**An undeclared table's names are zero-sized**, and a new names field goes where a zero-sized field changes no byte;
  the frozen bytes test fails otherwise.~~ Since [Resolved #453](key-named-for-every-table.md) every table's queries
  carry `KeyEncodings`; an undeclared table's **plain intents'** names are zero-sized, and every intent logged before
  either fix keeps its bytes (`queries_and_intents_archive_to_frozen_bytes`).
- **Names are kept by identity, never by a query's position.**
- **A name is the bytes `order_key` writes for the key's row**, written from the key's values by the same derived code
  on a client and a node.
- **Every read and every apply of a declared table's partition holds its live row to the query's names**; a new path
  that reads or changes a row by a query's identity calls `is_named`.
- **A mismatched write is a refusal, never "not found"**, so its frame is excluded from compaction.
- **`DECLARED_LAYOUT_VERSION` moves with any change to what a declared table's queries or intents archive as.**
- **A malformed names value names nothing and never panics.**

## Still open

- ~~**Item 453:** a table that declares no order identifies a partition by its whole key's 64-bit hash, so a colliding
  insert silently replaces another key's row ([resolved](key-named-for-every-table.md)).~~
  Item 453 is [resolved](key-named-for-every-table.md) (2026-12-08): every table's queries name their keys.
- **A standalone node keeps no schema to judge its logs by.** One holding a declared table's intent logs from before
  this fix ~~reads them as torn~~ refuses to open that table, since `scan_keys` passes an intent that does not
  validate up rather than reading it as torn (found by item 453's review, 2026-12-08), and must be compacted or wiped
  first; pre-fix backups of a declared table do not restore. Neither exists outside tests and the lab's freshly
  bootstrapped side clusters.
- **A get naming both keys of a colliding pair** answers the stored key's row at the first position its identity was
  named in, the gather ordering rows by identity.
- **Two colliding writes in flight at once on a standalone node** keep F164's window: each is judged before the other
  lands.
- **The cost to a declared get**, one key encoding and a comparison per row read, ~~is measured by
  [M27's exit again](../../future-work/scans/m27-exit.md#before-m27-is-delivered), which runs on this commit~~ was
  measured by [M27's exit again](../../future-work/scans/m27-exit-again.md#the-writes-legs) (2026-11-27), on both
  declared sides of X21's writes legs. On europa `off`'s `update100` p99 rose from 1,002 to 1,062 µs and its job cpu a
  write from 454 to 605 ns, `rw50`'s get p99 moved from 647 to 624. On titan no declared figure moved past its ranges.
  An undeclared table's reference cell was unchanged on titan, every figure of three arms within before and after.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_key_refused_as_a_collision_reaches_no_other_keys_row` (`shoal/tests/ordered_index.rs`) | A get, an exists, an update, a delete or a conditional write of a key refused as a collision reaches the other key's row, resident, archived or after a restart, or a get of both keys answers anything but the stored row |
| `a_declared_tables_copies_keep_their_indexes_at_apply` (`shoal/tests/cluster_fixture.rs`) | On a cluster, a get of the refused key at One or Quorum answers a row, or its update, delete or conditional delete is applied on a copy rather than refused `KeyCollision` |
| `a_key_is_named_as_its_row_encodes_it` (`shoal/tests/declared_order.rs`) | A key's name differs from its row's key encoding, live or archived, ascending or descending, at a spread of one or four, names another key, or a builder's query does not name its keys |
| `undeclared_queries_and_intents_archive_to_frozen_bytes` (`shoal-core/src/server/tables/partitions.rs`) | An undeclared table's queries or intents archive to other bytes than before the fix |
| `a_declared_tables_fingerprint_is_frozen_at_its_layout_version` (`shoal/tests/fingerprint.rs`) | A declared table's fingerprint moves without `DECLARED_LAYOUT_VERSION`, or the version moves without its values re-frozen |
| `names_are_kept_by_identity_whatever_order_they_came_in`, `narrowing_keeps_every_name_of_the_identities_kept` (`shoal-proto/src/shared/key_names.rs`) | Names are judged by position, a repeat is kept twice, or a narrowed query drops a colliding name |
| `names_that_do_not_hold_together_name_nothing` (`key_names.rs`) | A malformed names value covers a key or panics |
| `a_client_compiles_a_declared_order_and_its_scan` (`shoal-client-check/tests/client_half.rs`) | A client with no engine cannot build a declared get or delete naming its key |

## Related

- [F163](../../features/declared-order.md), the declared identity; [F164](../../features/order-index-at-apply.md),
  the collision refused at insert.
- [Resolved #436](order-index-follows-its-merges.md), which excluded a refused write's repeats from compaction.
- ~~Item 453, the same defect on every other table.~~ [Resolved #453](key-named-for-every-table.md), the same defect on
  every other table, which extends these names to every table.
