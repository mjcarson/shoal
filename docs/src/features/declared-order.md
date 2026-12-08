# F163. A declared order in the schema

M27's declaration ([M27](../future-work/scans/milestones.md#m27-ordered-scans-by-declared-order)): a persistent unsorted
table names the fields that place its partitions and the fields that order them, and its spread, and its derive gives
every partition an identity that keeps one placement value in its tablets and writes each row's order index entry.
~~Nothing keeps the index yet; F164 wires it to a table's apply.~~ The index is kept at apply since
[F164](order-index-at-apply.md), carried with its tablets' data since [F165](order-index-carried.md), and read by an
ordered page ([F166](ordered-pages.md)), a client's ordered scan ([F167](client-ordered-scan.md)), SHQL
([F169](shql-ordered-scan.md)) and the bench ([F168](bench-ordered-scans.md)).

## Context

A partition's identity has been the hash of its whole key, so a scan reads a table in hash order and nothing can read
one placement value's partitions in order ([W2](../future-work/scans/ordering.md)). On 2026-10-25 the user chose to let
a schema declare an order ([W8](../future-work/scans/declared-order.md)), and Q40 settled on 2026-11-19 how it is kept:
an index in each tablet, answering an ordered scan from its entries by default, with a declaration that names no spread
refused ([the record](../future-work/scans/contract.md#q40-how-a-declared-order-is-kept-2026-11-19)). M27's plan,
approved on 2026-11-22, fixed what W8 left in outline ([as planned](../future-work/scans/declared-order.md#as-planned-at-m27s-start-2026-11-22)).

## What it does

- **The declaration.** `#[shoal(partition, place)]` on the leading partition fields, `#[shoal(partition, order)]` or
  `order = desc` on every other, `#[shoal(cover)]` on any field that is not a partition field, and
  `#[shoal_table(.., spread = N)]`, required:

  ```rust
  #[derive(Debug, Archive, Serialize, Deserialize, Clone, ShoalUnsortedTable, PartialEq, DeepSizeOf)]
  #[shoal_table(db = "Telemetry", spread = 1)]
  pub struct Reading {
      #[shoal(partition, place)]
      pub sensor: u64,
      #[shoal(partition, order)]
      pub day: u32,
      #[shoal(update, cover)]
      pub value: f64,
  }
  ```

- **The identity.** A declared row's `u64` is the top twelve bits of its placement fields' hash, and under a spread of
  more than one of that hash and its bucket, the order encoding's hash's low bits, over the low 52 bits of its whole
  key's hash (`shoal::shared::order::ordered_identity`). Every partition of one placement value is in one tablet, or
  in the spread's few, and a get, an insert or a delete still routes by one key. Two keys of a tablet may share it, so
  since [Resolved #441](../appendix/resolved/key-named-beside-its-identity.md) every query names its key's order encoding beside it
  (~~`ShoalUnsortedTable::KeyNames`~~ `KeyEncodings`, written by `KeyNaming`, which every table implements since
  [Resolved #453](../appendix/resolved/key-named-for-every-table.md)), and a node holds the partition's row to that name. The same derived code computes it on
  a client and a node, from a row and from its key's values.
- **An entry.** `ShoalUnsortedTable::order_entry` writes a row's encoding, its tablet's two bytes then its placement
  fields' and its order fields' `OrderedKey` encodings, and its cover, its covered fields' `CoverValue` bytes;
  `order_entry_archived` writes the same bytes from the row where it lies archived, for an index rebuilt from archives.
  An encoding past 1,024 bytes or a cover past 255 is refused by name (`OrderEntryError`).
- **`OrderedKey` and `CoverValue`** (`shoal-proto/src/shared/traits/{ordered_key,cover}.rs`). An order type encodes,
  encodes where it lies archived, and decodes: the integers, `bool`, `char`, `String`, `Vec<u8>`, fixed byte arrays,
  `Uuid` and `Option` of one. A covered type does the same in a fixed form, floats among them. `check_ordered_key`
  holds a schema's own order type to the promise.
- **The generated types.** `{Row}Placement`, `{Row}Order` and `{Row}Entry`, and `OrderedTable` on the row: its
  spread, a placement's hash, its tablets (each once), the placement's and an order value's encodings, and an entry
  read back from its encoding and cover.
- **The scan.** `ReadingScan::under(placement).from(order).to(order).limit(n)` is an `OrderedScan` handing out
  entries, `.rows()` one handing out rows; its `tablets()` and `bounds(tablet)` are what a page reads between
  (`shoal-proto/src/shared/queries/ordered.rs`). F166 and F167 serve and drive it.
- **The fingerprint.** A declared field's roles take role bits 4 (place), 5 (order), 6 (descending) and 7 (cover),
  and the spread is mixed in after every field, only where an order is declared, and after it since Resolved #441
  `DECLARED_LAYOUT_VERSION`, the version of a declared table's queries' and intents' bytes.

## Design choices

- **Each rule refused by name with its span**, by one pure function (`shoal-derive/src/order.rs::judge`) unit tested
  without a compiler: a placement field that does not lead or none, a partition field that neither places nor orders,
  no order field, a spread missing, not a power of two or past 4,096, a cover on a partition field, an update of a
  placement or order field, a sorted table. The error is emitted beside the rest of the derive, as if no order were
  declared, so it is the one error a build reports. An ephemeral table holding a declared row fails `#[db]`'s const
  assertion by name, since only the schema knows a table's storage.
- **`order` written on every order field**, rather than inferred for every partition field that does not place. A
  table that adds a partition field later has to say what it does.
- **The placement hashed as a partition key hashes it**, with the bucket hashed after it under a spread, so a
  placement value's tablets are computed from its struct exactly as a row's are.
- **A spread's bucket from the order fields' encoding** (`spread_bucket`, gxhash under a seed of its own), the
  encoding written into a buffer the thread keeps (`with_scratch`), so a key's identity allocates nothing once warm.
- **An encoding begins with its tablet's two bytes**, big-endian, so one tablet's entries lie together in a shard's
  index, and one placement value's together after them.
- **`OrderedKey` decodes**, so a client hands an entry's placement and order fields out from its encoding alone, and
  an entry need not carry them twice.
- **A cover is its fields' bytes in a fixed form** (`CoverValue`), written from a row or its archived form into a kept
  buffer, read back by the client field by field with every length held to the bytes left.
- **`desc` inverts every byte of a field's encoding**, which reverses its order and keeps every encoding prefix free;
  `OrderedReader::set_desc` reads it back.

## Alternatives rejected

- **A cover as the rkyv archive of a generated `{Row}Cover`**, as the plan first had it. Serializing one clones every
  heap field of the row and allocates its archive at each apply, and the client must copy each cover into an aligned
  buffer before it can read it. A fixed form written field by field allocates nothing and needs no alignment.
- **Floats as order fields.** A NaN orders as no value does and `-0.0` equals `0.0` with other bits; X21's spike
  encoded them, and `SortKey` already leaves them out. They may be covered.
- **The placement's encoding hashed for its tablet**, rather than its fields' `Hash`. It would make a key's identity
  an encoding's work on every insert, where a hash is what a partition key already pays.
- **`order` inferred for every partition field that does not place.** Shorter, and silent about a field added later.
- **`spike_order` on `PartitionKeySupport`**, as X21's spike had it. A row's entry belongs with the table kind that
  keeps it, and a projection or a sorted row has none.
- **A panic for each refusal**, as the row derives' older checks are. It names no span and cascades.

## Limitations

- **Persistent unsorted tables alone** (decided 2026-11-22). A sorted table's last row is not known at apply, and an
  ephemeral table's index would never be committed ([todos](../appendix/todos.md#m27-the-rest-of-the-order-index)).
- **Bounds name every order field.** A scan bounded by a prefix of a composite order, the first of two fields, is not
  expressible yet.
- **A projection of a declared table hashes its whole key**, as every projection's `PartitionKeySupport` does. Nothing
  reads a projection's identity today; one that did would disagree with its table's.
- **Nothing keeps the index**: F164 wires the entries to a table's apply, its compactions and its refusals.

## Invariants to uphold

- **A client and a node compute a declared identity with the same derived code**, from a row and from its key's
  values alike; every undeclared table's hash is unchanged (`partition_keys_hash_to_frozen_values`).
- **A key's name is the bytes `order_key` writes for its row**, from its values on a client and its row on a node, and
  `DECLARED_LAYOUT_VERSION` moves with any change to what a declared table's queries or intents archive as
  ([Resolved #441](../appendix/resolved/key-named-beside-its-identity.md)).
- **An encoding compares as its values do, is prefix free, and decodes to its value**, for every type the derive
  encodes, ascending and descending (`every_encoding_compares_as_its_values_do`).
- **A row's entry live and archived are the same bytes**, so an index rebuilt from archives agrees with one kept at
  apply.
- **A declared order's role bits and spread move no undeclared table's fingerprint** (`schema_ids_are_frozen`).
- **An encoding is at most `MAX_ORDER_KEY` bytes and a cover `MAX_ORDER_COVER`**, the index's bounds, and a
  scan cursor's position fits the first.

## Performance

A declared identity hashes its placement fields once more than an undeclared one does, and under a spread encodes its
order fields into a kept buffer and hashes them. ~~Nothing here is on a node's path until F164;~~ Its cost is measured
with the index at apply ([F164](order-index-at-apply.md)), on a node's path since.

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `every_encoding_compares_as_its_values_do` (`ordered_key.rs`) | An encoding orders other than its values, is a prefix of another, or decodes to another value, for some type ascending or descending |
| `an_encoding_no_value_writes_is_refused` (`ordered_key.rs`) | A short, unterminated or badly escaped encoding is read as a value |
| `every_covered_type_round_trips_live_and_archived`, `a_cover_no_value_writes_is_refused` (`cover.rs`) | A cover differs archived, does not read back, or a length past its bytes is read |
| `an_identity_is_its_placements_tablet_over_its_whole_keys_bits`, `a_spreads_bucket_is_below_its_spread`, `a_prefixs_end_is_past_every_encoding_it_begins` (`order.rs`) | The identity's bits, a bucket or a prefix's bound are wrong |
| `a_declaration_without_a_spread_is_refused` (`shoal-derive/src/order.rs`) | A declaration naming no spread, or breaking any other rule, is kept |
| `a_declaration_keeps_its_fields_by_role` (`shoal-derive/src/order.rs`) | A kept declaration loses a field's role or its fingerprint bits |
| `a_declared_identity_places_a_value_in_its_tablets` (`shoal/tests/declared_order.rs`) | A placement value's partitions leave its tablets, a row and its key disagree, the identity moves from its frozen values |
| `an_entry_reads_back_as_its_rows_fields` (`declared_order.rs`) | An entry does not read back, differs archived, orders wrong descending, or keeps a cover past its bound |
| `an_ordered_scans_bounds_cover_its_placements_entries` (`declared_order.rs`) | A page's bounds miss a day of its placement or take another placement's |
| `a_client_compiles_a_declared_order_and_its_scan` (`shoal-client-check`) | The client half names an engine for a declared table, or its tablets and bounds disagree |
| `compile_fail` doctests of `shoal-client-check` | A schema naming no spread, or a declared row in an ephemeral table, compiles |

## Related

- [W8](../future-work/scans/declared-order.md), the design, and [its plan](../future-work/scans/declared-order.md#as-planned-at-m27s-start-2026-11-22).
- [F162](order-index-storage.md), the index the entries are kept in.
- [Derive macros](../api/derive-macros.md#a-declared-order), the attributes as a schema writes them.
