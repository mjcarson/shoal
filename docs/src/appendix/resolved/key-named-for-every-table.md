# 453. A key whose whole hash another key's has shared its partition, and its insert replaced it

## Symptom

A table that declares no order identifies a partition by its whole key's 64-bit gxhash
(`shoal-derive/src/traits/partition_key.rs`), so two keys of one hash share a partition, and nothing refused either:

- **An unsorted table** replaced the first key's row with the second's on the second's insert. Every get, exists,
  update and delete of either key then reached whichever was written last: the first key's get answered the second
  key's row, and the second key's delete removed it.
- **A sorted table** kept both keys' rows in the one partition, apart only by their sort keys. A get of either key
  answered both keys' rows, an insert at a sort key the other key held replaced its row, and a delete or an update of
  one key at the other's sort key changed the other's row.
- **The client's key steps** (`Shoal::step_keys`, [F149](../../features/key-steps.md)) asked each identity once a
  step, so of two colliding keys in one step the second was never asked and was handed the first's rows.

A table of a billion partitions holds such a pair about one time in thirty-seven (n²/2⁶⁵). A declared table, whose
identity keeps only 52 bits of its key's hash, refused a colliding insert since
[F164](../../features/order-index-at-apply.md) and held every other query to its key since
[Resolved #441](key-named-beside-its-identity.md); this was the same defect at the full hash, on every other table.

## Cause

No query of a table that declares no order named its key beside its identity. The client's builders hashed the key's
values to a `u64` and dropped them (`UnsortedGet { partition_keys: Vec<u64>, names: () }`,
`SortedQuery::Delete { key, sort_key }`), and an insert carried its row, whose key nothing compared with the stored
row's: `judge_insert` judged only a declared table, since only a declared table kept an order index to judge by.
`ShoalUnsortedTable::KeyNames` was `()` for every other table, so `MaybeLoaded::is_named` returned true without
looking, and a sorted table had no names at all.

## Evidence

**Reproduced before the fix** (2c3670b6 with the tests of 44a486ae), on a standalone node, with a real colliding
pair: `collide/bd843ea20b2fed14` and `collide/5af34fbc2ce85aaa`, whose `String` keys gxhash to one 64-bit identity,
found by a Pollard-rho search in 25 seconds of thirty of europa's threads (`a_search_for_two_colliding_names`, the
search `colliding-64-bit-keys-by-rho` records). Each row drives the second name through every query, resident, after
the first's partition is evicted and archived, and after a restart:

```text
---- an_undeclared_colliding_key_reaches_no_other_keys_row stdout ----
the second name reached the first name's label:
the second name's insert was applied
a get of the second name answered [Label { name: "collide/5af34fbc2ce85aaa", note: "second" }]
a get of ["collide/bd843ea20b2fed14", "collide/5af34fbc2ce85aaa"] answered [Label { name: "collide/5af34fbc2ce85aaa", note: "second" }]
an exists of the second name answered true
an update of the second name was applied
a delete of the second name was applied
the first name reads back as []
archived: the second name's insert was applied
…

---- a_sorted_partition_is_its_first_keys stdout ----
the second name reached the first name's marks:
the second name's insert at 3 was applied
the second name's insert at 1 was applied
a get of the second name answered [Mark { name: "collide/5af34fbc2ce85aaa", at: 1, note: "second" }, Mark { name: "collide/bd843ea20b2fed14", at: 2, note: "two" }, Mark { name: "collide/5af34fbc2ce85aaa", at: 3, note: "second" }]
an exists of the second name answered true
an update of the second name at 1 was applied
a delete of the second name at 1 was applied
the first name reads back as [Mark { name: "collide/bd843ea20b2fed14", at: 2, note: "two" }, Mark { name: "collide/5af34fbc2ce85aaa", at: 3, note: "second" }]
…

---- step_keys_hands_a_colliding_key_only_its_own_rows stdout ----
assertion `left == right` failed: a key was handed another key's rows
  left: [("collide/bd843ea20b2fed14", ["collide/bd843ea20b2fed14"]), ("collide/5af34fbc2ce85aaa", ["collide/bd843ea20b2fed14"]), …]
 right: [("collide/bd843ea20b2fed14", ["collide/bd843ea20b2fed14"]), ("collide/5af34fbc2ce85aaa", []), …]
```

The second name's insert at time 1 replaced the first name's mark there, so the first name's own get no longer found
it; every line repeated archived and after a restart.

## The fix

**Every table's query names its key beside its identity, and every read and write holds the partition's live row to
that name; a sorted partition is its first key's.** Decided with the user (2026-12-08): the intents a node logs keep
their bytes, a key is named by its fields' `OrderedKey` encodings, and a sorted partition holds one key's rows.

- **The names** ([`shared/key_names.rs`](../../../../shoal-proto/src/shared/key_names.rs)):
  - Every table implements `KeyNaming`, which writes a key's name from its values (`encode_key`), from its row
    (`key_name`) and from its row where it lies archived (`key_name_archived`). A declared table writes its order
    encoding, as since item 441; every other table writes each partition field's `OrderedKey` encoding in declaration
    order (`shoal-derive/src/traits/key_naming.rs`). Both are exact.
  - Every query struct but an insert carries `names: KeyEncodings` for every table: `UnsortedGet`, `UnsortedExists`,
    `UnsortedQuery::Delete`, `UnsortedUpdate`, `UnsortedWrite::Delete`, and their sorted twins `SortedGet`,
    `SortedExists`, `SortedQuery::Delete`, `SortedUpdate` and `SortedWrite::Delete`. Every builder names its keys:
    typed, conditional, SHQL's get and the buckets' generated tables through them.
  - `names_error` refuses names that do not cover a query's keys `InvalidRequest`, on every table. Only a declared
    table's write names are held to `MAX_ORDER_KEY`, so no long key of any other table is newly refused.
  - Every partition field must be an `OrderedKey`: a type that is not is refused at its field by a message naming
    item 453. `shoal::time`'s four types are, as their parts.
- **Reads** hold the partition's live row to the names: `MaybeLoaded::is_named` for an unsorted partition, and a sorted
  partition's by its first live row, read where it lies (`live_key_name`); a sorted partition holding no live row is
  named by any key. A get answers nothing for another key's partition and an exists answers false, through every path
  that reads one, the in-place and the parked included.
- **Writes** on a standalone node are judged before anything is logged:
  - An insert is judged against its partition's resident live row's key; where none is resident and the archive map
    may hold the partition, it is parked for a read first (`judge_named_insert`, `persistent/order.rs`). A sorted
    insert reads an evicted partition back once a cycle of eviction, where it used to overlay it blind.
  - A delete, an update or a conditional write of another key's resident partition is refused `KeyCollision`, a
    conditional one before its condition; one of a partition not resident is judged when it replays over its read.
  - A standalone node logs the plain intent it decided on, whose bytes are what they were.
- **Intents keep their bytes.** Every intent form a node logged before this keeps its bytes, held by
  `queries_and_intents_archive_to_frozen_bytes` (26 values frozen before the fix): their payloads moved to
  intent-only structs with the query structs' old fields (`UnsortedUpdateIntent`, `UnsortedConditionalIntent`,
  `SortedUpdateIntent`, ...). A cluster logs a key's name only in the appended, boxed `Named` intent of either table,
  once it has activated wire 26 (`KEY_NAMED_WIRE_VERSION`); `IntentForm::at` picks the form where a write is proposed,
  and apply judges by the form an entry was logged in, never by what the cluster activated since, so every copy
  judges alike. A refused write is kept out of every archive by the exclusion item 441 relied on. A compaction, a
  replay and a recovery fold a named intent as its plain twin, a sorted blind fragment keeps a named insert or delete
  blind, and a bucket's stripe commits read a named insert (`intent_row`).
- **The wire.** `CLIENT_WIRE_VERSION` went from 5 to 6, since every query's bytes moved, so a client and a server of
  either side refuse each other by name. `PROTOCOL_VERSION` went to 26. `SCHEMA_ID`, every lineage and every table's
  fingerprint are unmoved, so a committed schema, a backup, a snapshot and reef's pinned fingerprints judge as before.
  A forward carries a client's whole bundle, so it crosses only between nodes whose data lane grants the optional peer
  capability `CAP_NAMED_BUNDLES_V1` (bit 9): a node fails by name each share it would send to a peer up without it,
  and refuses one that comes up such a lane. A link that is down queues as before; a build before this reads a queued
  bundle as its own query, its trailing names unread.
- **The client's key steps** end a step before the first key whose identity the step already asks for under another
  key's name, and carry that key to start the next step (`cut_step`); the same key named again still shares its
  partition.
- **Counted.** Each refusal of a table that declares no order counts in the shard's `key_collisions`, which a node's
  stats sum, and a WARN names the table and the identity at every power of two; a declared table's still count in
  its order index's `collisions`.

### What it costs

**On the lab** (titan, Zen1, governor `performance`, 2026-12-08): the tree before (`44a486ae`) against the fix
(`fb0da259`), each `shoal-workload` built with znver1 and one codegen unit, a standalone node of two shards on cpus 2 and
4, its client on 6 and 7, `/opt/shoal` wiped before every run; four rounds a side, alternating which side runs first
(`shoal-spike-scan/results/i453/`). Medians over the rounds `[least, greatest]`:

| Arm | Figure | Before (a) | After (b) | Change | Disjoint |
| --- | --- | ---: | ---: | ---: | --- |
| `macro/fanout/evicted/64` | wall ms | 118.3 [116.6, 118.8] | 127.8 [127.1, 129.0] | +8.1% | yes |
| `macro/fanout/evicted/64` | get p50 µs | 665.0 [646.4, 669.7] | 774.5 [759.3, 788.7] | +16.5% | yes |
| `macro/fanout/evicted/64` | get p99 µs | 10,783.8 [10,639.8, 11,161.3] | 11,321.1 [11,025.4, 12,119.0] | +5.0% | no |
| `macro/get_archived` | wall ms | 1,610.1 [1,584.4, 1,699.3] | 1,691.8 [1,616.4, 1,781.4] | +5.1% | no |
| `macro/get_archived` | get p50 µs | 521.2 [514.5, 550.2] | 544.7 [521.8, 565.9] | +4.5% | no |
| `macro/get_archived` | get p99 µs | 1,003.4 [964.1, 1,072.9] | 1,060.4 [992.3, 1,202.3] | +5.7% | no |
| `macro/get_resident` | wall ms | 801.3 [786.3, 824.8] | 872.7 [830.9, 911.1] | +8.9% | yes |
| `macro/get_resident` | get p50 µs | 238.6 [236.9, 261.0] | 270.7 [239.3, 284.6] | +13.5% | no |
| `macro/get_resident` | get p99 µs | 448.2 [426.3, 550.6] | 520.7 [474.4, 654.2] | +16.2% | no |
| `macro/grid/sorted/r50/1024` | wall ms | 2,588.9 [2,533.2, 2,646.6] | 2,603.8 [2,569.0, 2,647.7] | +0.6% | no |
| `macro/grid/sorted/r50/1024` | read p50 µs | 518.8 [503.9, 543.8] | 512.4 [471.4, 522.6] | -1.2% | no |
| `macro/grid/sorted/r50/1024` | read p99 µs | 2,555.9 [2,356.4, 3,673.0] | 3,016.6 [2,366.4, 3,822.1] | +18.0% | no |
| `macro/grid/sorted/r50/1024` | write p50 µs | 7,195.2 [7,036.7, 7,312.8] | 7,212.8 [7,104.9, 7,415.3] | +0.2% | no |
| `macro/grid/sorted/r50/1024` | write p99 µs | 15,051.0 [14,110.8, 15,865.7] | 15,637.6 [15,152.0, 16,341.1] | +3.9% | no |
| `macro/grid/unsorted/r50/1024` | wall ms | 2,339.0 [2,302.2, 2,366.5] | 2,344.3 [2,310.8, 2,363.1] | +0.2% | no |
| `macro/grid/unsorted/r50/1024` | read p50 µs | 170.4 [166.8, 174.6] | 171.1 [163.3, 175.0] | +0.4% | no |
| `macro/grid/unsorted/r50/1024` | read p99 µs | 389.2 [360.2, 394.0] | 378.2 [357.7, 408.4] | -2.8% | no |
| `macro/grid/unsorted/r50/1024` | write p50 µs | 6,920.7 [6,636.8, 6,974.9] | 6,891.6 [6,803.3, 6,983.7] | -0.4% | no |
| `macro/grid/unsorted/r50/1024` | write p99 µs | 14,615.0 [14,417.9, 15,208.1] | 14,357.8 [12,919.6, 16,155.4] | -1.8% | no |
| `macro/insert_unsorted` | wall ms | 8,807.9 [7,675.2, 9,503.2] | 7,930.0 [6,365.8, 8,554.4] | -10.0% | no |
| `macro/insert_unsorted` | insert p50 µs | 164,411.0 [121,689.0, 200,181.8] | 128,824.5 [97,887.1, 143,375.2] | -21.6% | no |
| `macro/insert_unsorted` | insert p99 µs | 586,127.9 [517,990.9, 788,295.5] | 576,317.5 [408,163.1, 651,536.7] | -1.7% | no |

- **A get pays for its names**: a resident get's run 8.9% longer and a get of 64 evicted keys' 8.1%, both disjoint, about
  1.5 µs a get of one key and 0.3 µs a key of 64; an archived get's 5% is within its ranges. Unattributed, filed as
  [O217](../optimizations.md#o217-a-get-pays-about-15-µs-on-a-zen1-host-for-its-keys-names).
- **A get of many evicted keys paid for its names over again** (found 2026-12-22 by
  [O226](../optimizations.md#o226-a-get-of-archived-partitions-loads-22-times-slower-in-a-debug-build-than-at-resolved-338-about-15-in-release)): a table parked each partition under the get's names narrowed to its
  identity by reading every name, so a get of n evicted keys read n² names, 1.2 µs a partition at 1,000 in release on
  europa and 40 µs in debug. A narrowing now searches. What is left, about 0.3 µs a key there, is the names' own cost.
- **Writes moved nothing**: the grids' reads and writes and the inserts, an insert's probe of the archive map among
  them, are within their ranges. No arm inserts into an evicted partition, so the read that asks (O216) is not measured.

## Alternatives rejected

- **Moving every intent's bytes in place**, as the item's fix direction read. reef's central store on europa is a
  standalone node of fourteen sorted tables with live intent logs, and a table whose intent fails validation refuses
  to open (`scan_keys` propagates the error, so item 441's page was wrong to call such a log torn); every store would
  have had to be folded by its old build first, and every cluster bootstrapped again. The user chose frozen intents.
- **A second 64-bit hash of an independent seed** as the name: eight bytes a key whatever its length, but wrong once in
  2⁶⁴ for a pair that already collides, and an archived row has no hash of its key, so it would be computed from the
  same encoding anyway.
- **A row held to its key one row at a time on a sorted table**, two colliding keys' rows sharing a partition: no
  insert would read the disk, but an insert at the other key's sort key, its row not resident, would still replace it
  silently. The user chose one key a partition.
- **A recursive `Named { names, intent: Box<Self> }`**: rkyv 0.8 needs hand-written bounds on every derive of it, and
  it admits a named intent inside a named intent, which every apply, fold and replay would have to refuse.
- **Forwards gated on the link's negotiated wire version**: a cluster pinned below 26 through a rolling upgrade, or a
  fixture row that pins its links, would forward nothing at all. The capability bit refuses exactly the builds that
  cannot read each other's bundles.
- **Item 441's names kept in the trait's `KeyNames` for every table**: the plain intents embed it, so any table whose
  names became nonzero in size would have moved its intents' bytes.

## Invariants to uphold

- **Every intent form logged before item 453 archives to the bytes it did**; `queries_and_intents_archive_to_frozen_bytes`
  fails otherwise. A new field in a plain intent's payload moves them.
- **Apply judges by the form an entry was logged in**: a plain intent of a table that declares no order is applied
  unjudged, a named one judged, a declared table's always judged.
- **A cluster proposes a named intent only once wire 26 is activated**, and a standalone node logs only plain intents.
- **A name is the bytes `KeyNaming::key_name` writes for the key's row**, written alike from values, a row and an
  archived row; every partition field is an `OrderedKey`.
- **A sorted partition is its first key's**, so its first live row speaks for every live row of it; nothing judges a
  name by a record's `check_disk` flag.
- **A mismatched write is a refusal, never "not found"**, so its frame is excluded from compaction.
- **A forward crosses only between nodes that grant `CAP_NAMED_BUNDLES_V1`.**
- **`CLIENT_WIRE_VERSION` and the frozen query values move together**, and `SCHEMA_ID` and every table fingerprint do
  not move with it.

## Still open

- **A cluster below wire 26 applies a write of a table that declares no order unjudged**, as a build before this did,
  while its reads are already held to their names: a colliding insert there still replaces the other key's row on
  every copy alike. `ACTIVATE 26` ends it.
- **A partition two keys already share**, written before this fix or below wire 26, answers the key its first live row
  names alone, and a write of the other key to it is refused.
- **An insert into an evicted partition reads it back whole**, once a cycle of eviction, to judge one key: a sorted
  partition's every piece, where a first live row alone would do. Filed as
  [O216](../optimizations.md#o216-an-insert-into-an-evicted-partition-reads-it-back-whole-to-judge-one-key).
- **A get naming both keys of a colliding pair** answers the stored key's row at the first position its identity was
  named in, as for a declared table (item 441).
- **Two colliding inserts in flight at once on a standalone node** are each judged before the other lands, F164's
  window, on every table now.
- **A get pays for its names**, about 1.5 µs a get on a Zen1 host, below; filed as
  [O217](../optimizations.md#o217-a-get-pays-about-15-µs-on-a-zen1-host-for-its-keys-names). Its n² part, a parked
  partition's narrowing reading every name of its get, was taken back by
  [O226](../optimizations.md#o226-a-get-of-archived-partitions-loads-22-times-slower-in-a-debug-build-than-at-resolved-338-about-15-in-release).

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `an_undeclared_colliding_key_reaches_no_other_keys_row` (`shoal/tests/key_collisions.rs`) | The second key of a colliding pair is inserted over the first's row, or its get, exists, update, delete or a conditional write reaches the first key's row, resident, archived or after a restart, or a get of both keys answers anything but the stored row |
| `a_sorted_partition_is_its_first_keys` (`key_collisions.rs`) | The second key's insert joins the first's partition, resident or read back from disk, or its get, exists, update, delete or a conditional write reaches the first key's marks; or once the first key's marks are gone the second may not take the identity |
| `step_keys_hands_a_colliding_key_only_its_own_rows` (`key_collisions.rs`) | The key steps hand the second key the first's rows, of either table |
| `a_colliding_key_starts_a_step_of_its_own` (`shoal-client/src/client/steps.rs`) | A step asks one identity under two keys' names, or hands a key back out of the caller's order |
| `queries_and_intents_archive_to_frozen_bytes` (`shoal-core/src/server/tables/partitions.rs`) | A plain or bounded intent of either table archives to other bytes than before the fix, a query moves without `CLIENT_WIRE_VERSION`, or a named intent moves |
| `a_plain_intents_names_are_its_tables_own` (`shoal-proto/src/shared/key_names.rs`) | An undeclared table's plain intent carries names, or a declared table's loses them |
| `undeclared_keys_are_named_as_their_rows_encode_them` (`key_collisions.rs`) | A key's name differs from its row's or its archived row's, for a string, a composite with an `Option` or a time, names two colliding keys alike, or a builder's query (typed, conditional or SHQL's get, of either table) does not name its keys |
| `an_undeclared_tables_copies_refuse_a_colliding_key_at_apply` (`shoal/tests/cluster_fixture.rs`) | On a cluster past wire 26 a copy applies a colliding key's insert, update, delete or conditional write of either table, a read at `One` or `Quorum` answers the other key's rows, or a copy restarted replays a refused frame |
| `below_wire_26_writes_log_plain_and_reads_hold_to_names` (`cluster_fixture.rs`) | A cluster below 26 proposes a named intent (an older copy could not read it), or its reads are not held to their keys' names, or past 26 a colliding insert is applied |
| `a_forward_crosses_only_between_named_builds` (`cluster_fixture.rs`) | A share of a bundle is forwarded to a node whose lane does not grant `CAP_NAMED_BUNDLES_V1`, or applied there, or a share for a node that grants it is refused |
| `every_time_type_is_an_ordered_key_as_its_parts` (`shoal-proto/src/shared/time/types.rs`) | A `shoal::time` type's encoding orders otherwise than it does, is written otherwise from its archive, or does not read back |
| `a_named_inserts_row_is_read_as_a_plain_ones` (`shoal-core/src/server/tables/partitions.rs`) | A bucket's stripe commit logged as a named insert, plain or conditional, is read as carrying no row, so F88's missed records stop past wire 26 |
| `schema_ids_are_frozen`, `a_declared_tables_fingerprint_is_frozen_at_its_layout_version` (`shoal/tests/fingerprint.rs`), `the_client_halfs_ids_are_frozen` (`shoal-client-check/tests/client_half.rs`) | A schema id or a table's fingerprint moves, or `SCHEMA_FINGERPRINT` does not move with `CLIENT_WIRE_VERSION` |

`tablet_walk.rs`'s three rows of new rows held over an archive not yet read (item 241's layout) arm
`faults::blind_sorted_inserts` for their table: a standalone insert into an evicted sorted partition reads it first
since this fix, which made the layout they need no more, and a cluster below wire 26 still makes it.

## Related

- [Resolved #441](key-named-beside-its-identity.md), the same defect on a declared table, whose names this extends to
  every table; [F164](../../features/order-index-at-apply.md), a declared table's insert judged by its index.
- [F149](../../features/key-steps.md), the key steps; [F48](../../features/rolling-compatibility.md), the wire and its
  activation.
- [Resolved #378](update-row-bound.md), whose bounded intents a named update carries too.
