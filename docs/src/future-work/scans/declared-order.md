# W8. Ordered scans: placement fields, order fields and spread

## Context

[W2](ordering.md) found that a full scan needs no order from the user, and that three questions need
one: a range of keys, key order, and every partition under a prefix of a key of several fields. The
user asked whether a schema could say how a scan should step over its partitions, and on 2026-10-25
chose that as the mechanism to schedule: **an order declared in the schema** ([R22](overview.md#what-is-being-asked-for)).
This page is that declaration, the index that keeps the order, what it costs, and the mechanism it
was chosen over.

## What exists today

- **A partition's identity is a hash of its whole key**, the `u64` every map, index and archive
  record is keyed by (`shoal-derive/src/traits/partition_key.rs:75-99`), and two keys with one hash
  silently share a partition (`architecture/partitioning.md:43-46`).
- **A sorted partition orders its rows by a sort key** that must be `Ord`, its archived form too, and
  ~~only `String` can be one today ([todos](../../appendix/todos.md))~~ since 2026-11-05 any type
  whose archived form orders as it does can be, an integer or a time among them
  ([Resolved #42, #207](../../appendix/resolved/sort-keys-of-any-type.md), [F131](../../features/time-types.md)). A range of a partition's rows is
  read with a cursor, but **a cold partition is read whole** whatever the range
  ([F1](../../features/sort-key-ranges.md)).
- **A conditional write to a sorted partition never joins a fragment**: a fragment is written without
  reading its base, which a condition cannot be judged without, so the base is read and written whole
  ([F68](../../features/conditional-writes.md), [F61](../../features/fragmented-partitions.md)).
- **Eviction is a partition at a time**, the unit of residency and of the eviction order
  ([Memory and Eviction](../../tables/memory-and-eviction.md)).
- **The archive map's index is an LSM of runs keyed by the `u64`**, with a delta in memory, a page
  directory and a filter a run, and a page cache; at 23.7 million partitions a node its maps took 62 to
  63 MiB ([F76](../../features/paged-archive-map.md)).
- **A field's roles are part of the schema's fingerprint.** The fingerprint folds each field's role
  bits (`shoal-derive/src/traits/fingerprint.rs:63-75`), so a new role changes the lineage from that
  field on, and since [F93](../../features/operations-and-the-real-cluster.md) only a change that
  appends tables or buckets is rolling.

## The design

### The declaration

A table names its **placement fields** and its **order fields** among its partition fields:

```rust
/// One sensor's reading for one day, kept in day order under its sensor
#[derive(ShoalUnsortedTable, serde::Deserialize)]
#[shoal_table(db = "Telemetry")]
pub struct Reading {
    /// The sensor, whose hash places the partition, so every day of one sensor is in one tablet
    #[shoal(partition, place)]
    pub sensor: u64,
    /// The day, which orders a sensor's partitions in its tablet
    #[shoal(partition, order)]
    pub day: u32,
    /// What the sensor read that day
    pub value: f64,
}
```

The rules:

- **Placement fields lead.** They are the first partition fields in declaration order, at least one.
- **Every other partition field orders**, in declaration order, each ascending unless it says
  `order = desc`, at least one.
- **`spread = N`** on the table, a power of two, scatters one placement value's partitions over N
  tablets ([below](#spread)). ~~Without it, N is one.~~ **A declaration that names no spread is refused by name**
  ([Q40](contract.md#q40-how-a-declared-order-is-kept-2026-11-19), 2026-11-19, by [X21](declared-order-priced.md)):
  `spread = 1` is a choice a schema may name, and the spread that evens a load depends on the cluster's size, so no
  default fits every one.
- **An order field's type implements `OrderedKey`.** The derive implements it for the integers,
  `bool`, `String`, `Uuid`, `u128` and fixed byte arrays; a schema implements it for a type of its own.

A table without a `place` field is placed by its whole key, exactly as today, and has no index.

### How a user tells Shoal how to step

The order is the bytes `OrderedKey` writes:

```rust
/// A type whose values a declared order can sort partitions by
pub trait OrderedKey {
    /// Append this value's ordered encoding: bytes that compare, byte by byte, as the values do
    ///
    /// # Arguments
    ///
    /// * `out` - The buffer to append the encoding to
    fn encode_ordered(&self, out: &mut Vec<u8>);
}
```

The derive's encodings are the ones ordered stores use ([W3](prior-art.md#other-stores)): an unsigned
integer big-endian; a signed one big-endian with its sign bit flipped; a string's bytes with each zero
byte escaped and a terminator after them, so a string sorts before every longer string it begins;
`desc` every byte inverted; the fields concatenated in order. **This is the answer to "the user could
specify how the scan should step over partitions"**: a schema that wants its partitions in some other
order, a time by its bucket then its offset, a name case-folded, a composite of its own, writes the
bytes that sort that way, and Shoal steps through them in byte order without knowing what they mean.
Every encoding is held by a property test that the bytes compare as the values do.

### Where a partition lives

- **Its tablet is the placement fields' hash.** The placement fields are hashed as a partition key is
  today, and the top twelve bits of that hash choose the tablet. Every partition of one placement
  value is in one tablet, on one group.
- **Its identity is still its whole key.** The partition's `u64` is the placement tablet's twelve bits
  above the low fifty-two bits of the whole key's hash. The client computes it with the same derived
  code as the server, so a get, an insert or a delete routes as it does today, by one key. Two keys of a
  tablet may share it, so each query names its key's encoding beside it as well
  ([Resolved #441](../../appendix/resolved/key-named-beside-its-identity.md)).

```mermaid
flowchart LR
    fields["sensor = 7, day = 300"]
    place["hash of the placement fields<br>sensor = 7"]
    tab["its top 12 bits:<br>the tablet"]
    whole["hash of the whole key"]
    id["the partition's u64:<br>the tablet's 12 bits, then<br>52 bits of the whole hash"]
    enc["the order encoding:<br>place bytes, then day's<br>big-endian bytes"]
    index["the tablet's order index:<br>encoding to u64, in byte order"]
    fields --> place --> tab --> id
    fields --> whole --> id
    fields --> enc --> index
    id --> index
```

### The order index

**Each tablet of a table with a declared order keeps an index from a partition's encoding to its
`u64`**, optionally covering fields a schema names (`#[shoal(order, cover)]` on a field) so an ordered
page that asks for those fields only is answered from the index alone. Since Q40
([the record](contract.md#q40-how-a-declared-order-is-kept-2026-11-19)) that is an ordered scan's default.

- **Maintained at apply, in the same group.** A command that makes a partition adds its entry, and
  one that removes the partition's last row removes it, in the same apply as the row, on every copy.
  The index is never behind its rows on any copy, because it is changed by the same entry of the same
  log ([C5](../../distributed/replication.md)). **Built 2026-11-22** as [F164](../../features/order-index-at-apply.md),
  on a standalone node and every copy of a cluster's.
- **Kept as the archive map is.** A delta in memory, runs on disk keyed by bytes rather than by a
  `u64`, flushed in the same compaction step that commits the archive map, so at every checkpoint the
  index and the archives agree. ~~It reuses the paged index's runs and page cache
  ([F76](../../features/paged-archive-map.md)) with a key of bytes.~~ Its runs and their page cache are its own since
  [F162](../../features/order-index-storage.md): F76's paged index is `u64` throughout. **Redesigned first**, by Q40: X21's spike of
  this missed [W12](performance.md#the-budgets)'s declared-order line, its merges parsing a run's pages into owned
  entries sixteen at a poll and rewriting each entry three to six times in 40 s, so M27's first step is a merge that
  walks a page's bytes in place and yields after each page, fewer rewrites of an entry, and a delta whose entry is not
  two allocations, held to that line on X21's legs before the rest of M27 is built. **Done 2026-11-21** as
  [F162](../../features/order-index-storage.md). Its pages are slotted pages of bytes walked in place, its runs are
  merged by tiering in steps of 20 µs, and its delta is a B+ tree whose nodes are pooled. Judged on X21's legs
  ([the record](m27-index-lab.md)), it held the line on the index's part. The one miss was the step clause on europa's
  `insert100`, by 10 µs
  ([O196](../../appendix/optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)). O196, applied the same day, held that arm and missed europa's `insert256` by 12 µs, on stalls of
  about 100 µs inside a unit ([the record](m27-index-lab.md#o196-on-the-lab)). Those are europa's memory's, met more
  often by a control that reads memory, against which the clause holds
  ([Resolved #434](../../appendix/resolved/memory-wide-stalls.md)).
- **Carried wherever a tablet's data goes.** A snapshot's install, a backup's restore, a move and a
  rehome carry the index's runs or build them again from the rows they install; a scrub's light pass
  checks that every live partition of a tablet has one entry and every entry one partition. **Built
  2026-11-22** as [F165](../../features/order-index-carried.md): no run is carried. An install, a drop
  and a start make a tablet's entries again from its archives (a *reconcile*), a rehome removes every
  index for its start to make again, and a scrub's check counts a mismatch and marks its tablets for
  the copy's next start.
- **Collisions are found.** Within a tablet the partition's identity has fifty-two bits of the whole
  key's hash, so two keys collide in one tablet near 2<sup>26</sup> partitions of it. Today a collision
  is silent. Here the index holds both encodings, so the second key's first insert finds the first
  key's `u64` under another encoding and is refused by name, `KeyCollision`, rather than overwrite a
  partition. As built ([F164](../../features/order-index-at-apply.md)), the partition's own row decides: a
  resident one at once, an archived one the archive map's memory rules out or a read brings in, so every copy
  refuses alike, and a refused frame never reaches an archive. Every other query of the refused key names its
  key's encoding beside its identity since [Resolved #441](../../appendix/resolved/key-named-beside-its-identity.md),
  so a get answers nothing of the other key's row and a write of it is refused `KeyCollision` too.

### An ordered scan

A scan of a declared order names a placement value, a lower and an upper bound on the order fields,
and a direction. The driver computes the placement value's tablet, or its N tablets, and asks one
stream for each ([W6](distribution.md#ordered-scans-and-spread)). The shard seeks the tablet's index to
the placement value's encoding followed by the lower bound, walks it in byte order while it is below
the upper bound, and hands each partition out in that order, resident or archived, through the same
reader as any scan ([W5](tablet-reader.md)). A covering index answers a projection of covered fields
without reading a partition. **An ordered scan answers from the index by default**, each entry's order fields and
covered fields, and reads a partition only when it asks for whole rows (Q40, 2026-11-19): on a disk such a page reads
a seek a partition however its reads are planned, X21's 300 to 430 partitions a second, about 30 at a scan's share of
its device. The cursor is the last encoding handed out, carried in ~~the open cursor's
reserved suffix~~ its tablet's cursor's reserved position, which
[Q36](contract.md#q36-the-cursor-and-the-frames-2026-11-06) keeps for an ordered scan's encoding as for
a split partition's sort key ([W4](cursor-and-pages.md#the-cursor-and-the-resume-token)); the floor is
the group's, as for any scan.

### Spread

One placement value is one group's writes and one tablet's bytes. Where that is too much, `spread = N`
scatters the value's partitions over N tablets: the tablet is chosen from the hash of the placement
fields and a bucket, the bucket being the order encoding's hash modulo N. An ordered scan of the value
asks all N and merges them:

```mermaid
sequenceDiagram
    participant D as driver
    participant T0 as tablet of bucket 0
    participant T1 as tablet of bucket 1
    participant T2 as tablet of bucket 2
    D->>T0: page: tenant 4, docs from a to z
    D->>T1: page: tenant 4, docs from a to z
    D->>T2: page: tenant 4, docs from a to z
    T0-->>D: docs in order: b, f, k
    T1-->>D: docs in order: a, g, m
    T2-->>D: docs in order: c, d, n
    Note over D: merge by encoding: a, b, c, d, f, g<br>bucket 2's page runs out first past d
    D->>T2: next page, after d
    T2-->>D: docs in order: h, p
    Note over D: carry on: k, m, n, p
```

A merge holds at most one page a stream, and its pages are asked as it consumes them. Spread is
salting under another name, with the same price everywhere it is paid: Bigtable's salted keys need N
parallel scans, and CockroachDB's hash-sharded index scans every bucket and combines them
([W3](prior-art.md#other-stores)). It is fixed at a table's creation, because changing it moves every
partition.

### As planned at M27's start (2026-11-22)

M27's plan, approved with the user, fixed what this page named in outline:

| Part | As planned |
| --- | --- |
| Which tables | **Persistent unsorted tables alone.** A sorted partition's last row is not known at apply, since a delete of an archived row is a fragment written without its base, so its entry could not be removed with it; an ephemeral table's index would never be committed. Both are refused by name where they are declared |
| The attributes | `#[shoal(partition, place)]` on the leading partition fields, `#[shoal(partition, order)]` or `order = desc` on every other, `#[shoal(cover)]` on any field that is not a partition field, and `spread = N` on the table, a power of two up to 4,096, required. Each rule is refused by name with its span, and so is `update` on a place or order field |
| `OrderedKey` | Encodes and decodes: an entry's fields are read back from its encoding by the client. The derive's types are the integers, `bool`, `String`, `Uuid` and fixed byte arrays; no float, whose NaN and negative zero order as no value does |
| The identity | The tablet is the top twelve bits of the placement fields' hash, and under a spread of more than one, of that and the bucket, the order encoding's hash's low bits. Below them, the whole key's hash. One derived function, on the client and the node |
| An entry | The encoding, its tablet's two bytes, then the placement and order fields' encodings, at most 1,024 bytes; its cover the archived bytes of the covered fields, at most 255. A write past either is refused by name before it is logged |
| A collision | Judged at apply before any condition, the same on every copy: refused `KeyCollision`, and its frame kept out of every archive as a refused placement claim's is |
| The direction | **Ascending alone.** A schema reverses a field with `order = desc`; a reverse scan needs a reverse walk of the index, which F162 has not |
| The page | A scan page of target kind 3 naming the table, one tablet a page, its bounds in its spec section, its cursor's key the tablet's first and its position the last encoding handed out. Its answer is entries in chunks of kind 5, `OrderedEntry`, pinned by `ORDERED_LAYOUT`, or with `rows` the rows body in the index's order. **Built 2026-11-22** as [F166](../../features/ordered-pages.md): the position is the last encoding covered, handed out or passed over; the row spec rides the ordered spec; a chunk of kind 5 is a `GetRows` of entries, a group an entry |
| The gate | Sent only on a connection granted capability bit 7, the hello's last free one, which a cluster grants once wire 22, `ORDERED_WIRE_VERSION`, is activated: a node of an older build ends a connection that names target kind 3 |
| The merge | The client's, a page held a stream; its token the last encoding handed out, each tablet resumed past it. **Built 2026-11-22** as [F167](../../features/client-ordered-scan.md): a scan a tablet through the scan driver, merged by `client.ordered`, whose checkpoint is a token of kind 3 with a cursor a tablet at its own bytes and the last encoding's rest |
| By name | SHQL's `SCAN <Table> UNDER .. FROM .. TO ..`, which shoalctl's query tab pages; the bench's ordered kind |

### What stays as it is

Every row of a table with a declared order is still its own partition, so a get, an insert, an update
and a delete by key, a conditional write ([F68](../../features/conditional-writes.md)), eviction and
fragments ([F61](../../features/fragmented-partitions.md)) are what they are today. A full scan of
such a table is still a scan in hash order, tablet by tablet, its index unread.

### The lineage

`place` and `order` are roles, so they enter the table's fingerprint and the schema's lineage from
that field on. **A table cannot gain or lose a declared order in place**: its partitions would change
tablets. A schema that wants one appends a new table, rolling as any append is since F93, and fills it
from a scan of the old.

## Alternatives rejected

**A remap onto sorted partitions.** The derive could store the table as sorted partitions keyed by
the placement fields (and a spread bucket), with the order fields leading each row's sort key, so an
ordered scan under a placement value would be one partition's sort-key range ([F1](../../features/sort-key-ranges.md)).
It needs no new persisted structure, which is its strength. It inherits a sorted partition's limits
at the size of a whole placement value: a cold partition is read whole, so a page of one day reads a
sensor's every day; a conditional write reads and rewrites its base whole, since it never joins a
fragment; eviction takes a placement value at a time, all or nothing; ~~a sort key can only be a
`String`;~~ and spread does not help a range read, since each spread partition is still read whole.
The order index keeps every row its own partition and pays for it with a structure of its own.

**Range placement.** Rejected on [W2](ordering.md#alternatives-rejected): ordered by nature, and a
redesign of placement, routing and moves, with sequential keys piling onto one tablet.

**Identity from the placement fields alone**, so a placement value's partitions would sit at one place
in the tablet's existing index. Every partition of one value would have one `u64`: one partition.

**An index table kept apart, in other groups**, written after each row as a listing index would be
([W9](bucket-listing.md#the-ordered-listing-a-later-gate)). An index in another group cannot commit with
its row ([P6](../../distributed/protocol.md#the-contract)), so it needs entries pending, then complete,
and a reader that checks the row for every pending one. The order index is in the row's own group and
needs none of that.

**An order inferred from the key's `Ord`.** On [W2](ordering.md#alternatives-rejected): a key type
need not have one, and an order nobody declared would put an index on every table.

## What it costs

[X21](declared-order-priced.md) priced each of these on a spike's index (2026-11-19); its figures are a spike's,
an upper bound where the product would do the same work more cheaply.

- **A write that makes or removes a partition** adds or removes one index entry in the same apply;
  ~~a write to an existing partition costs nothing more~~. X21: an entry cost its apply about 0.9 µs of a
  shard's cpu on europa and 2.8 µs on a Zen1 host, its encoding, two allocations and a tree's insert. **A write to an
  existing partition costs nothing more only while the partition is resident and live and its covered fields are
  unchanged**: an update of a covered field rewrites its entry (every one of X21's did), and an insert over a
  partition that is not resident upserts its entry blind, since knowing it exists takes the index's runs. The
  collision check below needs the same: X21's probe found a new key absent from the delta and the runs' filters in
  memory 98.5 to 99.4 times in 100, and the rest would read an index page, which an apply cannot do without parking.
- **Memory and disk**: the index's delta in memory until a flush, and its runs on disk, an encoding and
  eight bytes a partition, plus any covered fields. X21: 36 bytes of run an entry for a `u64` placing, a `u32`
  ordering and a covered `f64`; the delta's peak 12.3 MiB over four shards inserting 110,000 rows a second.
- **Compaction**: the index's runs are merged with the archive map's. X21: **an entry costs its merges more than its
  apply**, 0.5 to 2.6 µs a write, a quarter to three fifths of the segment's job without it, since the map's merge rule
  rewrote every entry three to six times in 40 s; and the spike's merges, parsing sixteen pages a poll, held a shard
  past 100 µs of its own cpu where its jobs did not.
- **An ordered page reads in index order**, which is not the order archives lie in: a page that is not
  covering reads its partitions at random, unless they are resident. X21: on a disk, a seek a partition however its
  reads are planned, 300 to 430 partitions a second unpaced and about 30 at a scan's share of its device; a covering
  page of 100 entries read 2.5 to 3 index pages.
- **A placement value is one group's writes**, one leader's commits; spread divides it and multiplies
  an ordered page's tablets by the same N. X21: at Zipf 1.1 over 100,000 values the hottest group carried 3.1 times
  the mean's writes on the lab's 18 groups and 162 times on 1,200; spreads of 4, 32 and 1,024 held it at twice the
  mean on 18, 72 and 1,200 groups. **A load written in its order's order gains nothing from spread**: its current
  writes share one encoding, so one bucket.
- **Fewer hash bits for identity inside a tablet**, collisions found and refused rather than silent.
- **Every path that moves a tablet's data carries the index**: install, restore, move, rehome, scrub.

## What it breaks

A table's placement, for a table that declares an order: it is a new table. Tables without a
declaration are untouched, their hash, their tablets, their maps and their frozen keys alike.

## Invariants to uphold

- **The index and its rows change in one apply**, on every copy, and agree at every checkpoint.
- **A tablet's index holds an entry for exactly its live partitions**, one each.
- **A partition of a declared order lives in its placement value's tablet**, or its bucket's under a
  spread.
- **An encoding compares as its values do**, for every type the derive encodes, by property test.
- **A client and a server compute the same `u64` for a key**, from the same derived code.

## Prerequisites

Scans across a cluster, [M25](milestones.md#m25-scans-across-a-cluster), and [X21](spikes.md#x21-declared-order-priced),
which prices the index before it is built ([Q40](contract.md#questions-to-answer)), ✅ reported and Q40 settled on it
2026-11-19 ([the record](contract.md#q40-how-a-declared-order-is-kept-2026-11-19)).

## How it would be measured

[X21](spikes.md#x21-declared-order-priced): what an index entry costs a write at apply and at compaction,
an ordered page covering and not, and how evenly placement values drawn with skew fall over 4096
tablets with and without spread. [W12](performance.md)'s ordered arms then measure ordered scans and
gets of a declared-order table beside the same table placed by its whole key.

## Acceptance tests

| Test | Gate | Proves |
| --- | --- | --- |
| `an_ordered_scan_hands_out_a_placement_values_partitions_in_order` | M27 | One value's partitions come out in their encoding's order between bounds, resident and archived |
| `every_encoding_compares_as_its_values_do` | M27 | The property, for every type the derive encodes, ascending and descending |
| `the_index_and_its_rows_change_in_one_apply` | M27 | A crash between an apply and a flush leaves no entry without its partition and none missing |
| `a_spread_scan_merges_its_buckets_in_order` | M27 | N tablets' streams merged hand out one order, each partition once |
| `a_colliding_key_is_refused_by_name` | M27 | Two keys with one identity in one tablet: the second is refused `KeyCollision` |
| `the_index_is_carried_by_an_install_a_drop_and_a_scrub` | M27 | Each path that moves a tablet's data leaves an index that agrees with its rows: a move's install and the drop of the copy it left (a restore is an install too), and a scrub's check; a rehome and a lost index by `a_rehome_makes_every_index_again_from_the_archives_it_moved` and `an_index_lost_or_unreadable_is_made_again_from_its_archives` |
| `a_covering_page_reads_no_partition` | M27 | A projection of covered fields is answered from the index alone, and an ordered scan that asks for no whole rows is one (Q40) |
| `a_declaration_without_a_spread_is_refused` | M27 | A declared order that names no spread is refused by name where it is declared, and `spread = 1` named is not (Q40) |

## Related

[W2](ordering.md) for why an order has to be declared; [W6](distribution.md#ordered-scans-and-spread) for
the merge; [W9](bucket-listing.md) for the listing that could stand on it; [F76](../../features/paged-archive-map.md)
for the index it is modelled on; [W3](prior-art.md) for Bigtable's salting, CockroachDB's buckets and
Cosmos DB's hierarchical keys.
