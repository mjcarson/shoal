# F132. Whole partitions in answers

## Context

Q35 settled what a scan's answer carries on 2026-11-06, with the user
([the record](../future-work/scans/contract.md#q35-what-a-scans-answer-carries-2026-11-06)):

- **Rows by default.** Every scan is answered in rows encoded on the shard, filtered and projected there.
- **Partitions on request.** An unfiltered, unprojected scan may instead ask for its table's partitions
  as the walk hands them out (`.partitions()`), and the client decodes them into the same rows.

[X17](../future-work/scans/page-rebuilt.md#rows-encoded-on-the-shard-against-walked-partitions) had
priced the difference. Rows cost the shard 80 to 280 ns a row past handing a partition out. A
partition costs the shard nothing past its walk, and the client pays the decode instead.

Two things stood in the way of a client reading a partition:

- **Its type was the engine's alone.** `SortedPartition`, `UnsortedPartition` and their row-or-tombstone
  `MaybeRow` were `shoal-core`'s, and a client links no engine
  ([F15](client-server-split.md)).
- **No version covered its layout.** No table fingerprint mixes in the container, and none can start
  to: every archive, snapshot and backup is judged by one.

M24's frames, which will carry a body (`ScanPage`, `ScanAnswer`, `CLIENT_CAP_SCANS`), are not built,
and [X19](../future-work/scans/spikes.md#x19-the-edges) ~~still comes~~ came before M24, reported 2026-11-07
([its record](../future-work/scans/the-edges.md)): M24 splits a sorted partition too large for a page across
pages, so a body in partitions will carry a partition's pieces from more than one page. **The user chose the
scope on 2026-11-06: the body, below the frames.** This feature is everything an answer in partitions
is, proven in process from real walks, so M24 only carries it.

## What it does

**One archived definition, in `shoal-proto`** (`shoal-proto/src/shared/partitions.rs`):

- `MaybeRow` moves there; the engine re-exports it under its old path.
- Two layouts, `UnsortedPartitionLayout<R>` and `SortedPartitionLayout<S, R>`, have the engine's
  fields in the engine's order, every one public, and no table-trait bound.
- The engine's partitions archive *as* them, through rkyv's `as`:
  `#[rkyv(as = ArchivedSortedPartitionLayout<T::Sort, T>)]` on `SortedPartition`, and the
  unsorted one likewise.
  - **There is one archived type**, not two kept alike. rkyv resolves each of the engine's fields
    into the layout's field of the same name, so a field whose type drifts is a compile error.
  - `ArchivedSortedPartition<T>` and `ArchivedUnsortedPartition<R>` remain in the engine, as aliases.
- The archived bytes are exactly what they were. They were pinned before the move, from the tree it
  started on, and the pin still holds after it. So every record on disk reads as it did.

**A layout version.**

- `PARTITION_LAYOUT_VERSION` (1) is moved by hand.
- `PARTITION_LAYOUT` hashes that version with the byte order and the archived width of a length.
  It then adds each layout's archived size and alignment over plain types, the way
  `OBJECT_ROWS_LAYOUT` does ([F79](bucket-schema.md)).
- A golden test pins canonical partitions' archived bytes.
- No fingerprint mixes the layout in. An answer names it, and a client checks it first.

**A row's partition, named by the derives.** `ArchivedPartition` is implemented on both archived
layouts. One pass over a partition gives:

- its key;
- its live rows in order;
- its tombstones;
- whether its sort keys rise strictly;
- ~~whether its stored count is its entries.~~ Since [Resolved #368](../appendix/resolved/archived-map-counts.md)
  rkyv's own check holds the count to its entries, and `judge` makes no pass of its own for it.

`#[derive(ShoalSortedTable)]` and `#[derive(ShoalUnsortedTable)]` emit
`impl PartitionedRow for Row { type Partition = ... }`, so a reader is named by its row alone, in
either half of a schema.

**The chunk head** (`shoal-proto/src/shared/protocol/scan.rs`, `ChunkHead`) is Q36's 32 bytes,
little-endian:

| Bytes | Field |
| --- | --- |
| 0..4 | The root's length |
| 4..8 | Its rows |
| 8 | Its kind: 1 rows, 2 a whole partition, 3 a piece of a sorted partition |
| 9 | Its flags: `THROUGH` (bit 0), `MORE` (bit 1) |
| 10..16 | Reserved, zero |
| 16..24 | `through`: with `THROUGH`, the key whose last row is in this chunk |
| 24..32 | Reserved, zero: where a sort position would go |

`decode` refuses a reserved byte or a flag this build does not read, and an unknown kind.

**The client's reader**, `PartitionPage<R>::read(body, &PageExpect)`, holds a body to what its
answer's head says of it. That is the layout, the length, the chunks, the partitions, the rows,
`reached`, and the caller's bound on the body. Since [Resolved #431](../appendix/resolved/scanned-keys-held-to-their-page.md) it also holds the body to what the page
asked: `PageExpect::keys`. It refuses the whole page, by name and by the chunk's
offset, unless every check below passes. The checks run in this order:

1. **The layout.** Another layout is refused before a byte is read.
2. **The body.** Its length is the declared one, within the bound and a multiple of 16. What it
   allocates is bounded by the body's length over 48 bytes, the smallest chunk.
3. **Each head.**
   - The reserved bytes and the padding are zero.
   - A root is not empty and lies inside the body.
   - A chunk holds rows.
   - A whole partition ends in its chunk, and a piece either ends its partition or has more after it.
   - Only a sorted row's partitions come in pieces.
4. **Each root.** It is validated as exactly its own bytes, with bytecheck and its depth bounded.
   Since rkyv 0.8.18 that check refuses a B-tree whose stored count is not its entries.
5. **Each partition.**
   - Its key is `through`, at or below `reached`, and rises from partition to partition.
   - Its key is in a tablet its page asked and its answer did not refuse, never before its tablet's cursor, and at
     the cursor's own key only when that cursor cut its partition ([Resolved #431](../appendix/resolved/scanned-keys-held-to-their-page.md)).
   - Its pieces come in order, and each piece's rows sort after the last piece's.
   - It holds no tombstone~~, and its stored count is its entries~~: its count is held at step 4.
   - Its chunk's rows are its live rows.
6. **The page.** The totals are the head's, and nothing trails the last chunk.

Only a page that passed exists:

- `rows()` reads every row where it lies, in place.
- `partition_keys()` is for M24's check of tablets and cursors.
- `into_rows()` deserializes them.
- `into_projected::<P>()` builds each as the scan's projection, once from where it lies: a whole row,
  the only projection a scan in partitions asks, deserialized as it is. The client's scan reads its
  pages so since [O177](../appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page); ~~it deserialized every row and then copied each
  into the row it handed out~~.

A refusal is a `PartitionBodyError`, converted into the client's `Errors::PartitionBody`.

**The shard's writer** is `PartitionBody`, in `shoal-core/src/server/tables/walk/body.rs`.

- `WalkPage::partition_body` gives it the page's partitions and the page's draw, and keeps its
  cursor, boundary and counts for M24's head.
- A partition whose fold made one piece is a whole partition (kind 2). One in pieces is kind 3, with
  `MORE` on each piece but the last, which ends it.
- `parts()` hands out the heads, the walk's own buffers and a static padding, with nothing copied. Since
  [F134](walked-records-uncopied.md) an archived record's buffer is the heap buffer its read filled, so a
  body's root is where the device put it. Since
  [O175](../appendix/optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part)
  the range its writer streams holds every head and padding in one buffer, and each root as it lies with
  no owner of its own, so it allocates nothing a chunk. Since
  [O206](../appendix/optimizations.md#o206-a-scan-in-partitions-costs-its-shard-more-than-one-in-rows-outside-every-counted-part)
  it lays each root of at most 2 KiB (`LAID_ROOT_MOST`) into the body's own buffers behind its head, a
  part each 64 KiB (`LAID_BUFFER`), and only a larger root lies where the walk left it. A small root as a
  part of its own cost the writer and the kernel more than a copy of it does.
  `to_aligned()` copies them into one buffer, as a client lands one.
- The body holds the draw until it is dropped.
- It writes nothing the reader would refuse: keys out of order, an empty piece, a piece of no rows,
  counts that do not fit, or a length past what a head names. Each is an error, never a panic.

**Each piece's rows.** A chunk's head names its rows, so a piece's must be known where it is written.
`FoldedPieces` already held each piece's live rows when it made it. It now hands them on through
`WalkFolding`, and `WalkedPartition` carries them as `more_rows` beside `more`, with `first_rows()`
for the first piece. The shard counts nothing again.

## Design choices

**rkyv's `as`, not two definitions held together by a test.** Q35's record allowed either: one
definition where rkyv lets the engine's partitions archive as `shoal-proto`'s types, and two definitions
held by a test where it does not. rkyv 0.8.12's derive with `as` generates no archived type, writes each
field into the target's field of the same name, and implements `Deserialize` on the target for the
engine's type, which the orphan rule allows because the engine's type is local and comes first. So the
compiler holds the two together. A test is left only for what the compiler cannot see: the order of
the fields, which moves every byte. `engine_partitions_archive_to_frozen_bytes` pins that, with
values taken on the tree before the move.

**The chunk's bound is its body, not 64 KiB.** W4's chunk table bounded a chunk at 64 KiB unless it
held one row, and Q35's record named the pieces "at most 64 KiB and a row". A walk does not hand out
partitions that way:

- **Archived partitions go out whole.** A sorted partition read from its archive with every row live is
  handed out as it lies, ~~and is megabytes when the partition is~~ and since
  [F133](bounded-records.md) a record at most 1 MiB, a partition past it a piece a record. On the lab's `Big` it is one row; in
  this feature's test it is 300 kibibyte rows.
- **Pieces are cut by memory, not by bytes.** The fold ends a piece at a step's 64 KiB *in memory* and
  one row past it, so its archived length can pass 64 KiB.

A 64 KiB bound would refuse correct answers. The bound that matters is the one before an allocation: a
chunk lies inside a body, and the body inside the client's bound. A chunk of rows, which the shard
encodes itself, keeps 64 KiB at M24.

**Every root is held to its own bytes, its depth and its count.**

- **Its own bytes.** Each root is validated as exactly its bytes, without its padding, so no pointer in
  it reaches another chunk.
- **Its depth.** It is validated with `ArchiveValidator::with_max_depth` at 64 (`PARTITION_MAX_DEPTH`).
  rkyv's validation, and a walk of a B-tree, recurse a frame a level. A root off the network could
  nest as deep as its bytes allow, and that would overflow a client's stack: an abort, not an error.
  A partition's tree is about twelve levels at four billion rows.
- **Its count.** ~~rkyv's check of a B-tree never compares its stored count with its entries, and its
  iterator counts down from that count, so a low count overflows it
  (item 368). So `judge` first walks the nodes with `visit`, which never reads the count, and refuses a
  mismatch before anything iterates the partition.~~ The test that flips every byte of a body found on
  its first run that rkyv 0.8.12's check of a B-tree never compared its stored count with its entries,
  and that its iterator, counting down from that count, overflowed on a low one: a panic inside rkyv.
  `judge` walked the nodes with `visit` to compare them itself (`Judged::counted`). Since
  [Resolved #368](../appendix/resolved/archived-map-counts.md) the workspace requires rkyv 0.8.18, whose
  check counts the entries and refuses the root at validation, so the reader's walk is gone.

**Order is checked, because bytecheck does not check it.** A B-tree that validates may hold its keys
out of order, or one twice. The reader compares each sort key with the one before it, each piece's
first key with the last piece's last, and each partition's key with the last partition's. That is
what keeps a page from handing a row out twice.

**The reader is `shoal-proto`'s.** It needs no runtime, so the client, the engine's tests and the
client-only schema share it, as `stream::Inbound` is shared. A client reaches it through `shoal::shared`
today. M24's driver gives it its `.partitions()`.

**The writer ~~copies nothing~~ copies only small roots, and keeps the draw.** The walk's buffers are the
roots. They are already aligned to 16, since every `AlignedVec` is, and their draw from the scan budget is
what bounds them. So the body takes both, and M24's outbox ~~writes the parts as they are~~ wrote the parts
as they were until O206. A root written from where it lies is a part of its own and its head's gap another,
each a step of the writer's window and a copy of its own in the kernel, about 110 ns a partition in O206's
profile. So since O206 a root of at most 2 KiB is copied once into the body's buffers, and dropped where
the range is made: an encode step's copy goes back to the room its thread keeps
([O202](../appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps)). The draw
still bounds the body's bytes, now in its own buffers.

## Alternatives rejected

- **Moving the engine's partition structs into `shoal-proto`.** Every inherent method on them, most of
  `partitions.rs`'s table logic, would have had to become a trait or move with them, since no crate may
  give another's type methods of its own. `as` moves the layout and leaves the logic.
- **Two definitions held by a byte-equality test** (Q35's other branch). It was not needed: the
  compiler holds the one definition.
- **Mixing `PARTITION_LAYOUT` into the table fingerprints.** That would move every fingerprint, and with
  them every archive, snapshot and backup judged by one.
- **Re-cutting archived partitions into 64 KiB pieces on the shard**, to keep W4's chunk bound. The
  shard would pay a decode and an encode for every partition, the opposite of Q35's reason for the
  opt-in.
- **Recounting each piece's rows when the body is written.** The shard would validate every piece
  again, when the fold already knew the count.
- **`rkyv::access`, whose validator has no depth bound.** A crafted root could exhaust a client's stack.
- **A checksum on each chunk.** Q36 rejected it: TLS or the transport covers the bytes, and bytecheck
  their structure. Nothing here changed that.

## Limitations

- **Nothing carries a body yet.** The frames, `.partitions()`, the request's refusals of a filter, a
  projection, a listing and a generated table, and `UnknownLayout` (75) are all M24's. Until then a body
  is written and read in process, by the tests.
- ~~**A sorted partition larger than a page's whole draw is still handed out.**~~ Split across pages since
  [F142](split-partitions.md), its last piece on a page written with more after it. ~~Nothing refuses it by key:
  Q36's `ResponseTooLarge` by key is M24's~~ The walk refuses one by its key only once the scan budget
  cannot hold it beside its read, about half the budget, since
  [Resolved #370](../appendix/resolved/scan-partition-past-its-budget.md); one under that is handed out
  whole, past the 4 MiB the Q36 record named, ~~unless X19 decides to split such a partition across pages~~
  until M24 splits such a partition across pages, which X19 decided with the user on 2026-11-07, from records
  of bounded size, and refuses none for its size.
- **The client's bound on a body is the caller's** (`PageExpect::max_body`). M24 sets it from the page
  it asked for.
- **`check_disk` and `size` cross the wire and mean nothing to a client.** They are the engine's, and
  never judged. That is five bytes and padding a partition.
- ~~**`reached` is the one bound on keys the reader checks.** A key's tablet and cursor are checked against
  the request, which M24 has and the reader does not; `partition_keys()` is what it checks them by.~~ The reader
  holds every key to its page's tablets, refusals and cursors since [Resolved #431](../appendix/resolved/scanned-keys-held-to-their-page.md), through `PageKeys`.
- ~~**A row's own map field is unguarded** against item 368. Only a partition's B-tree is judged.~~ A row's
  map field is held to its count by the same check since [Resolved #368](../appendix/resolved/archived-map-counts.md),
  wherever it is validated.
- **`PARTITION_LAYOUT` sees sizes and alignments, not every byte.** A change to rkyv's B-tree that kept
  its sizes would pass the constant; the golden test's bytes are what catch it, at test time.

## Invariants to uphold

- **A change to a partition's archived bytes moves `PARTITION_LAYOUT_VERSION`.** That change is an
  archive format change too, which `engine_partitions_archive_to_frozen_bytes` fails on: every record
  written before it would no longer read.
- **The layouts' fields are the engine's, in its order, every one public, `tombstones` skipped on both.**
  Never give the engine's partitions an `archived =`, a `derive(..)` or a `bytecheck(..)`: `as` refuses
  them. Put them on the layout.
- **No byte of a body is read before its length is checked, and no row is handed out before every chunk
  of its page validated.** A `PartitionPage` exists only once the whole body passed.
- **Nothing is allocated past what the body can hold.** Never size from a declared count alone.
- **A root is validated as exactly its own bytes, its depth bounded, and never iterated before its
  stored count is known to be its entries.** ~~`judge` knows it by its own walk.~~ Validation knows it,
  since rkyv 0.8.18 ([Resolved #368](../appendix/resolved/archived-map-counts.md)): never let the
  workspace resolve an older rkyv, which `shoal-proto`'s `traits::tests` fail on.
- **A body is written only as the reader would read it**: whole when the fold made one piece, every
  count fitting. **It holds its page's draw until it is dropped.**
- **Each piece's rows come from the fold that made it**, never a recount on the shard.

## Performance

**The shard adds nothing to a query's path.**

- **Nothing calls the writer yet**, and when M24 does it writes a page's heads: 32 bytes and up to
  15 of padding a piece, beside the walk's own buffers.
- **The fold pays one `u32` a piece**, its row count.
- **The archived bytes are the same bytes**, so no read, merge or snapshot moved.

So no lab A/B was taken: the procedure in CLAUDE.md is for a change that adds work to a node's query
path.

**The client's reader, timed** by `the_readers_cost_a_row`, an ignored test in release, on europa
(Zen 4) cpu 12, governor `powersave`. These are the best of seven passes, and three runs agreed within
2%:

| Page | Bytes a row | Validated and judged | Rows touched in place | Rows deserialized |
| --- | --- | --- | --- | --- |
| A kibibyte row a partition, as `Big` | 1,312 | 61 ns a row | 76 | 144 |
| Small rows, twenty a partition, as `Keyword` | 205 | 25 | 31 | 74 |

X17 timed a partition on europa at 259 ns a row for `Big` and 68 for `Keyword`, validated and its
rows read, over the real tables' rows. Those shapes are not these, so the figures sit beside each other
rather than measure one against the other. Either way, an answer in partitions costs a client
tens of nanoseconds a row past what the network costs it.

## Tests

| Test | Fails without |
| --- | --- |
| `shoal-core` `tables::partitions::tests::engine_partitions_archive_to_frozen_bytes` | The engine's partitions archiving to the bytes they did before the move, frozen on the tree before it: every record on disk |
| `shoal-core` `tables::partitions::tests::the_engines_partitions_archive_as_the_client_reads_them` | `as`: the engine's archived types are `shoal-proto`'s, and its bytes validate and judge through the client's trait |
| `shoal-proto` `partitions::tests::the_partition_layout_is_pinned_by_its_canonical_bytes` | `PARTITION_LAYOUT_VERSION` moving with the layout: canonical partitions of a row with a `u128`, a string, an option and a vector |
| `shoal-proto` `partitions::tests::a_partition_is_judged_in_one_pass` | `judge` and `live_values` on both layouts |
| `shoal-proto` `protocol::scan::tests::a_chunks_head_is_pinned_by_its_bytes` | The head's 32 bytes at Q36's offsets, every reserved byte refused |
| `shoal-proto` `protocol::scan::tests::a_page_of_partitions_hands_out_its_rows_in_order` | A page of whole partitions and pieces, and an empty one, read in order |
| `shoal-proto` `protocol::scan::tests::a_partition_layout_the_client_does_not_know_is_refused_by_name` | The layout checked first, and its refusal naming both layouts |
| `shoal-proto` `protocol::scan::tests::a_chunk_that_does_not_validate_hands_out_no_row_of_its_page` | Each of the reader's checks, broken alone and refused by name |
| `shoal-proto` `protocol::scan::tests::a_partition_nested_past_its_bound_is_refused` | The depth bound on validation |
| `shoal-proto` `protocol::scan::tests::a_partition_whose_count_is_not_its_entries_is_refused` | ~~`Judged::counted`~~ rkyv's own check at validation, since Resolved #368: item 368's count, lowered by one |
| `shoal-proto` `protocol::scan::tests::every_byte_of_a_body_flipped_never_panics` | A reader that never panics: every byte of three bodies changed three ways (it found item 368) |
| `shoal-core` `tables::walk::body::tests::a_body_round_trips_through_the_clients_reader` | The writer's heads, lengths and parts, read by the client's reader into the rows written |
| `shoal-core` `tables::walk::body::tests::a_fold_of_one_piece_is_written_as_a_whole_partition` | Kind 2 for a fold of one piece, and `MORE` then `THROUGH` for two |
| `shoal-core` `tables::walk::body::tests::a_body_refuses_what_it_cannot_write` | The writer's refusals: keys out of order, counts that do not fit, a piece of no rows, an empty piece |
| `shoal-core` `tables::walk::body::tests::a_body_holds_its_pages_draw_until_dropped` | The draw held by the body, given back at its drop |
| `shoal-core` `tables::walk::body::tests::a_bodys_small_roots_are_laid_and_their_copies_kept` | O206's laying: a page of 1,000 small one-row partitions a part a 64 KiB buffer, every encode step's copy given back to its thread's room, and a root past 2 KiB a part of its own where it lay |
| `shoal` `partition_bodies::walked_partitions_read_on_the_client_as_the_rows_written` | The whole path from real walks of a node in process. It covers three tables (a sorted, an unsorted and an ephemeral one) walked as scans and as drivers. The rows are resident, then archived after a restart, then changed over their archives, with deleted rows and partitions left out. A big group comes in pieces, and an archived partition past 64 KiB comes whole. Every page is written by the engine and read by the client's reader into the rows the walk's own decoders read and the test wrote |
| `shoal` `tablet_walk` (every row through `walk_tablets`) | `more_rows`: a count beside each piece, every piece some, and the counts summing to the partition's |
| `shoal-client-check` `client_half::a_client_reads_its_tables_partitions_without_an_engine` | The derives' link and the reader in a build with no engine, a sorted and an unsorted row |
| `shoal` `partition_bodies::the_readers_cost_a_row` (ignored) | Nothing: the timing above |

## Related

- **The design:** [W4](../future-work/scans/cursor-and-pages.md#the-body-rows-or-partitions-on-request),
  and the Q35 and Q36 records on [W13](../future-work/scans/contract.md#q35-what-a-scans-answer-carries-2026-11-06).
- **Carrying it:** M24, on [the milestones page](../future-work/scans/milestones.md#m24-scans-on-one-node),
  carries the body.
- **What made the pieces:** [F126](encodes-in-steps.md) and [F127](folds-in-steps.md), the steps that
  make the pieces; [F87](tablet-walk.md), the walk.
- **The precedent:** [F79](bucket-schema.md)'s `OBJECT_ROWS_LAYOUT`, for a layout's version moved by hand.
- **Found on the way:** [item 367](../appendix/resolved/partitions-bench-build.md), fixed on 2026-11-28,
  and [item 368](../appendix/resolved/archived-map-counts.md), fixed on 2026-11-28 by rkyv 0.8.18's own check.
