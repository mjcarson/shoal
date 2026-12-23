# F133. Large sorted partitions as bounded records

A sorted partition used to be one archived record, however large. A scan's page read it and then
verified and folded it in two calls on its shard's thread, with no yield inside either. X19 measured
1.25 ms for a 15 MiB partition and 7.12 ms for a 64 MiB one, against W7's 100 µs
([item 373](../appendix/resolved/whole-record-holds.md)).

Now a merge writes a sorted partition larger than `max_record_bytes` (1 MiB) as a *base* and the
*pieces* its rows continue in. Each piece is a record of at most the bound. A page verifies and folds
one record at a time and yields between them. A get still reads the partition in place, piece by
piece, so the foreground costs what it did.

## Context

[X19](../future-work/scans/the-edges.md#e2-one-sorted-partition-past-a-page) measured the edges of a
scan before M24 built its client. One of them was a single sorted partition larger than a page. The
user set the rule every decision followed: performance first, and no partition may fail or go missing
from a scan ([the decisions](../future-work/scans/contract.md#x19-measured-the-edges-decided-with-the-user-2026-11-07)).

A page that splits such a partition across pages, as M24 will, still holds its shard for one whole
record if the record is whole. It would also re-read and re-verify the record at every page: about
4 GiB for a 64 MiB partition in pages of 1 MiB. So the records come first, which is this box on
[the scans plan](../future-work/scans/whats-left-todo.md#the-work-beside-the-gates). The split is M24's.

[F61](fragmented-partitions.md) already writes a large partition as several records: a base and the
fragments merged over it. That is the shape the decision named, and most readers of a chain needed
little more than to count the pieces as records.

Two choices were the user's, asked before anything was built:

- **A get reads a partition in pieces in place**, rather than deserializing it as a chain is.
- **The bound is 1 MiB**, X19's "near a mebibyte".

## What it does

**A chain's base continues in pieces.** `ChainEntry` is `{ base, pieces, fragments }`:

- `base` is the first record.
- `pieces` are the records after it, in sort order. Each is a whole `SortedPartition` of the rows
  after the record before it.
- `fragments` lie over all of them, as before.

A partition at or under the bound has no pieces, so every partition written before is unchanged.
`records()` gives every record in the order a fold takes them. `is_single()` replaces each test that
took "no fragments" to mean one record.

**On disk, old logs and pages read as they were written.**

- **Intents.** `MapIntent::Chain` now carries `LoggedChain`, field for field the old archived
  `ChainEntry`. A chain without pieces is still logged as `Chain`, byte for byte. A chain with pieces
  is `MapIntent::Pieces`, appended to the enum and **boxed**. Without the box, the larger variant
  would grow the archived enum, and a reader would find every older frame's root eight bytes early
  and read it as the end of the log. `a_logged_chain_is_the_bytes_it_always_was` caught this before it
  shipped.
- **Index pages.** A slot's flags byte used one bit, `REMOVED`. Its other seven bits now count the
  slot's pieces, which come first among its later records. A page written before reads zero there, so
  a base has at most 127 pieces a cell each: 128 records (~~`MAX_BASE_RECORDS`~~ `UNPACKED_BASE_RECORDS`).
  `chain_fits` is the one rule for whether a chain fits a page. Since [O164](../appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones) a chain past that,
  or past a page's room, has its pieces **packed**: bit 14 of its first-fragment index set, its flags'
  seven bits counting runs, each run a head cell (its first record's offset, its archive, its count)
  and its records' sizes four a cell. A run's records after its first lie where `write_record` lays
  each after the one before (`next_offset`), which every writer of pieces does, so the page holds no
  offset for them. A page holds a base and 944 pieces in one run with sixteen fragments over them:
  945 records (`MAX_BASE_RECORDS`). A chain a slot names a cell each is never packed, so a page
  without a packed chain is the bytes it always was.

**A merge cuts a large partition.** `IntentReadSupport::into_records(max_bytes, max_records)` archives a
partition as the records a merge writes, `max_records` being what its map allows (`ArchiveMap::base_records`,
O164: 945 on a standalone node and on a cluster once wire 23 is activated, 128 on a cluster before it and on a
map no shard gated):

- **The default is one record.** An unsorted partition is one row (`CUTS_RECORDS` is false), however
  large, so no reader decodes one to find out.
- **A sorted one is archived whole** unless its count passes twice the bound. If the archive fits, it
  is one record, as always. Otherwise `SortedPartition::split_records` cuts the tree with `split_off`
  at about the bound by the rows' counted bytes, so no row is copied. A record whose archive still
  passes the bound is halved, while it has two rows and the records fit ~~a page~~ `max_records`. A row
  past the bound is a record of its own.
- **Past ~~128~~ `max_records` records**, the records grow to fill ~~128~~ that many ([O164](../appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones)).

`write_records` writes the records back to back. It stages an `Entry` for one record, and a `Pieces`
intent for more, and the job sets the chain with `set_chain` once the records are synced.

**Fragments stay bounded too.**

- `split_fragments` judges a base by its base and pieces (`base_bytes`).
- It writes no fragment a page could not hold beside the chain.
- `fragment` hands back a batch whose rows count past the bound. That batch is merged whole and cut
  into pieces, so no fragment is a record past the bound.
- Appending a fragment keeps the chain's pieces.

**Every writer of a whole partition cuts it the same way.**

| Writer | What it does with a large sorted partition |
| --- | --- |
| A merge | Cuts it into pieces; a fragment over pieces keeps them. ~~A batch merged rewrites every piece~~ Since [O167](../appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole) a batch merged, with any fragments over the pieces, rewrites only the pieces its writes and their rows land in, found by the pieces' first keys, and keeps the rest where they lie |
| A snapshot install | Decodes a record past the bound and writes it in pieces. Since [O166](../appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record) a partition a format 4 file carries in pieces is written as its records, each validated and held in order by `check_pieces`, never decoded; one in more records than its map names is joined and cut again |
| The archive pass, a partition in pieces with no fragment | Copies its records as they lie, record for record; since O167 only those in the archives it empties, the rest kept where they lie |
| The archive pass, a chain with fragments | Folds it and writes it in pieces |
| The archive pass, a whole record past the bound | Decodes it and writes it in pieces. Only a build before F133 wrote one, so old data converges on bounded records as it moves |
| A rehome | Copies every record in order, base, pieces and fragments |

**Every reader knows the pieces.**

| Reader | What it does with a partition in pieces |
| --- | --- |
| The counters (`apply_change`, `TabletUsage`) | Count every piece's bytes on its tablet and its archive. `chained` still counts chains with fragments alone |
| Replay | Takes a `Pieces` intent only if every record lies within its archive, and knows every piece's archive |
| `gather`, and so the archive pass | Gather it as a chain, never as its base alone |
| The sweep (`read_known`, `keep_named`) | Keeps every archive a piece lies in |
| A get's load | `read_loadable` hands the loader `PartitionRead::Pieces`. The table validates each record once and holds them as `ValidatedPieces`, read in place. A partition in pieces with fragments over it is folded and held `Loaded`, as F61 holds a chain |
| `get` and `exists` in place | Walk the pieces in order for every row or a range, and seek a named key in the record that holds it |
| A write to it | Deserializes every piece and joins them (`SortedPartition::join`), its tree built once ([item 474](../appendix/resolved/pieces-folded-in-one-pass.md)) |
| A standalone start's replay, a scrub's cut | Fold it into one partition, as they fold a chain |
| A snapshot cut, a backup's among them, and an export | ~~Fold it into one partition, as they fold a chain, so the snapshot and backup formats are unchanged~~ Carry its base and pieces as its records in a row, read a run at a time and none folded, in snapshot format 4, which a cluster writes once wire 24 is activated and an export always ([O166](../appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record)). A partition with fragments over it, and any partition before format 4, is folded into one as before |
| A scan's or a driver's page, archived alone | Reads each record alone, verified apart and none folded (`read_records_from`). It folds one record a step with `walk_fold` and hands each out as a piece of the walked partition (`fold_apart`) |
| The same, with fragments over it | Validates each record in a step of its own, and folds the fragments over the base and pieces through `DiskRows`, 64 KiB at a time ([F127](folds-in-steps.md)). Since [O168](../appendix/optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made) `DiskRows` is a view of one record of the base at a time: each is validated as the fold reaches it and let go once the fold has read past it, its room given back to the page, the fragments alone held to the end |
| A planned overlay over it | Folds the overlay's rows over the same `DiskRows`, each record validated in a step, and let go as the fold passes it (O168), ~~though its page still draws the archive whole~~ its page drawing the archive's read and a record's room since [Resolved #377](../appendix/resolved/resident-row-held-once.md), and a record of one row past a step handed out where its read put it |
| A resident partition held in pieces | Shared record by record (`Captured::Shared { pieces }`), each folded alone |

## Design choices

**Pieces, not fragments of rows.** A partition's pieces could have been written as fragments that
hold rows and no tombstones. Every fold would have taken them unchanged, and no format would have
moved. But every reader of a large partition would then fold it: a get would deserialize and
serialize it, and hold it `Loaded`, where today it reads it in place. Pieces are named apart, so a
reader that wants records can take them as they lie.

**A get reads the pieces in place.** The user's choice. The resident form is an associated type of
the partition, `PartitionSupport::Resident<B>`:

- an unsorted partition holds one `ValidatedArchive`, so no unsorted code changed;
- a sorted one holds `ValidatedPieces`, one record inline or several behind one allocation, so a
  table's map holds no wider entry for the partitions that are not large.

`ValidatedPieces` has no `archived()`, so every place in the sorted table that read a resident archive
stopped compiling until it learned pieces. None could read the first record and miss the rest.

**Validate a record at a time.** Each record is validated by its own `ValidatedArchive::new`, so no new
`unsafe` exists. The read in place is still the second half of a check that ran on those bytes.

**Fold to bytes for the readers that want one partition.** ~~A snapshot cut, a scrub's cut and an
export fold a partition in pieces as they fold a chain. Each needs one whole partition, and none is on
the foreground. Teaching the snapshot format to carry pieces would need a version the cluster
activates, and a receiver's pieces would be a sender's accident of timing, as F61 said of chains.~~ A
scrub's cut folds a partition in pieces as it folds a chain, since it hashes one whole partition. A
snapshot cut and an export did too until [O166](../appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record), which took the version the cluster activates: a
fold of a 64 MiB partition held the shard's compactor, and so its loop, for one poll, and the install
cut it again. A receiver's pieces are now the sender's cut, which no reader depends on, since every
reader takes a record of any size.

**Cut by counted bytes, then check the archive.** The rows' counted bytes are known without
serializing anything. A piece whose archive still passes the bound is halved. Serializing the whole
first costs a second serialize, so only a partition that counts within twice the bound is archived
whole first.

## Alternatives rejected

- **Checksum and validate in pieces.** Feeding the checksum in steps would change every archive's
  format, and validation over part of an rkyv archive is not a thing rkyv does. X19 rejected it with
  the user.
- **Move the checksum and validation off the loop.** A page would still hold the whole record, twice
  for its copy, and a thread that holds no loop is not a glommio executor's to have. Rejected with
  the user at X19.
- **Hold a partition in pieces `Loaded`, as a chain is.** Smaller, but a get of a partition past the
  bound would cost several times its in-place read and more memory. The user chose in place.
- ~~**Rewrite only the pieces a batch touches.** A merge reads and rewrites every piece of a partition
  it merges whole, as it did the one record. Writing only what changed would cut write amplification
  for a very large partition further, but the merge would have to find each intent's piece by its sort
  key, which the map does not hold. Filed as O167.~~ Taken by
  [O167](../appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole),
  with no key in the map: a write lands in the last piece whose first key is at or before its own, so a merge
  reads a piece's first key only where its search needs it, about log2 of the records for each piece a batch
  lands in.
- **Widen the index page's slot for a larger piece count.** A slot holds a 28 byte entry and has one
  spare byte. A page of a new format would read old pages by version, and the limit it raises,
  128 MiB at the default bound, is past what any partition here holds. Filed as O164. ~~Rejected.~~
  O164 took neither a wider slot nor a record listing the pieces: a wider slot still leaves a chain
  to a page's room, about 254 records, at 7% more pages for every map, and a list record is a read
  more for every reader of a large partition and a form of chain every reader learns. It packs the
  pieces' sizes in the cells they took one each, as runs whose offsets `write_record` decides.

## Limitations

- ~~**A partition past 128 records is cut into 128 larger ones.** At the 1 MiB bound, that is past
  128 MiB. Each record is then a 128th of the partition (O164).~~ **A partition past 945 records is cut
  into 945 larger ones**, about 945 MiB of counted rows at the 1 MiB bound, each record then a 945th of
  the partition. A cluster cuts at 128 until wire 23 is activated, since a build before
  [O164](../appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones) reads a packed slot as an index past its page and panics.
- ~~**A get's load validates every piece in one handler call**, as it validated the one record before:
  no slower, and no shorter (O165).~~ Since [O165](../appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call) the loader checks each piece
  in its own task, a sleep between pieces, and the loop makes each an archive without validating it. A get on
  the same shard waits a piece for each queue its path wakes, a few pieces at most, not the whole partition.
- ~~**A get whose partition is resident in rows deserializes every piece in one call** when it merges them
  under its resident rows (`decode_read`), each piece checked by the loader already (O201).~~ Since
  [O201](../appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call) the loader decodes a merge read's pieces in its own task, a step each after its
  check, joining them as they come (`SortedPartition::append_piece`), and the loop replays only its resident
  rows over the decoded copy (`merge_counted`). A read asked for before rows were written over the archive
  still lands as pieces and is merged whole on the loop.
- ~~**A write into a partition held in place in pieces deserializes every piece in one call**
  (`deserialize_resident`) to hold it loaded.~~ Since
  [O227](../appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call) a write that meets a copy held in place in more than one piece
  parks while the loader decodes the held pieces a step each, handed over by handle with nothing read again, and
  the decoded copy replaces the held one; a write that reads an evicted partition asks the read as a decode. A copy
  held in one piece, and a write released by a failed decode, still deserialize on the loop.
- **A merge keeps the pieces its batch does not touch where they lie** (O167), so a partition rewritten in
  some pieces lies over several archives until a pass moves them, and the small pieces deletes leave stay
  until its records pass twice what its bytes need, when it is rewritten whole.
- **A partition in pieces with fragments over it is folded for a get**, deserialized and serialized
  once on the loader and decoded on the loop, as an F61 chain is. Its next merge ends the fragments.
- ~~**A snapshot cut and an export fold a partition in pieces whole**, where a whole record was read as
  it lay. Only partitions past the bound pay this, on background paths (O166).~~ Since [O166](../appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record) a cut
  carries a partition in pieces as its records once its cluster has activated wire 24, and an export
  always. **A partition with fragments over it is still folded whole by a cut**, and its install cuts
  it again, until a merge ends its fragments. A cut before wire 24 folds every partition in pieces.
- **A captured page's overlay, a backup's alone, still folds its archive whole**, since the capture
  copies the partition whole on the loop already.
- **A whole record a build before F133 wrote stays whole until a merge or a pass moves it.** Until
  then a page verifies and folds it as one record, as before.
- **A chain's records are read one after another**, under one place among the device's scan reads, not
  in flight together.
- **A page still holds the whole partition**, every piece of it, and draws it from the scan budget
  whole. A partition past what the budget holds is refused by its key until M24 splits it across pages.
- **The map files a build writes with pieces do not load in a build before F133.** It reads a
  `Pieces` intent as the end of the log and a page's piece count as nothing. Logs and pages without
  pieces load either way.

## Invariants to uphold

- **Every reader of a chain reads its pieces.** A reader that takes `chain.base` alone, or "no
  fragments" for "one record", loses every row past the first record, silently. `is_single()` and
  `records()` are the tests and the walk. Above all, the counters and the sweep must name every
  piece's archive, or a pass deletes it as empty and the sweep removes it as an orphan.
- **A piece holds only rows after the record before it, and no tombstone.** Folding a piece as a
  fragment adds its rows, which is what lets `fold_chain` and the merge's fold take pieces unchanged.
  A writer that cut a partition anywhere but between rows in sort order breaks every reader. Since
  [O203](../appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot) a chain's slot keeps
  the live rows of its base and pieces, which a count hands out unread, so a piece with a tombstone would be
  counted wrong too.
- **`MapIntent` is append only and no larger than it was.** Its archived size is where a reader finds
  an old frame's root. A new variant whose payload is larger than every old one is boxed.
  `LoggedChain`'s fields never change.
- **A slot's flags keep bit 0 for `REMOVED` and bits 1 to 7 for the piece count**, or the count of
  runs where bit 14 of its first-fragment index says its pieces are packed (O164). **A packed run's
  records lie where `write_record` lays each after the one before** (`index::page::next_offset`):
  the page holds no offset for them, so a writer that put anything between two pieces of a run, or
  a change to `ARCHIVE_RECORD_ALIGN` or `RECORD_PREFIX_LEN`, would read every packed chain wrong.
  The encoder checks each piece against the rule and starts a run where one breaks it. **No cluster
  node cuts a partition past 128 records before wire 23 is activated** (`ArchiveMap::base_records`).
  A chain that
  `chain_fits` refuses is never staged: `split_fragments` checks it before it writes a fragment. Since
  [F155](listing-fields-apart.md) the top bit of a slot's first-fragment index marks a fields record, which is
  never a piece: `records()` and `base_records()` never name it, and whatever counts, names or moves an archive's
  records takes `held_records()`.
- **`set_partition` is only ever given a record that holds every row.** It ends whatever pieces and
  fragments the partition had.
- **`ValidatedPieces` is never empty**, and each of its records was validated by
  `ValidatedArchive::new`, ~~.~~ or for a get's pieces checked as its partition type by the loader
  (`CheckedRecord::check`, through the check the table gave its map) and made an archive by
  `ValidatedArchive::from_checked`, which refuses a record checked as another type ([O165](../appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call)).
- **A get's load checks a piece at a time, and the loader sleeps between two**
  (`loader::checked`, `PIECE_PAUSE`). A check is a piece's whole validation, up to a bounded record, in one
  poll. A loader that checked them all in one poll, or yielded only its queue, would hold the shard
  for the whole partition again: `yield_task_queue_now` keeps the queue active, so the reactor waits
  for its 100 ms preemption.
- **A merge places every write in the last piece whose first key is at or before its own** (O167), the base
  before every one, so a rewritten piece's rows stay between its first key and the next piece's, and **a piece it
  keeps is never changed**: a merge that would change a piece reads it. A condition judged in its piece is judged
  on the whole only while a condition reads its own row and no other. A chain is named in its pieces' order whatever
  archives and offsets they lie at, and every reader takes it in that order, never sorted by offset.
- **A fold of a chain is one pass over its partition** (`IntentReadSupport::fold_all`), and a join builds its
  tree once. A loop of `fold` over a chain's records walks the whole partition once a record, so a merge of a
  partition in hundreds of pieces walked it hundreds of times
  ([item 474](../appendix/resolved/pieces-folded-in-one-pass.md)).

## Performance

Measured in process on europa (2026-11-07) by `the_longest_hold_a_scan_page_makes_on_its_shard`
(ignored), ~~in `bounded_records.rs`~~ since [Resolved #375](../appendix/resolved/page-hold-was-a-shared-cpu.md)
`page_holds::what_a_large_partitions_page_holds_its_shard_for`, a binary of its own that places its shard and
attributes each slow get. In release, one shard, the governor at powersave as the host was. A resident partition of
50 lines was got one get after another for 8 s beside back-to-back scan pages of one archived
partition of kibibyte rows, with `max_record_bytes` at 1 MiB, at 256 KiB, and at a gibibyte, which
writes every partition as one whole record, as before F133. A get waits for whatever its shard's
thread is holding, so a hold shows as a slow get. The gets' p99 was 35 to 45 µs in every arm, and 3 s
of gets alone made none past 1 ms. The third of three runs:

| Partition, kibibyte rows | Records | Pages in 8 s | Gets past 1 ms | Gets past 5 ms | Longest get |
| --- | --- | --- | --- | --- | --- |
| 2 MiB, one whole record | 1 | 385 | 0 | 0 | 0.57 ms |
| 2 MiB, records of at most 1 MiB | 3 | 385 | 0 | 0 | 0.66 ms |
| 15 MiB, one whole record | 1 | 52 | 53 | 1 | 7.7 ms |
| 15 MiB, records of at most 1 MiB | 20 | 52 | 3 | 0 | 1.4 ms |
| 15 MiB, records of at most 256 KiB | 79 | 52 | 1 | 0 | 1.0 ms |
| 64 MiB, one whole record | 1 | 12 | 49 | 11 | 24.8 ms |
| 64 MiB, records of at most 1 MiB | 85 | 12 | 11 | 0 | 2.0 ms |
| 64 MiB, records of at most 256 KiB | 128 | 12 | 15 | 0 | 1.2 ms |

- **The hold is gone.** No get waited 5 ms beside bounded records. Beside one whole record, every page
  of 64 MiB made one wait about 25 ms, its record's checksum and fold.
- ~~**What is left follows the partition's size, not the record's.**~~ **What was left was not the page's.**
  Beside 64 MiB in records, about one get a page still passed 1 ms, and a quarter of the bound made it no
  shorter. It was filed as item 375, the page's fresh memory its first suspect. Attributed since
  ([Resolved #375](../appendix/resolved/page-hold-was-a-shared-cpu.md)), each such get was the shard
  woken and waiting for its cpu. That was cpu 16 on europa, where a node of one shard lands whatever its
  `taskset`, behind another process's thread. With the shard on a core nothing else uses, no get passed
  1 ms beside these pages, through the admin walk or a client's scan.
- **Records are about three quarters of the bound.** The cut is by the rows' counted bytes, which
  count more than these rows archive: 2 MiB came to 3 records and 64 MiB to 85, not 64. Each record
  more is a read and a 16 byte slot more.
- **Writes and gets are unchanged below the bound.** A partition at or under 1 MiB is written,
  logged, indexed and read as before. Above it, a merge serializes the partition in pieces instead of
  whole, and a get validates the pieces it validated as one record before. No lab A/B was taken.

The run's records are under `target/lab/f133/`, which is not committed.

## Tests

| Test | What breaks if F133 is reverted or regresses |
| --- | --- |
| `index::page::tests::a_page_round_trips_chains_and_removals` | Chains in pieces, with and without fragments, read back from a page as written, and a chain without pieces leaves its flags as a page before F133 did |
| `index::page::tests::a_page_reads_back_a_bases_most_pieces` | 127 pieces and 16 fragments in one slot read back as pieces and fragments |
| `index::page::tests::a_page_holds_what_fits` | 127 pieces fit a page and 128 do not, nor 127 with 127 fragments |
| `index::page::tests::a_chain_past_its_slot_packs_its_pieces_in_runs` | 127 pieces back to back stay a cell each; 300 in two archives pack in two runs beside fragments and a fields record and read back whole (O164) |
| `index::page::tests::a_run_breaks_where_a_piece_is_not_back_to_back` | A piece off where `write_record` lays it starts a run; 128 runs are past a slot's count (O164) |
| `index::page::tests::a_page_holds_the_most_records_a_merge_writes_and_their_fragments` | 945 records and 16 fragments fill a page and read back; one more of either does not fit (O164) |
| `index::page::tests::a_runs_offsets_follow_write_records_layout` | `next_offset` is `write_record`'s layout (O164) |
| `map::tests::a_map_packs_pieces_only_once_its_gate_allows` | An ungated map allows 128 records, a standalone one 945, a cluster's 128 below wire 23 and 945 at it (O164) |
| `bounded_records::a_partition_past_128_records_keeps_its_bound` | A partition of about 300 records at the bound is written within it, and reads back by a get, a scan's page, after restarts and with a fragment over its packed pieces (O164) |
| `bounded_records::a_cluster_packs_pieces_only_once_its_wire_is_activated` | A cluster of one cuts at most 128 records at wire 22, and more once 23 is activated (O164) |
| `map::tests::a_logged_chain_is_the_bytes_it_always_was` | A `Chain` intent is the bytes the old definition archived, the archived enum is its old size, and old bytes read back as their chain |
| `map::tests::a_partition_in_pieces_is_replayed_counted_gathered_and_saved` | A `Pieces` intent replayed twice is one chain, a torn one keeps the chain before it, an archive holding only pieces is known and counted, and a commit and an open keep the pieces |
| `sweep::tests::an_archive_only_the_log_names_is_kept` | An archive holding only a partition's piece is kept by the sweep |
| `partitions::tests::a_partition_is_cut_into_records_that_join_back` | 59 seeds of rows of many sizes: every row in one record, in order, no record past its target but by its last row, and the records join back into the partition |
| `partitions::tests::a_partition_is_archived_in_bounded_records` | A small partition is one record, its old bytes; a large one is records of at most the bound that read back whole; a row past the bound is alone; a huge one fills at most ~~128~~ the records it may be written in, 128 or 945, and one 128 hold only past the bound is held within it in more (O164) |
| `partitions::tests::a_partition_in_pieces_and_a_loaded_one_agree` | Every selection a get and an exists makes over a partition held in pieces answers as a loaded one does |
| `partitions::tests::a_partition_held_in_pieces_widens_no_entry` | A sorted partition's entry in its table's map is the size an unsorted one's is: the pieces live behind one allocation, never inline |
| `bounded_records::a_partition_past_the_bound_is_written_in_bounded_records` | Through a server: a partition past the bound is pieces of at most the bound; every selection reads back after restarts; a fragment over its pieces keeps them; an update rewrites it in fresh pieces |
| `bounded_records::an_archive_pass_moves_pieces_and_cuts_a_whole_record` | A pass copies a partition in pieces record for record, and cuts one written whole before F133 |
| `bounded_records::a_scan_page_folds_a_partition_in_pieces_a_record_at_a_time` | A scan's page reads each record alone and hands each out as a piece of at most the bound, folds a fragment over the pieces in steps, and an overlay over them, as the model holds them |
| `bounded_records::a_corrupt_piece_is_refused_by_name` | A piece that fails its checksum refuses its partition by name, to a scan's page and to a get, and the pieces that verified are never handed out without it |
| `bounded_records::a_partition_in_pieces_cuts_and_digests_as_it_does_whole` | A partition in pieces with a fragment over them cuts and digests as the same rows written whole do, its pieces read through the cut's own handles |
| `bounded_records::a_rehome_moves_every_record_of_a_partition_in_pieces` | A rehome from four executors to two copies every piece, and every partition reads back whole |
| `page_holds::what_a_large_partitions_page_holds_its_shard_for` (ignored), ~~`bounded_records::the_longest_hold_a_scan_page_makes_on_its_shard`~~ | The timing above, moved by [Resolved #375](../appendix/resolved/page-hold-was-a-shared-cpu.md) |
| `deploy::inventory` and `deploy::render` tests | The inventory's `max_record_bytes` validates and renders beside the fragment keys |
| `piece_checks::a_gets_load_of_a_partition_in_pieces_holds_its_shard_a_piece_at_a_time` | A get's load of a partition in pieces, each piece's check stretched, holds its shard for the whole load again: a resident get beside it waits all of it ([O165](../appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call)) |
| `bounded_records::a_piece_that_fails_its_check_is_refused_by_name` | A piece that verifies its checksum and fails its check is answered as the pieces before it, or the partition beside it stops reading (O165) |
| `partitions::tests::a_checked_record_becomes_an_archive_only_of_its_own_type` | A record checked as one type becomes an archive of another, or one that did not validate becomes an archive (O165) |
| `page_holds::what_a_large_partitions_page_holds_its_shard_for` with `PAGE_HOLD_PATHS=get` (ignored) | O165's timing, a get's loads of 64 MiB partitions beside a resident get |
| `pieces::tests::every_place_lands_in_its_piece_within_its_reads` | Over 400 seeds of 2 to 945 records, a place lands in another piece than the last whose first key is at or before it, or the search reads past log2 of the records for each piece a place lands in ([O167](../appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole)) |
| `pieces::tests::an_append_reads_the_logarithm_of_its_pieces` | One write past the end of 85 records reads other than seven pieces (O167) |
| `pieces::tests::a_cut_fragments_parts_land_in_the_pieces_its_places_do` | A fragment cut at the read pieces' first keys has a part land in another piece than its rows do (O167) |
| `pieces::tests::pieces_no_cut_wrote_are_refused` | A piece with no row, or first keys that fall, are placed in rather than merged whole (O167) |
| `partitions::tests::a_batch_applied_piece_by_piece_leaves_what_it_leaves_whole` | Over 119 seeds of inserts, deletes, updates and conditions before, between and past the pieces, applied piece by piece, the pieces hold other rows than the batch applied whole, or a piece a row outside its range (O167) |
| `partitions::tests::a_records_first_key_and_a_cut_at_keys_agree_with_its_rows` | A record's first key read from its archive, or a cut at keys, disagrees with its rows (O167) |
| `bounded_records::a_merge_rewrites_only_the_pieces_its_batch_lands_in` | An update of one line rewrites other pieces than its own, or of the first and last lines other than the base and the last piece; with the whole path forced it keeps none (O167) |
| `bounded_records::a_full_chain_over_pieces_rewrites_the_pieces_its_fragments_touch` | A full chain of fragments appended past the end, merged, rewrites more than the last piece (O167) |
| `bounded_records::a_merge_drops_emptied_pieces_and_rewrites_a_thinned_partition_whole` | Deletes that empty pieces, the base among them, keep no other piece, or a partition thinned to a quarter keeps its small pieces (O167) |
| `bounded_records::a_conditional_write_is_judged_in_its_piece` | On a cluster of one, an insert expecting no row between two others, or one refused where a row is, merged in its piece reads back otherwise than it was judged (O167) |
| `bounded_records::a_partition_over_several_archives_cuts_and_digests_as_it_does_whole` | A partition whose merge kept and rewrote pieces cuts or digests otherwise than the same rows in one record (O167) |
| `bounded_records::a_pass_moves_only_the_pieces_in_its_archives` | A pass of an archive moves a piece lying in another, or leaves a piece behind (O167) |
| `bounded_records::a_rehome_moves_every_record_of_a_partition_in_pieces` | Since O167 its partitions lie over two archives as the rehome moves them |
| `page_holds::what_a_large_partitions_page_holds_its_shard_for` with `PAGE_HOLD_PATHS=merge` (ignored) | O167's timing, merges of one-line updates to a 64 MiB partition in pieces beside a resident get, whole and in pieces |

## Related

- [Item 373](../appendix/resolved/whole-record-holds.md), the hold this cures.
- [F61](fragmented-partitions.md), the chains a partition's pieces sit in.
- [F76](paged-archive-map.md), the pages a slot counts its pieces in.
- [F127](folds-in-steps.md), the fold a page's fragments over pieces runs in.
- [X19](../future-work/scans/the-edges.md) and [its decisions](../future-work/scans/contract.md#x19-measured-the-edges-decided-with-the-user-2026-11-07).
- [M24](../future-work/scans/milestones.md#m24-scans-on-one-node), which splits a partition in pieces across pages.
