# F134. A walked record handed out from its read buffer

A scan's page read an archived partition into its wave's run buffer and then handed it out as an
aligned copy, while the run's buffer still held the original. The page drew both from the scan
budget, so an archived partition cost it twice its bytes. X19 drew 30.1 MiB of a four-shard node's
32 MiB budget for a 15 MiB partition, and refused one of 17 MiB.

Now every walk reads its archives into buffers of the heap's, and hands each record out where its
read put it. A page holds an archived partition once, and draws it once.

## Context

[O162](../appendix/optimizations.md#o162-a-walked-archived-partition-is-copied-while-its-runs-buffer-holds-it)
was found by [Resolved #370](../appendix/resolved/scan-partition-past-its-budget.md)'s fix.
[X19](../future-work/scans/the-edges.md#what-it-says-for-the-design)'s decisions made it required before
M24: a row that cannot be split is never refused for size. A page that holds each archived row once
scans two 16 MiB rows at once on a node of four shards, where it scanned one. It is a box of its own on
[the scans plan](../future-work/scans/whats-left-todo.md#the-work-beside-the-gates), beside the scan
budget's floor of the largest row, which is the next box.

**The copy was not only for alignment.** A `WalkPage` crosses threads. Its answer reaches whoever asked
from the executor hosting its tablet, through a `kanal::Sender` inside `ServerMsg::Walk`, and
`ServerMsg` is `Send` by an `unsafe impl` that checks none of its fields. A glommio `ReadResult` is not
`Send`: it is reference counted with an `Rc`, and its buffer may be memory registered with the
executor's ring. Copying a record into an `AlignedVec` was what let it cross.

[F110](store-checks-in-place.md) met the same constraint in the object store. A read whose answer
crosses to a shard there fills a buffer of the heap's: the glommio fork's `read_into_at`, into an
`OwnedDmaBuffer`, which is `Send`. Since [item 228](../appendix/resolved/aligned-records.md) every
archive record starts at a sixteen byte boundary, and a direct read starts at a block, so a record
lies at a boundary in its buffer too. Nothing about a record needs a copy once its buffer can cross.

## What it does

**`RecordBytes`** (`shoal-core/src/server/tables/partitions.rs`) is a record as a walk hands it out.
It is one of two things:

- a range of a heap buffer a read filled, shared with that read's other records through
  `bytes::Bytes` and held as long as any of them is;
- bytes of its own: a copy, or what a fold or a capture made.

`RecordBytes::read` is the only way to make the first kind. It copies a record that lies off a
sixteen byte boundary, as an archive written before item 228 may hold one, so every record of either
kind is accessed where it lies. `is_read` says which kind a record is. Its `Debug` prints its length
and kind, never its bytes, and it is `StableBytes`, so it can back a `ValidatedArchive`.

**The archive map reads into heap buffers for a walk** (`fs/map.rs`):

- `read_run_shared` reads a run's span in one `read_into_at`, aligned out to the file's blocks at
  both ends, and slices each record out of the one buffer.
- `read_record_shared` reads one record the same way.
- `ChainRead` is generic over its record type, and `read_records` and `read_records_from` read either
  kind through `RecordRead`. Its implementations return the read's own future, so a get's chain read
  nests no deeper than before, and the hotpath build's recursion check is unmoved.
- **The checks are the ones a `ReadResult` read makes**, in one helper both use. `verified_range`
  holds a record to its checksum and `record_range` holds a buffer to its length, each counting a
  failure once and refusing it `CorruptArchive`. A slice is taken only of a range the checks judged
  inside the buffer, so a torn record is refused, never a panic. At an archive's end the device returns
  less than the aligned length, and each record's own check judges that.
- `read_alignment` is the widest direct I/O alignment of any archive the map has opened, or
  `UNKNOWN_READ_ALIGN` (4096) before it has opened one. `read_buffer_len` sizes a span's buffer by it.

**Every walk page reads this way**, a driver's and a scan's alike, since both read in runs since
[F129](drivers-on-the-rebuilt-walk.md): the run reads, a chain read alone, the merge's own reads, and an
overlay's archive after its encode steps.

**A record whose every row is live is handed out as it lies.** `WalkedPartition::bytes` and `more` are
`RecordBytes`. A table's `WalkFold` returns a `Folded`:

- `AsItLies` with its live rows, for an archived record handed in alone;
- `Strip`, for an archived record holding a tombstone. No merge writes one, since compaction drops
  deleted rows ([partitions](../tables/partitions.md)). Its page draws the copy, then hands the record back
  as a whole copy whose tombstones are to be taken out: the fold's existing arm.
- `Made` with its rows and bytes, for a resident copy or an overlay over its archive.

`fold_apart` hands every live record of a partition out in its order, a step taken after each, as
[F133](bounded-records.md) folds them. A resident partition held as its archive's bytes
(`Captured::Shared`) is still copied. Its buffer is the table's, read by a get on that shard, and never
leaves its thread. The page's encode step drew the copy already, as it always did.

**A page draws what it holds, once.**

- A wave draws the heap buffers its reads fill, in whole blocks, and the copies its reader makes of a run
  whose records fill less than half its buffer. So a page of scattered small records holds their bytes,
  never a block each.
- It also draws a copy of any record off a boundary, and copy room only for the pieces a fold over
  fragments makes, which is known from the view's chain before the read.
- The merge draws a fold's pieces where its read followed a partition onto fragments the view did not
  name, and the buffers of any read it makes alone.
- It gives back what the page's reader let go: a copied run's buffer, a failed run's whole draw. It
  gives back, too, a partition's own read buffers once a fold has replaced them or it handed nothing out.

**Item 376 is fixed on the way.** A dead archived partition counts the bytes it read toward its page's
bound again ([Resolved #376](../appendix/resolved/dead-archived-bytes-counted.md)).

The drivers read a page's rows in place too. `walked_unsorted`, `walked_sorted`, `walked_stripe` and
`walked_object` access a record where it lies when it is at a boundary, which every walked record is, and
copy only otherwise. The reclamation driver lets a page go once it has read its rows, before it reclaims
their entries.

## Design choices

- **Heap buffers for every walk, not a `ReadResult` kept on its executor.** The page's answer crosses
  threads, and a client's scan crosses until a scan's connection is handed to its slot, which is work
  after M24. One kind of read serves the drivers and the scans, so a driver's page does not read
  differently from a scan's.
- **`Bytes::from_owner` and `slice`**, the object store's own way to share a heap read
  ([F110](store-checks-in-place.md)). A record's handle is an atomic count beside its range, and its
  buffer is freed by whichever thread drops the last one.
- **A record handed out holds its run's whole buffer**, and the page's draw covers it until the page's
  answer is dropped. The permits stay with the page, as [F118](scan-budget.md) has them, rather than
  moving into each buffer. A page's buffers live as long as its answer anyway, and per-buffer permits
  would need a permit split.
- **A run its records fill less than half of is copied out, and its buffer let go.** A direct read
  reads whole blocks, 512 bytes on the lab's devices and 4 KiB on a drive formatted so. A lone record of
  200 bytes would hold up to two blocks and be drawn as both. Judged by the run's own buffer, the copy
  is never more than the buffer, and is made only where it saves memory.
- **The wave draws whole blocks**, what the device reads, at the widest alignment the table's archives
  have shown. Before any is opened that is 4 KiB, which a draw made then overcounts and never undercounts.
- **`Folded::Strip` and not a probe of its own.** A record holding a tombstone is handed back to the fold
  as a whole copy to strip, the arm a resident copy with tombstones already takes, so no table needs a
  second walk function for a path no merge writes.
- **Item 374's invariant is restated, not dropped.** A partition's need is its read alone unless
  fragments lie over it, and only those pieces are drawn ahead. A read that followed a moved partition
  onto fragments draws at the merge, the one place a page may now wait while it holds a read.

## Alternatives rejected

- **Keep `ReadResult` and copy only when a page crosses threads.** A client's scan crosses until its
  connection is handed to its slot, so it would copy nearly always, and the draw would still have to
  count both.
- **An `unsafe impl Send` over a page of `ReadResult`s.** A `ReadResult`'s `Rc` count and its buffer
  belong to its executor; a drop on the asker's thread races the executor's own handles of the same read.
  The Send test now holds the page to it.
- **A copy threshold by size.** How much of a block a record wastes depends on the device's block, so the
  rule is the run's buffer against its records, not a byte count.
- **Hand out a record with its tombstones and let readers skip them.** The client's reader refuses a
  tombstone ([F132](whole-partitions-in-answers.md)), and a deleted row's sort key would leave the node.
- **A probe beside the fold (`WalkLive`)** that says whether a record is whole before anything is made.
  It was the first design. It costs a function pointer in every table's walk for a path no merge writes,
  and `Folded::Strip` reuses an arm the fold has.

## Limitations

- **A record handed out holds its run's whole buffer**: the other partitions' records of the run, the
  bytes between them, and the blocks at either end, until the page's answer is dropped. A run its
  records fill half of or more is held whole.
- **A resident partition still costs a page about twice its bytes**: a partition shared as its archive
  is copied, and a loaded one's encode steps' parts sit beside the pieces its fold makes. X19's resident
  row is unchanged by this, and a resident partition past half the budget is still refused by name.
- **Walk reads use no registered buffers** and share no overlapping read, unlike a get's. Each read pins
  its pages for the I/O instead. The lab's figures below are the measure.
- **A read that followed a moved partition onto fragments its view did not name draws its fold's pieces
  at the merge**, and may wait for that room while it holds its read: a pass moving a partition under a
  page and writing fragments over it between.
- **The plan sizes buffers by one alignment a table**, the widest of its archives opened so far, since
  every archive of a table is in one directory on one device.
- **The scan budget's default is unchanged**, eight mebibytes a shard, though a page now holds its bytes
  once and the default holds about four pages of the default mebibyte.

## Invariants to uphold

- **No walk's record leaves its executor as a glommio `ReadResult`.** Every walk read fills a heap
  buffer. `what_a_query_carries_between_shards_is_send` holds `WalkPage` and `RecordBytes` to `Send`,
  since `ServerMsg`'s `unsafe impl` would hide them.
- **A read record is at a sixteen byte boundary.** `RecordBytes::read` is its only constructor, and it
  copies one that is not.
- **A walked partition's bytes are held no longer than its page's draw.** `WalkPage` and
  `PartitionBody` hold both, and a driver that reads a page's rows drops the page before it awaits
  anything long.
- **A wave draws whole blocks** at the map's read alignment, the widest of the table's archives. All of a
  table's archives are on one device, so its reads share one alignment.
- **Copy room is drawn ahead only where a fold will make bytes**: a chain with fragments, a run its
  records fill little of, a record off a boundary. The merge judges a fold by the chain it read, not the
  view's.
- **A record is judged by one check whatever holds its buffer** (`verified_range`, `record_range`),
  counted once, and a buffer is sliced only within a range those checks judged inside it.
- **Only what is let go is given back**: a copied run's buffer, a failed run's draw, and the buffers of a
  read a page held for one partition alone, once a fold replaced them or the partition handed nothing
  out. A run's record is never given back alone, since its buffer is shared.

## Performance

**In process** (`cargo test`, europa, debug builds):

- An archived partition of 1.5 MiB under a scan budget of 2 MiB is handed out, its page drawing its bytes
  once and a few blocks beside them. Before, it was refused for 3,203,760 bytes, twice its size
  (`an_archived_partition_past_half_the_budget_is_handed_out_from_its_reads`, on the tree before:
  `needs a scan's page to hold 3203760 bytes, past the whole scan budget of 2097152`).
- Six runs of one 4 KiB record each draw 27,648 bytes, six buffers of 4,608, where they drew 49,200, their
  spans and their copies (`a_scan_page_keeps_its_reads_in_flight`).
- Two pages of 1.42 MiB partitions read at once under a budget of 4 MiB, where the second was shed until
  the first let go (`two_pages_of_partitions_the_budget_holds_once_each_read_at_once`).

**On the lab**: [X19](../future-work/scans/the-edges.md)'s E2 and E4, in process on europa, before and
after, follow.

## Tests

| Test | Where | Breaks if |
| --- | --- | --- |
| `an_archived_partition_past_half_the_budget_is_handed_out_from_its_reads` | `shoal/tests/scan_edges.rs` | An archived partition is copied again, its page drawing twice its bytes and refusing it past half the budget |
| `two_pages_of_partitions_the_budget_holds_once_each_read_at_once` | `shoal/tests/scan_edges.rs` | A page holds an archived partition twice, so a second page waits for the first's room |
| `a_page_holds_no_read_while_it_waits_for_its_copy` | `shoal/tests/scan_edges.rs` | A wave reserves no room for the pieces a fold over fragments makes, and a page holds its read while it waits for them (item 374's invariant, restated) |
| `a_wave_reads_no_further_ahead_than_its_budget_holds` | `shoal/tests/scan_edges.rs` | A wave plans past its first partition what the budget cannot hold beside it (item 370), under a budget each partition alone now fits |
| `a_partition_no_scan_budget_holds_is_refused_by_name` | `shoal/tests/scan_edges.rs` | An archived partition past the whole budget, or a resident one past half, is shed rather than refused by name |
| `a_page_over_dead_partitions_ends_at_its_bound_whatever_its_budget` | `shoal/tests/scan_edges.rs` | Item 376: a dead archived partition counts nothing toward its page's bound |
| `a_runs_records_are_handed_out_from_its_one_buffer` | `shoal-core/src/server/tables/walk/reads.rs` | A run's records are copied out of its buffer, or lie anywhere but their own offset's place in it, or the page draws more than the buffer |
| `a_run_its_records_fill_little_of_is_copied_out` | `shoal-core/src/server/tables/walk/reads.rs` | A small record pins its run's blocks, or its copy is not drawn before the read |
| `a_scan_page_keeps_its_reads_in_flight` | `shoal-core/src/server/tables/walk/reads.rs` | A wave's reads are not drawn as the buffers they fill before they are issued, or a copy is drawn for a record handed out as it lies |
| `a_record_in_a_run_is_verified_as_a_lone_read_is` | `shoal-core/src/server/tables/walk/reads.rs` | A heap run read judges a record otherwise than `read_run_each` and a lone read do, or counts it otherwise |
| `a_record_off_a_boundary_is_copied_and_one_on_it_is_kept_where_it_lies` | `shoal-core/src/server/tables/partitions.rs` | A read record off a sixteen byte boundary is handed out where it lies, or one on it is copied |
| `what_a_query_carries_between_shards_is_send` | `shoal-core/src/server/messages.rs` | A walk's page carries a glommio read's buffer across threads |

## Related

[O162](../appendix/optimizations.md#o162-a-walked-archived-partition-is-copied-while-its-runs-buffer-holds-it),
built here; [O144](../appendix/optimizations.md#o144-a-scan-page-holds-its-reads-beside-the-partitions-folded-from-them),
moot since; [F110](store-checks-in-place.md), whose heap reads this follows; [F118](scan-budget.md),
[F125](page-reads-in-runs.md) and [F133](bounded-records.md), whose draws, runs and records it changes;
[F132](whole-partitions-in-answers.md), whose body's roots are now where the device put them;
[Resolved #370](../appendix/resolved/scan-partition-past-its-budget.md),
[#374](../appendix/resolved/scan-draws-held-and-waited.md) and
[#376](../appendix/resolved/dead-archived-bytes-counted.md);
[X19](../future-work/scans/the-edges.md), which priced it.
