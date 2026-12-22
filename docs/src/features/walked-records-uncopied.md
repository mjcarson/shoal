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
budget's floor of the largest row, which is the next box, built as [F135](scan-budget-floor.md).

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
[F133](bounded-records.md) folds them. Since
[O189](../appendix/optimizations.md#o189-a-scan-pages-merge-costs-more-a-partition-than-its-work-on-its-rows) each
record is folded by `fold_piece`, and a record a run read, of a partition of one record with nothing over it, is
folded where it lies by `fold_piece` alone, with no chain read or vector made for it; a partition of one record is
handed out with no vector of its pieces (`Handed::Whole`). A resident partition held as its archive's bytes
(`Captured::Shared`) is still copied. Its buffer is the table's, read by a get on that shard, and never
leaves its thread. The page's encode step drew the copy already, as it always did. A listing's page, of fields alone,
shares no such partition since
[O190](../appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page):
its encode step captures it as its fields, so the fold copies none of its inline bytes.

**A record handed out as it lies keeps that it was validated.** Since
[O173](../appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it) the fold
looks at an archived record through what an earlier look kept of it (`Look`), validates it only if nothing was
kept, and the record keeps that it did (`RecordBytes::check`), so the page's rows, aggregate or listing encoder
reads it where it lies with no validation. A resident partition's records are shared keeping that their load
validated them (`SharedRecord`), so its fold validates nothing; its copy is other bytes and keeps nothing, and the
encoder validates it once. Since
[O225](../appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step) a record its read verified against
its checksum is not validated at all: its first look keeps it as its type on the checksum's word
(`RecordBytes::verified`).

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
- ~~**A partition with fragments over it still costs a page about twice its bytes.** Its fold makes pieces of
  the page's own and holds every record it read until the last of them, so its wave draws the read and the
  pieces together.~~ In the lab run's quick round, a merge left an archived 17 MiB partition of kibibyte rows
  with a fragment, and the partition was refused on a four-shard node: it needed 35.8 MB of the node's
  32 MiB. In each of the four rounds, one of the same size with no fragment was served drawing 17.1 MiB.
  Since [O168](../appendix/optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made)
  (2026-11-29) the fold lets each record of the base go once it has read past it, giving its room back, so
  such a partition costs its page its bytes and one record's room. An overlay is folded over its archive the
  same way, and its fold lets its archive's records go too, ~~but its page still draws the archive's read and a
  copy of it before the fold, so X19's overlaid partition still draws twice its bytes (item 377)~~ and since
  [Resolved #377](../appendix/resolved/resident-row-held-once.md) (2026-12-04) its page draws its read and a record's room, never a copy, and a lone
  record past a step's bytes is handed out where its read put it.
- ~~**A resident partition still costs a page about twice its bytes**: a partition shared as its archive
  is copied, and a loaded one's encode steps' parts sit beside the pieces its fold makes. X19's resident
  row is unchanged by this, and a resident partition past half the budget is still refused by name.~~ **A
  resident partition shared as its archive is still copied** off the loop. A loaded one's fold lets each of its
  encode steps' parts go as it passes it, and hands a row past a step out where its step wrote it, so since
  [Resolved #377](../appendix/resolved/resident-row-held-once.md) a resident partition costs its page about its bytes and X19's resident row is held once.
- **Walk reads use no registered buffers** and share no overlapping read, unlike a get's. Each read fills a
  buffer the heap gave it, and a buffer handed out is freed wherever its page is dropped. On the lab, a paced
  walk that handed every row out was 2% slower, disjoint, because its reads spent longer in flight. ~~Fresh
  pages faulted in for each read are the first suspect, not yet attributed~~ It was fresh pages its shards
  pinned as they issued its reads, 37 a MiB read against 2.4 for a walk that dropped its rows, and their time
  covers the walk's extra time in flight. **No build since pays it** (2026-11-30): a walk handed out on another
  thread, a client's scan whose shard drops every record and a scan in partitions keep their device as busy a
  MiB, the walk the least, each under 1.5 faults a MiB, so no pool of read buffers is kept
  ([O169](../appendix/optimizations.md#o169-a-paced-walks-reads-into-fresh-heap-buffers-take-longer-in-flight)).
- **A read that followed a moved partition onto fragments its view did not name draws its fold's pieces
  at the merge**, and may wait for that room while it holds its read: a pass moving a partition under a
  page and writing fragments over it between.
- **The plan sizes buffers by one alignment a table**, the widest of its archives opened so far, since
  every archive of a table is in one directory on one device.
- ~~**The scan budget's default is unchanged**, eight mebibytes a shard, though a page now holds its bytes
  once and the default holds about four pages of the default mebibyte.~~ The default is eight mebibytes a
  shard as it was, and since [F135](scan-budget-floor.md) never less than the largest row the node admits and
  a row's slack, about 64 MiB at the defaults.

## Invariants to uphold

- **No walk's record leaves its executor as a glommio `ReadResult`.** Every walk read fills a heap
  buffer. `what_a_query_carries_between_shards_is_send` holds `WalkPage` and `RecordBytes` to `Send`,
  since `ServerMsg`'s `unsafe impl` would hide them.
- **A read record is at a sixteen byte boundary.** `RecordBytes::read` is its only constructor, and it
  copies one that is not.
- **A record keeps a look only for its very bytes** (O173): `RecordBytes::check` validates before it keeps, ~~a~~
  unless its read verified the record against its checksum (O225), a constructor keeps nothing, and a clone keeps
  it only as a handle to a read record's buffer, never as a copy of bytes of their own.
- **Only a read that verified a record's checksum makes it verified** (O225): `RecordBytes::verified`, called by the
  archive map's shared reads for a format 2 archive alone. A clone keeps it, since a copy holds the bytes the
  checksum covered; a fold's, a capture's or a step's bytes never have it.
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

**On the lab** (2026-11-08), [X19](../future-work/scans/the-edges.md)'s E2 and E4 ran in process on europa
(Ryzen 9 7945HX, the governor at `performance` for each run, four shards in the driver's process, the Optane).
The sides were the tree before F134 (`bb09726f`) and F134 (`6ea6f770`). Each carried X19's spike commits by
hand, on a branch never merged. Each run was one round of both legs, in the order before, after, after,
before, before, after, after, before. A figure is the median of the four rounds, with its range in brackets,
and a result is a pair of disjoint ranges. Every host matched its snapshot afterwards. The records are under
`target/lab/o162/` and are not committed.

*Drawn* is the most a page held of the scan budget. *Longest step* is the most thread cpu that one of the
spike's timed steps took on the shard's loop; those steps are a record's verify and a fold.

E2, one archived sorted partition scanned alone:

| Partition | Budget | Drawn, MiB: before | After | Page, ms: before | After | Longest step, ms: before | After |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 15 MiB of kibibyte rows | 256 MiB | 30.1 | **15.1** | 149 [149, 149] | 149 [148, 150] | 0.13 [0.12, 0.13] | **0.04** [0.03, 0.04] |
| 64 MiB of kibibyte rows | 256 MiB | 128 | **64.3** | 641 [640, 642] | 641 [641, 641] | 0.30 [0.30, 0.35] | **0.06** [0.06, 0.07] |
| 15 MiB of 32-byte rows | 256 MiB | 31.6 | **15.8** | 156 [156, 157] | 156 [156, 156] | 0.25 [0.13, 0.32] | **0.10** [0.10, 0.11] |
| 17 MiB of kibibyte rows | the default, 32 MiB | refused | **17.1** | refused | 169 [169, 170] | - | 0.04 [0.03, 0.04] |
| 17 MiB of 32-byte rows | the default | refused | **17.9** | refused | 178 [177, 178] | - | 0.11 [0.10, 0.12] |
| 32 or 64 MiB of kibibyte rows | the default | refused at once | refused at once | - | - | - | - |

- **A page holds an archived partition once.** Its draw is its bytes plus a few blocks, where before it was
  twice them. A partition past half the budget is served: 17 MiB under a four-shard node's 32 MiB, refused
  before, now takes 169 ms. One past the whole budget is still refused at once, in 50 µs.
- **The page takes as long as it did.** It reads at its device's ceiling of 100 MiB a second, and the copy
  never set that pace.
- **A page's longest step fell** to between a fifth and two fifths of what it was. Both sides time the same
  steps, a record's verify and a fold, except that the fold no longer copies. The run did not record which
  step was the longest.
- **An overlaid or resident partition is unchanged.** 15 MiB of kibibyte rows overlaid drew 30.1 MiB on both
  sides, and resident 60.3, because their folds and encodes make the bytes they hand out (Limitations).

E2's second table puts the same pages beside the foreground. It reads the cell's gets on the scanned shard
alone, then beside back-to-back pages, as a ratio of their p99s:

| Partition | Budget | Get p99 ratio: before | After | Longest step, ms: before | After | Pages in the arm: before | After |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 8 MiB, archived | 256 MiB | 1.17 [1.12, 1.25] | **1.04** [1.03, 1.06] | 0.47 [0.43, 0.50] | **0.09** [0.08, 0.09] | 251 | 251 |
| 15 MiB, archived | 256 MiB | 1.28 [1.26, 1.37] | **1.13** [1.12, 1.20] | 0.30 [0.19, 0.38] | **0.09** [0.08, 0.10] | 134 [133, 134] | 134 [133, 134] |
| 8 MiB, archived | the default | 1.16 [1.13, 1.24] | **1.04** [1.02, 1.06] | 0.46 [0.41, 0.48] | **0.09** [0.09, 0.10] | 251 | 251 |
| 15 MiB, archived | the default | 1.23 [1.15, 1.36] | 1.17 [1.10, 1.32] | 0.37 [0.14, 0.46] | **0.09** [0.06, 0.09] | 134 [133, 134] | 134 [133, 134] |
| The control: 15 MiB in kibibyte partitions | 256 MiB | 3.40 [3.20, 3.59] | 3.15 [3.08, 3.34] | 0.26 [0.19, 0.37] | **0.03** [0.03, 0.04] | 1,179 [1,173, 1,185] | 1,157 [1,152, 1,163] |

- **A get beside an archived partition's pages waits less.** Beside 8 MiB pages its p99 rose 4% where it rose
  17%, disjoint under either budget. Beside 15 MiB it rose 13% where it rose 28% under 256 MiB, also disjoint;
  under the default budget the ranges overlap. Inserts beside the pages were unchanged, at 1.6 to 1.7 times
  their p99 alone on both sides.
- **The control read 2% fewer pages in its arm, disjoint.** This is
  [O169](../appendix/optimizations.md#o169-a-paced-walks-reads-into-fresh-heap-buffers-take-longer-in-flight),
  below.

E4, a filter that keeps nothing over the dense table, a million archived kibibyte partitions. Its pages end at a
bound on work (`drop_work_1m`, `_4m`, `_16m`), or hand out every row (`product`).

What a page held:

| Arm | Most drawn, MiB: before | After | Longest step, ms, paced: before | After | Unpaced: before | After |
| --- | --- | --- | --- | --- | --- | --- |
| Work bound 1 MiB | 2.02 | **1.03** | 0.72 [0.71, 0.73] | **0.02** [0.02, 0.11] | 0.51 [0.45, 0.64] | **0.04** [0.03, 0.06] |
| Work bound 4 MiB | 8.09 | **4.10** | 0.83 [0.74, 0.85] | **0.02** [0.02, 0.11] | 0.61 [0.53, 0.71] | **0.03** [0.02, 0.03] |
| Work bound 16 MiB | 18.7 | **16.4** | 0.82 [0.78, 0.88] | **0.02** [0.02, 0.12] | 0.68 [0.63, 0.73] | **0.03** [0.03, 0.03] |
| Every row handed out | 2.02 | **1.04** | 0.75 [0.72, 0.84] | **0.02** [0.02, 0.11] | 0.53 [0.51, 0.57] | **0.03** [0.03, 0.03] |

What it took:

| Arm | Pace | Page p50, ms: before | After | Page p99, ms: before | After | Whole walk, s: before | After |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Work bound 1 MiB | paced | 30.3 [30.3, 30.5] | 30.2 [30.1, 30.3] | 34.5 [33.6, 35.7] | 34.2 [33.8, 34.9] | 16.30 [16.22, 16.42] | 16.25 [16.19, 16.34] |
| Work bound 4 MiB | paced | 113 [113, 113] | 113 [113, 114] | 121 [120, 121] | 122 [121, 124] | 15.09 [15.08, 15.10] | 15.11 [15.09, 15.18] |
| Work bound 16 MiB | paced | 454 [453, 455] | 453 [453, 453] | 498 [497, 557] | **473** [469, 480] | 15.24 [15.12, 15.34] | 15.19 [15.08, 15.29] |
| Every row handed out | paced | 30.5 [30.5, 30.8] | *31.2* [31.1, 31.4] | 34.4 [34.2, 34.6] | 35.4 [34.4, 35.5] | 16.39 [16.28, 16.45] | *16.69* [16.54, 16.85] |
| Work bound 1 MiB | unpaced | 4.83 [4.82, 4.88] | 4.83 [4.81, 4.85] | 5.41 [5.38, 5.49] | **5.29** [5.25, 5.34] | 2.60 [2.60, 2.63] | **2.58** [2.57, 2.59] |
| Work bound 4 MiB | unpaced | 19.3 [19.2, 19.4] | 19.0 [18.9, 19.3] | 20.0 [20.0, 20.1] | 19.9 [19.6, 20.1] | 2.57 [2.56, 2.58] | 2.54 [2.52, 2.57] |
| Work bound 16 MiB | unpaced | 76.5 [76.2, 76.7] | **74.6** [73.9, 75.3] | 300 [299, 343] | **78.2** [77.2, 81.1] | 2.81 [2.80, 2.85] | **2.50** [2.49, 2.53] |
| Every row handed out | unpaced | 5.01 [4.94, 5.21] | 4.89 [4.87, 5.07] | 5.76 [5.64, 5.93] | **5.49** [5.37, 5.59] | 2.71 [2.68, 2.79] | 2.63 [2.61, 2.72] |

- **A page draws its reads alone**, half what it drew at the small work bounds: 4.10 MiB at a 4 MiB bound,
  where it drew 8.09.
- **No draw waits for room.** At a 16 MiB bound a page drew 16.4 MiB. Before F134, a draw in every run waited
  the budget's 250 ms and was shed (`budget_shed`), so the unpaced pages' p99 was 300 ms against 78 ms now. That
  arm's unpaced walk is 11% shorter.
- **The loop's longest step fell from 0.5–0.9 ms to 0.02–0.12 ms** in every arm. X19 found its longest step in
  a run's record verify, made in glommio's buffer. The same check made in the heap's buffer now takes at most
  0.12 ms. Why it took longer in glommio's buffer is not attributed.
- **A paced page that hands every row out is 2% slower, disjoint**
  ([O169](../appendix/optimizations.md#o169-a-paced-walks-reads-into-fresh-heap-buffers-take-longer-in-flight)).
  Its pages waited longer for their pace, 28.4 to 28.7 ms at the median against 27.7 to 27.9, though both sides
  made as many reads, 8,190 to 8,257 a walk, of the same device bytes. So their reads spent longer in flight, and
  the pace learns a byte's cost from that time. A page that drops its rows paced alike on both sides, and the
  same arm unpaced was no slower. O169 attributed it (2026-11-30): F134's own binaries, run again on europa, kept
  its device busy 1,084 µs a MiB read against 1,046 for the drop arm, disjoint, and traced, its shards took 36.9
  pins a MiB for the device, 45 µs a MiB of them, against 2.4 and 3.3 µs. Today's build keeps its device busy
  524 to 531 µs a MiB at the median handing its rows out and 548 to 550 dropping them, with under a fault a
  MiB pinned.
- **The resident table is unchanged** on both sides (the warm rows of X19's table).

**F133's timing again** ran `the_longest_hold_a_scan_page_makes_on_its_shard` on europa, one shard in
release, the governor at powersave, with `F133_SIZES=15,64`. It ran twice a side, in the order before,
after, after, before. The first run shared the host with a book build for about a minute, and its
bounded-record rows match the fourth's. A get waits for whatever its shard's thread is holding, so a
hold shows as a slow get:

| Partition, kibibyte rows | Records | Gets past 1 ms in 8 s: before | After | Longest get, ms: before | After |
| --- | --- | --- | --- | --- | --- |
| 15 MiB, records of at most 1 MiB | 20 | 3, 3 | 3, 4 | 1.5, 1.5 | 1.5, 1.6 |
| 15 MiB, records of at most 256 KiB | 79 | 3, 2 | 2, 3 | 2.8, 1.2 | 1.1, 3.2 |
| 64 MiB, records of at most 1 MiB | 85 | 9, 12 | 7, 11 | 1.9, 2.0 | 2.0, 2.0 |
| 64 MiB, records of at most 256 KiB | 128 | 15, 15 | 15, 10 | 3.4, 1.2 | 2.1, 2.0 |

No get waited 5 ms beside bounded records on either side.
Item 375's tail is unchanged, though a page's fresh memory was halved, so the copies were not its cause.
~~Nor was anything of the page's~~: each of those gets was the shard waiting for its cpu, cpu 16 on europa,
behind another process's thread ([Resolved #375](../appendix/resolved/page-hold-was-a-shared-cpu.md)).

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
