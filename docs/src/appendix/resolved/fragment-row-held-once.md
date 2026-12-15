# 481. A lone row past half the scan budget in a fragment was held twice and refused by name

## Symptom

A scan of a sorted table ends at a partition with a fragment over its base, refused `ResponseTooLarge` by the
partition's key, though its node admitted the row. The fragment holds one row past half the node's scan budget, written
over the partition since its last merge. Every ask is refused until a merge writes the row into the base. The same
happens on a whole page, under new rows written over the archive since, and on a client's split pages.

[Resolved #377](resident-row-held-once.md) made every other row past a step's bytes cost its page its bytes once: a
resident part's, an overlay's and a base record's. A fragment's was left as item 481.

**Not at the defaults.** Item 481 was filed as "a row past 32 MiB written over a partition already past a record's
bound" at the defaults. That cannot happen. A merge writes a batch as a fragment only where it counts within the record
bound (`split_fragments`, `shoal-core/src/server/tables/storage/fs/compactor.rs`), 1 MiB by default. Past it, the
partition is written whole. A node's scan budget is at least the largest row it admits and 64 KiB
([F135](../../features/scan-budget-floor.md)), 64 MiB by default. So a refusal needs a record bound past half the
budget: a raised `max_record_bytes`, or a node whose row bound and scan memory are both small. At the defaults a lone
row in a fragment, up to 1 MiB, was copied and held twice, never refused.

## Cause

**A fragment lies over every record of its base**, so a fold holds each fragment to its end and writes its rows again
into the page's pieces (`walk_pieces`, `shoal-core/src/server/tables/persistent/sorted.rs`). A fragment's lone row was
held as the fragment's read and again as the piece it was written into.

**The refusal was the draw, before anything was read.** A page draws a partition's reads and the room its fold makes
pieces in together, before it reads them, so it never holds its reads while it waits for room
([item 374](scan-draws-held-and-waited.md)). That room, `fold_room_over` (`shoal-core/src/server/tables/walk.rs`),
was the largest record of the base within the bound, every fragment's bytes and a step. A fragment's bytes were drawn
twice, as its read and as fold room, so a fragment past half the budget was refused at once
(`PageDraws::cover_ahead`, item 370). Five draws used that room:
- a wave's (`walk/reads.rs`);
- an overlay's, in `encode_in_steps`, and O163's projection of it (`judge_projected`);
- an archived partition's fold where its read followed it onto fragments;
- a split page's window, overlaid (`split_overlaid`) or archived.

**Nothing says a fragment is one row until it is read.** An `ArchiveEntry` is an archive, an offset and a size, and a
chain's live row count ([O203](../optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)) counts
its base and pieces alone. A fragment of one row of 1.8 MB and one of 1,750 rows of a kibibyte look the same to a page
about to draw for them.

## Evidence

**Established by reproducing it.** The three rows below were written first and run against the unfixed tree. Each
refused:

```text
a_lone_row_in_a_fragment_past_half_the_budget_is_served, over an archived partition:
WalkRefusal { code: ResponseTooLarge, msg: "partition 20bfea6723380d78 needs a scan's page to hold 3880296 bytes,
past the whole scan budget of 3145728; raise resources.scan_memory", applied: None, shed: Some(Budget) }

the same, under new rows written over the archive:
WalkRefusal { code: ResponseTooLarge, msg: "partition d0aa3509a2d0dd24 needs a scan's page to hold 3882584 bytes,
past the whole scan budget of 3145728; ..." }

a_lone_row_in_a_fragment_is_served_on_split_pages:
WalkRefusal { code: ResponseTooLarge, msg: "partition 8f629f62287371ff needs a scan's page to hold 1877912 bytes,
past the whole scan budget of 1310720; ..." }
```

- **The partitions.** A row of 1.8 MB in a fragment over a hundred kibibyte rows, under a budget of 3 MiB at a record
  bound of 4 MiB; on split pages, a row of 800 KB over a hundred rows, under 1.25 MiB at the default bound.
- **The figures.** About 3.88 MB is the fragment's read, its fold room as much again, the base and a step. Each test
  confirmed its fragment first: a driver's walk read the partition in two reads or more, its base and its fragment.
- **Its control.** `a_fragment_of_many_rows_past_the_budget_is_refused_by_name` passed on the unfixed tree as it does
  on the fixed one: a fragment of many rows past half the budget was refused, and still is.

## The fix

**A fragment of one live row past a step's bytes is handed out where it lies**, as a base record's lone row has been
since item 377, so its page holds it once:

- **The fold says which fragments are lone.** `walk_pieces` asks `lone_row` of each fragment as it validates it.
- **The merge marks the row.** `DiskRows::fill` says the head is a fragment's lone row (`Kept::Fragment`) where the
  newest fragment holding its key is lone. A part's row at that key still wins, and a window's bounds still pass over
  it, so such a row is never kept.
- **It keeps its place and is placed at the end.** The fold keeps its place among the pieces (`FoldedPieces::keep`).
  Once it is done with every fragment, it places the fragment's own bytes there. Its read's room becomes the piece's
  (`FoldRoom::kept_fragment`), never given back nor drawn again.

**Where a fold's room could never fit, the page draws the least**, as decided with the user (2026-12-15):

- **Two figures.** `fold_room_over` returns a `FoldAhead`. Its `most` is what it was. Its `least` leaves out every
  fragment of a step's bytes or more, as if each were a lone row the fold hands out where it lies.
- **Judged by the partition alone.** `FoldAhead::beside` draws the most wherever it fits the whole budget beside the
  partition's own hold: its reads, and under an overlay its steps' parts. Otherwise it draws the least.
  - It never weighs what else the page holds. A partition the most fits alone is shed from a full page as before, and
    fits the next page.
  - Every draw of fold room goes through it: the wave, the overlay, the followed read and both split windows.
- **The projection takes the least.** O163's `judge_projected` refuses only what the page could never hold whatever
  its fragments hold.
- **What the least leaves out is drawn as made.** The fold draws any piece it makes past the room as it makes it
  (`FoldRoom::made`), as a record past the bound of many rows always was. A lone row's fragment makes none. A fragment
  of many rows the budget could never hold is refused by name once its pieces pass the budget, after its read rather
  than before it.

Every page that fit its budget before draws what it drew. A partition with a lone row in a fragment that fits draws it
twice ahead as before, but its fold no longer copies the row, and its page holds it once.

**Two of item 377's rows overlay again.** Since item 453 a standalone insert into an evicted partition reads it back
whole, so new rows over an archive are no longer an overlay unless the insert is blind. Two of item 377's rows lost
their overlay to it and passed without testing one:
- `an_overlaid_row_past_half_the_budget_is_served`: its page read no archive (`reads` 0);
- `a_row_past_half_the_budget_is_served_on_split_pages`: its overlay cases read only the small groups' 5,840 bytes from
  archives.

Each now writes its rows over the archive blind (`faults::blind_sorted_inserts`, under its binary's `turn()`):
- the first is held to reading its archive;
- the second reads 1,439,480 and 1,503,936 bytes from archives.

## Alternatives rejected

- **Always draw the least**, never fold room ahead for a fragment of a step or more. Every lone row's fragment would
  be drawn once. But a fragment of many rows would have its pieces drawn as made on every page, so its page could hold
  its reads while it waits for room. That is [item 374](scan-draws-held-and-waited.md)'s hazard, and it would apply to
  every such page, not only to one the budget could never hold. The user chose the fallback (2026-12-15).
- **The fold alone, the draws as they were.** The fold would no longer copy the row, but a lone fragment row past half
  the budget would still be refused by the draw, so the item would stay open for its refusal.
- **Count a fragment's rows in the archive map**, beside O203's count of its base and pieces. A page would know a
  lone fragment before it drew. It changes the index slot's layout and needs a wire to gate it, for a partition no
  default node can be refused.
- **Give back a lone fragment's room once the fold finds it.** `PageDraws::release` only lowers what a page counts it
  holds. Its permits stay with it until it ends, so another page gets nothing back, and the draw that refused the
  partition has already been made.
- **Lone-ness from a fragment's span**, which O172's split pages learn and the map keeps. A span of one key and a step's
  bytes is almost surely a lone row. But it is known only once a split page has read the fragment, so it would be a
  second way for the same draw.

## Invariants to uphold

- **A fragment handed out where it lies is one live row of at least a step's bytes, and the newest holding its key.**
  `DiskRows` takes the newest fragment's entry at every key, so an older fragment's row at a lone fragment's key is
  hidden, never kept.
- **A part's row at a lone fragment's key wins**, and the fragment's row is taken and passed, never kept. So is one at
  or before a part's start, or past a window's bounds.
- **A kept fragment's bytes are placed only once the fold is done with every fragment.** `fragment_rows` borrows each
  fragment across every record of the base, so a fragment can be moved into the pieces only after it is dropped. A fold
  shed before then gives its read back with the others.
- **`FoldRoom::new` takes each fragment's read need in the order the fold reads them**, oldest first, as the chain
  names them. A split window's are the fragments that meet it, in `KeptFragments::entries`' order.
- **The least room is used only where the most could never fit beside the partition's own hold.** Judged with the
  page's other holdings, a page with others on it would fall back for a partition that fits alone. A fragment of many
  rows would then be read and refused, where shedding the page short leaves it to the next.
- **The fold may draw past the room ahead**, so a fragment of many rows under the least room is drawn as made, refused
  at once past the whole budget (`PageDraws::cover`).

## Still open

- **A lone row's fragment within the budget is drawn twice ahead.** Its page draws the most wherever it fits, so it
  takes twice the row from the budget, though it holds it once and its fold no longer copies it. Drawing it once needs a
  page to know it is one row before it draws: a count in the map, rejected above.
- **A fragment of many rows the budget could never hold is read before it is refused**, where it was refused before
  its read. Only such a partition, which is refused either way, pays the read.
- **A fragment of many rows past half the budget is refused**, a row past a step among them or not: its rows cannot be
  cut out of its record. A merge writes them into the base.
- **A partition spread past the records its map allows**, from [Resolved #377](resident-row-held-once.md)'s Still open,
  is unchanged.
- **`bounded_records.rs`' lone-row walk tests no overlay** since item 453. Its two overlay cases walk a resident
  partition (`reads` 0, `resident` 1). The binary has no lock its tests all take, and `blind_sorted_inserts` is process
  wide by table, so it was filed rather than fixed here: the plan's `lone-walk-overlay-since-i453`, found on the way.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_fold_room_falls_back_to_its_least_only_past_the_budget` (`shoal-core/src/server/tables/walk.rs`) | The room has no least, and no fallback |
| `a_fold_room_keeps_a_fragment_it_hands_out` (same) | The room cannot keep a fragment's read as its piece |
| `a_lone_row_in_a_fragment_past_half_the_budget_is_served` (`shoal/tests/scan_edges.rs`) | A row of 1.8 MB in a fragment under 3 MiB is refused needing 3,880,296 bytes, and 3,882,584 under new rows |
| `a_lone_row_in_a_fragment_is_served_on_split_pages` (`shoal/tests/scan_pages.rs`) | A row of 800 KB in a fragment on a client's split pages under 1.25 MiB is refused needing 1,877,912 bytes |
| `a_fragment_of_many_rows_past_the_budget_is_refused_by_name` (`shoal/tests/scan_edges.rs`) | Nothing: it was refused before its read and still is, after it; this holds the fallback to refusing it by name with every draw given back |
| `an_overlaid_row_past_half_the_budget_is_served` (`shoal/tests/scan_edges.rs`) | Nothing of this fix. Its writes blind again, it fails if an insert reads its partition back whole, so no overlay lies over the archive |
| `a_row_past_half_the_budget_is_served_on_split_pages` (`shoal/tests/scan_pages.rs`) | Nothing of this fix: its overlay cases write blind again, so they cut an overlaid partition, not a resident one |

## Related

- [Resolved #377](resident-row-held-once.md), which filed this, and whose lone parts and records this extends to
  fragments.
- [F135](../../features/scan-budget-floor.md), the floor this holds a fragment's row to once.
- [O168](../optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made),
  the fold's room, whose fragments this gives a least.
- [Item 374](scan-draws-held-and-waited.md), why a page draws its fold room ahead with its reads, and why the least is
  only a fallback.
- [O163](../optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused),
  whose projection now takes the least.
- [F61](../../features/fragmented-partitions.md) and [F133](../../features/bounded-records.md), the fragments and the
  record bound that keeps a fragment within it.
