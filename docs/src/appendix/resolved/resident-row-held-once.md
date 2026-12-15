# 377. A resident or overlaid row past half the scan budget was refused by name

## Symptom

A scan of a sorted table ends at a row past half its node's scan budget, refused `ResponseTooLarge` by its partition's
key, though the node admitted the row. The row is one of:

- **resident**, written since the last merge and still in memory;
- **archived under an overlay**, with rows written over its partition since;
- **new over its partition's archive**.

[X19](../../future-work/scans/the-edges.md#what-it-says-for-the-design) decided that no row is refused for size.
[F135](../../features/scan-budget-floor.md) floors every node's scan budget at the largest row it admits and a row's
slack, which holds a row once. An archived row is held once, handed out where its read put it
([F134](../../features/walked-records-uncopied.md)). These rows were held about twice, so past half the budget they were
refused. At the defaults that is a row past 32 MiB, under a node's request body bound of 64 MiB.

A resident sorted partition past half the budget was refused the same way on a page that hands partitions out whole, a
tablet's walk as a scan. A client's split page cuts such a partition ([F142](../../features/split-partitions.md)), but
not a row.

## Cause

A page held every row it took twice: in the buffer that read it or a step wrote it, and in a piece its fold wrote it again
into.

- **A resident partition in pieces.** Each encode step takes a piece of the partition's rows, at most a step's bytes and
  at least one row (`piece_ref`, `shoal-core/src/server/tables/partitions.rs`). A row past a step's bytes ended the piece
  it was taken into, beside the rows before it. `encode_in_steps` (`shoal-core/src/server/tables/walk.rs`) kept every
  step's part and then folded them (`walk_pieces`, `shoal-core/src/server/tables/persistent/sorted.rs`): every live row
  deserialized and written again into pieces of a step's bytes. The parts were kept to the fold's end, and the page drew
  room for the pieces beside them before the fold began: twice the partition.
- **An overlay.** `encode_in_steps` drew the archive's read and a copy of both the parts and the archive before it read
  the archive (`cover_ahead(read_need, parts + archive)`), and folded with `FoldRoom::unbudgeted()`.
  [O168](../optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made)
  made the fold let each record go as it passes it, but, as the user chose, left this caller's draws as they were. Even
  with O168's room, a fold holds a record and the piece its rows are written into: a row past half the budget in a
  record of its own is still twice.
- **O163's projection** judged a resident partition by its first piece as twice the parts, beside an overlay's read and
  a copy of the archive (`projected_hold`), so it refused at the first step whatever the fold held.

An unsorted row never had either: a step takes it whole and the page hands it out where the step wrote it.

## Evidence

**Established by reproducing it.** The rows below, run against the unfixed tree (the test files of this change in a
worktree at `e3d60152`), each refused:

```text
a_resident_row_past_half_the_budget_is_served: WalkRefusal { code: ResponseTooLarge, msg: "partition
20bfea6723380d78 needs a scan's page to hold 3570054 bytes, past the whole scan budget of 3145728; raise
resources.scan_memory", applied: None, shed: Some(Budget) }

an_overlaid_row_past_half_the_budget_is_served: WalkRefusal { code: ResponseTooLarge, msg: "partition
20bfea6723380d78 needs a scan's page to hold 3824968 bytes, past the whole scan budget of 3145728; ..." }

a_resident_partition_past_half_the_budget_is_served: WalkRefusal { code: ResponseTooLarge, msg: "partition
20bfea6723380d78 needs a scan's page to hold 3218336 bytes, past the whole scan budget of 2097152; ..." }

a_row_past_half_the_budget_is_served_on_split_pages: WalkRefusal { code: ResponseTooLarge, msg: "partition
8f629f62287371ff needs a scan's page to hold 1615104 bytes, past the whole scan budget of 1310720; ..." }

every_walk_of_a_lone_row_past_a_step_hands_out_what_a_get_reads:
resident: a line past a step shares a piece of 51 lines
```

The resident row of 1.8 MB under a budget of 3 MiB needed 3.57 MB, and the archived one under two new rows 3.82 MB.
A first run of the split-page row needed 1,889,296 bytes where the last needed 1,615,104: what a page's steps take
varies with the row cost its shard has learned, and either is past the budget.
`an_unsorted_resident_row_past_half_the_budget_is_served` passed on the unfixed tree as it does on the fixed one: an
unsorted row was already held once.

## The fix

**A row past a step's bytes is never copied by a fold.** It is handed out in the buffer that holds it, and every other
part and record is let go as the fold passes it.

- **A step takes such a row alone.** `piece_ref` ends a piece before a row whose own count reaches the piece's bytes,
  unless that row is the piece's first, so the row is a part of its own.
- **The fold hands a lone row out where it lies** (`walk_pieces`). It is one live row of at least a step's bytes
  (`lone_row`). It is handed out as one of the page's pieces, the piece being filled made first so the pieces keep
  their order, and never deserialized nor written again. That holds for:
  - a part, at its place in the merge: an archived row at its key is hidden by it, and archived rows on either side are
    folded as before;
  - a record of the base, where no part's row and no fragment's holds its key (`DiskRows::head_is_lone`). A record past
    the table's record bound is such a row, since a merge halves any record past the bound while it holds two.
- **The fold owns its parts and lets each go.** Each part's rows are held apart from its bounds (`HeldPart`), validated
  once as the fold reaches them, read again from where the fold had got to beside each record of the base
  (`PartState`), and dropped once the fold is done with the part. Nothing borrows a part across records.
- **Its room says so** (`FoldRoom`):
  - `parts` takes what each part's step drew (`WalkPart::drawn`);
  - `part_passed` gives a part's draw back as the fold passes it;
  - `kept_part` and `kept_record` keep what was drawn for a row handed out where it lies as that piece's, never drawn
    again;
  - `ended` gives back the rest, shed or not.
- **The draws.** `encode_in_steps` folds with a budgeted room, and an overlay draws its read and the room its fold makes
  pieces in (`fold_room_under`): a record of its base within the record bound, its fragments and a step. That replaces
  a copy of the parts and the archive. `fold_room_over` leaves out every record past the bound, for the wave, a split
  window and a fold over fragments alike, since the fold never copies one. `split_overlaid` lets the room give its parts
  back.
- **O163's projection counts the parts once** (`projected_hold`): the parts, an overlay's read, and the fold's room, a
  step's with no archive. Its check before each further step asks for a step's room beside what the page holds
  (`refuse_past(STEP)`), where it asked for a copy of every part taken so far.
- **A split page under an overlay holds no row it does not hand out** (`split_overlaid`,
  [O172](../optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page)).
  Its first step is taken before its window of the archive is known:
  - a first step that took a lone row lets it go before the window is read and keeps its key; a step takes it again
    once the window, as the map holds it after any move, reaches it, and otherwise the page hands out the window's
    archived rows alone, under a part of no rows of its own, and leaves the row to the next page;
  - `clamp_parts` lets go of a part's own rows, and gives back what its step drew, where they all lie past the
    page's cut, keeping the part's bounds, which say where the fold lays the archive's rows.

A page now holds a partition's parts once, beside the pieces made since the last part it let go and, under an overlay,
its read and a record's room. A lone row past half the budget costs its page its bytes and that room. A resident
partition of small rows past half the budget is served too, where it was refused.

## Alternatives rejected

- **A floor of twice the row** (F135's alternative). The budget would be 128 MiB on every node of fewer than sixteen
  shards at the defaults, the user's reason against it then, and it would only hide the copy.
- **O168's room alone for an overlay**, the fix direction this item first named. It holds an overlaid partition of many
  records about once, but a lone row in a record of its own is still its record and its copy, and a page can never
  hold that past half the budget. The user chose to hold a row once (2026-12-04).
- **Handing out every resident part as it lies**, with no fold of non-overlay parts at all. It would save the fold's
  copy of every resident partition, but it would hand out as many pieces as the steps took, cut by rows and by the
  loop's deadline as well as by bytes. A page's pieces would be smaller, and no measurement says what that costs a
  client. Only rows past a step are handed out so; smaller rows are merged into pieces of a step as before.
- **Stripping tombstones at the step** so every non-overlay part could be handed out. Same reason, and a lone row is
  never next to a tombstone in its own piece anyway.
- **Writing a lone piece's `check_disk` false**, so nothing handed out where it lies claims rows on disk. It was built
  first and taken out: archived records have gone out with their merge's flag since F134, and every load sets the flag
  from the archive, so it bought nothing and made a lone row's first piece a case of its own.
- **Keeping a borrowed `PartRows` across records and freeing parts at the fold's end.** That leaves the parts held to
  the end, so a partition of small rows is still held twice, and O163's projection cannot know which rows of the rest are
  lone.

## Invariants to uphold

- **A part or record handed out where it lies is one live row of at least a step's bytes.** Its archive's
  `check_disk` goes out as it lies, as every archived record's has since F134: a load sets that flag from what the
  archive holds, and nothing reads it from a walk's pieces. The fold reads a part's overlay from `WalkPart::overlay`,
  never from its archive.
- **A fold never borrows a part across records of the base.** `PartRows` is made for each record from the held part and
  `PartState`, as `DiskRows` is, so the fold can drop each part as it passes it.
- **What a part's step drew is given back once, or kept once.** `WalkPart::drawn` is what its step drew: 0 for a record
  a splitting step shared, 0 for a part of no rows, and 0 where the caller drew the copies itself (`split_shared`).
- **A record past its table's record bound is never folded**, so its fold draws no room for it. A merge's cut keeps
  that true: it halves a record past the bound while it holds two rows and its count has room.
- **Pieces keep their order.** The piece being filled is made before a lone row is placed.
- **A part's bounds stay while the page's cut lies within them**, even with its own rows let go: an overlay part's
  bounds are where its archive's rows are handed out. A part is dropped whole only where it starts at or past the cut.
- **A split overlaid page cuts strictly before a lone row it set aside.** The part of no rows of its own covers only a
  window that ends before the row; where the window reaches it, the row is taken again.

## Still open

- **A partition spread past the records its map allows** has records past the bound that hold many rows. No room is drawn
  ahead for them, so their pieces are drawn as the fold makes them, and the fold may wait for that room while it holds
  the reads. So may a table whose record bound was lowered since it was merged.
- ~~**A lone row in a fragment** is written again into a piece: a fragment is held to the fold's end, and its rows are
  folded over the base. Its page holds it twice, the fragment and its piece, until a merge writes it into the base:
  item 481, filed by this fix.~~ Since [Resolved #481](fragment-row-held-once.md) (2026-12-15) a fragment of one lone
  row is handed out where it lies too, and a page whose fold room could never fit its budget draws the least, every
  fragment of a step or more left out.
- ~~**A row an update grew, or one written through a peer of a larger frame,** can still be past the floor
  (item 378).~~ Neither can since [Resolved #378](update-row-bound.md) (2026-12-04): an update is held to its node's
  row bound, and every member of a cluster names one frame.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_row_past_a_pieces_bytes_is_taken_alone` (`shoal-core/src/server/tables/partitions.rs`) | A row past a piece's bytes ends the piece it joins, beside the rows before it |
| `a_fold_room_gives_each_part_back_and_keeps_what_it_hands_out` (`shoal-core/src/server/tables/walk.rs`) | The room has no parts to give back or keep |
| `a_first_piece_projects_its_partitions_hold` (same) | The projection counts the parts twice and an archive's copy |
| `a_resident_row_past_half_the_budget_is_served` (`shoal/tests/scan_edges.rs`) | A resident row of 1.8 MB under 3 MiB is refused needing 3,570,054 bytes |
| `an_overlaid_row_past_half_the_budget_is_served` (same) | An archived row of 1.8 MB under two new rows is refused needing 3,824,968 bytes |
| `a_resident_partition_past_half_the_budget_is_served` (same) | A resident partition of 1.5 MiB under 2 MiB is refused needing 3,218,336 bytes |
| `an_unsorted_resident_row_past_half_the_budget_is_served` (same) | Nothing: an unsorted row was held once before; this holds it there |
| `a_resident_partition_past_the_budget_is_refused_at_its_first_step`, `an_overlay_past_the_budget_is_refused_before_its_archive_is_read`, `a_partition_no_scan_budget_holds_is_refused_by_name` (same) | Nothing; resized past the whole budget, they hold that O163's refusals stand |
| `a_row_past_half_the_budget_is_served_on_split_pages` (`shoal/tests/scan_pages.rs`) | A resident row of 800 KB on a client's split pages under 1.25 MiB is refused needing 1,615,104 bytes; without `split_overlaid`'s set-aside, a new lone row over an archive whose window ends at an archived lone row is refused needing 1,601,024 |
| `parts_clamped_at_a_cut_keep_only_rows_at_or_before_it` (`shoal-core/src/server/tables/walk.rs`) | A part whose own rows all lie past the cut keeps them, its draw held for rows the page never hands out |
| `every_walk_of_a_lone_row_past_a_step_hands_out_what_a_get_reads` (`shoal/tests/bounded_records.rs`) | A resident lone line shares a piece of 51 lines |
| `what_a_lone_row_draws` (`shoal/tests/scan_edges.rs`, ignored) | The measurement below |

## Performance

Measured in process on europa (2026-12-04), `scan_edges`' `what_a_lone_row_draws` in release
(`shoal-spike-scan/results/i377/`). Each case is a partition of 4,096 kibibyte rows, alone in its tablet on a node of
one shard off cores 0 to 7, under a scan budget of 256 MiB, walked whole as a scan's page five times. The release test
binaries are those of `e3d60152` and of the fix, each built as one codegen unit, run ABBA twice. A peak is a count of
bytes and repeated to the byte; a time is the median of four rounds, each the median of five pages, with the rounds'
range.

| Partition | Peak / bytes before | Peak / bytes after | Page before (ms) | Page after (ms) | Merge cpu before (ms) | Merge cpu after (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Resident, a lone row of 16 MiB among them | 2.000 | 1.003 | 16.9 [16.5, 17.7] | 3.9 [3.7, 4.0] | 11.94 [9.53, 14.25] | 1.32 [1.31, 1.36] |
| Resident, none | 2.000 | 1.014 | 2.7 [2.6, 2.8] | 2.8 [2.5, 2.8] | 2.19 [2.17, 2.22] | 0.91 [0.88, 0.93] |
| Archived under new rows, a lone row | 2.000 | 1.049 | 201.1 [200.9, 201.2] | 201.1 [200.9, 201.2] | 14.80 [9.41, 15.70] | 2.06 [2.00, 2.07] |
| Archived under new rows, none | 1.999 | 1.236 | 22.1 [21.5, 23.0] | 22.3 [22.1, 22.4] | 1.06 | 1.06 |
| A lone row new over its archive | 2.000 | 1.049 | 1,936.9 [1,839.9, 2,024.7] | 480.1 [473.7, 486.2] | 1.25 | 1.21 |
| Archived, nothing over it | 1.001 | 1.001 | 23.1 [22.8, 23.4] | 23.4 [23.3, 23.4] | 0.21 | 0.21 |
| Under a fragment, a lone row | 1.797 | 1.050 | 201.2 [201.1, 201.4] | 201.9 [201.2, 202.5] | 12.06 [9.25, 14.98] | 2.06 [1.94, 2.14] |
| Under a fragment, none | 1.240 | 1.240 | 22.7 [22.7, 23.4] | 22.8 [22.7, 23.5] | 1.05 | 1.06 |

- **The draw.** A partition holding a lone row of 16 MiB drew twice its bytes, or 1.8 under a fragment, and draws
  1.003 to 1.050 of them: 42,311,216 bytes for 21,155,368 resident against 21,218,672. What is left past the bytes is a
  step's room resident, and the largest record of the small rows (1 MiB at the default bound) and a step's slack under
  an archive. A resident partition of small rows drew twice its bytes too, and draws 1.014; an overlay of small rows
  drew 1.999 and draws 1.236, its record's room, as a fragment's has since O168.
- **The time.** A page whose time is its pace's, an archived partition at the default 100 MiB/s ceiling, did not move:
  the ranges overlap wherever no copy was removed. A resident page with a lone row went from 16.9 to 3.9 ms and its
  merge's own cpu from 11.9 to 1.3 ms, the copy of the row no longer made. The merge's cpu fell for a resident
  partition of small rows too, 2.19 to 0.91 ms, perhaps its pieces reusing the memory its parts give back as the fold
  passes them; not attributed. A page of a lone row new over its archive waited for its pace 1.84 to 2.02 s
  before and 0.46 to 0.48 s after, every round's range disjoint, though both read the same archive: the pace learns a
  device's cost from its reads' time in flight, which the fold's copy of the row on the shard's thread may lengthen.
  Not attributed.
- **Nothing is added to a page's query path but checks**: whether a part or record is one live row past a step, and,
  for a part read beside more than one record, its rows skipped to where the fold had got to. No timing above slowed,
  so no lab before and after was run, as the user chose.

## Related

- [F135](../../features/scan-budget-floor.md), the floor this makes true for every row, and its decision that the floor
  holds a row once.
- [F134](../../features/walked-records-uncopied.md), which made an archived record cost its page its bytes once.
- [O168](../optimizations.md#o168-a-fold-over-fragments-holds-every-record-of-its-partition-until-its-last-piece-is-made),
  the fold's room this extends to parts and to rows handed out where they lie.
- [O163](../optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused),
  whose projection now counts the parts once.
- [F142](../../features/split-partitions.md) and [Resolved #476](overlay-judged-with-its-archive.md), the split pages
  this holds a row once on.
- [Resolved #378](update-row-bound.md), the floor's other edge, closed since.
