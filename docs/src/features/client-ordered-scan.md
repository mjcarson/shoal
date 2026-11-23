# F167. A client's ordered scan

M27's fifth step ([M27](../future-work/scans/milestones.md#m27-ordered-scans-by-declared-order)): a client reads one
placement value's partitions of a declared table in their declared order, between two order values, its entries by
default or its whole rows on request, from a standalone node or a cluster, every tablet of a spread merged into one
ordered range, and resumes it from a checkpoint on any client. It drives [F166](ordered-pages.md)'s pages.

## Context

F166 answers one tablet's range a page, and its pages were asked raw. W8 has a spread value's N tablets read by one
stream each and merged by encoding, a page held a stream, and Q36 kept a cursor's position for an ordered scan's
encoding ([W8](../future-work/scans/declared-order.md#spread)). M27's plan fixed the token: the last encoding handed out,
each tablet resumed past its own tablet's bytes and the rest of that encoding.

## What it does

- **The API.** `client.ordered(ReadingScan::under(ReadingPlacement { sensor: 7 }).from(..).to(..).limit(n))` reads
  entries, `ReadingEntry`, its placement, order and covered fields; `client.ordered_rows(scan.rows())` reads whole
  `Reading`s. Both return an `OrderedBuilder` (`level`, `copies`, `page`, `patience`, `after`, `resume_from`) whose
  `start` gives an `OrderedStream` (`next`, `checkpoint`, `stats`, `is_done`)
  (`shoal-client/src/client/scans/ordered.rs`).
- **A scan a tablet.** Each tablet the value spreads over, deduplicated, is read by a scan of its own over that one
  tablet, through the driver every scan takes ([F145](scan-driver.md), [F153](cluster-scan-driver.md)): its pages
  routed to its copies, its floors held, its barriers taken at `Quorum`, its refusals asked again and its patience
  counted as any scan's. Its pages are ordered pages of the tablet's bounds, each past the position the last left, so
  its entries come in order. A page's body is read by `PageReader::Ordered`, which holds it to the range its page read:
  `OrderedPage::read` for entries, each then read back by the table's derive (`decode_entry`), and
  `RowsPage::read_ordered` for whole rows, each row's encoding made by the derive and held to the page's range,
  strictly ascending.
- **The merge.** `OrderedStream::next` has every tablet not finished hold its next in hand, those that hold none asked
  at once, and hands out the least past its tablet's two bytes, which no other tablet holds. An entry at or before one
  already handed out ends the scan by name. Since [Resolved #451](../appendix/resolved/ordered-pages-recorded-by-tablet.md)
  a tablet takes its scan's pages whole (`next_page_with_facts`) and holds each page's rest behind its head.
- **Its pages' facts, once asked** (Resolved #451). `keep_page_facts` keeps what each page its tablets read was,
  until `take_page_facts` takes it: an `OrderedPageFacts` a page, its tablet's `PageFacts` (the node asked, when, the
  tablet it read), the entries or rows it handed out and its body's bytes. A stream not asked keeps none. The bench's
  ordered kind records each under the member that answered it ([F168](bench-ordered-scans.md)).
- **The checkpoint** is a `ScanToken` of kind 3: the scan's identity (the table, the ordered fingerprint, a digest of
  its bounds as tablet 0's and its row spec, the level and the cluster), every tablet not finished, a cursor for each
  at its first key holding its own tablet's bytes and the rest of the last encoding handed out, and the floors of every
  tablet's scan. `resume_from` holds the token to the same scan, and each tablet's scan begins past its cursor, at its
  floors, held to the cluster the token was taken in.
- **A limit** stops the merge, and bounds a tablet's page's rows to it.
- **A page of entries asks its tablet's share** of 16 MiB unless its caller names a size, between 16 KiB and a page's
  default, so a wide spread's pages together hold what one scan's would
  ([Resolved #442](../appendix/resolved/ordered-spread-shares-its-pages.md)).
- **A tablet's error ends the scan**, handed out after whatever a page gathered before it, and the scan reads every
  tablet at one level, resolved by its first tablet's start and carried in its checkpoint; bounds are cut to an
  encoding's most, which covers the same entries ([Resolved #439](../appendix/resolved/ordered-stream-edges.md)).

## Design choices

- **The merge over a scan a tablet**, rather than one scan over every tablet: a scan over several tablets hands out
  pages as they come, and its pages may cover several tablets at once, so it could not merge them; a tablet's own scan
  keeps every guarantee a scan has, and the merge is all that is new.
- **Two methods, `ordered` and `ordered_rows`.** An entry and a row are different types, and no one trait can be
  implemented for both an `OrderedScan<R, R::Entry>` and an `OrderedScan<R, R>` without the compiler seeing them
  overlap. The plan had `client.scan(ReadingScan::under(..))`; `scan` takes a `TableScan`, and an ordered scan is
  another type.
- **The token's position is per tablet**, its own two bytes and the last encoding's rest, so each position is one its
  tablet's bounds hold and the node's frame rules judge it as any page's.
- **Whole rows' order checked by the client**, from each row's own encoding, since a page of rows carries no entries.

## Alternatives rejected

- **A merge inside the scan driver**: the driver's ready queue, checkpoint and page accounting count pages handed out
  whole, which a merge hands out part of.
- **A token holding every tablet's own cursor**: a merge hands out a tablet's entries interleaved with the others',
  so a tablet's last page is not all handed out; the last encoding handed out is the one point every tablet agrees on.

## Limitations

- **A tablet's scan has one page in flight**, since its pages follow each other's positions; a spread's tablets are
  read in parallel.
- **Each tablet's scan reads ahead** at most its pages in flight, so a merge holds at most a page a tablet beyond what it
  handed out: of entries a share of 16 MiB, of whole rows a page's default, which a wide spread's caller bounds with
  `page` ([Resolved #442](../appendix/resolved/ordered-spread-shares-its-pages.md)).
- **Each tablet's scan starts in turn**, so a wide spread's first entry waits for every start.
- **A cluster's ordered scan needs a client routing by topology**, as every cluster scan does.
- **Ascending only**, and its bounds name every order field
  ([todos](../appendix/todos.md#m27-the-rest-of-the-order-index)).

## Invariants to uphold

- **No entry is handed out while a tablet not finished has none in hand.**
- **A tablet's error ends the scan, and nothing counted as handed out is dropped with it.**
- **Entries go out strictly ascending past their tablets' bytes**, and a scan that would hand one out of order ends.
- **A checkpoint's every cursor is its own tablet's**, holding a position its tablet's bounds hold.
- **A tablet's scan reads its one tablet**, so its pages are ordered pages of one tablet each.
- **A tablet holding any entry, its head or its page's rest, is unfinished** in a checkpoint (Resolved #451).
- **A page's facts are kept only once asked, and only until taken**, each fill's in its own tablet first, since the
  tablets fill at once.

## Performance

The merge holds one entry a tablet and compares N of them an entry; each tablet's pages are F166's. Measured at M27's
exit beside the reference cell.

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `an_ordered_scan_hands_out_a_placement_values_partitions_in_order` (`shoal/tests/ordered_scans.rs`) | A sensor's entries between two days, nine a page, differ from its live rows' in day order, or a limit is passed |
| `a_spread_scan_merges_its_buckets_in_order` (`ordered_scans.rs`) | A tenant's documents over four tablets, five a page, come out other than names ascending and revisions descending, whole or bounded |
| `an_ordered_scan_of_whole_rows_reads_them_in_order` (`ordered_scans.rs`) | Whole rows come out of their order, resident or archived, of one tablet or a spread's |
| `an_ordered_scan_keeps_each_tablets_pages_facts_once_asked` (`ordered_scans.rs`, since Resolved #451) | A spread's stream keeps no page's facts once asked, or keeps them unasked, or a page's facts name another tablet or miss an entry or a byte its scans counted |
| `an_ordered_scan_resumes_from_its_checkpoint` (`ordered_scans.rs`) | A spread scan's checkpoint resumed on a fresh client hands out more or less than what was left, or another scan's checkpoint is taken |
| `an_ordered_scan_reads_a_clusters_placement_value_in_order` (`shoal/tests/cluster_fixture.rs`) | A cluster's sensor read at `Quorum` or `One`, seven a page, differs from the model, or its checkpoint resumed on a fresh client does |
| `a_cluster_answers_no_ordered_page_before_its_activation` (`cluster_fixture.rs`) | A cluster below wire 22 answers an ordered scan, or one past it does not |
| `an_ordered_scan_survives_a_copy_killed_under_it` (`cluster_fixture.rs`) | A copy killed part way loses or repeats an entry |
| `an_ordered_scan_survives_a_move_of_its_tablet` (`cluster_fixture.rs`) | A move of the tablet's set onto a spare part way loses or repeats an entry |
| `a_client_scans_a_declared_order` (`shoal-client-check/tests/client_half.rs`) | An ordered scan, its checkpoint or its whole rows need the engine to compile |
| `a_spreads_tablets_share_their_pages` (`shoal-client/src/client/scans/ordered.rs`) | A wide spread's tablets each ask a page's default ([Resolved #442](../appendix/resolved/ordered-spread-shares-its-pages.md)) |
| `an_ordered_scans_long_bounds_are_cut_to_an_encodings_most` (`shoal/tests/declared_order.rs`) | Bounds from a long order value are sent past an encoding's most ([Resolved #439](../appendix/resolved/ordered-stream-edges.md)) |

## Related

- [F166](ordered-pages.md), the page; [F163](declared-order.md), the declaration and its scan builder.
- [F145](scan-driver.md) and [F153](cluster-scan-driver.md), the driver each tablet's scan is.
- [W8](../future-work/scans/declared-order.md#spread), the design.
