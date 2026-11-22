# F166. An ordered page on the shard

M27's fourth step ([M27](../future-work/scans/milestones.md#m27-ordered-scans-by-declared-order)): a node answers a scan
page of target kind 3 with one placement value's partitions of one tablet, in their declared order between the page's
bounds, from the tablet's order index ([F164](order-index-at-apply.md)), each as an entry by default or as its whole row
on request. It is the page W8 describes ([W8](../future-work/scans/declared-order.md#an-ordered-scan)); the client's
driver over it, the spread merge and the token are [F167](../appendix/todos.md#m27-the-rest-of-the-order-index).

## Context

Every scan page so far walks a tablet by its keys' hashes ([F141](scan-pages-over-tablets.md)). A declared table keeps
an index of its partitions by their order encodings ([F163](declared-order.md)), kept at apply and carried with its
tablets' data ([F165](order-index-carried.md)), and nothing reads it. Q40 settled that an ordered scan answers from the
index by default, its order and covered fields, and reads a partition only when it asks for whole rows
([Q40](../future-work/scans/declared-order.md#an-ordered-scan)). M27's plan fixed the page's shape: kind 3 naming the
table, one tablet a page, its bounds in its spec section, its cursor's key the tablet's first and its position the last
encoding handed out, entries in chunks of kind 5, and capability bit 7 behind wire 22.

## What it does

- **The page.** `ScanTarget::Ordered` (3) names the table. Its spec section is an `OrderedSpec`
  (`shoal-proto/src/shared/ordered.rs`): a flags byte, two bounds' lengths and a row spec's length, then the lower bound,
  inclusive, the upper, exclusive, and for whole rows the table's own archived filter and projection. Both bounds are
  encodings of one tablet, the upper at most the next tablet's first, each at most 1,025 bytes. It reads exactly one
  tablet. Its one cursor, if it has one, is at the tablet's first key and carries the last encoding a page before it
  covered, which the page reads on past (`OrderedSpec::from`).
- **The answer.** Its entries ride the rows body in chunks of kind 5, `ChunkKind::OrderedEntries`, each root a
  `GetRows<OrderedEntry>` with a group an entry naming its partition. An `OrderedEntry` is the encoding, the identity and
  the cover, pinned by `ORDERED_LAYOUT`, which the page's fingerprint mixes into the table's (`ordered_fingerprint`). A
  page of whole rows answers in chunks of kind 1, its rows in the index's order. A page that stops part way names its
  tablet's first key as its progress and the last encoding it covered, handed out or passed over, as its position; one
  read to its upper bound names the tablet's last key, as a finished tablet's answer does.
- **The reader.** `OrderedPage::read` holds a body to everything `RowsPage` does but its keys' order, every entry to
  what an index could hold (an encoding past its tablet's two bytes and within 1,024, a cover within 255, an identity in
  the encoding's tablet), its group to its own identity, and the entries to strictly ascending within the range the page
  read. `RowsPage::read_ordered` reads a page of whole rows the same way, leaving their order to the caller, who holds
  each row's encoding to its page.
- **The judgment** (`judge_ordered`), in order: a cluster below wire 22 (`WireVersion`), a table this schema has
  (`UnknownOperation`), no bucket's (`GeneratedTable`), committed (`UncommittedTable`), that declares an order
  (`InvalidRequest`), the `scan` grant on it (`Unauthorized`), the page's fingerprint (`WrongFingerprint`), then the
  frame's rules (`InvalidRequest`).
- **The gate.** `CLIENT_CAP_ORDERED_SCANS`, the hello's bit 7, granted beside scans by a standalone node from its start
  and by a cluster's once it activated `ORDERED_WIRE_VERSION` (22); a connection that sends an ordered page ungranted is
  ended, as a build before it ends one naming kind 3.
- **The read** (`PageTask::read_ordered`). Admitted as any scan's page, on the executor hosting its tablet, its copy
  judged by its group on a cluster ([F152](cluster-scan-pages.md)). A tablet marked for its entries to be made again
  ([F165](order-index-carried.md)) is refused `Unavailable` at admission and ends the page where it stood if it is marked
  during it, a step read across the mark let go (since [Resolved #438](../appendix/resolved/ordered-page-steps-held-to-their-work.md)).
  The index is read 256 entries a step (32 for whole rows), each step's index pages read off the device
  counted as the page's work and paced by the device after the step (`OrderIndex::pace`, ~~its archive map's~~ the
  device its maps lie on since [Resolved #443](../appendix/resolved/ordered-index-paced-by-its-own-device.md): the
  archives' device paced it, a disk's share for an SSD's reads), each
  removal it passed over 64 bytes of work, and every step offering its core up (Resolved #438). Entries are
  gathered into chunks of a step's bytes, each drawn from the scan budget before it is made
  (`tables/walk/ordered.rs`). For whole rows each entry's partition is walked alone, a walk of the one key, through the
  same walk, pacing, budget and floors as any scan page's tablet (`walk_span`), its rows through the page's row spec.
  Since [Resolved #444](../appendix/resolved/ordered-page-ends-short-when-paced.md) the page sums its walks' and its
  index's waits for their devices and ends short past a second (`PACED_BOUND`) once it covered an entry, as a walk
  does: no walk of one partition waits that long alone.
- **Figures.** `ScanPageFigures::ordered_pages` and `entries_ordered`, among a node's pages answered in rows.

## Design choices

- **Kind 5's root is a `GetRows` of entries**, a group an entry, so the reader is the rows reader with its key order
  left off, and a chunk is placed by the rows body as a listing's is. Its own root type would have needed a reader and a
  placement of its own.
- **The bounds are encodings, the client's.** A page carries what the index compares, so the node encodes nothing a
  client sent, and a bound is judged by its bytes alone: in the tablet, the lower below the upper.
- **A page's progress is its tablet's first key and its position.** The answer's fields keep their meaning: the cursor
  says which tablet and the position where in it, as a split partition's does ([F142](split-partitions.md)).
- **The row spec travels in the ordered spec**, so a page of whole rows writes them through the same filter and
  projection a scan's do, and a later projection of covered fields needs no new frame.
- **Index pages paced after their step.** A range's reads are made inside F162's range and counted there, so they are
  charged to the device once the step has made them, the next step waiting for them.

## Alternatives rejected

- **A page over several tablets**, as a scan page is. Each tablet's range is one placement value's, so a spread's
  tablets are merged by the client, a stream a tablet, and one page a tablet keeps a page's position one encoding.
- **Bounds named by order values** for the node to encode. The node would encode what the client sent, and a client
  and a node of two builds could disagree about the bytes silently; the fingerprint covers the encoding the client
  makes.
- **Whole rows as gets the client sends after the entries.** They would read rows at another point than the page's
  floor and boundary, and make them resident.
- **A capability bit left out**, as a listing's is. A build before M27 ends a connection that names kind 3, so a
  client must know which connections may carry one.

## Limitations

- **A page of whole rows walks each partition alone**: a message to its shard's loop and a walk an entry
  ([O197](../appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone)).
- **A step's index reads are paced after they are made**, so a step reads its few pages before its device's share is
  asked.
- ~~**No client driver yet**: pages are asked raw (`Shoal::ask_scan_page`) until F167.~~ Driven since
  [F167](client-ordered-scan.md).
- **Ascending only**; a reverse page needs a reverse walk of the index
  ([todos](../appendix/todos.md#m27-the-rest-of-the-order-index)).

## Invariants to uphold

- **An ordered page reads one tablet, its bounds that tablet's**, and its position is always an encoding its bounds
  hold.
- **No entry is handed out before its page validated whole**, and entries go out strictly ascending.
- **A marked tablet is never read by an ordered page**, nor a step's entries handed out once it was marked as they were
  read.
- **Everything a step passed over is the page's work, and every step offers its core up** (Resolved #438).
- **The index's reads take the pace of the device the index lies on, beside its maps**, never its archives' device's
  (Resolved #443), and **a page's waits for its devices are summed across its walks and its index**, which it ends
  short past (Resolved #444).
- **`ORDERED_LAYOUT_VERSION` moves with any change to an `OrderedEntry`'s archived bytes or its chunk's root.**
- **A cluster grants bit 7 only once wire 22 is activated**, and a node ends a connection that sends kind 3 ungranted.

## Performance

A page of entries reads the index alone: 256 entries a step, copied from the delta and read from the runs' cached
pages, and no partition (`a_covering_page_reads_no_partition` holds it to none). A page of whole rows costs a walk an
entry. Their figures on the lab are taken at M27's exit.

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `an_ordered_entrys_bytes_are_pinned` (`shoal-proto/src/shared/ordered.rs`) | An entry's or its chunk's archived bytes, the layout or the fingerprint move without the version |
| `an_ordered_spec_round_trips_and_refuses_what_cannot_be_right` (`ordered.rs`) | A spec past its bounds, in two tablets, upside down or not filling its section is read |
| `an_ordered_page_reads_one_tablets_range` (`scan/frame_tests.rs`) | A page of two tablets, bounds in another tablet, a cursor off its tablet's first key or outside its bounds, partitions or an aggregate is not refused by name |
| `an_ordered_page_that_cannot_be_right_hands_out_nothing` (`scan/ordered.rs`) | An entry out of order, outside its range, under another group or in another tablet is handed out |
| `an_ordered_page_hands_out_a_placement_values_entries_in_order` (`shoal/tests/ordered_pages.rs`) | A sensor's entries between two days, a page of seventeen at a time, differ from its live rows' entries in order |
| `a_covering_page_reads_no_partition` (`ordered_pages.rs`) | A page of entries reads a partition, resident or after a restart |
| `an_ordered_pages_index_reads_are_paced_by_the_device_it_lies_on` (`ordered_pages.rs`) | A covering page over archives on another device takes their device's pace for its index's reads (Resolved #443) |
| `an_ordered_page_its_device_holds_back_ends_short` (`ordered_pages.rs`) | A page of whole rows its ceiling holds back reads every row it may and never ends short (Resolved #444) |
| `an_ordered_page_of_whole_rows_reads_them_in_order` (`ordered_pages.rs`) | A page of whole rows hands out rows other than the range's, or out of their order, resident or archived |
| `an_ordered_page_that_cannot_be_served_is_refused_by_name` (`ordered_pages.rs`) | A wrong fingerprint, an undeclared or unknown table, two tablets or bounds in another tablet is answered |
| `an_ordered_page_needs_the_tables_scan_grant` (`ordered_pages.rs`) | A principal granted reads and writes alone reads an ordered page |
| `an_ordered_page_on_a_connection_not_granted_one_ends_it` (`ordered_pages.rs`) | Bit 7 is granted without scans, or an ungranted connection's ordered page is read |
| `a_page_passing_over_removals_is_held_to_its_work` (`ordered_pages.rs`) | A page passes over a range of removals whatever its work ([Resolved #438](../appendix/resolved/ordered-page-steps-held-to-their-work.md)) |

## Related

- [F162](order-index-storage.md), [F163](declared-order.md), [F164](order-index-at-apply.md),
  [F165](order-index-carried.md): the index and its declaration.
- [W8](../future-work/scans/declared-order.md#an-ordered-scan), the design; [W4](../future-work/scans/cursor-and-pages.md),
  the frames.
- [F158](bucket-listing-on-the-shard.md), the listing's page, which this one's shape follows.
