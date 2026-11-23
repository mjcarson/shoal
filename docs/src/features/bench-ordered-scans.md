# F168. The bench's ordered kind

M27's sixth step ([M27](../future-work/scans/milestones.md#m27-ordered-scans-by-declared-order)): `shoaladm bench`
reads a declared table in order as an arm of its own, one placement value after another, each drawn from the rows the
preload wrote, in entries and, when asked, in whole rows, through [F167](client-ordered-scan.md)'s ordered scan; and its
`scan` event reads a declared table in order. It is the measurement M27's exit and [O197](../appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone)
are judged by.

## Context

The bench reads a table whole by its scan kind ([F115](bench-scans.md), [F154](bench-client-scans.md)) and a bucket by
its list kind ([F161](bench-listings.md)), each an arm of whole scans back to back through one `ScanDriver`. An ordered
scan reads one placement value, so an arm of them needs placement values to read, which only the dataset's rows have:
a schema-generic driver cannot pull one out of a row's read key.

## What it does

- **The spec.** `order_tables` names the declared tables, `order_rows` adds an arm of whole rows beside each of
  entries; both are left out of a spec that names none, so no earlier spec's digest moves. Each table is an arm
  `order/{Table}[/rows][/c{n}][/{override}]/{event}`, workload `order`, only beside no event, as a scan's is. A name
  with a `/`, and `order_rows` with no table, are refused.
- **The flags.** `--order-tables Reading` and `--order-rows`; an ordered table named alone, as a scanned one, runs no
  table workload. A table that is not the schema's, has no file in the dataset, or whose preload wrote no row of a
  declared order, is refused by name before the cluster is touched.
- **Placement values.** A dataset row of a declared table says its placement value as an ordered SCAN's `UNDER` names
  it (`DatasetRow::placement_clause`, `sensor = 7`), each field a SHQL literal (`ShqlLiteral`: integers, booleans,
  strings quoted with a quote doubled, chars, uuids and options of them). The preload keeps each distinct value of the
  rows it writes, in file order, at most 65,536 (`TableSource::placements`), and the scan driver is handed them
  (`ScanDriver::with_placements`).
- **An arm** is ordered scans back to back, each of a value drawn by the arm's seed and round, read through
  `client.ordered_text`, a client routed by topology on a cluster, at the spec's copies (`order_once_client`). ~~Every
  256 entries or rows are a page under the `scan` kind~~ Every take of 256 entries or rows is one of the `scan` kind's
  operations, and since [Resolved #451](../appendix/resolved/ordered-pages-recorded-by-tablet.md) every page its
  tablets read is a page of its scan, under the member that answered it and counted as a leading copy's where that
  member led, with no time, as a scan through client pages is ([F154](bench-client-scans.md)); each finished scan is a
  whole one, as a scan arm records them.
- **The `scan` event**, when `--event-table` names a declared table the preload wrote values of, ~~reads one value in
  order rather than the table whole~~ reads every value the preload wrote in turn, each in order, from one the seed
  draws (`ScanDriver::order_every_client`), its entries or, with `--order-rows`, its whole rows, which `--order-rows`
  names with an event table alone since M27's exit (2026-11-22).
- **bench-dataset** gains `Reading`, a declared table appended to the catalog, and `dataset-ordered/Reading.csv`, six
  sensors' hundred days.

## Design choices

- **Placement values from the rows, as SHQL.** The driver is generic over the schema and reaches a table only by its
  name; an ordered scan's SHQL text is the one handle it has that names a placement value, and the row derive is what
  knows the placement fields.
- ~~**A page of 256**, counted by the merge's hand out rather than the node's pages, since an ordered scan's pages are
  each tablet's and its merge hands them out interleaved.~~ **A take of 256, and the tablets' own pages.** The merge
  hands its tablets' pages out interleaved, so what it hands out at a time is no page: its wait is the arm's operation,
  and each page its tablets read is recorded as the page it was, from the facts the client's ordered stream keeps once
  asked (`OrderedStream::keep_page_facts`, Resolved #451).
- ~~**The event reads one value**, not every value: a scan event is a scan beside a load, and one value is what an
  ordered scan reads.~~ **The event reads every value in turn** since M27's exit: a value of a realistic table is read
  in a second or less, too short a window to judge W7's budget beside, and every value in turn is the size of a
  table's scan beside a load, which every gate's exit before it judged.

## Alternatives rejected

- **Placement values from the read keys**: a read key is the whole partition key, a tuple the driver cannot take
  apart generically.
- **Every value of the table an arm round**: the arm measures one ordered scan, its seconds and its rate; reading
  every value back to back is a scan of the table in placement order, which no client asks for. The event does read
  them so, as a load beside the cell, not as a measure of one scan.

## Limitations

- **A placement field of a dataset table must be a SHQL literal**: a declared order placed by a byte array cannot be
  benchmarked.
- **Values come from the preload alone**: an ordered arm never reads a value only inserts wrote.
- ~~**A page's figures are the merge's**: its member is the driver's first, and its leader count none.~~ **A page has no
  time**: its member and whether it led are its own since Resolved #451, but a client's answer carries no hold, read,
  queue or pace, which the node's figures keep a member.

## Invariants to uphold

- **A spec naming no ordered table writes no key of one**, so its digest is what it was.
- **An ordered arm reads a value the preload wrote**, so its scans are never of nothing.
- **An ordered arm's pages are its tablets' pages**, each under the member that answered it; a take is an operation,
  never a page (Resolved #451).

## Performance

The kind is what measures an ordered scan; its figures on the lab are M27's exit's.

## Tests

| Test | What breaks if the feature is reverted |
| --- | --- |
| `a_spec_naming_no_ordered_table_keeps_its_digest` (`shoal-loadgen/src/spec.rs`) | A spec naming none moves its digest or its arms, or one naming a table gains no arm of entries or of rows, or a bad name is taken |
| `an_order_kind_reads_placement_values_in_order` (`examples/bench_dataset/tests/scans.rs`) | The preload keeps other placement values, an arm of entries or of rows reads other than a sensor's hundred days a scan, or the event's read of every sensor in turn reads other than their 600 days, entries or rows |
| `an_ordered_run_writes_a_capture` (`examples/bench_dataset/tests/objects.rs`) | `--order-tables` with `--order-rows` writes no capture of an arm of entries and one of rows |
| `a_clusters_ordered_scan_is_recorded_by_its_tablets_pages` (`examples/bench_dataset/tests/stats.rs`, since Resolved #451) | A cluster's ordered read records a page under a member that did not answer it, not as a leading copy's, with a time, or a take as a page |

## Related

- [F167](client-ordered-scan.md) and [F169](shql-ordered-scan.md), what it drives.
- [F115](bench-scans.md), [F154](bench-client-scans.md) and [F161](bench-listings.md), the kinds beside it.
