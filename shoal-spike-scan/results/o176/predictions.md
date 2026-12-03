# O176's A/B: a scan's spec read once a page, and sent uncopied

Written 2026-12-03. Nothing had yet run in release, and the candidate was not yet built.

## What is being tested

[O176](../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet)
was found by reading the code, during M24's exit review. A scan's spec is its table's archived filter and
projection, at most 64 KiB (`SCAN_MAX_SPEC_BYTES`).

**The tree today (side A).**

- **The node reads the spec at admission.** It validates and deserializes the spec on the loop, to judge whether
  the page is plain (`scan_plain`) and whether an aggregate projects (`scan_projects`). It does so again when the
  page is routed to another executor or comes back from a wait for its copies.
- **It reads the spec again on every walk.** Every walk of a page answered in rows or as an aggregate reads it
  once more in the page's task (the generated `scan_rows` and `scan_aggregate`). A walk is one tablet's page, and
  for an ordered page of whole rows, one step of 32 index entries.
- **The client copies it three times a page.** The node copies it twice more (`page_of`, `ask_on`'s clone,
  `encode`; then `decode` and `ScanAsk::of_page`).

Side A is the commit with the harness and the counter of spec reads (`ScanFigures::specs_read`), and no change to
any path.

**The candidate (side B).**

- **One read, carried typed.** The page's first admission reads the spec once into a `ReadSpec`, the table's own
  `ScanSpec<R>` behind an `Arc` with its plainness and its projection judged.
- **It rides with the page.** The `ReadSpec` rides in the page's ask through its route, its wait and its task, and
  every walk's rows and folds take it as it is.
- **No copies of the bytes.** The spec's bytes are `Bytes`, shared with the client's scan and with the node's frame
  buffer. The client writes the frame as two parts, its head and the spec.

**What side A's tests showed.** Each was written for side B and run on side A, and each fails there:

```text
a_page_in_rows_reads_its_spec_once                      2 pages over 2118 walks read their spec 2121 times
an_aggregates_page_reads_its_spec_once                  2 pages over 2118 walks read their spec 2124 times
an_ordered_page_of_whole_rows_reads_its_row_spec_once   2 pages of whole rows over 7 walks read their row spec 11 times
```

## The decision rule

The plan was approved by the user before either side ran. The candidate is applied only if both hold:

1. In the 3,000-title way (a resident scan in rows at a page's default bounds), side B's shard cpu a page is lower
   than side A's, the ranges disjoint.
2. No way of the harness is slower than side A beyond its ranges, by its shard's cpu or its wall time.

Otherwise the result goes to the user before anything is applied.

## In process

**The harness.** `what_a_spec_costs` (`shoal/tests/scan_cpu.rs`, ignored):

- **The table.** One shard, and an unsorted table of 200,000 items, each a partition of its own, with 64 B bodies
  spread over every tablet, about 49 rows a tablet.
- **The ways.** The table is scanned whole through the client, over its connection to the node, five ways. Each
  is in rows at a page's default bounds, or as an aggregate:
  - no filter;
  - one kind in a hundred (the spec 36 bytes);
  - that kind and 300 titles (5,248 bytes);
  - that kind and 3,000 titles (53,848 bytes);
  - a sum of every kept row's kind under the 3,000-title filter.

  The kind is checked before the titles, so the titles are matched against one row in a hundred only: what moves
  between the ways is the spec's reads, not its matching.
- **The state.** Every row is resident. A spec's reads are the same wherever the rows lie.
- **The figures.** Three runs a way. Each run prints:
  - its wall time, pages, walks and rows;
  - the specs its node read and their bytes;
  - the shard thread's cpu, which its connection's writer runs on too;
  - its pages' steps and tasks;
  - its task polls past 100 µs, 1 ms and 10 ms.

**Where it runs.** On europa in release:

- the shard on cpu 8 (`SHOAL_O176_EXCLUDE_CORES=0,...,7`), and the client on cpus 12 to 14;
- storage on the Optane, with the tmdb node stopped and reef.service never touched;
- four rounds a side, in the order A B B A B A A B;
- a round's figure is the median of its three runs.

**What a debug run on side A showed** (20,000 rows, three runs a way, each the same to within 1%):

| Way | Pages | Walks | Specs read | Shard cpu | Task cpu | Task polls past 100 µs |
|---|---:|---:|---:|---:|---:|---:|
| no filter | 20 | 4,073 | 4,093 | 474 ms | 136 ms | 0 |
| one kind | 1 | 4,058 | 4,059 | 404 ms | 90 ms | 0 |
| one kind, 300 titles | 1 | 4,058 | 4,059 | 645 ms | 320 ms | about 50 |
| one kind, 3,000 titles | 1 | 4,058 | 4,059 | 2,657 ms | 2,295 ms | 4,058 |
| aggregate, 3,000 titles | 1 | 4,058 | 4,060 | 2,630 ms | 2,268 ms | 4,058 |

In debug, a read of the 3,000-title spec costs the page's task about 550 µs. That is 2.2 s of the 2.66 s the scan
cost the shard, and every walk's poll held the shard past 100 µs, at most 786 µs.

## Predictions

All figures are the shard's cpu, a page and in all.

1. **The count tests pass on side B.** Each page reads its spec once: `specs_read` is the pages answered, on one
   shard or several, in rows, as an aggregate and ordered.
2. **The 3,000-title way: 0.15 to 0.4 times side A's shard cpu, disjoint.**
   - A release read of a 54 KB spec of 3,000 strings is expected to cost 100 to 200 µs. That is its validation (10
     to 25 µs at a few GB/s), 3,000 allocations and copies as it is deserialized, and 3,000 frees as it drops.
   - At about 4,100 walks, that is 0.4 to 0.8 s of side A's scan.
   - The rest of the scan, 200,000 resident rows held to a filter that keeps one in a hundred, is expected at 0.5
     to 1 µs a row, 0.1 to 0.2 s.
   - **So rule 1 is expected to hold, by a multiple.**
3. **The aggregate's way: the same as the 3,000-title way in rows,** 0.15 to 0.4 times. Its fold reads the spec
   once a walk on side A, as the rows' encoder does.
4. **The 300-title way: 0.6 to 0.85 times, disjoint.** Its read is about a tenth of the largest's, 10 to 20 µs,
   which is 40 to 80 ms of about 150 ms.
5. **No filter and one kind: within side A's ranges, or up to 3% lower.** A spec of 32 or 36 bytes costs two small
   allocations a read, about 0.3 to 0.5 µs, 2 ms a scan.
   - **So rule 2 is expected to hold.**
6. **Task polls past 100 µs.**
   - On side A, the 3,000-title ways keep about one a walk, since a release read of 100 to 200 µs is one poll of
     the page's task.
   - On side B, they keep nearly none, since the one read is at admission, on the loop.
7. **Wall time.** Every way is shard bound, so its wall time falls about as its cpu does.
8. **Every run on both sides takes the same pages, walks, rows and reads.** Only `specs_read` moves: on side A
   about one a walk, and on side B one a page.
9. **The client's copies are not seen here.** Three copies of a 54 KB spec a page, on about 10 pages, are well
   under a millisecond, inside every range.
