# O175's A/B: a body in partitions with no allocation a partition, cut into frames in linear time

Written 2026-12-03. Nothing had yet run in release, and the candidate was not yet built.

## What is being tested

[O175](../../../docs/src/appendix/optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part)
was found by reading the code, during M24's exit review.

**The tree today (side A).** A page's body reaches its connection's writer as a range of parts (`range_of`,
`shoal-core/src/server/tables/walk/body.rs`). Rows bodies and partitions bodies both go through it. Each chunk of
the body costs three parts and two allocations:

- its head, copied into a vector of its own;
- its root, wrapped in a `Bytes` with an owner (`HeldRoot`) that holds the page's draws;
- its padding, as a run of zeros.

The writer then cuts each data frame of at most 256 KiB (`SCAN_DATA_FRAME_BYTES`) with `RangeParts::window`. That
looks for the frame's first part from the range's first part, so cutting a page of `n` chunks into `f` frames
steps over about `n × f / 2` parts.

**The candidate (side B).**

- **One buffer for heads and padding.** Each chunk's head and the padding before it are written into one buffer.
  Each gap between two roots is a slice of that buffer, so a chunk is two parts and no allocation.
- **Roots move in as they lie, with no owner.** A read record goes in as its `Bytes`, and bytes of its own as their
  aligned vector.
- **The range holds the page's draws and its place for every answer.** Item 430 already had it do so for an empty
  answer.
- **A cursor across windows.** The range keeps a cursor: the part the last window started in. A window in order
  starts from it, so cutting a page into frames steps over each part once.

Side A is the commit before, with the same harness.

**Measured on side A by a unit test.** `a_bodys_range_allocates_nothing_a_partition` failed there, as written for
side B:

```text
1000 partitions: 2012 allocations, 3000 parts
panicked at shoal-core/src/server/tables/walk/body.rs:581:13:
1000 partitions in 3000 parts, 2012 allocations
```

## The decision rule

The plan was approved by the user before either side ran. The candidate is applied only if both hold:

1. In partitions at the largest page, the shard's cpu a row of a resident scan of 64 B one-row partitions is lower
   than side A's, the ranges disjoint.
2. No way of the harness is slower than side A beyond its ranges, by its shard's cpu a row or its wall time. That
   covers rows and partitions, each page, each size, resident and archived.

Otherwise the result goes to the user before anything is applied.

## In process

**The harness.** `what_a_body_in_partitions_costs` (`shoal/tests/scan_cpu.rs`, ignored):

- **The tables.** One shard, and an unsorted table of 200,000 items, each a partition of its own. A kibibyte is
  M24's shape, and 64 bytes is where a body's chunks are the most a byte.
- **The scans.** The table is scanned whole through the client, over its connection to the node, three ways:
  - in rows at the largest page (10,000 rows, 4 MiB), the control;
  - in partitions at a page's default bounds (1,000 rows, 1 MiB);
  - in partitions at the largest page.
- **The states.** Resident first, then archived: after a start that compacts the node's logs, and one at
  `memory = 1` once eviction has let every row go.
- **The figures.** Three runs a way. Each run prints its wall time, pages, bytes and longest frame. It also prints
  the shard thread's cpu, which the connection's writer runs on too, and its pages' steps, merges and tasks. Last
  come its reads and long task polls.

**Where it runs.** On europa in release:

- the shard on cpu 8 (`SHOAL_O175_EXCLUDE_CORES=0,...,7`), and the client on cpus 12 to 14;
- storage on the Optane, with the tmdb node stopped and reef.service never touched;
- four rounds a side, in the order A B B A B A A B;
- a round's figure is the median of its three runs.

**What a debug run on side A showed** (20,000 rows a table, one run of each way):

- **Pages.** At the largest page:
  - a kibibyte's rows take about 3,400 to a page, a 4 MiB body of 16 frames;
  - 64 B rows take 10,000 to a page, a 1.75 MB body of 7 frames.
- **At the default page:**
  - 64 B rows make a body of one frame (175 KB);
  - a kibibyte's make one of 4 frames.
- **Every run handed out every row once.** Resident runs read every partition from memory, and archived runs read
  every partition from its archive.

## Predictions

All figures are the shard's cpu a row.

1. **The allocation test passes on side B.** A range makes the same few allocations, at most 8, for 1,000 and for
   10,000 partitions, and is 2N + 1 parts at most.
2. **Resident, in partitions at the largest page, 64 B rows: 5 to 12% lower, disjoint.**
   - Side A pays about 50 to 80 ns a row for two allocations and their frees under the system allocator.
   - It also steps over about 9 parts a row to cut 7 frames of 30,000 parts: 90,000 steps a page of 10,000 rows,
     about 10 to 20 ns a row.
   - That is out of the shard's 1,599 ns a row that F157 measured for a resident scan of kibibyte rows in rows,
     less in partitions and for smaller rows.
   - **So rule 1 is expected to hold.**
3. **Resident, in partitions at the largest page, a kibibyte's rows: 3 to 8% lower, disjoint.**
   - The same allocations.
   - More stepping, about 22 parts a row over 16 frames, about 20 to 40 ns a row.
   - Both are out of more cpu a row, since each row is a kibibyte copied to the socket.
4. **Resident, in partitions at the default page: 3 to 8% lower,** by the allocations alone. A 64 B page is one
   frame, so nothing is saved in stepping.
5. **Archived, in partitions: 0 to 3% lower.**
   - The same saving a row, out of about 4,900 ns a row (F157's 4,905 in rows) that the archive's reads and merges
     dominate.
   - It may be within side A's ranges.
6. **In rows, every state and size: within side A's ranges.** A rows body's chunks are a few tens of kilobytes,
   so it has a few parts a page.
   - **So rule 2 is expected to hold.**
7. **Wall time.**
   - Resident runs in partitions are shard bound, so their wall time falls about as their cpu does.
   - Archived runs' wall time is the same within ranges.
8. **Every run on both sides takes the same pages, bytes and reads.** The body's bytes are the same, and only
   their parts change.
