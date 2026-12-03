# O177's A/B: one copy a chunk and a row in a scan's answer

Written 2026-12-03. Nothing had yet run in release, and the candidate was not yet built.

## What is being tested

[O177](../../../docs/src/appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page)
was found by reading the code during M24's exit review. It names three small copies. Two of them are on a scan's
path, and this A/B measures those. The third is shoalctl's scan view, which no node or client cpu figure reaches; its
own tests judge it.

**The tree today (side A).**

- **The rows encoder** (`shoal-core/src/server/tables/walk/rows.rs`). For every chunk of a page answered in rows,
  about a step's bytes of rows, it:
  - gathers its rows into three fresh vectors (`Gathering::new`: the rows found, the projections built, the groups);
  - builds a second vector of its rows to serialize them (`Gathering::rows`);
  - clones its groups into the `GetRows` it serializes (`flush`, and `remake` for O183);
  - lets rkyv grow the root from empty, copying what it has written at each doubling.
- **The client reading a page in partitions** (`shoal-client/src/client/scans.rs`, `ScanRow::read_body`). It
  deserializes every row (`PartitionPage::into_rows`) and then clones each one into the row it hands out
  (`P::from_row`). That is two copies of a row a whole row needs once: for these items, two strings allocated and
  copied twice.

Side A is the commit with the harness and nothing else changed. The harness adds the client's cpu to O175's
`body_run`: every thread of the process but the node's executors.

**The candidate (side B).**

- **One copy a chunk.** A chunk is serialized in place from what it gathered (`RowsRef`, after `ordered.rs`'s
  `ChunkRef`), with no second vector of its rows and no copy of its groups.
  - Its root is reserved once at its inline size, never more than it comes to.
  - The gathering's vectors are reused from chunk to chunk.
- **One copy a row.** A page in partitions is read into the scan's rows by deserializing each row once, from where it
  lies (`PartitionPage::into_projected`).

## The decision rule

The plan was approved by the user before either side ran. The candidate is applied only if both hold:

1. In partitions at the largest page, the client's cpu a row of a resident scan of 64 B one-row partitions is lower
   than side A's, the ranges disjoint.
2. No way of the harness is slower than side A beyond its ranges, by its shard's cpu a row, its client's cpu a row,
   or its wall time. That covers rows and partitions, each page, each size.

Otherwise the result goes to the user before anything is applied. The encoder's part is reported as measured and is
not a clause: it is expected to be small beside a row's cost on its shard.

## In process

**The harness.** `what_small_copies_cost` (`shoal/tests/scan_cpu.rs`, ignored):

- **The tables.** One shard, and an unsorted table of 200,000 items, each a partition of its own, with bodies of 64
  bytes and of a kibibyte. Each item also has a title of 8 to 11 bytes, stored out of line past 8.
- **The scans.** Every row is resident. The table is scanned whole through the client, over its connection to the
  node, four ways: in rows and in partitions, each at a page's default bounds (1,000 rows, 1 MiB) and at the largest
  (10,000 rows, 4 MiB).
- **The figures.** Three runs a way. Each run prints its wall time, pages, bytes and longest frame. It prints the
  shard thread's cpu, which its connection's writer runs on too, and the client's cpu: the test's own thread, which
  reads every page, and the runtime's workers. It also prints each thread's cpu by name, and the node's counted parts
  (steps, merges, tasks).

**Where it runs.** On europa, in release, with both sides built as one codegen unit
(`CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`), as decided with the user. Two builds a change apart under the default 16
units inline differently in code the change never touches, by up to 2% (O176's finding), and the encoder's part is
expected near that.

- The shard is on cpu 8 (`SHOAL_O177_EXCLUDE_CORES=0,...,7`), and the client on cpus 12 to 14.
- Storage is on the Optane, with the tmdb node stopped and reef.service never touched.
- Four rounds a side, in the order A B B A B A A B.
- A round's figure is the median of its three runs.

**What a debug run on side A showed** (3,000 rows a table, three runs of each way). Every run handed out every row
once, every row read from memory. A run in partitions took 512,000 bytes (64 B rows) and 3,296,000 (a kibibyte's);
in rows, 468,688 to 468,736 and 3,288,368 to 3,288,496. The client's threads were the test's
(`what_small_copi`) and the runtime's workers (`tokio-runtime-w`), the node's shard `unnamed-1` or `unnamed-2`. In
debug, the client spent about the same a row in rows and in partitions, 1.3 to 2.0 µs at 64 B and 3.1 to 3.6 µs at a
kibibyte, which says nothing of release.

## Predictions

1. **Partitions, 64 B rows, largest page: the client's cpu a row 8 to 20% lower, disjoint.**
   - Side A copies each row twice: two strings allocated and copied in its deserialize, and again in its clone.
   - Under the system allocator, a clone of the two strings costs about 40 to 80 ns a row. The client's cpu a row is
     several hundred nanoseconds: reading frames, validating, deserializing, handing the rows out.
   - **So rule 1 is expected to hold.**
2. **Partitions, 64 B rows, default page: the same, 8 to 20% lower, disjoint.** The copy saved is a row's, whatever
   the page.
3. **Partitions, a kibibyte's rows: the client's cpu a row 5 to 15% lower, disjoint.** The clone copies a kibibyte as
   well as allocating, but each row also costs more to read and validate.
4. **Rows, every page and size: the client's cpu a row within side A's ranges.** Its path is unchanged.
5. **Rows, 64 B rows: the shard's cpu a row 0 to 3% lower, possibly within side A's ranges.**
   - In this table every row is a partition of its own, so a chunk's groups are as many as its rows. Side A pushes and
     copies 16 bytes a row three more times: a second vector of the rows, the clone of the groups, and the vectors'
     growth.
   - The root also grows from empty, about a dozen doublings a chunk, copying about twice its bytes.
   - Together that is perhaps 15 to 35 ns a row, of the shard's 1,051 ns a row (O175's figure at the largest page).
6. **Rows, a kibibyte's rows: the shard's cpu a row 0 to 4% lower.** The root's doublings copy about two kibibytes a
   row. The reservation at the root's inline size covers only the first few doublings, since the body is out of line.
7. **Partitions, every page and size: the shard's cpu a row within side A's ranges.** A page in partitions never
   passes the rows encoder.
   - **So rule 2 is expected to hold.**
8. **Wall time.** Each run is bound by the node's shard, so its wall time follows the shard's cpu. Partitions are the
   same within ranges, and rows are 0 to 3% shorter.
9. **Every run on both sides takes the same pages and bytes.** A chunk's root is the same bytes on both sides, and a
   page in partitions is unchanged.
