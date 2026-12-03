# O175's before and after: a body in partitions with no allocation a partition, cut into frames in linear time

## What was measured

[O175](../../../docs/src/appendix/optimizations.md#o175-a-body-in-partitions-allocates-twice-a-partition-and-its-frames-are-cut-by-a-search-from-its-first-part)
said a page's body cost its range two allocations a chunk and three parts. The writer then found each data
frame's first part from the range's first. As decided with the user, it was measured in process before it was
applied.

- **Side A** is the commit before (`3bdfb1bf`), with the harness.
- **Side B** is O175 (`67f1ed0a`):
  - every head and padding laid out in one buffer;
  - each root in its range as it lies, with no owner of its own;
  - the range holding the page's holds;
  - a cursor across a range's windows.

[The predictions](predictions.md) were written before either side ran in release. The raw runs and the script that
took them are in `../shoal-benchmarks/shoal-spike-scan/results/o175/inproc/`.

**The decision rule, set before either side ran.** The candidate is applied only if both hold:

1. In partitions at the largest page, the shard's cpu a row of a resident scan of 64 B one-row partitions is lower,
   the ranges disjoint.
2. No way is slower beyond its ranges, by its shard's cpu a row or by its wall time.

**Both held.**

## How it was run

`what_a_body_in_partitions_costs` (`shoal/tests/scan_cpu.rs`, ignored) ran, and `inproc-report.py` turned the runs
into [the tables](inproc-report.md).

- **The data.** One shard, and an unsorted table of 200,000 items, each a partition of its own. There are two
  tables, one of kibibyte rows (M24's shape) and one of 64 B rows.
- **The scans.** Each table is scanned whole through the client, over its connection to the node, three ways:
  - in rows at the largest page (10,000 rows, 4 MiB);
  - in partitions at a page's default bounds (1,000 rows, 1 MiB);
  - in partitions at the largest page.
- **The states.** Resident first, then archived: after a start that compacts the node's logs, and one at
  `memory = 1` once eviction has let every row go.
- **The figures.** Three runs a way. A round's figure is the way's median run by the shard's cpu.
- **The host.** Europa, release:
  - the shard on cpu 8 (`SHOAL_O175_EXCLUDE_CORES=0,...,7`), and the client on 12 to 14;
  - storage on the Optane, the cpus on their `powersave` governor, as for O174's runs;
  - the tmdb node stopped for the rounds, and `reef.service` left alone.
- **The rounds.** Four a side, in the order A B B A B A A B (2026-12-03), the data directory wiped before each.

The shard's cpu is its thread's time on its cpu across a run. It includes the connection's writer, which cuts the
body into frames and sends them, and the drops of what the body held. Neither is in any part the scan class
counts.

## What it did

The shard's cpu, in ns a row. Each figure is a median over four rounds, with its range.

| State | Row | Way | A | B | B/A |
| --- | --- | --- | --- | --- | --- |
| resident | 64 B | partitions, max page | 1,261.5 [1,245.4, 1,301.7] | 1,133.2 [1,125.0, 1,140.3] | **0.898**, disjoint |
| resident | 64 B | partitions, default page | 1,336.6 [1,320.6, 1,356.1] | 1,230.0 [1,225.6, 1,235.1] | 0.920, disjoint |
| resident | 64 B | rows, max page | 1,066.3 [1,051.0, 1,076.0] | 1,051.2 [1,048.2, 1,055.6] | 0.986, overlapping |
| resident | 1 KiB | partitions, max page | 1,808.4 [1,780.4, 1,854.3] | 1,704.6 [1,694.4, 1,711.9] | 0.943, disjoint |
| resident | 1 KiB | partitions, default page | 1,651.1 [1,631.0, 1,664.5] | 1,567.1 [1,564.2, 1,573.8] | 0.949, disjoint |
| resident | 1 KiB | rows, max page | 1,507.1 [1,480.2, 1,533.5] | 1,521.2 [1,508.8, 1,525.7] | 1.009, overlapping |
| archived | 64 B | partitions, max page | 2,152.2 [2,138.1, 2,177.9] | 2,027.9 [2,026.9, 2,036.6] | 0.942, disjoint |
| archived | 64 B | partitions, default page | 2,267.2 [2,259.2, 2,291.0] | 2,176.9 [2,172.4, 2,183.6] | 0.960, disjoint |
| archived | 64 B | rows, max page | 1,985.3 [1,980.0, 1,992.7] | 1,974.4 [1,962.1, 1,983.1] | 0.995, overlapping |
| archived | 1 KiB | partitions, max page | 5,343.6 [5,297.6, 5,387.6] | 5,255.3 [5,231.6, 5,265.6] | 0.983, disjoint |
| archived | 1 KiB | partitions, default page | 5,335.1 [5,282.1, 5,381.4] | 5,270.0 [5,230.0, 5,277.4] | 0.988, disjoint |
| archived | 1 KiB | rows, max page | 5,127.3 [5,096.3, 5,211.3] | 5,129.4 [5,101.2, 5,145.3] | 1.000, overlapping |

- **Every scan in partitions spent less of its shard, the ranges disjoint.** The saving was 65 to 128 ns a row.
  - It is largest at the largest page, where a body is cut into the most frames: 7 frames of 10,000 one-row
    partitions at 64 B, and 16 of about 3,900 at a kibibyte.
  - At a page's default bounds the allocations alone go, and a 64 B page is one frame.
  - The saving at the largest page over the default is about 20 ns a row at both sizes, which is the cut's share.
- **The saving is all outside the counted parts.** The loop's steps, the merges and readers, and the pages' tasks a
  row were the same on both sides within their ranges in every partitions way, but one. A resident 64 B largest
  page's steps were 403.6 to 392.0, disjoint. The saving is in the writer and the drops, where the range's
  allocations and the cut's steps were.
- **Resident scans in partitions finished sooner**, their wall time 0.913 to 0.959 times, disjoint. Archived scans'
  wall time is the device's pace, the same on both sides within its ranges.
- **Scans in rows moved within their ranges.** A rows body's chunk holds up to a step's rows, 64 KiB, so it has a
  few parts a page: about 64 chunks in a largest page of kibibyte rows.
- **Every run on both sides took the same pages, bytes and archive reads.** A body's bytes are the same, and only
  their parts changed.
- **No task polls past 100 µs**, but one in one run of a side B archived kibibyte scan, against none on side A.

## What a scan in partitions still costs

A scan in partitions is the one its node is told it spends less on (F132). After O175 it still costs its shard more
than the same scan in rows.

| Row | Way, resident, largest page | Shard | Loop steps | Merges | Tasks | Outside them |
| --- | --- | --- | --- | --- | --- | --- |
| 1 KiB | rows | 1,521.2 | 575.6 | 445.7 | 174.9 | 325.0 |
| 1 KiB | partitions | 1,704.6 | 661.3 | 470.0 | 37.5 | 535.8 |
| 64 B | rows | 1,051.2 | 369.8 | 407.2 | 110.1 | 164.1 |
| 64 B | partitions | 1,133.2 | 392.0 | 411.4 | 31.8 | 298.0 |

Each figure is side B's, in ns a row.

- **The tasks' work** is where partitions save, 137 and 78 ns a row.
- **What lies outside the counted parts** costs 211 and 134 ns a row more in partitions than in rows. That part is
  the writer, the sends and the drops.
- **A kibibyte's resident partitions also cost 86 ns more a row in the loop's steps.**

Filed as
[O206](../../../docs/src/appendix/optimizations.md#o206-a-scan-in-partitions-costs-its-shard-more-than-one-in-rows-outside-every-counted-part),
to be profiled before anything is built for it. A body in partitions is two parts a row against a rows body's few
a page. Each resident partition is also a buffer of its own, freed as its range goes. Both are candidates, and
neither is measured.

## The predictions, held or missed

1. **The allocation test passes on side B: held.** A range of 1,000 or of 10,000 one-row partitions takes 5
   allocations and 2N + 1 parts. On side A, 1,000 took 2,012 and 3,000.
2. **Resident, partitions, largest page, 64 B: 5 to 12% lower, disjoint. Held:** 10.2% lower.
3. **Resident, partitions, largest page, 1 KiB: 3 to 8% lower, disjoint. Held:** 5.7%.
4. **Resident, partitions, default page: 3 to 8% lower. Held,** 5.1% at a kibibyte and 8.0% at 64 B, the edge.
5. **Archived, partitions: 0 to 3% lower, perhaps within ranges. Held at a kibibyte,** 1.2 and 1.7%, though
   disjoint. **Missed at 64 B,** 4.0 and 5.8%, disjoint. An archived 64 B row costs the shard about 2,200 ns, not
   the 4,900 that F157's kibibyte rows did, so the same saving is a larger share of it.
6. **Rows within side A's ranges: held,** every state and size.
7. **Wall time: held.** It fell as the cpu did in resident runs and was the same in archived ones.
8. **The same pages, bytes and reads on both sides: held.**

## What was decided

Both clauses of the rule held, so O175 is applied as built (`67f1ed0a`). The gap that remains between a body in
partitions and one in rows is O206.
