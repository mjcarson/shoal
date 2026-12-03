# O177's before and after: one copy a chunk of rows and a row read in partitions

## What was measured

[O177](../../../docs/src/appendix/optimizations.md#o177-small-copies-a-chunk-and-a-row-in-a-scans-answer-and-shoalctl-formats-every-row-again-at-each-page)
named three small copies, two of them on a scan's path:

- **On the shard:** a chunk of rows was gathered into three fresh vectors, gathered again into a second vector of its
  rows and a copy of its groups to be serialized, and its root grown from empty.
- **On the client:** a page in partitions was deserialized and then copied once more into the rows it handed out.

As decided with the user, it was measured in process before it was applied, with both sides built as one codegen
unit (`CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`). Under the default 16 units, two builds a change apart inline
differently in code the change never touches, by up to 2%
([O176's finding](../o176/README.md)).

- **Side A** is the commit before (`3504e64e`), with the harness.
- **Side B** is O177 (`0ac92531`):
  - a chunk serialized where its rows lie (`RowsRef`), into a root reserved at its size in line;
  - the next chunk gathering into the vectors the last left behind;
  - a page in partitions read into rows once (`PartitionPage::into_projected`);
  - shoalctl's scan view kept to 10,000 rows and item 480's fix, which no figure here reaches.

[The predictions](predictions.md) were written before either side ran in release. The raw runs and the script that
took them are in `../shoal-benchmarks/shoal-spike-scan/results/o177/inproc-cgu1/`.

**The decision rule, set before either side ran.** The candidate is applied only if both hold:

1. In partitions at the largest page, the client's cpu a row of a resident scan of 64 B one-row partitions is lower,
   the ranges disjoint.
2. No way is slower beyond its ranges, by its shard's cpu a row, its client's cpu a row, or its wall time.

**Both held.**

## How it was run

`what_small_copies_cost` (`shoal/tests/scan_cpu.rs`, ignored) ran, and `inproc-report.py` turned the runs into
[the tables](inproc-cgu1-report.md).

- **The data.** One shard, and an unsorted table of 200,000 items, each a partition of its own, every row resident.
  There are two tables, one of 64 B bodies and one of kibibyte bodies; each item's title (8 to 11 bytes) lies out of
  line past 8.
- **The scans.** Each table is scanned whole through the client, over its connection to the node, in rows and in
  partitions, each at a page's default bounds (1,000 rows, 1 MiB) and at the largest (10,000 rows, 4 MiB).
- **The figures.**
  - **The shard's cpu** is its thread's own time on its cpu, which its connection's writer runs on too.
  - **The client's cpu** is every other thread of the process: the test's own, which reads every page and hands its
    rows out, and tokio's workers.
  - Each run also prints its wall time, pages, bytes, and the node's counted parts.
- **Where.** On europa, in release:
  - the shard on cpu 8 (`SHOAL_O177_EXCLUDE_CORES=0,...,7`), and the client on cpus 12 to 14;
  - storage on the Optane;
  - the tmdb node stopped, and reef.service never touched;
  - governor `powersave` on both sides.
- **Rounds.** Four rounds a side, in the order A B B A B A A B (`inproc-cgu1.sh`). Three runs a way a round, each
  figure the median of its round's three runs. A side's figure is its median over its rounds, `[least, greatest]`.

## What it did

**The client's cpu a row** (ns):

| Row | Way | A | B | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| 64 B | partitions, largest page | 187.1 [184.3, 189.2] | 127.2 [125.4, 130.0] | **0.680** | yes |
| 64 B | partitions, default page | 186.5 [186.1, 187.1] | 127.6 [126.6, 128.6] | 0.684 | yes |
| 1 KiB | partitions, largest page | 448.5 [435.6, 464.1] | 336.3 [335.7, 338.4] | 0.750 | yes |
| 1 KiB | partitions, default page | 371.5 [369.3, 375.0] | 279.4 [273.6, 284.6] | 0.752 | yes |
| 64 B | rows, largest page | 104.6 [101.7, 105.9] | 104.0 [101.6, 105.9] | 0.994 | no |
| 64 B | rows, default page | 108.8 [107.5, 109.5] | 109.1 [108.3, 110.0] | 1.002 | no |
| 1 KiB | rows, largest page | 293.1 [291.0, 302.1] | 288.6 [286.1, 290.7] | 0.985 | yes |
| 1 KiB | rows, default page | 264.1 [262.1, 269.2] | 252.7 [249.5, 257.3] | 0.957 | yes |

- **A row read in partitions cost its client 59 to 112 ns less.** That is the second copy of its row: 59 to 60 ns at
  64 B, two strings allocated and copied, and 92 to 112 ns at a kibibyte, which copies the body too.
- **After it, a row in partitions costs the client 1.22 times one in rows at 64 B** (127.2 against 104.0 ns at the
  largest page), against 1.79 before. At a kibibyte it is 1.17 against 1.53. Both still read and validate each
  partition's record, which a row in rows has no part of.
- **In rows, 64 B: the same.** At a kibibyte the client spent 1.5 to 4.3% less in rows, disjoint, on a path O177
  does not change. That is not placed.

**The shard's cpu a row** (ns):

| Row | Way | A | B | B/A | Disjoint |
| --- | --- | --- | --- | --- | --- |
| 64 B | rows, largest page | 1043.6 [1039.6, 1059.6] | 1028.4 [1012.7, 1031.2] | 0.985 | yes |
| 64 B | rows, default page | 1125.0 [1113.5, 1131.6] | 1101.7 [1094.1, 1111.5] | 0.979 | yes |
| 1 KiB | rows, largest page | 1520.8 [1514.4, 1538.3] | 1478.0 [1474.5, 1484.9] | 0.972 | yes |
| 1 KiB | rows, default page | 1583.8 [1569.1, 1592.6] | 1543.4 [1528.2, 1553.4] | 0.974 | yes |
| 64 B | partitions, largest page | 1125.0 [1115.7, 1143.9] | 1103.8 [1088.2, 1118.2] | 0.981 | no |
| 64 B | partitions, default page | 1203.2 [1201.2, 1214.5] | 1189.1 [1180.0, 1203.1] | 0.988 | no |
| 1 KiB | partitions, largest page | 1696.1 [1623.8, 1700.7] | 1545.9 [1535.9, 1554.2] | 0.911 | yes |
| 1 KiB | partitions, default page | 1585.0 [1570.5, 1591.3] | 1552.9 [1538.1, 1563.6] | 0.980 | yes |

- **A chunk of rows saved its shard 15 to 43 ns a row,** 1.5 to 2.8%, every way in rows disjoint. That is the
  encoder's part, near the 15 to 35 ns predicted.
- **In partitions the shard spent less too, though no chunk of rows is made there.** At 64 B it was within its
  ranges. At a kibibyte it was 2.0% and 8.9% less, disjoint. The saving is in its merges and wave readers (3.0 to
  5.5% less every way) and, at a kibibyte's largest page, its loop steps (0.912) and tasks (0.938).
  - The work is the same on both sides: the same pages and bytes.
  - The client read each page 60 to 112 ns a row faster, so each answer was held for less of the run. Each run was
    5.6 to 12.6% shorter.
  - What the shorter hold saves the shard is not placed: no figure here takes it apart.

**Wall time.** Each run in rows was 1.7 to 2.7% shorter, disjoint. Each in partitions was 5.6 to 12.6% shorter,
following the client's saving: a scan in partitions waits on its client as much as on its shard.

**Every run on both sides took the same pages and bytes,** and handed out every row once.

## The predictions, held or missed

1. **Held, and more.** The client's cpu a row, partitions, 64 B, largest page was 32% lower, disjoint; 8 to 20% was
   predicted. The saving was 60 ns, within the 40 to 80 ns predicted. The client's whole cpu a row was 187 ns, not the
   several hundred guessed, so the share was larger. **Rule 1 held.**
2. **Held, and more,** at the default page: 31.6% against 8 to 20%.
3. **Held, and more,** at a kibibyte: 25% against 5 to 15%.
4. **Held at 64 B; missed at a kibibyte,** where the client spent 1.5 and 4.3% less in rows, disjoint, on a path
   O177 does not change.
5. **Held.** In rows at 64 B the shard spent 1.5 and 2.1% less, disjoint.
6. **Held.** In rows at a kibibyte it spent 2.6 and 2.8% less, disjoint.
7. **Missed, favourably.** In partitions the shard was within its ranges at 64 B, but at a kibibyte it spent 2.0 and
   8.9% less, disjoint, in its merges, wave readers and steps.
8. **Held for rows, missed for partitions.** Runs in partitions were 5.6 to 12.6% shorter, not the same: they wait on
   the client as well as the shard.
9. **Held.** Every run took the same pages and bytes.

**Rule 2 held.** No way of the harness was slower beyond its ranges, by its shard's cpu, its client's or its wall
time; the one ratio above 1, the client's in rows at 64 B's default page (1.002), is within its ranges.

## What was decided

O177 is applied: both clauses of the rule held. Its tests (`a_row_read_in_partitions_allocates_as_one_read_in_rows`,
2.01 allocations a row in partitions after against 4.01 before, and the encoder's and shoalctl's) are in
`0ac92531`. What the shorter hold of a page in partitions saves its shard is left unplaced, and filed as nothing,
since it is a saving and no cost.
