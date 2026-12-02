# O173's before and after: each record a page reads validated once

[O173](../../../docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it)
has each record a page reads validated once, by the first look the page takes at it, and kept. Every later look reads
it where it lies: its table's span and fold, a fold over pieces and the page's encoder. A partition held in memory as
its archive's records is validated by no walk.

- **Side A** is the commit before (`eb9815ee`). It has the harness, and the count of every validation on a walk's
  path.
- **Side B** is O173 (`ff4de637`).

[The predictions](predictions.md) were written before either side ran in release. The raw runs and the script that
took them are in `../shoal-benchmarks/shoal-spike-scan/results/o173/inproc/`.

## How it was run

Both sides are release test binaries, each built in its own worktree (`target/lab/o173-ab/wt-before`, `wt-after`),
one after the other. They ran on europa (2026-12-02):
- storage on the Optane (`/optane/o173`, wiped before each run);
- europa's tmdb node stopped, and reef.service untouched;
- the client under `taskset -c 12-14`;
- four rounds a side, in the order A B B A B A A B.

[The figures](inproc-report.md) come from `inproc-report.py`.

- **`what_a_cut_partition_costs`** runs one shard, on cpu 8. One group holds 65,536 rows of a kibibyte, 69.0 MB in
  68 records at the default record bound. It is scanned whole at a page's default bounds, so every page but the last
  cuts it, in rows and in partitions:
  - archived, after two restarts;
  - then resident as its archive's records, once a get has loaded them.

  Three runs a way; a round's figure is its median run.
- **`where_a_scans_cpu_lands`** runs two shards, on cpus 8 and 9. 200,000 unsorted items, resident and then
  archived, are read four ways. Each round's figure is its median of three runs.

## The cut partition

Each figure is a median over four rounds, with its range. Cpu is the shard thread's own time on its cpu, a row of
65,536.

| Way | Records validated a run, A to B | Shard cpu, ns a row, A | B | B/A | Wall, A | B |
| --- | --- | --- | --- | --- | --- | --- |
| archived, rows | 169 (171.9 MB) to 68 (69.0 MB) | 344.2 [336.9, 349.2] | 308.6 [301.8, 311.8] | 0.897, disjoint | 660.6 ms | 660.6 ms, the same |
| archived, partitions | 101 (102.9 MB) to 68 (69.0 MB) | 246.0 [243.0, 250.2] | 236.5 [232.7, 238.3] | 0.961, disjoint | 660.7 ms | 660.7 ms, the same |
| resident, rows | 202 (205.8 MB) to 68 (69.0 MB) | 191.6 [190.5, 192.9] | 156.7 [153.4, 158.1] | 0.818, disjoint | 12.56 ms [12.49, 12.64] | 10.27 ms [10.05, 10.36], disjoint |
| resident, partitions | 134 (136.8 MB) to 0 | 117.4 [117.1, 117.6] | 70.4 [70.2, 70.7] | 0.600, disjoint | 7.70 ms [7.67, 7.70] | 4.63 ms [4.61, 4.64], disjoint |

Every archived run read the same 68 records, and every run of a way took as many pages (34 archived, 35 resident).
**The long polls** fell where a validation left them:
- archived rows: the pages' tasks' polls past 100 µs went from 24 [22, 30] a run to 2 [1, 3];
- archived, both bodies: the merges' polls past 100 µs went from 33 to 21 or 22;
- resident partitions: the merges' polls past 100 µs went from 34 to 0.

No poll of either side passed a millisecond. A validation in release is short: side A's archived scan in rows
validated 171.9 MB within 22.6 ms of shard cpu.

## Where a scan's cpu lands

| Way | Validated bytes a row, A to B | Shard threads, ns a row, A | B | B/A | Tasks, ns a row, A to B |
| --- | --- | --- | --- | --- | --- |
| archived, rows | 2,144 to 1,072 | 3,971 [3,947, 3,987] | 3,928 [3,920, 3,946] | 0.989, disjoint | 194 to 167, disjoint |
| archived, filtered | 2,144 to 1,072 | 3,560 [3,544, 3,627] | 3,522 [3,517, 3,526] | 0.989, disjoint | 118 to 88, disjoint |
| archived, projected | 2,144 to 1,072 | 3,787 [3,782, 3,796] | 3,756 [3,750, 3,773] | 0.992, disjoint | 178 to 152, disjoint |
| archived, a sum | 2,144 to 1,072 | 3,526 [3,517, 3,532] | 3,500 [3,490, 3,519] | 0.992 | 108 to 74, disjoint |

- **The resident ways are unchanged:** 1,072 bytes validated a row on both sides, and every figure within side A's
  range.
- **No way's wall time moved.** An archived scan takes about 4.9 s on both sides, held by its device's pace.

## The predictions, held or missed

1. **Held: archived, every record read is validated once.** 68 records a run, 69.04 MB, in rows and in partitions,
   the records and bytes read.
2. **Held: resident, the walk validates nothing.** 0 in partitions, and the 68 copies the encoder reads in rows.
3. **Held, and by more than predicted.** The shards' cpu fell in every way of the cut partition, disjoint:
   archived partitions by 0.961 too, which the prediction left possibly within the ranges.
4. **Held: the resident ways took less wall time, disjoint (0.818, 0.602), and the archived ways took the same,**
   660.6 ms, the pace's.
5. **Held, one part only just.**
   - The tasks' polls past 100 µs fell in archived rows, 24 to 2.
   - The merges' polls fell in resident partitions, 34 to 0.
   - In resident rows they fell only from 34 to 32 [24, 33], disjoint by one. That way's merges still copy each
     record they hand out, about a hundred microseconds a page.
   - No way's long polls rose.
6. **Held: the archived ways' validated bytes a row halved,** 2,144 to 1,072, and the resident ways' stayed at
   1,072.
7. **Held: no way of `where_a_scans_cpu_lands` was slower than side A's range.** The archived ways' shard cpu fell
   0.8 to 1.1%, three of the four disjoint, and their tasks' cpu 14 to 32%.
8. **Held: every row was handed out once on both sides,** as both benchmarks assert.
