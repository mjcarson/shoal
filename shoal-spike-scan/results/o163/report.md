# O163 before and after, in process on europa

[O163](../../../docs/src/appendix/optimizations.md#o163-a-partition-the-scan-budget-cannot-hold-is-read-or-encoded-before-it-is-refused):
a partition the scan budget cannot hold is refused after its first encode step, and an overlay's before its
archive is read. This is the record of `scan_edges::what_a_refusal_past_the_budget_costs`, X19's E2 in process.

## The run

- **Host:** europa, Ryzen 9 7945HX, kernel 7.0.0-38. Governor `performance` for the run (`powersave` before and
  after), the tmdb node stopped and started again, `reef.service` untouched. The whole process ran on cpus 12 to 15
  under `taskset`, with locked memory unlimited.
- **Node:** standalone, four shards, every row resident, a scan budget of 32 MiB (the default, 8 MiB a shard),
  frames of 1 MiB. Storage on `/optane/o163/data`, XFS on the Optane, emptied before each run.
- **Partitions:** three of kibibyte rows, each alone in its tablet, archived by two starts, the second replaying
  nothing:
  - `resident-8MiB` and `resident-15MiB`: 8,192 and 15,360 rows rewritten whole after them, every row over its
    archived copy (X19's resident);
  - `overlaid-17MiB`: 17,408 archived rows and 16 new rows written over the archive unread (X19's overlaid).

  Each is asked five times, and each ask is timed to its refusal with the encode steps the node counted for it.
- **The cell:** half gets and half inserts of kibibyte rows, four in flight, every key on the executor hosting
  `resident-15MiB`'s tablet, 25,000 rows preloaded. It runs 20 s alone, then 20 s beside back-to-back asks of
  `resident-15MiB` from the test's thread.
- **Sides:** A is the tree before O163 (`3d6318c6`, with O163's `scan_edges.rs` copied in) and B is O163
  (`d0eaf766`). Both are release builds, one after the other, each in a target dir of its own. Four rounds a side,
  in the order A B B A A B B A, from `o163-ab.sh`. Each figure below is the median of the side's runs, with
  the range of the runs' own figures (a run's refusal time is the median of its five asks). A difference is a
  result only where the ranges are disjoint.
- **Data:** `../shoal-benchmarks/shoal-spike-scan/results/o163/`, with `runs/`, `logs/` and `host.txt`.

## Results

Rounds: 4 before, 4 after.

| Figure | Before | After | Disjoint |
| --- | --- | --- | --- |
| overlaid-17MiB refusal, ms | 177 [177, 177] | 0.0536 [0.0523, 0.0541] | yes |
| overlaid-17MiB encode steps an ask | 1 [1, 1] | 1 [1, 1] | no |
| resident-15MiB refusal, ms | 156 [156, 156] | 0.075 [0.0723, 0.0767] | yes |
| resident-15MiB encode steps an ask | 262 [261, 262] | 1 [1, 1] | yes |
| resident-8MiB refusal, ms | 82.6 [82.5, 82.6] | 0.0783 [0.0765, 0.0836] | yes |
| resident-8MiB encode steps an ask | 139 [139, 139] | 1 [1, 1] | yes |
| cell insert p99 beside / alone | 2.7 [2.64, 2.94] | 1.3 [1.25, 1.34] | yes |
| cell get p99 beside / alone | 1.47 [1.41, 1.73] | 1.28 [1.21, 1.35] | yes |
| cell insert p99 alone, us | 589 [537, 595] | 572 [557, 580] | no |
| cell get p99 alone, us | 112 [109, 114] | 112 [111, 113] | no |
| asks in 20 s beside the cell | 128 [128, 128] | 2.27e+05 [2.21e+05, 2.31e+05] | yes |

## Reading it

- **Each refusal is about one step's work on O163.** On the tree before:
  - the resident partitions were encoded whole first, 139 and 262 steps, for 83 and 156 ms;
  - the overlay took one step, then read its 17 MiB archive in 177 ms.

  On O163 each refusal takes one step, 0.05 to 0.08 ms: the resident ones are judged by their first piece's
  projection, and the overlay before its archive's read.
- **The cell beside back-to-back asks** of the refused 15 MiB partition:
  - its insert p99 is 2.70 times its p99 alone on the tree before and 1.30 times on O163, disjoint. X19 measured
    2.81 times with its spike's harness.
  - its get p99 is 1.47 against 1.28 times, disjoint.

  O163's asks come about 1,800 times as often, 227,000 in 20 s against 128, since each costs a step. The cell
  alone is the same on both sides.

## A first run, set apart

The first run, `first-states/` beside the data, archived its partitions by one start. A start replays what its
logs still held into memory over the archive of what they had already compacted. So its `overlaid-17MiB` was
about 8,300 resident rows over a 9,100-row archive: 142 steps and an archive's read on the tree before. It was
not a few rows over an archive nothing had read. Its resident partitions' and its cell's figures overlap this
run's ranges; only its cell's get p99 ratio was not disjoint between the sides, 1.42 [1.31, 1.62] against 1.34 [1.00, 1.36]. The test was corrected (`d0eaf766`) and every side run again.
