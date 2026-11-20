# M27's first step: predictions

Written 2026-11-20, before any lab run, on ScanSupport at b3b5c23c (F162) with the lab branch `m27-index-lab` at
28a369ac (X21's harness on F162's index), with the step's plan approved the same day. Nothing below was measured on
the lab when it was written. The figures it starts from are X21's
([its record](../../../docs/src/future-work/scans/declared-order-priced.md)) and F162's own timing in process
([its page](../../../docs/src/features/order-index-storage.md#performance)). Each is judged on the step's record
once the runs are in.

## The rule

[W12](../../../docs/src/future-work/scans/performance.md#the-budgets)'s declared-order line, X21's rule 1, unchanged.
It is judged on the indexed side (`on`) against the same table placed by its whole key (`placed`), on X21's
in-process legs on europa and titan, eight rounds of `insert100` and `insert256` and four of `rw50` and `update100`.
Its three clauses:

- **p99.** The insert p99, and the get p99 on `rw50`, at depth 32 within `max(1.10 × placed, placed + 0.1 ms)` at
  the median, the ranges overlapping.
- **Saturation.** Inserts a second at depth 256 within 10% of `placed`'s at the median, the ranges overlapping.
- **Steps.** No poll of the index's commits or merges past 100 µs of its own cpu in any round of any arm.

Either clause missed, on the index's part or on the placement's alone (`off` against `placed`), goes to the user
before the step is marked done. X21 found `off` already 0.943 of `placed`'s rate at depth 256 on europa and 1.084
of its p99 at depth 32, so the placement alone leaves little room on europa.

## Predictions

| # | Prediction | Why |
| ---: | --- | --- |
| 1 | The step clause holds on both hosts: no index poll past 100 µs in any round, the longest under 60 µs on europa and under 85 µs on titan | F162's longest poll over a million entries was 48 µs on europa and 63 µs on titan, in a unit as the lab's |
| 2 | The saturation clause holds on both hosts: `on` 0.92 to 0.95 of `placed` on europa, 0.97 to 1.00 on titan, the ranges overlapping | `on` within 1.5% of `off`, which was 0.943 of `placed` on europa and 1.006 on titan, its ranges overlapping both |
| 3 | The p99 clause on europa's `insert100` is the closest call: `on` within 2% of `off`'s p99, so held only if `off`'s round lies where X21's did (2,298 µs against a bound of 2,332) | The p99 at depth 32 is the WAL's fsync; the index's part is a fraction of a microsecond an apply |
| 4 | The p99 clause holds on titan on every arm, `on` within 1% of `off` | Titan's insert p99 is its 970 EVO's flush, 16.8 ms, and its `rw50` get p99 stayed under the bound in X21 at 1.131 of `off` |
| 5 | An entry's apply, timed, costs 250 to 450 ns on europa and 700 to 1,300 on titan, the clock's two reads in both | F162's put was 149 to 164 ns and 415 to 425 ns by the wall in process, with no clock; X21's 920 and 2,835 |
| 6 | The index's part of a job's cpu a write (`on` less `off`) is under 350 ns on europa and under 900 on titan at depth 256 | A commit costs 50 and 145 ns of cpu an entry, and a merge 110 and 315 ns an entry rewritten, about 2.5 times; X21's was 1,174 and 2,595 |
| 7 | An entry is rewritten 1.5 to 2.5 times on `insert100` and 2 to 3 on `insert256` | Tiering rewrites once a level, log4 of 44 to 92 commits; X21's rule rewrote 4.7 and 6.2 |
| 8 | No index holds more than 9 runs in any arm, and none more than 3 open generations | Three runs a level over three levels at 92 commits; a segment's commit comes once every group applied past it |
| 9 | The delta's peak is within 25% of X21's (12.3 MiB over four shards at depth 256 on europa) | An entry is charged 80 bytes inline, where the spike's was 64 bytes and its key's and cover's |
| 10 | A covering page of 100 entries reads 3 to 8 index pages cold, more than X21's 2.5 to 3.1 | More runs a covering page reads a page of, since tiering keeps up to three a level where X21's rule kept one or two |
| 11 | A non-covering page on a disk reads within 10% of X21's 299 to 429 partitions a second | Its seeks are the archives', which F162 does not touch |
| 12 | The probe finds a new key unknown 1 to 4 times in 100, against X21's 0.6 to 1.5 | More runs, each filter's false positives added, at 12 bits a key where X21's had 10 |
| 13 | The pages leg's check passes on both hosts: 50 sensors' ranges in order, their covers, and a tenth of one sensor's days gone once deleted | F162's model test, its bounded range asked again from its resume |
