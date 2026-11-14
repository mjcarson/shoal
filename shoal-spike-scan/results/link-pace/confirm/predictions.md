# The confirmation's predictions

Written 2026-11-14, before any round. The run is [M24's exit](../../../../docs/src/future-work/scans/m24-exit.md)'s
resident half again, at the default share (25%), on the node with [item 392](../../../../docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md)'s
fix (`CONFIRM=1`, eight rounds, the archived control and the cell beside an archived scan in rows in rounds 1 to 4), and
since item 391 the scan's twin in every round: the cell alone beside a paced bulk flow of 31.25 MB a second from titan,
with no Shoal in it. The build is the product's, no profiling feature.

What the rounds before this one showed, which these lean on: with the fix, three rounds of the 25% scan beside the cell
had its inserts 1.06 [1.04, 1.06] over the window and its reads 2.22 [2.16, 2.71]; another client's cell 2.22 [2.00, 2.27];
the twin 1.89 [1.83, 2.51] ([the read part beside its twin](../../../../docs/src/future-work/scans/link-pace.md#the-read-part-beside-its-twin)).

## Predictions

1. **Every scan hands out every row once**, and no cell operation fails.
2. **A resident scan alone** takes 32 to 40 s, its answers leaving titan at 27 to 30 MiB a second (a quarter of the
   gigabit is 29.8).
3. **The cell beside a resident scan in rows, on the scan's own client**: its insert p99 within the budget at the median,
   the window's ratio 1.00 to 1.10 against the control; its read p99 ratio 1.9 to 2.4, over the bare budget, disjoint from
   the control's.
4. **In partitions** the same: inserts within, reads 1.9 to 2.4.
5. **Another client's cell** beside a resident scan from europa: inserts within, reads 1.9 to 2.4.
6. **The twin**: reads 1.7 to 2.6 over the rounds, its range the widest of any arm's; inserts 0.95 to 1.05.
7. **Against the twin, W7's read clause holds**: the read ratios of rows, partitions and another client's cell each
   overlap the twin's range, a second at a time and over the window, the medians' quotient 1.0 to 1.2.
8. **Beside an archived scan** (rounds 1 to 4) both p99s are within the budget against the archived control, as at the
   exit, the scan taking 240 to 320 s beside the cell.
9. **titan's NVMe** reads under 60 times a second beside a resident scan.
10. **The resident control** is flat: its ratios 0.95 to 1.05.

## What would change the verdict

- An insert ratio over 1.10 at the median beside a resident scan, in rows, in partitions or for another client: the
  insert part is not cured at eight rounds, and M24 stays open.
- A read range disjoint from the twin's and above it: a resident scan costs the reads more than a flow of its rate, and
  that difference is Shoal's to find.
- An archived arm over the budget: item 392's fix, which paces the map's reads as a scan's records are, cost the
  archived half what it held at the exit.

## The result (2026-11-14)

Eight rounds, 04:36 to 08:38 UTC, 64 arms; all three hosts matched their snapshots after. The tables are
[report.md](report.md).

| Prediction | Result |
| --- | --- |
| 1. Every scan whole, no cell operation failing | **Held**: 36 of 36 scans handed out every row once, and no cell operation failed |
| 2. A resident scan alone in 32 to 40 s at 27 to 30 MiB a second | **Held**: 33.3 s every round, 29.8 MiB a second of bodies, 30.8 on titan's wire |
| 3. Rows: inserts 1.00 to 1.10, reads 1.9 to 2.4 and disjoint from the control | **Held**: inserts 1.00 [0.91, 1.07], reads 2.20 [2.02, 2.69], disjoint |
| 4. Partitions the same | **Held**: inserts 1.01 [0.88, 1.10], reads 2.22 [1.85, 3.05] |
| 5. Another client's cell the same | **Held**: inserts 1.04 [0.92, 1.07], reads 2.27 [2.00, 2.56] |
| 6. The twin's reads 1.7 to 2.6, its range the widest; its inserts 0.95 to 1.05 | **Held but for its range**: reads 2.35 [1.83, 2.77], inserts 0.99. Second by second its range is the widest, 1.85 to 2.81, but over the window partitions' is wider, 1.85 to 3.05 |
| 7. The read clause holds against the twin, the quotient 1.0 to 1.2 | **Held on the overlap**: rows, partitions and another client's cell each overlap the twin over the window and second by second. The window's quotients are 0.94 to 0.96, under the range: the scan costs the reads a little less than its twin. Second by second they are 1.03 to 1.06 |
| 8. The archived arms within the budget, the scan 240 to 320 s | **Held**: against the archived control, reads 0.69 and inserts 1.05 [0.97, 1.11], the scan 300.4 [294.5, 307.7] s |
| 9. titan's NVMe under 60 reads a second beside a resident scan | **Held**: 14 in rows, 35 in partitions, 43 beside another client's cell, against the control's 22 |
| 10. The resident control flat, 0.95 to 1.05 | **Held at the medians**, reads 1.02 and inserts 0.99, though its insert range is wider, 0.90 to 1.11 |

None of the three things that would change the verdict came: no insert ratio over 1.10 at the median, no read range
disjoint from the twin's, and no archived arm over the budget. Item 391 is resolved, and M24 is delivered, as decided with
the user on 2026-11-13 and 2026-11-14.

The step clause, read as M23 read it with its remainder apart: a resident scan passes 100 µs by the wall in 100 to 139 of
its steps in 10,000, and 92 to 96% of those that pass on their own cpu are encode steps. None passes 10 ms, 1 to 5 pass a
millisecond in eight rounds, and the longest is 4.3 ms. Filed as O180, after M24.
