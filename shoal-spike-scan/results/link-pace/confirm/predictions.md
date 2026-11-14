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
