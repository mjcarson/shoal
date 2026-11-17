# F156 on the lab: predictions, written before the run (2026-11-17)

F156 answers a scan's page as an aggregate's partial: its rows held to the filter and counted, or folded into
each term, where they are, and nothing handed out
([F156](../../../docs/src/features/shard-aggregates.md)). The run is M23's harness, `BIG_ONLY=1 AB_SIDES=1`,
eight side-rounds ABBA twice, on M23's side cluster `m23` (europa on the Optane at `lead_weight: 2`, titan and
hyperion on their 970 EVOs), from one worktree at F156's commit. Side A scans `Big` through client pages
(`--scan-path pages`, M25's default), and side B counts it the same way (`--scan-path count`, `SCAN COUNT(*)`).
Both deal and take copies as followers. A round is `Big`'s capture: the cell alone, `Big` alone, `Keyword`
alone and the cell beside a whole scan of `Big`, every row starting from its archives after a restart. It is
read by `ab-report.py big`.

What the same harness gave two days before ([M25's exit](../../../docs/src/future-work/scans/m25-exit.md),
followers, client pages, on the copies' leg), and what X38's walk gave, which carried keys and no rows, both
as a guide and never a side:

| Figure | M25's exit, A: followers | X38's walk, followers |
| --- | --- | --- |
| Whole scan of `Big` beside the cell | 108 s [106, 124] | 28.2 s [28.1, 28.4] |
| `Big` alone, partitions a second | 53,600 [52,400, 55,800] | 131,000 |
| `Big` alone, MiB a second | 52.8 [51.7, 55.0] | 130.0 |
| europa's share of the pages, `Big` alone | 0.349 | 0.69 |
| The cell's read p99 beside the scan | 3.45 ms [3.32, 4.16] | 3.17 ms |
| The cell's insert p99 beside the scan | 33.5 ms [33.0, 35.3] | 32.0 ms |

## Predictions

1. **Every row is counted once.** A count of `Big` alone counts 3,000,000 rows in every side-B round, and a
   scan's pages hand out 3,000,000 in every side-A round. A count that is not exactly the table is a defect.
2. **A count of `Big` alone is at least 1.8 times the rows scan's rate, and close to the walk's.** A rows page
   leaves titan and hyperion at their links' share, 31.25 MB/s among the connections streaming, and its client
   decodes every row. A count's page sends about a hundred bytes. It is bound by the scan class's pace through
   each device alone, as the walk was: over 95,000 partitions a second, and no more than 140,000. The ranges are
   disjoint.
3. **A count beside the cell takes under half the rows scan's time:** under 55 s, against about 105, the ranges
   disjoint.
4. **Europa answers more of a count's pages than of a rows scan's.** It is the fastest device and is paced on
   no link (Resolved #423 left it unpaced already). Titan's and hyperion's pages are no longer held to their
   links either, so the shares move less than the walk's did: europa between 0.40 and 0.70 of a count's pages
   with `Big` alone.
5. **The cell keeps W7's budget beside a count as beside a scan of rows.** Its read p99 and insert p99 beside a
   count are within the ranges of side A, or within 1.10 of the cell alone before it. A count asks the same pace
   of every device, so the device sees the same share of its time, at most as much more as the link left unused.
6. **A count's pages carry no body.** A side-B capture's scan bytes are zero in every round, and its pages are
   fewer than side A's for the same table: a count's page ends at its work, not at its answer's megabyte.
7. **A count of `Keyword` alone is faster than its rows scan by less than `Big`'s.** `Keyword`'s partitions are
   resident overlays, written into by the paced stream, so a page's cost is its encode steps' copy of each
   partition, which a count does as a rows page does
   ([O184](../../../docs/src/appendix/optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy)):
   at least 1.2 times its rate, and less than 1.8 times.
8. **The cell alone is the same on both sides.** It scans nothing.

## Read after the run

Each prediction is held or missed on the record, with the figure that decides it, in
[F156's performance](../../../docs/src/features/shard-aggregates.md#performance).
