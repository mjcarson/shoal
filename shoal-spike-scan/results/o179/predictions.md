# O179's slice again, after item 392: the predictions

Written 2026-11-14, before any round. [O179](../../../docs/src/appendix/optimizations.md#o179-a-shard-holds-its-cpu-through-its-eevdf-slice-while-the-io-wq-worker-running-its-fdatasync-waits)
was filed from the slice test of 2026-11-13 ([its result](../item-391/predictions.md#the-slice-tests-result-2026-11-13)).
With every thread of the node at an EEVDF slice of 100 µs, the io-wq workers' long waits for a busy shard's cpu went,
and the cell's inserts beside a 25% scan of resident rows rose 1.04 times against 1.34, though not in every round.
Item 392 was the insert part's cause, and it is fixed since. The spike that served the map from memory kept the long
waits (8.7 a second) and they cost the fdatasyncs nothing. M24's confirmation held the inserts at 1.00 to 1.04 times at
the default slice. The user decided that O179 is measured again after item 392; this is that run.

## The run

`PACE_ONLY=1`, four rounds, on the product's build at the confirmation's commit (no profiling feature), each arm a node
made fresh and loaded, every arm but the control traced (`item-391-fsync.bt`, the kernel's fdatasync and the io-wq
workers' waits for a shard's cpu):

- `p25tr`: the cell beside a 25% scan of the resident rows, the default slice;
- `p25ns`: the same with every thread of the node at a slice of 100 µs (`nodeslice=100000`, `chrt -a -o -T`);
- `ctlns`: the cell alone with the node at 100 µs;
- the round's control, the cell alone at the default slice, untraced.

## Predictions

1. **At the default slice the long waits stay**: beside the scan the io-wq workers wait past 1 ms for a shard's cpu
   more than 3 times a second, against under 1 for the control, as the spike found with no map reads.
2. **At 100 µs they go**: under 2 a second beside the scan.
3. **The kernel's fdatasync p99 beside the scan is within 2 ms of its own before, at either slice**: with the map read
   ahead nothing of the scan's shares the drive.
4. **The slice buys the inserts nothing measurable now**: the cell's insert p99 ratio at 100 µs lies within the
   default slice's range, both within 1.10 at the median.
5. **The cell alone at 100 µs is the cell alone**: its insert and read p99 ratios within the control's range.
6. **The reads are the slice's no more than before**: about twice the control's at either slice, titan's network path.
7. **At 100 µs more steps pass 100 µs by the wall, and no more on their own cpu**: a shard preempted sooner by every
   task that wakes on its cpu has its steps' wall stretched, never their own work.
8. **titan's NVMe flushes beside the scan at 100 µs as at the default**, within a tenth: the faster flushing two rounds
   of the first slice test showed was the drive's own pattern, seen in controls too.

## What would change the plan

- **4 wrong, the inserts lower at 100 µs with the ranges disjoint**: the slice buys something the fix left. Then the
  reference cell before and after on a Zen1 host (`m24-ab-host.sh`) comes next, and O179 goes to the user to take or not.
- **4 right**: O179 stays optional, recorded as measured after item 392 and buying nothing a run has shown, not taken
  unless the user asks.
- **7 right**: the slice costs O180's step clause, a reason against it on its own.
