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

## The result (2026-11-14)

**Run 2026-11-14, 08:50 to 10:21 UTC**, four rounds and 16 arms, on the confirmation's build (`f01ab412`, item 392's
fix in it). Every scan handed out every row once (8 of 8), no cell operation failed, and both hosts matched their
snapshots after. The whole output is [slice/report.md](slice/report.md); titan's NVMe flushes and the steps by kind
were read from the same captures.

| | Prediction | Result | Held |
| --- | --- | --- | --- |
| 1 | Long waits stay at the default slice, over 3 a second against under 1 | 9.8 a second beside the scan, 0.9 before it and 0.2 for the cell alone; 1,438 waits past 1 ms over the rounds, 84% straight after a shard's executor | yes |
| 2 | Under 2 a second at 100 µs | 0.2 a second, 37 waits over the rounds | yes |
| 3 | The kernel's fdatasync p99 within 2 ms of its before | 23.2 to 23.3 ms at the default, 23.9 to 22.8 at 100 µs | yes |
| 4 | The slice buys the inserts nothing: 100 µs within the default's range, both medians within 1.10 | 0.95 [0.94, 1.10] at 100 µs, 0.99 [0.93, 1.05] at the default, the ranges overlapping | yes |
| 5 | The cell alone at 100 µs is the cell alone | reads 0.99 [0.98, 1.00], inserts 0.99 [0.94, 1.03], against the control's 0.99 [0.96, 1.02] and 1.01 [0.94, 1.05] | yes |
| 6 | The reads about twice at either slice | 1.97 [1.94, 2.56] at the default, 2.00 [1.99, 2.29] at 100 µs | yes |
| 7 | At 100 µs more steps past 100 µs by the wall, none more on their own cpu | 135.4 [125.9, 150.1] in 10,000 by the wall against 133.4 [124.7, 141.3]; 1,914 past on their own cpu over the rounds against 1,888, 91% encodes at either | **no**, its first half: no more by the wall |
| 8 | NVMe flushes at 100 µs within a tenth of the default's | 364 a second beside the scan against 378 | yes |

- **Prediction 4 held, so O179 stays optional**, recorded as measured after item 392 and buying nothing a run has shown,
  and not taken unless the user asks. No Zen1 A/B follows.
- **Prediction 7 missed its first half.** A shard preempted sooner by its waking workers did not show more steps past
  100 µs by the wall: each preemption a worker makes is short, its fdatasync submitted and its thread asleep again. The
  slice costs O180's step clause nothing, so 7's consequence does not apply.
- **The tracing has a cost of its own**: every traced arm's read p99 before its scan was 506 to 519 µs, against the
  untraced control's 463, and the node's own get p99 302 to 305 against 262. Each arm is judged against its own before
  window, so its ratios stand; the absolute reads of a traced arm are not set beside an untraced one's.
