# O181. A scan's map read ahead only through its own tablets

**Built and measured 2026-11-30**, as decided with the user. On the lab a Zen1 member's map bytes a partition halved
and a scan of Big read 3 to 6% faster, the cell beside it unmoved ([on the lab](#on-the-lab)). This is the record of
[O181](../../appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss):
what was built, and what it was measured to do, in process and on the lab.

## Context

Since [item 392](../../appendix/resolved/scan-map-reads-paced-and-read-ahead.md) a walk page's cursors read its table's
archive map sixteen index pages (64 KiB) at a read, past the page's tablet, into the scans' cache. The walk that would
use those pages is its executor's next tablet in key order. Each read is paced from its device's share.

X38's control (2026-11-14, [the record](copies-two-ways.md#why-the-rotated-driver-is-slower-at-this-commit)) found the
bench's admin walk asking one tablet at a time, in its driver's seeded order, so the next walk seldom used the pages:
about 29 read for each walk page of one tablet holding about 1.7 a run, the map 15.7% of the 970 EVOs' scan bytes.

By the time it was taken up the bench scanned through a client's pages (M25), and the one-tablet walk ran only under
`--scan-path walk`. What was left on the default path was a cluster's page. It names up to 64 tablets of one member's
slot (since [O187](batch-by-reach.md), twice what its stream's last page read into, four to six for a page of Big's
rows, which reads less of the map ahead:
[O209](../../appendix/optimizations.md#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets);
since O209 a stream takes them nearest each other in key order within its lane, so its map reads run on through them
again, [its record](batch-near-in-key.md)), dealt from a lane in an order drawn from the scan's id. A page reads its tablets in ascending order, but they lie
about thirteen of a shard's tablets apart, past the nine a read covers. M25's exit read the map so on the Zen1 hosts in
sixteen-page reads: 137 to 141 bytes a partition, 13.2 to 13.6% of the data's bytes.

## What it does

A walk page's bounds carry how far its view may read the map ahead of its range (`ReadOn`):

- **A driver's walk** reads ahead past its tablet as far as one read goes, as before: a backup, a reclaim, a scrub, a
  move and a recovery each walk a group's tablets in ascending order, unpaced.
- **A scan's walk** reads every page up to its own range's last key, and past it only through the pages of the tablets
  its own page reads (`then`):
  - an admin walk names one tablet, so it reads that tablet's pages and no more;
  - a client's page hands each tablet's walk the page's tablets, shared and never copied (`WalkCall::then`);
  - a standalone client's page names every tablet of its executor, so its reads run sixteen pages as before.

A read runs on through the pages between two of its page's tablets when both lie within one read, since a read costs a
device more than the pages it spans, and never past the last of them it reaches (`ReadAhead::last_page`). The pages past
its range still go to the scans' cache, which the page's later tablets take theirs from.

## Design choices

- **The bound is the request's, set where the request is known.** A shard cannot tell what a driver asks next, but a
  page knows its own tablets. So the walk's class and its page decide, in `walk_bounds`, and the cursor only obeys.
- **A page's tablets travel as one `Arc<[u16]>`**, made at its first walk in its task, off the loop. A tablet's capture
  moves its count, so a capture's view still allocates nothing on the loop
  ([O154](../../appendix/optimizations.md#o154-a-captures-view-allocates-nothing-on-the-loop)).
- **The window is unchanged.** A read is still at most sixteen pages; only where it stops changed.

## Alternatives rejected

- **The drivers' order changed instead**, a member's lane read in key order. On the lab a lane is a third of a shard's
  tablets, so most of each sixteen-page read would still be another member's tablets.
- **Read ahead past the tablet only once it has served a walk.** It needs state kept across walks and pages, which
  concurrent scans of one table would share, to learn what a page's own tablets already say.
- **Every scan bounded at its tablet**, item 392's rejected alternative. A client's page over an executor's every
  tablet would read each boundary page again.

## Limitations

- **A read may still read pages of tablets its page does not name**, those lying between two it does within one read.
- **A scan's admin walk asked in key order** reads its boundary page again a tablet a run. Nothing in the product asks
  one so; the bench's walk path asks in a seeded order.
- **The cache is as it was**: 1 MiB a table a shard unless set (`scan_cache_bytes`).

## Invariants to uphold

- **A scan's read of its map never ends on a page its own request does not read**, and never reads past the last of
  its page's tablets it reaches.
- **A driver's walk reads ahead past its tablet.** A driver walks its tablets in key order, and taking the read ahead
  away would read each boundary page again.
- **A page's tablets are handed to its walks shared**, never copied on the loop.
- Item 392's invariants hold as they were: every read a scan page makes of its map is drawn and paced, and a read-ahead
  page is kept only in the scans' cache.

## Performance

### In process

On europa, through a standalone node of two shards holding 8,000 items in their maps' runs:

| Walk | Before | After |
| --- | --- | --- |
| A scan's walks of 1,024 tablets one at a time, in a seeded order | 458,752 map bytes in 11 reads | 237,568 in 57 reads |
| A client's scan of three tablets a thirty-second of the key space apart | 65,536 map bytes in 1 read | 4,096 in 1 read |

The map at this size is about 28 pages a shard, so a quarter of the tablets walked at random reads most of it either
way. The figure that moved is what a read reads: sixteen pages before, a tablet's one or two after.

### On the lab

**Run 2026-11-30**, 17:27 to 19:23 UTC, on M23's side cluster `m23` of the lab's three hosts: europa on the Optane at
`lead_weight: 2`, titan and hyperion on their 970 EVOs, `performance` governor, every scan setting the product's default.

- **The sides**: A at `b627ed49`, the commit before; B at `b8b4418c`, O181's. Each was built for znver1 in a worktree of
  its own (`target/lab/o181-ab/wt-before`, `wt-after`; nodes `3fd291d2` and `86bf1870`).
- **The rounds**: M23's Big rounds (`BIG_ONLY=1 AB_SIDES=1`), `AB_ORDER="A B B A A B B A"`, four a side. Each round is a
  cluster preloaded, restarted so every row starts from its archives, then Big's capture: the cell alone, Big and
  Keyword scanned alone, and the cell beside a full scan of Big. Every scan ran through a client's pages (F154's
  default), and every host was identical to its snapshot after.
- **The figures**: `ab-report.py big`
  ([the report](../../../shoal-spike-scan/results/o181/report.md),
  [the predictions](../../../shoal-spike-scan/results/o181/predictions.md), written and committed first). The captures
  are in `../shoal-benchmarks/shoal-spike-scan/results/o181`.

The Zen1 members' reads of their maps, medians and ranges of four rounds a side:

| Figure | A: the commit before | B: O181 | B against A | Disjoint |
| --- | --- | --- | --- | --- |
| Map bytes a partition, Big alone | 139.1 [137.5, 140.6] | 70.8 [70.6, 72.0] | 0.509 | **yes** |
| Map bytes a partition, beside the cell | 138.8 [135.6, 141.4] | 71.9 [70.9, 72.5] | 0.518 | **yes** |
| Map bytes a byte of data, Big alone | 0.134 [0.132, 0.135] | 0.068 [0.068, 0.069] | 0.509 | **yes** |
| Map bytes a read, Big alone | 65,350 [65,320, 65,390] | 31,160 [30,720, 31,720] | 0.477 | **yes** |
| Map reads a 1,000 partitions, Big alone | 2.13 [2.10, 2.15] | 2.28 [2.26, 2.30] | 1.07 | **yes** |
| Pages from the scans' cache a page read, Big alone | 0.160 [0.157, 0.166] | 0.284 [0.282, 0.288] | 1.77 | **yes** |

The scan and the cell:

| Figure | A | B | B against A | Disjoint |
| --- | --- | --- | --- | --- |
| Whole scan beside the cell, s | 53.4 [51.4, 81.8] | 50.0 [49.5, 50.8] | 0.936 | **yes** |
| Big alone, partitions a second over its arm | 71,870 [71,450, 72,210] | 74,150 [73,610, 74,450] | 1.032 | **yes** |
| Zen1 members' partitions a second, Big alone | 33,280 [32,850, 33,640] | 34,800 [34,640, 34,920] | 1.046 | **yes** |
| Big alone, partitions a second over its measured minute | 68,040 [67,150, 69,110] | 61,960 [61,650, 62,380] | 0.911 | **yes** |
| Node cpu ms a 1,000 partitions over its arm, Big alone | 30.49 [30.31, 30.85] | 29.78 [29.32, 30.15] | 0.977 | **yes** |
| The cell's inserts a second beside the scan | 3,280 [2,935, 3,310] | 3,287 [3,280, 3,302] | 1.002 | no |
| The cell's read p99 beside the scan, ms | 1.82 [1.79, 2.32] | 1.87 [1.77, 1.89] | 1.026 | no |
| The cell's insert p99 beside the scan, ms | 18.17 [17.97, 21.10] | 18.10 [18.02, 18.29] | 0.996 | no |

What it says:

- **The map's bytes halved.** A Zen1 member's read of its map fell from the whole sixteen pages to about seven and a
  half, and the map's bytes a partition to 0.51 of what they were, on every round. Its reads rose 7%: a read that
  stops at a page's last tablet no longer serves the next page's first, and the pages it did read were used again
  1.8 times as often.
- **The scan is faster, by 3 to 6%.** Over Big alone's whole arm, about four scans of Big, the cluster read 1.032
  times as many partitions a second, and the Zen1 members 1.046 times, each scan's tail being theirs. A whole scan
  beside the cell took 0.936 of the time.
- **The measured minute ran the other way, and is no figure of the scan's speed here.** A scan of Big alone repeats
  in its arm, each scan a fast start while europa holds tablets (about 115,000 partitions a second) and then a tail
  the Zen1 members read alone (about 34,000). The minute holds one scan and part of the next, so its rate is where
  it falls in that cycle, and side B's shorter scans put more of a tail inside it. The older cpu figure, the arm's
  cpu over the minute's partitions, rose 1.106 times for the same reason; over the arm's own partitions it fell.
- **The cell beside the scan did not move**: its inserts and both p99s overlap. Side A's eighth round was slow on
  both, its scan 81.8 s and its cell 2,935 inserts a second, which widened A's ranges and leaves the medians as they
  were.

The predictions, judged as written:

1. Met: 31.2 KB a read, within the 16 to 40 KiB predicted.
2. Partly: the map's bytes a partition fell to 0.51 of side A's, not under half as predicted (0.35 to 0.45). Its bytes
   a byte of data fell under 0.07 as predicted, 0.068. Its reads rose 7%, where 0.85 to 1.0 was predicted: the
   simulation took one run and one stream a shard, and missed how often a page's next tablets were the last read's.
3. Missed on its own figure, the measured minute's rate, 0.911 times and disjoint. Met by the scan's speed read over
   the arm, 1.032, which the prediction's reasoning was about, and within its 1.1. The measured minute's confound was
   found after the rounds, so the arm's figure is added to `ab-report.py` and named here as such.
4. Met: the cell's inserts and p99s within each other's ranges.
5. Not predicted: pages from the scans' cache a page read, 1.77 times, the direction the simulation gave.

## Tests

| Test | What breaks if it is reverted |
| --- | --- |
| `a_walks_read_ahead_reads_only_its_own_tablets_pages` (shoal-core, `index`) | A read past its tablet reads pages its page does not name, or one over its page's every tablet stops at each tablet |
| `a_scans_walk_of_one_tablet_reads_its_map_no_further_than_its_tablet` (`shoal/tests/tablet_walk.rs`) | A scan's one-tablet walks in a seeded order read sixteen pages a read; it failed so before the change, 458,752 bytes in 11 reads |
| `a_scan_of_a_few_tablets_reads_its_map_no_further_than_its_last` (`shoal/tests/tablet_walk.rs`) | A client's page reads past its last tablet; it failed so before the change, 65,536 bytes in one read |
| `a_walk_reads_its_tables_map_ahead_and_counts_it` (`shoal/tests/tablet_walk.rs`) | A driver's walk in key order, or a client's scan of every tablet, no longer reads ahead past its tablets |

## Related

- [Item 392](../../appendix/resolved/scan-map-reads-paced-and-read-ahead.md), the read ahead this bounds.
- [X38](copies-two-ways.md), whose control found it.
- [F141](../../features/scan-pages-over-tablets.md) and [F153](../../features/cluster-scan-driver.md), a page over
  tablets and the cluster's driver whose lanes deal them.
- [O191](../../appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job),
  a listing's records scattered by merge job, which a listing's map reads are also shaped by.
