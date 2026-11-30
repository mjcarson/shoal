# O181. A scan's map read ahead only through its own tablets

**Built 2026-11-30**, as decided with the user. This is the record of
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
slot, dealt from a lane in an order drawn from the scan's id. A page reads its tablets in ascending order, but they lie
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

To be run: M23's Big rounds through client pages, the commit before against O181's, four rounds a side
(`BIG_ONLY=1 AB_SIDES=1`, `AB_ORDER="A B B A A B B A"`), read by `ab-report.py big`.
[The predictions](../../../shoal-spike-scan/results/o181/predictions.md) were written first.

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
