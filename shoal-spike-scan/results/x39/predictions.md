# X39's pre-check: predictions

Written 2026-11-15, before any round ran, on the build at the commit of the *After M24* box's F149.

The pre-check runs a scan alone at one and at two streams a shard (the client's default) on titan's standalone node of
five shards from europa, six rounds: the tagged table's 1,000,000 resident rows straight after a fresh load, then the
same rows archived after a restart. The scan settings are the node's defaults: a link share of 25% and a device share of
75 ms a second.

## What the record already says

- **An archived scan alone is bound by its device's share**: 59.4 s at two streams a shard and 59.5 at one at M24's
  exit (`m24-exit.md`), the ranges overlapping, 16.7 MiB a second either way.
- **A resident scan alone is bound by its link share**: 33.3 s every round of M24's confirmation at two streams a
  shard, 29.8 MiB a second of bodies, 95% of its share (`link-pace.md`). Nothing has run it at one.

## Predictions

1. **Archived, one stream a shard against two: the same.** About 59.5 s each, the ranges overlapping, as at the
   exit: the device's share binds, and a page waiting on its device does not care how many pages wait beside it.
2. **Resident, one stream a shard against two: the same within 3%.** About 33.3 s each, the ranges overlapping. A
   page's answer of about a mebibyte takes about 170 ms to leave at a fifth of the share when five connections stream
   it; its gap, the client's read of it (0.7 ms), the next ask's round trip (0.2 ms) and its shard's planning and encode
   steps (a few milliseconds), is 2% to 4% of that. While one stream is in its gap the others take its part of the
   share, since a link's rate is shared out among the connections streaming one there.
3. **No page is asked again** at either count: a class of two pages a shard takes one stream's page or two.

If 1 and 2 hold, the ahead is not built: measured, not taken, as X39's method says. Then the client's default could
drop to one stream a shard, which asks half its node's scan class and leaves the rest to other principals (F148), at
no cost to a scan alone. That is filed apart as an optimization, not taken by this spike.

If 2 fails, one stream a shard disjointly slower than two, the ahead is built and run as the method says.

## The pre-check's result (2026-11-15), and the A/B it calls for

Six rounds on titan from europa (`precheck/report.md`): archived, one stream a shard 62.6 s [62.0, 63.0] against two's
62.7 [61.7, 65.4], overlapping, as predicted; resident, one stream 33.3 [33.33, 33.34] against two's 33.2 [33.15, 33.30],
**0.5% slower and disjoint**, by 23 ms at the ranges' edges. Prediction 2 held in size (within 3%) and failed by the rule's
letter, the ranges disjoint, so the ahead is built and run as X39's method says. No page was asked again at either count.

## Predictions for the A/B

Written 2026-11-15, before any round of it ran, on the build that adds the ahead behind `ScanBuilder::ahead`.

1. **Resident, one stream a shard with the ahead: as fast as two without**, about 33.2 s, the ranges overlapping. The
   0.5% one stream loses is its gaps between pages, each about 0.8 ms of a 170 ms cycle, which the ahead fills.
2. **Resident, two streams a shard with the ahead: no faster, and pages asked again.** Four pages a shard asked of a
   class of two, so about half of what is asked ahead is shed; the link share binds either way. Slower by a few
   percent or the same, never faster by a disjoint range.
3. **Archived, every side the same**, about 62.5 s: the device's share binds.
4. **The cell beside a resident scan**: its read and insert p99 the same at one stream with the ahead as today, the
   ranges overlapping; at two streams with it, perhaps higher by the sheds' work, within the ranges.

If 1 and 4 hold, the first clause fails (no side is disjointly faster at the default streams) and the second holds:
the ahead is kept, on by default, and the client's default may drop to one stream a shard. If 1 fails, measured, not
taken, and the change reverted.
