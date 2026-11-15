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
