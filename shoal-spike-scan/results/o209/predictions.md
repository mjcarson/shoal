# O209's A/B: a cluster stream's batch taken nearest in key order

Written 2026-12-15, before any round, at the commit both sides are built from.

[O209](../../../docs/src/appendix/optimizations.md#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets)
was filed by [O187](../../../docs/src/future-work/scans/batch-by-reach.md). Since
[O181](../../../docs/src/future-work/scans/map-ahead-own-tablets.md) a node reads a scan page's map ahead only through
the page's own tablets. Since O187 a cluster stream asks twice the tablets its last page read into, four to six for
a page of Big's rows. O187's A/B found the Zen1 members' map reads 21.7 KB against 30.3, the scans' cache answering
0.18 of a page read against 0.28, their device's time a MiB 3.60 to 3.67 ms against 3.50 to 3.55, and their partitions
a second 35,200 against 35,980, the ranges disjoint.

## What the latest captures say

From O208's side B (`../shoal-benchmarks/shoal-spike-scan/results/o208/cluster`, [`cluster-report.md`](../o208/cluster-report.md)
and [`pace.md`](../o208/pace.md)), the tree this A/B's side A runs. Medians of four rounds, Big alone:

| Figure, the Zen1 members, Big alone | Today |
| --- | --- |
| Partitions a second, together | 34,850 [34,800, 34,940] |
| Share of the pages, each | 0.127 |
| Map bytes a read | 24,880 [24,810, 25,030] |
| Map bytes a partition | 52.35 [52.05, 52.95] |
| Map reads a 1,000 partitions, by the two | about 2.1 |
| Map pages from the scans' cache a page read | 0.133 [0.125, 0.134] |
| Partitions a device read, every read | 21.96 [21.77, 22.05] |
| Device: KiB a read, busy ms a MiB | 28.8, 3.56 to 3.59 |

**The map is under a twentieth of what a Zen1 member reads.** About 2.1 of its 45.5 device reads a 1,000 partitions
read its map, and 52 of its 1,090 bytes a partition. So no change to the map's reads can buy a Zen1 member more than
about 5% of its share.

**Why a page's map reads stop short.** The deal is even by count, so each member's lane holds about a third of
Big's tablets, in the order dealt from the scan's id. Europa reads three quarters of the pages, its own lane and about
as much again from the backs of the Zen1 members' lanes, so a Zen1 member reads about the front two fifths of its
own. On one of its five slots that lane holds about 270 of the slot's 819 tablets. A batch of four to six taken from
its front lies about 150 of the slot's tablets apart, past the nine or so one sixteen-page map read covers. So a read
runs on through its page's later tablets hardly ever.

## The change

`ad7a8ca8`: a stream's first tablet is its own lane's first that fits, as before. Each one after it is its own lane's
nearest to the batch in key order ([`take_near`](code:shoal-client/src/client/scans/cluster.rs::take_near)): the least above the batch's lowest, then the greatest below it once
none is left above. A page answered part way puts its unread tablets back at its lane's front, so the stream's next
page begins at its lowest unread and sweeps on upward. Steals are unchanged, from the back of the longest other lane
a tablet at a time, and so is the batch's size.

So a Zen1 stream's tablets lie about three of its slot's tablets apart at a scan's start, and about six on average
over its scan, as europa takes the lane's back. A map read for the first runs on through the next one or two within
its sixteen pages, the pages between them included, and the page after finds them in the scans' cache.

## The rule

Side B (`ad7a8ca8`'s driver) is taken only if, against side A (the commit before, `c5b2dc45`):

1. the Zen1 members' partitions a second over Big alone are higher, the ranges disjoint;

and none of these holds, each by disjoint ranges:

2. Big alone's partitions a second over its arm are lower;
3. the whole scan of Big beside the cell is longer;
4. the cell's read or insert p99 beside the scan is higher.

If any clause fails, `ad7a8ca8` is reverted, and O209 is recorded as measured and not taken, with the clause that
failed.

## How it runs

`m23-lab.sh` with `BIG_ONLY=1 AB_SIDES=1` and `AB_ORDER="A B B A A B B A"`, four rounds a side. Side A is a worktree at
`c5b2dc45` and side B one at this commit, each node and driver built for `znver1` with one codegen unit
(`target/lab/o209-ab/wt-before` and `wt-after`). Each round is a fresh `m23` cluster on the lab's three hosts,
preloaded and restarted, then Big's capture: the cell alone, Big and Keyword scanned alone, and the cell beside a full
scan of Big. Every scan goes through client pages at the client's default of one stream a shard, every scan setting
is the product's default, and the hosts run under `performance`. The figures come from `ab-report.py big` and `pace`.

The change is the driver's, which runs on europa beside the nodes, and the nodes of both sides are the same code. Only
the pages' tablets differ.

## Predictions

1. **The Zen1 members' map bytes a read rise to 35 to 60 KB**, against about 24.9, the ranges disjoint: a read runs
   on through the next of its page's tablets, and the pages between them.
2. **Their map reads a 1,000 partitions fall to 0.8 to 1.6**, against about 2.1: the next page's first tablets are
   in the scans' cache.
3. **Their map pages from the scans' cache a page read rise to 0.25 to 0.6**, against about 0.13.
4. **Their map bytes a partition stay within 40 to 75**, against about 52. Larger reads take pages of tablets other
   members read, and fewer reads take less. Which way is not predicted.
5. **The Zen1 members read 0.5 to 2.5% more partitions a second over Big alone**, 35,000 to 35,700 against about
   34,850, the ranges disjoint. Their device's busy ms a MiB falls by about as much, its KiB a read rising. This is
   the clause the rule turns on. It is bounded by the map's twentieth of their reads.
6. **Big alone's partitions a second over its arm rise by under 1%**, the ranges overlapping. The Zen1 members read
   about a quarter of Big's partitions, and europa reads at its share on both sides.
7. **Big alone's pages a million partitions, the tablets europa takes from another lane and europa's share stay
   within 2% of side A's**, since the batch's size and the steals are unchanged. Europa's share may fall by the Zen1
   members' gain.
8. **The whole scan of Big beside the cell, the cell's p99s beside it, the cell alone and Keyword alone overlap side
   A's.** The scan beside the cell is mostly europa's, and nothing the change touches runs in the others.
