# O181's A/B: a scan's map read ahead only through its own tablets

Written 2026-11-30, before any round.

[O181](../../../docs/src/appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss)
was filed from X38's control: a walk of one tablet at a time, asked in no key order, read its archive map sixteen pages
past its tablet for a next walk that seldom came. Since M25 the bench scans through a client's pages, and on a cluster a
page names up to 64 tablets of one member's slot, dealt from a lane in an order drawn from the scan's id. Side B reads a
scan's map ahead only through the tablets its own page names, never past the last of them; side A is the commit before.

## How it runs

- **The harness**: `m23-lab.sh` with `BIG_ONLY=1 AB_SIDES=1`, `AB_ORDER="A B B A A B B A"`, four rounds a side, each a
  fresh `m23` cluster preloaded, restarted so every row starts from its archives, then Big's capture: the cell alone,
  Big and Keyword scanned alone, and the cell beside a full scan of Big. Each side's worktree beside the repo, built for
  znver1 one after the other; every scan setting the product's default; the scans through client pages (F154's default).
- **The figures**: `ab-report.py big`, which since this run also reads the Zen1 members' map reads, over Big alone and
  over the cell beside the scan of Big: the map's bytes a partition and a byte of the data, its bytes a read, and the
  pages taken from the scans' cache a page read.
- **A difference is a result only when the sides' ranges are disjoint.**

## What M25's exit already says

M25's rounds on Resolved #423's fix (`rounds-423`, eight rounds, client pages, followers) read their map on the Zen1
members, over Big alone:

| Figure | Eight rounds |
| --- | --- |
| Map bytes a partition | 137.0 to 140.9 |
| Map bytes a byte of data | 0.132 to 0.136 |
| Map bytes a read | 65,330 to 65,410 |
| Map pages from the scans' cache a page read | 0.156 to 0.164 |
| Big alone, partitions a second | 61,090 to 62,670 |

Every read was the whole sixteen pages, and about one page in seven read was used again from the cache. A Zen1 shard
holds about 820 of Big's 4,096 tablets, and X38 measured about 1.7 index pages a tablet a run. A member's lane is about
a third of the tablets, some 270 of a shard's, and a page takes 64 of them in the lane's shuffled order, so two of a
page's tablets lie about thirteen of the shard's tablets apart, past the nine a sixteen-page read covers.

## A simulation, before the run

`readahead-sim.py` walks one run of a shard's map under a cluster's pages, both ways: the shard's tablets in key order at
1.0 to 2.5 index pages a tablet, a lane of a quarter to a half of them shuffled, 64 tablets a page read in ascending
order, through a scans' cache of 256 pages. Side B's reads still run on through a gap to the page's next tablet about
half the time, since a page's tablets are spaced at random, so a read does not shrink to a tablet's own pages:

| Layout | KiB a read, A | KiB a read, B | B's bytes, of A's | B's reads, of A's |
| --- | --- | --- | --- | --- |
| 1.7 pages a tablet, a third of them | 63.4 | 25.0 | 0.37 | 0.95 |
| Every layout tried | 62.9 to 63.9 | 23.0 to 30.5 | 0.35 to 0.43 | 0.88 to 0.97 |

## Predictions

1. **A Zen1 member's map read shrinks, but not to a tablet's own pages.** Map bytes a read over Big alone fall from
   about 65 KB on side A to between 16 and 40 KiB on side B, ranges disjoint.
2. **The map's bytes a partition fall to under half of side A's**, about 0.35 to 0.45 of them, over Big alone and beside
   the cell, ranges disjoint, and so do its bytes a byte of data, from about 0.135 to under 0.07. Its reads are about as
   many, 0.85 to 1.0 of side A's.
3. **Big alone is no slower.** Its partitions a second on side B at least side A's or within its range, and no more
   than about 1.1 times: the map was about an eighth of a Zen1 device's bytes and the device's time share is fixed,
   but side B makes about as many reads, each paying a read's latency, so the gain is less than the bytes'.
4. **The cell beside the scan is unmoved**: its inserts a second, read p99 and insert p99 within each other's ranges,
   as every scan setting is the same on both sides.
5. **Not predicted**: the pages taken from the scans' cache a page read, which the simulation puts higher on side B
   (fewer pages read that nothing uses), but which concurrent streams and runs of other sizes move too.
