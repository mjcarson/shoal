# O187's A/B: a cluster scan's stream asks as many tablets as its pages read

Written 2026-12-03, before any round, on the build with O187's figures added (side A).

[O187](../../../docs/src/appendix/optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages) asked
why europa answers less of a cluster scan through client pages than its Optane has room for. It answered 0.43 of Big
alone's pages at two streams a shard and 0.62 at one in
[O182's A/B](../../../docs/src/future-work/scans/one-stream-a-shard.md#on-the-cluster), and 0.69 on
[X38's](../../../docs/src/future-work/scans/copies-two-ways.md) walk driver. The O187 entry named two suspects:
- europa's lane runs dry and its streams steal too little;
- its takes wait their turn behind each other's ([item 355](../../../docs/src/appendix/resolved/scan-pages-served-in-turn.md)).

## What O182's captures already say

Read again from every member's own figures every 2 s over Big alone's arm
(`../shoal-benchmarks/shoal-spike-scan/results/o182/cluster/m23`, `ab-report.py big` and `pace` as they read since
O187):

| Figure, Big alone | Two streams a shard (O182's A) | One stream a shard (O182's B) |
| --- | --- | --- |
| europa's partitions a second while it reads | 84,000 to 87,000 | 84,000 to 87,000 |
| europa's paced MiB a second while it reads | 89.0 [86.6, 90.4] | 93.9 [91.6, 94.8] |
| europa's dry seconds a minute, idle while another member read | 29.6 [28.5, 30.4] | 17.2 [16.2, 17.7] |
| The Zen1 members' dry seconds a minute | 0 | 0 |
| europa's share of the pages | 0.426 [0.418, 0.431] | 0.618 [0.613, 0.621] |
| Big alone, partitions a second over its arm | 74,200 [73,880, 74,500] | 93,170 [93,000, 93,360] |

Inside a 2 s sample of europa reading, its pace is 99.9 MiB a second, its byte ceiling (`scans.ceiling`, 100 MiB),
its device busy 60 ms of its 75 ms share. So its takes wait on its ceiling, and they wait alike at one stream and
at two. What moved between O182's sides is how long europa stood idle at the end of each whole scan: about 20 s of
each scan at two streams a shard and 10 s at one. Throughout those seconds the Zen1 members read on at their
devices' share, about 35,000 partitions a second together.

**Why europa stands idle**, by the client's driver (`shoal-client/src/client/scans/cluster.rs`):
- A stream fills its page with up to `BATCH` tablets (64), and a page of Big's rows ends at its answer's megabyte,
  about 1.4 tablets in.
- A stream out of tablets of its own takes from the back of another member's lane, never from a page in flight.
- A page's unread tablets go back to the front of its member's lane, and that member's streams refill from it
  before any other's may take.

So once the lanes run low, a Zen1 member's last 64 tablets a stream are out of every stealer's reach, read at its
device's share while europa waits. That is 64 × 5 executors at one stream a shard, 320 tablets, about 13 s at a Zen1
member's 24 tablets a second; and twice that at two streams. In process the same driver, one member answering four
times as fast as the others, held 215 tablets in the slower members' pages while the faster stood idle for 227
rounds (`a_faster_member_reads_the_tail_rather_than_waiting_on_whole_batches`, before the change).

## The change

A stream asks twice the tablets its last page read into, at least 4 and at most 64. A page that reads its whole
batch asks twice as many next time, so a count, or a page of small partitions, grows back to 64. A rows page of Big
reads into two tablets or three, so its stream asks four to six, and a Zen1 member's pages hold about 20 tablets
rather than 320.

## The rule

Side B (the change) is taken unless, against side A (the commit before it, with O187's figures):

1. Big alone's partitions a second over its arm are lower, the ranges disjoint;
2. the whole scan of Big beside the cell is longer, the ranges disjoint;
3. the cell's read or insert p99 beside the scan is higher, the ranges disjoint.

If any clause fails, the change is reverted, and O187 is recorded as its cause found and its remedy measured, not
taken.

## How it runs

`m23-lab.sh` with `BIG_ONLY=1 AB_SIDES=1` and `AB_ORDER="A B B A A B B A"`, four rounds a side. Each round is a fresh
`m23` cluster on the lab's three hosts, preloaded and restarted, then Big's capture:
- the cell alone;
- Big and Keyword scanned alone;
- the cell beside a full scan of Big.

Every scan goes through client pages at the client's default of one stream a shard. Every scan setting is the
product's default, and the hosts run under `performance`. Each side is a worktree of its own commit, node and driver
built for `znver1`. The figures come from `ab-report.py big` and `pace`.

## Predictions

1. **Big alone reads 105,000 to 125,000 partitions a second over its arm**, against about 93,000, the ranges
   disjoint. While every member reads, europa reads about 86,000 a second at its ceiling and the Zen1 members
   35,800. X38's walk, whose streams hold one tablet at a time, read 131,000.
2. **Europa answers 0.66 to 0.72 of Big alone's pages**, against 0.62: its pages a second while it reads (about 86)
   over everyone's (about 122).
3. **Europa's dry seconds a minute of Big alone fall under 3**, against about 17. The Zen1 members' stay 0.
4. **Europa's streams take tablets from the Zen1 members' lanes**, more than a thousand in each measured minute of
   Big alone. Since the deal is even by count and europa reads more than twice as fast, about half of what it reads
   is taken.
5. **Big alone's pages a million partitions stay within 1% of side A's** (about 1,005). A stream asks more tablets
   than a page reads, so no page ends short at the end of its batch.
6. **The whole scan of Big beside the cell takes 28 to 42 s**, against about 56. Beside the cell the Zen1 members
   read about 8.5 MiB a second each and europa about 98, and the scan is about 3,020 MiB of rows. X38's walk took
   28.2 s.
7. **The cell's read and insert p99 beside the scan overlap side A's.** The risk: europa reads at its ceiling for
   the whole of a shorter scan rather than part of a longer one. The cell's reads mostly go to europa, which leads
   most groups, so its read p99 may lean higher.
8. **The cell alone, Keyword alone and the Zen1 members' partitions a second are unmoved.** Nothing the change
   touches runs in them, and the Zen1 members are held by their devices' share on both sides.
