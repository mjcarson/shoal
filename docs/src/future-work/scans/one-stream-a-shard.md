# O182. A client's scan asks one page at a time of each executor

**Measured and taken, 2026-12-01**, as decided with the user.
- **On titan's node**, six rounds found one stream a shard no slower than two, and the cell beside it no worse by a
  disjoint range ([on titan's node](#on-titans-node)).
- **On the lab's cluster**, eight rounds found it faster. A scan of Big alone read 1.26 times as many partitions a
  second, and a whole scan beside the cell took 0.66 of the time, with the cell unmoved. Europa answered 0.62 of the
  pages rather than 0.43 ([on the cluster](#on-the-cluster)).

This record covers
[O182](../../appendix/optimizations.md#o182-a-clients-default-of-one-scan-stream-a-shard): the rule it was taken by,
what changed, and what it was measured to do.

## Context

A client's scan asked two pages at once of each executor unless told otherwise (`DEFAULT_STREAMS_PER_SHARD`,
[F145](../../features/scan-driver.md)). At the node's defaults (`scans.pages_in_flight: 2`) that is a shard's whole
scan class, so one client's scan took all of every shard's class. What a second principal's scan got was left to
[F148](../../features/scan-shares.md)'s shares to win back.

[X39](cursor-sent-ahead.md) (2026-11-15) priced one stream a shard for a scan alone on titan's standalone node:
- **archived**: as fast as two, since a scan is held by its device's share;
- **resident**: 0.15% to 0.5% slower, the ranges disjoint, since a scan is held by its link's share and another
  connection takes a stream's part while it is between pages.

X39 measured the cell beside one stream only with its next cursor sent ahead. There the cell's reads were 1.06 times
slower second by second, disjoint, and the ahead was not taken. Nobody had measured the cell beside one stream without
the ahead, and taking O182 needed that.

## What it does

- **A client's scan asks one page at a time of each executor it settles on**, unless it names more with
  `streams_per_shard(n)`: a stream an executor, half of each shard's scan class.
- **A cluster's scan does the same**: one stream for each member's executor that a lane holds a copy on
  ([F153](../../features/cluster-scan-driver.md)), at most eight when named, as before.
- **The bench's scans through a client's pages** take the client's default. `shoal-loadgen` still asks
  `pages_in_flight` of two a shard of every member, which is now a cap that never binds.

## Design choices

- **The constant moved, nothing else.** A scan that names its streams asks what it names; a shard's admission still has
  the last word.
- **Decided by a rule written before any round** (`shoal-spike-scan/results/o182/predictions.md`), and on titan's node
  first, since that is where X39 priced a scan alone. The cluster's A/B judged the same rule on M23's figures, and the
  default would have been reverted had it failed.
- **The rule fails a clause only on a difference the rounds hold apart.** It was amended before any round, once X39's
  own archived A/B was seen to fail a bound on the medians alone: 1.0101 times, with the ranges overlapping.

## Alternatives rejected

- **X39's next cursor sent ahead, at one stream a shard.** It read as fast as two streams without it, but the cell's
  reads beside it were 1.06 times slower second by second, disjoint ([the record](cursor-sent-ahead.md)).
- **Two streams a shard kept, and the class enlarged.** A larger `scans.pages_in_flight` admits more of every scan's
  pages at once, which is what the class bounds.

## Limitations

- **The cell's read p99 leans higher beside one stream on titan's node**, by its medians, though no range is apart
  ([on titan's node](#on-titans-node)). The rule holds; the lean is not explained. On the cluster the cell's p99s were
  the same.
- ~~**Why europa answers more at one stream a shard is not known**~~
  ([O187](../../appendix/optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages)). Found by O187
  ([the record](batch-by-reach.md#the-cause)): each stream's page held 64 tablets out of every stealer's reach, so a
  Zen1 member's last 64 tablets a stream were read at its device's share with europa idle, twice as many at two
  streams a shard. Europa stood idle 29.6 s a minute of Big alone at two against 17.2 at one.
- **One node, one link, one scan.** What half a class left free buys another principal's scan was not measured; F148's
  shares decide how it is spent.

## Invariants to uphold

- **A stream has one page in flight, and no tablet is in two streams**, as F145 holds them.
- **Every arm of a lab script names its streams**, so a capture never moves with the client's default.

## Performance

### On titan's node

M24's exit harness with `ONE_STREAM_ONLY=1`, six rounds (2026-12-01, the build at 0e7d0c1b), set up as follows:
- the node: titan's standalone node of five shards at 6 GiB, holding 1,000,000 tagged rows of about a kilobyte;
- the client: europa's, over the lab's 1 GbE, both hosts under `performance`;
- the scan settings: every one the node's default, a link share of 25% and a device share of 75 ms a second.

A round makes the node fresh and loads it, then runs:
- the scans alone, resident and archived;
- the cell beside a resident scan at each count, with the cell alone between them.

Each block's order alternates by round. Every arm names its streams. The figures come from `x39-report.py o182`
(`shoal-spike-scan/results/o182/standalone-report.md`), and the captures are under `../shoal-benchmarks` at the same
path.

| Scan alone | Streams a shard | Scan, s | MiB/s of bodies | Streams | Asked again |
| --- | --- | --- | --- | --- | --- |
| Resident | 1 | 33.3 [33.3, 33.4] | 29.8 | 5 | 0 |
| Resident | 2 | 33.3 [33.2, 33.4] | 29.8 | 10 | 0 |
| Archived | 1 | 63.5 [62.8, 64.1] | 15.6 | 5 | 0 |
| Archived | 2 | 63.3 [62.5, 64.5] | 15.7 | 10 | 0 |

| The cell | Read p99, µs | Read p99 second by second, µs | Insert p99, ms | Insert p99 second by second, ms | Ops/s |
| --- | --- | --- | --- | --- | --- |
| Alone, the control | 456 [450, 462] | 441 [436, 446] | 39.4 [35.7, 41.5] | 37.0 [33.8, 37.9] | 1,443 |
| Beside two streams a shard | 878 [740, 1,062] | 750 [693, 830] | 39.6 [36.4, 42.6] | 37.9 [35.4, 39.5] | 1,457 |
| Beside one stream a shard | 1,072 [833, 1,300] | 833 [725, 945] | 39.3 [34.2, 40.5] | 36.6 [33.0, 38.7] | 1,422 |

Against the rule:
- **The scans alone are as fast**: resident 1.0000 times two's time, archived 1.0034, both ranges overlapping. Each
  scan made a stream an executor or two, and asked no page again.
- **The cell is no worse by a disjoint range.** Its inserts are 0.99 times two's over the window and 0.96 times second
  by second. Its reads are 1.22 times over the window and 1.11 times second by second, every range overlapping.

**The reads' lean, round by round.** Each round runs both counts on one node:
- In five rounds of six, the cell arm run first read higher over the window, whichever count it was. Every
  second-by-second ratio over 1.1 came in a round that ran one stream first.
- Within a position one stream still reads higher by its medians: first, 1,196 µs against 898; last, 918 against 841.

Three rounds a position cannot say whether that is the count or noise. The rule reads it as overlapping.

**Against the predictions**, written before the rounds:
- **The scans held**: archived as fast, and resident inside 1%. Resident was even closer than predicted, 1.0000
  rather than 1.001 to 1.005.
- **The cell held by the rule, not by the prediction.** The prediction was the same reads, perhaps lower. The medians
  lean higher instead.
- **The insert p99 was mispredicted at about 19 ms.** That figure came from O180's pace sweep, which makes a node
  fresh for each arm. This harness runs its cells after the scans on one loaded node, as X39's did, and X39 measured
  38.6 ms there.
- **The streams held**: 5 and 10, as predicted.

### On the cluster

M23's Big rounds through client pages, `BIG_ONLY=1 AB_SIDES=1` in the order A B B A A B B A (2026-12-01):
- **side A** is the commit before (0e7d0c1b), two streams a shard;
- **side B** is O182's (629be441), one stream a shard;
- every round is a fresh `m23` cluster on the lab's three hosts, preloaded and restarted, then Big's capture;
- the hosts run under `performance`, and every scan setting is the product's default.

The figures come from `ab-report.py big` (`shoal-spike-scan/results/o182/cluster-report.md`), and the captures are
under `../shoal-benchmarks` at the same path.

| Figure | Two streams a shard (A) | One stream a shard (B) | B/A | Ranges |
| --- | --- | --- | --- | --- |
| Big alone, partitions a second over its arm | 74,200 [73,880, 74,500] | 93,170 [93,000, 93,360] | 1.256 | disjoint |
| Big alone, partitions a second over its measured minute | 61,780 [61,730, 61,980] | 93,160 [92,510, 93,980] | 1.508 | disjoint |
| The whole scan of Big beside the cell, s | 85.3 [83.7, 87.7] | 56.2 [55.9, 57.3] | 0.659 | disjoint |
| Europa's share of Big alone's pages | 0.426 [0.418, 0.431] | 0.618 [0.613, 0.621] | 1.450 | disjoint |
| The Zen1 members' partitions a second, Big alone | 35,290 [35,140, 35,670] | 35,800 [35,580, 35,840] | 1.014 | overlapping |
| Node cpu ms a 1,000 partitions over its arm, Big alone | 29.8 [29.6, 30.0] | 20.8 [20.5, 20.9] | 0.698 | disjoint |
| The cell's read p99 beside the scan, ms | 3.23 [2.70, 3.30] | 3.26 [3.13, 3.32] | 1.008 | overlapping |
| The cell's insert p99 beside the scan, ms | 32.4 [25.1, 32.7] | 32.3 [31.4, 32.8] | 0.996 | overlapping |

Against the cluster's rule every clause holds: Big alone is faster, not 1% slower; the whole scan beside the cell is
shorter; and the cell's p99s overlap.

**Where the gain comes from.**
- **The Zen1 members read as fast as before**: each is held by its 970 EVO's share.
- **Europa answers far more of the scan.** ~~At two streams a shard a second page of each of europa's shards held europa
  back, and at one it did not. The cause is not followed here.~~ Europa read at its byte ceiling on both sides while it
  read, and stood idle for each scan's tail on both: the Zen1 members' pages held their last 64 tablets a stream, which
  no steal could reach, and two streams a shard hold twice as many. Europa was idle 29.6 s a minute of Big alone at two
  streams and 17.2 at one ([O187](batch-by-reach.md#the-cause)).
- **The nodes spent 0.70 of the cpu a partition**, fewer pages being asked of a class that sheds what it cannot take.

**Against the predictions**, written before the rounds:
- **6 failed, in the scan's favour.** It predicted Big alone within 1% and named a risk: that europa would answer fewer
  pages. Europa answered more, and the rate rose by a quarter.
- **7 failed for the scan too**: the whole scan beside the cell took 0.66 of its time, not about the same. The cell's
  p99s held, the ranges overlapping.

**The cell ran slow on both sides.** From round 2 on it inserted about 1,700 rows a second at a p99 of 32 ms, against
2,700 in round 1 and 3,300 in O181's run of 2026-11-30. Hyperion's 970 EVO flushed in 0.91 ms in round 1 and in about
1.4 ms in every round after, level with titan's. Both sides ran under that from round 2 on, so the A/B stands, but the
cell's figures are not O181's.

## Tests

| Test | What breaks if O182 is reverted |
| --- | --- |
| `shoal/tests/scans.rs::a_scan_asks_one_page_at_a_time_of_each_executor_by_default` | A default scan of four executors makes eight streams rather than four |
| `shoal/tests/scans.rs::a_scan_asks_no_more_pages_of_a_connection_than_its_node_serves` | Nothing: it names two streams an executor since O182, so it still passes a connection's eight |
| `shoal/tests/scans.rs::a_paused_scan_holds_no_places_its_answers_left` | Nothing: its paused scans name two streams an executor since O182 |

## Related

- [O182](../../appendix/optimizations.md#o182-a-clients-default-of-one-scan-stream-a-shard), and
  [X39](cursor-sent-ahead.md), which filed it.
- [F145](../../features/scan-driver.md), the client's driver; [F153](../../features/cluster-scan-driver.md), a
  cluster's; [F148](../../features/scan-shares.md), the shares that divide a shard's class among principals.
- [M24's exit](m24-exit.md), whose harness this ran on.
