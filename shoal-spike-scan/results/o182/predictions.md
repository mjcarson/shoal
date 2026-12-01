# O182's A/B: a client's default of one scan stream a shard

Written 2026-12-01, before any round, on the build at 11694c72 with O182's arms added.

[O182](../../../docs/src/appendix/optimizations.md#o182-a-clients-default-of-one-scan-stream-a-shard) was filed by X39
([the record](../../../docs/src/future-work/scans/cursor-sent-ahead.md)). A client's scan asks two pages at once of
each executor unless told otherwise (`DEFAULT_STREAMS_PER_SHARD`). Two pages are a shard's whole scan class at the
defaults (`scans.pages_in_flight: 2`). One stream a shard would leave half of that class to other principals' scans
([F148](../../../docs/src/features/scan-shares.md)). X39 priced what one stream costs a scan alone. Nobody has
measured the cell beside a scan at one stream without X39's ahead, and taking O182 needs that.

## The rule

Decided with the user on 2026-11-30. The scan clause was amended on 2026-12-01, before any round, once X39's own
archived A/B was seen to fail a bound on the medians alone: 1.0101 times, the ranges overlapping. The rule is judged
by `x39-report.py o182`.

**On titan's standalone node**, O182 is taken if, at one stream a shard against two:

1. a scan alone of resident rows is at most 1% slower by its median, or its range overlaps two's;
2. a scan alone of archived rows is held to the same bound;
3. the cell's read p99 beside a resident scan is not higher by a disjoint range, over the scan's window and second by
   second;
4. the cell's insert p99 is held to the same bound.

A clause fails only on a difference the rounds' ranges hold apart. Otherwise O182 is measured, not taken, and nothing
in the product changes.

**On the lab's cluster**, if the standalone rule takes O182, the default moves to one and is committed. M23's Big rounds
then run the commit before (A) against O182's (B), and the default is reverted unless, B against A:

5. Big alone's partitions a second over its arm are at most 1% lower by the medians, or the ranges overlap;
6. the whole scan of Big beside the cell is at most 1% longer by the medians, or the ranges overlap;
7. the cell's read and insert p99 beside the scan are not higher by a disjoint range.

## How it runs

- **Standalone**: `m24-exit-lab.sh` with `ONE_STREAM_ONLY=1`, six rounds. The node is titan's standalone node of five
  shards at 6 GiB, a principal required, its 1,000,000 tagged rows of about a kilobyte. The client is europa's, over
  the lab's 1 GbE. Both hosts run under `performance`, and every scan setting is the node's default: a link share of
  25% and a device share of 75 ms a second. A round makes a node fresh and loads it, then runs:
  - a resident scan alone at one and at two streams;
  - the cell beside a resident scan at each count, and the cell alone between them, the control;
  - an archived scan alone at each count, the node restarted before each.

  Each block's order alternates by round. The cell is M24's reference cell at depth 16, warmed 100 s. Its window is
  the scan's own beside a scan and 100 s alone. Every arm names its streams, so none moves with the client's
  default.
- **Cluster**: `m23-lab.sh` with `BIG_ONLY=1 AB_SIDES=1`, `AB_ORDER="A B B A A B B A"`, so four rounds a side. Each round
  is a fresh `m23` cluster, preloaded and restarted, then Big's capture:
  - the cell alone;
  - Big and Keyword scanned alone;
  - the cell beside a full scan of Big.

  Every scan goes through client pages and takes the client's default streams, so side B asks one page at a time of
  each executor of each member. The figures come from `ab-report.py big`.

## What the record already says

X39's pre-check, six rounds, 2026-11-15:

| Scan alone | Streams a shard | Scan, s | MiB/s of bodies |
| --- | --- | --- | --- |
| Resident | 1 | 33.34 [33.33, 33.34] | 29.8 |
| Resident | 2 | 33.17 [33.15, 33.30] | 29.9 |
| Archived | 1 | 62.6 [62.0, 63.0] | 15.9 |
| Archived | 2 | 62.7 [61.7, 65.4] | 15.8 |

In X39's A/B, four rounds without the ahead, one stream against two came out:
- resident: 33.34 [33.34, 33.34] s against 33.29 [33.20, 33.31], 1.0015 times, disjoint;
- archived: 63.25 [62.97, 63.37] against 62.62 [60.93, 63.43], 1.0101 times, overlapping.

The cell beside a resident scan has only been measured at two streams without the ahead:
- X39's A/B (2026-11-15): read p99 974 [963, 999] µs second by second, insert p99 38.6 ms. Item 392 has since
  roughly halved the insert p99;
- O180's p25 arm, four rounds (2026-11-30): read p99 over the window 1,021 [971, 1,102] µs against the control's
  456 [452, 463] µs, insert p99 19.1 ms against 18.8 ms.

Beside one stream *with* the ahead, the cell's reads were 1.06 times slower second by second, disjoint. That
measurement is why O182 is filed apart.

On the cluster, O181's side B is the commit before O182's change at the same tree:
- Big alone over its arm: 74,150 [73,610, 74,450] partitions a second;
- the whole scan beside the cell: 49.95 [49.5, 50.8] s;
- the cell's read p99 beside it: 1.87 [1.77, 1.89] ms, and its insert p99 18.10 [18.02, 18.29] ms.

## Predictions

1. **Archived, one stream a shard as fast as two**: about 62.5 s each, the ranges overlapping. The device's share of
   75 ms a second binds. A page waiting for its device's time gains nothing from a second page waiting beside it,
   since the share is the device's and not the page's.
2. **Resident, one stream 0.1 to 0.5% slower**: about 33.3 s against 33.2. The ranges may be disjoint, as both of
   X39's runs were, but the result stays inside 1%. While one stream is between pages, the link's other connections
   take its part of the link's share. Its gap is the client's read of a page, the next ask's round trip and the
   shard's planning, about 1 ms of a page's 170 ms.
3. **The cell beside a resident scan: the same at one stream as at two**, read and insert p99, over the window and
   second by second, the ranges overlapping:
   - the read p99 about 1.0 ms and the insert p99 about 19 ms;
   - the scan's cost to the cell is its paced sends and its encode steps (O180), and both are set by the link's pace,
     the same bytes a second at either count;
   - at one stream a shard holds one scan page at a time rather than two, so a cell read is less often queued behind
     two encode chains on one shard. The read p99 may be lower, but not by a disjoint range.

   X39's ahead cost the cell because it overlapped a page's reads with its predecessor's write. One stream without
   the ahead has no such overlap.
4. **Streams and pages**: a scan at one stream makes 5 streams, one an executor, and at two makes 10. Each scan reads
   about 1,003 pages, and no page is asked again at either count.
5. **The cell alone**: read p99 about 460 µs and insert p99 about 19 ms, as O180's control.

If 1 to 3 hold, O182 is taken on titan's node, and then:

6. **Cluster, Big alone within 1%**, about 74,000 partitions a second over its arm on both sides. Big is held by the
   Zen1 members' share of their 970 EVOs' time ([O187](../../../docs/src/appendix/optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages)).
   A Zen1 shard's page of 64 tablets keeps up to 16 reads in flight on its device, so one page a shard keeps its
   share busy. A stream's gap is a round trip and the client's take of the page, about a millisecond of a page of
   tens.
   - **The risk**: europa answers about 0.44 of Big alone's pages, and its takes wait their turn (O187). At one
     stream a europa shard, europa may answer fewer pages and the Zen1 hosts more. That would move the members'
     shares of pages without moving the rate.
7. **Cluster, the whole scan beside the cell within 1% or overlapping**, about 50 s. The cell's p99s beside it stay
   the same, the ranges overlapping.

If 6 or 7 fails, the default is reverted, and O182 is recorded as measured, not taken, because of the cluster.
