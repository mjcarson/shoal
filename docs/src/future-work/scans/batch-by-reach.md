# O187. A cluster scan's stream asks as many tablets as its pages read

**Measured and taken, 2026-12-03**, by a rule written before the rounds. On the lab's cluster, eight rounds found a
scan of Big alone 1.31 times as fast and a whole scan beside the cell 0.49 of the time, the cell unmoved. Europa
answered 0.72 of the pages rather than 0.62 and stood idle for none of a scan
([on the cluster](#on-the-cluster)). This record covers
[O187](../../appendix/optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages): what held
europa's share of a cluster scan through client pages, the change it was answered by, and what that change was
measured to do.

## Context

[O182's A/B](one-stream-a-shard.md#on-the-cluster) found europa answering 0.62 of Big alone's pages at one stream a
shard against 0.43 at two. [X38's](copies-two-ways.md) walk, through the bench's own driver, had europa answer 0.69.
Two suspects were named and neither followed:
- europa's lane running dry with its streams stealing too little;
- its pages' takes waiting their turn behind each other's
  ([item 355](../../appendix/resolved/scan-pages-served-in-turn.md)).

The bench counted no tablet taken from another member's lane on client pages
([bench-client-scans](../../features/bench-client-scans.md)), and no report read europa's pace.

## The cause

**Read from O182's own captures**, every member's own figures every 2 s over the scan of Big alone
(`ab-report.py big` and `pace`, which read each member's dry seconds and every member's pace since O187):

| Figure, Big alone | Two streams a shard | One stream a shard |
| --- | --- | --- |
| europa's paced MiB a second while it reads | 89.0 [86.6, 90.4] | 93.9 [91.6, 94.8] |
| europa's dry seconds a minute, idle while another member read | 29.6 [28.5, 30.4] | 17.2 [16.2, 17.7] |
| The Zen1 members' dry seconds a minute | 0 | 0 |
| europa's share of the pages | 0.426 [0.418, 0.431] | 0.618 [0.613, 0.621] |

- **While it reads, europa is held by its byte ceiling, at both counts.** Inside a 2 s sample of europa reading it
  reads 84,000 to 87,000 partitions a second, paced at 99.9 MiB a second, its `scans.ceiling` of 100 MiB, its device
  busy 60 ms of its 75 ms share. Its takes wait on that ceiling, 361 to 382 times a second, and wait alike at one
  stream a shard and at two. Item 355's turns are not what told O182's sides apart.
- **What moved is how long europa stood idle at the end of each whole scan.** It was about 20 s of each 41 s scan at
  two streams a shard and about 10 s of each 32 s scan at one, while the Zen1 members read on at their devices'
  share, about 35,000 partitions a second together. O182's arm-long averages put europa "under half its byte ceiling"
  only because they took in those seconds.

**Why europa stood idle**, by the client's driver ([F153](../../features/cluster-scan-driver.md),
`shoal-client/src/client/scans/cluster.rs`):
1. A stream filled its page with 64 tablets (`BATCH`), and a page of Big's rows ends at its answer's megabyte, about
   1.4 tablets in.
2. A stream out of tablets of its own takes from the back of another member's lane, never from a page in flight.
3. A page's unread tablets go back to the front of its member's lane as it is answered, and that member's streams
   refill from it before any other stream may take.

So once the lanes ran low, each Zen1 member's last 64 tablets a stream were out of every stealer's reach, read at its
device's share with europa idle. That is 64 × 5 executors at one stream a shard, 320 tablets a member, about 13 s at a
Zen1 member's 24 tablets a second. Two streams a shard hold twice as many, which is O182's two to one. X38's walk asks
one tablet at a time, so nothing is out of reach, and europa read 0.69 of its pages.

**Reproduced in process before the change.** `a_faster_member_reads_the_tail_rather_than_waiting_on_whole_batches`
drives the driver with one member answering four times as fast as the others, each page reading one tablet whole and
stopping in the next. On the unchanged driver it failed:

```text
the slower members' 4 streams held 215 tablets in flight while the faster stood idle for 227 rounds
```

With the change the slower members held 13 tablets at most while the faster stood idle, for 14 rounds.

## What it does

- **A stream asks twice the tablets its last page read into**, the tablets it finished and the one it stopped in, at
  least 4 (`BATCH_MIN`) and at most 64 (`BATCH`). A rows page of Big reads into two tablets or three, so its stream
  asks four to six, and a Zen1 member's pages hold about 20 tablets rather than 320.
- **A page that read its whole batch asks twice as many next**, so a count or a page of small partitions grows back to
  64 in four pages.
- **A stream's first page asks a whole batch, as before.** A tablet asked alone, a page that moved nothing, and a
  failure or a shed leave the stream's ask where it was.
- **A page's facts count the tablets its stream took from another member's lane** (`PageFacts::taken`), and the bench
  credits them to the page's member, as its walk always has.

## Design choices

- **Sized by what the stream's pages read, not by the tail.** A stream that knows how far its pages read holds no
  more than that whatever the scan's stage, so no rule has to find where a tail begins. The lanes keep the rest, where
  any member's streams may take them.
- **Twice the reach, never under four.** A page stopped part way into its second tablet asks two more past it, so it
  ends at its answer's bytes and not at its batch's end; a batch smaller than a page reads would end pages short and
  ask more of them.
- **The first page asks a whole batch.** Nothing is known of a scan's pages before its first answer, and a count or a
  scan of small partitions reads far into 64.

## Alternatives rejected

- **A smaller fixed `BATCH`.** It would end a count's pages, and a page of small partitions, short at their batch's
  end.
- **Refills capped near the tail, the batch kept at 64.** A member's streams would refill only their share once its
  lane runs short, leaving its back to stealers. It needs a rule for where the tail begins, and leaves 64 tablets a
  stream out of reach until then.
- **Raising europa's byte ceiling.** It is what holds europa while it reads, but not what left it idle; filed apart as
  [O208](../../appendix/optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device),
  applied since (2026-12-14).

## Invariants to uphold

- **A stream's page asks no more than twice the tablets its last page read into**, from `BATCH_MIN` to `BATCH`, so
  what a page will not reach waits in a lane.
- **A tablet taken from another member's lane is counted once**, on the page that took it; put back part read, it is
  its taker's own.

## Limitations

- ~~**A smaller batch reads less of a Zen1 member's map ahead.** Since
  [O181](../../appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss)
  a page reads its map ahead only through its own tablets. Four to six of them make map reads of 21.7 KB rather than
  30.3, so a 970 EVO's share bought 2.2% fewer partitions a second, the ranges disjoint.~~ Filed as
  [O209](../../appendix/optimizations.md#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets),
  applied since (2026-12-15, [the record](batch-near-in-key.md)): a stream takes its batch past its first tablet
  nearest in key order within its lane, so its four to six lie together, and the Zen1 members' map reads were 38.2 KB,
  their records read on into the page's next tablets, and their partitions a second 1.070 times as many.
- **A page asks a few more times at the scan's tail**, its lanes nearly empty: Big alone took 1.7% more pages a
  million partitions.
- ~~**Europa is held by its byte ceiling throughout now**, 99 MiB a second while it reads~~
  ([O208](../../appendix/optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device)). Since
  O208 a solid state device's ceiling is 256 MiB, and europa is held by its share, 117 MiB a second while it reads, Big
  alone 1.130 times as fast on the cluster ([the record](../../../../shoal-spike-scan/results/o208/README.md)).
- **Leaders answer more of a scan beside the cell**: 0.39 of its pages against 0.28, as europa, which leads most
  groups, takes the tail it leads once none it follows waits ([Q38](copies-two-ways.md)). On the lab that is the
  Optane, which carries both.
- **One shape of cluster.** Three members, one device far faster than the others. A cluster of like devices has
  little tail to share.

## Performance

### On the cluster

M23's Big rounds through client pages, `BIG_ONLY=1 AB_SIDES=1` in the order A B B A A B B A (2026-12-03):
- **side A** is the commit before (d699fb57), with O187's figures;
- **side B** is O187's (771bfc28);
- every round is a fresh `m23` cluster on the lab's three hosts, preloaded and restarted, then Big's capture;
- every scan runs through client pages at the client's default of one stream a shard;
- the hosts run under `performance`, and every scan setting is the product's default.

The figures come from `ab-report.py big` and `pace` (`shoal-spike-scan/results/o187/cluster-report.md` and
`pace.md`). The captures are under `../shoal-benchmarks` at the same path, and every host was identical to its
snapshot after.

| Figure | Batch of 64 (A) | Batch by reach (B) | B/A | Ranges |
| --- | --- | --- | --- | --- |
| Big alone, partitions a second over its arm | 93,100 [93,080, 93,610] | 121,700 [121,200, 122,400] | 1.307 | disjoint |
| Big alone, partitions a second over its measured minute | 94,040 [92,010, 94,310] | 121,800 [121,400, 122,600] | 1.295 | disjoint |
| The whole scan of Big beside the cell, s | 63.4 [55.3, 66.3] | 31.2 [30.5, 33.1] | 0.492 | disjoint |
| Europa's share of Big alone's pages | 0.617 [0.608, 0.619] | 0.716 [0.716, 0.717] | 1.159 | disjoint |
| Europa's share of the pages beside the cell | 0.738 [0.732, 0.750] | 0.869 [0.857, 0.881] | 1.178 | disjoint |
| Europa's dry seconds a minute, Big alone | 17.9 [16.2, 19.0] | 0 [0, 0] | 0 | disjoint |
| Europa's dry seconds a minute, beside the cell | 11.9 [10.6, 12.4] | 0.75 [0.75, 1.50] | 0.063 | disjoint |
| Europa's paced MiB a second while it reads, Big alone | 93.9 [91.4, 97.2] | 99.0 [98.6, 99.5] | 1.054 | disjoint |
| Tablets europa took from another lane, Big alone's minute | 2,268 [2,258, 2,284] | 3,308 [3,193, 3,390] | 1.458 | disjoint |
| The Zen1 members' partitions a second, Big alone | 35,980 [35,880, 36,180] | 35,200 [35,090, 35,280] | 0.978 | disjoint |
| Big alone's pages a million partitions | 1,005 [1,005, 1,007] | 1,023 [1,021, 1,025] | 1.017 | disjoint |
| Node cpu ms a 1,000 partitions over its arm, Big alone | 20.96 [20.88, 21.01] | 16.63 [16.44, 16.66] | 0.794 | disjoint |
| The cell's read p99 beside the scan, ms | 3.54 [3.26, 3.72] | 3.44 [3.17, 3.90] | 0.973 | overlapping |
| The cell's insert p99 beside the scan, ms | 33.3 [32.6, 34.4] | 32.3 [31.6, 34.1] | 0.971 | overlapping |
| The cell alone, inserts a second | 1,657 [1,635, 1,671] | 1,653 [1,627, 1,701] | 0.998 | overlapping |

Against the rule, every clause holds. Big alone is faster, and the whole scan beside the cell shorter, both by
disjoint ranges. The cell's read and insert p99 beside the scan are lower by their medians, every range
overlapping. So O187 is taken.

**Where the gain comes from.**
- **Europa reads to each scan's end.** It stood idle 17.9 s of every minute of Big alone on side A and none on side B,
  its pace while it read its byte ceiling on both sides. Its takes waited 250 to 255 times a second for about 14.7 ms
  on side A and 429 to 431 times for about 12.9 ms on side B: the ceiling binding the longer, not a turn.
- **The Zen1 members read 2.2% less a second.** Their device's time a MiB rose from 3.50 to 3.55 ms to 3.60 to
  3.67, their map reads 21.7 KB against 30.3 (O209, [applied since](batch-near-in-key.md)). Their share of the pages fell to 0.14 each, as europa took the
  tail.
- **The nodes spent 0.79 of the cpu a partition over the arm**, the Optane's partitions cheaper to read than the
  970 EVOs', and a page's ask smaller to plan.

**Against the predictions**, written before the rounds:
1. **Held**: Big alone read 121,700 partitions a second over its arm, inside 105,000 to 125,000, the ranges disjoint.
2. **Held**: europa answered 0.716 of Big alone's pages, inside 0.66 to 0.72.
3. **Held**: europa's dry seconds a minute fell to 0, the Zen1 members' stayed 0.
4. **Held**: europa took 3,193 to 3,390 tablets from the Zen1 members' lanes in each measured minute of Big alone, and
   2,258 to 2,284 on side A, which took them as the lanes ran low and not at the tail. The Zen1 members took 0 to 21
   on side B, at the scan's very end.
5. **Missed**: Big alone took 1.7% more pages a million partitions, disjoint, not within 1%. At the tail a lane holds
   fewer tablets than a page reads into, so the page ends at its batch.
6. **Held**: the whole scan beside the cell took 31.2 s, inside 28 to 42.
7. **Held**: the cell's p99s overlap, both lower by their medians. The risk named, europa at its ceiling for a whole
   scan, did not show.
8. **Partly missed**: the cell alone and Keyword alone are unmoved, but the Zen1 members read 2.2% fewer partitions a
   second, disjoint. The prediction held them to their devices' share on both sides. Their share bought less
   because their map reads were smaller.

## Tests

| Test | What breaks if O187 is reverted |
| --- | --- |
| `shoal-client`'s `scans::cluster::tests::a_faster_member_reads_the_tail_rather_than_waiting_on_whole_batches` | The slower members' pages hold whole batches of the tail while the faster member stands idle |
| `scans::cluster::tests::a_stream_asks_twice_the_tablets_its_last_page_read_into` | A stream asks a whole batch whatever its pages read |
| `scans::cluster::tests::a_pages_ask_counts_the_tablets_it_took_from_another_lane` | Nothing: it came with O187's figures, the commit before its change |

## Related

- [O208](../../appendix/optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device) and
  [O209](../../appendix/optimizations.md#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets),
  found by it, both applied since ([O209's record](batch-near-in-key.md)).
- [O187](../../appendix/optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages), filed by
  [F156's lab leg](../../features/shard-aggregates.md#on-the-lab).
- [O182](one-stream-a-shard.md), whose A/B moved europa's share; [X38](copies-two-ways.md), whose walk had europa answer
  0.69.
- [F153](../../features/cluster-scan-driver.md), the client's cluster driver;
  [bench-client-scans](../../features/bench-client-scans.md), the bench's scans through client pages.
- The predictions, written before the rounds: `shoal-spike-scan/results/o187/predictions.md`.
