# O187. A cluster scan's stream asks as many tablets as its pages read

**Built 2026-12-03, its A/B on the lab's cluster to follow.** This record covers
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
  O208.

## Invariants to uphold

- **A stream's page asks no more than twice the tablets its last page read into**, from `BATCH_MIN` to `BATCH`, so
  what a page will not reach waits in a lane.
- **A tablet taken from another member's lane is counted once**, on the page that took it; put back part read, it is
  its taker's own.

## Tests

| Test | What breaks if O187 is reverted |
| --- | --- |
| `shoal-client`'s `scans::cluster::tests::a_faster_member_reads_the_tail_rather_than_waiting_on_whole_batches` | The slower members' pages hold whole batches of the tail while the faster member stands idle |
| `scans::cluster::tests::a_stream_asks_twice_the_tablets_its_last_page_read_into` | A stream asks a whole batch whatever its pages read |
| `scans::cluster::tests::a_pages_ask_counts_the_tablets_it_took_from_another_lane` | Nothing: it came with O187's figures, the commit before its change |

## Related

- [O187](../../appendix/optimizations.md#o187-what-holds-europas-share-of-a-scan-through-client-pages), filed by
  [F156's lab leg](../../features/shard-aggregates.md#on-the-lab).
- [O182](one-stream-a-shard.md), whose A/B moved europa's share; [X38](copies-two-ways.md), whose walk had europa answer
  0.69.
- [F153](../../features/cluster-scan-driver.md), the client's cluster driver;
  [bench-client-scans](../../features/bench-client-scans.md), the bench's scans through client pages.
- The predictions, written before the rounds: `shoal-spike-scan/results/o187/predictions.md`.
