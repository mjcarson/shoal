# O209. A cluster stream's page takes its lane's tablets nearest in key order

**Measured and taken, 2026-12-15**, as decided with the user and by a rule written before the rounds. On the lab's
cluster the Zen1 members read Big alone 1.070 times as fast, and Big alone over its arm went 1.044 times as fast,
both disjoint. The whole scan beside the cell and the cell's p99s beside it overlapped. Keyword alone, not predicted,
read 1.25 times as fast ([on the cluster](#on-the-cluster)). This record covers
[O209](../../appendix/optimizations.md#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets):
what a cluster stream's few tablets cost a page's reads, the change, and what it was measured to do.

## Context

Since [O181](map-ahead-own-tablets.md) a node reads a scan page's map ahead only through the page's own tablets
(`ReadOn::then`), and since [O191](../../appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)
a walk's last wave reads its runs on into the same tablets' records. Since [O187](batch-by-reach.md) a cluster stream
asks twice the tablets its last page read into, four to six for a page of Big's rows. It took them from the front of
its member's lane, in the order dealt from the scan's id ([F153](../../features/cluster-scan-driver.md)).

On the lab a Zen1 member's lane on one of its five slots holds about 270 of the slot's 819 tablets. So a batch of
four to six from its front lay about 150 of the slot's tablets apart, past the nine or so a sixteen-page map read
covers, and past any record a run reads on into. O187's A/B found the Zen1 members' map reads 21.7 KB against 30.3,
and their partitions a second 2.2% fewer, disjoint.

## What it does

- **A stream's first tablet is its own lane's first that fits**, as before: the lane's front, which after a page
  answered part way is that page's lowest tablet unread.
- **Each tablet after it is its own lane's nearest to the batch in key order** (`take_near`): the least above the
  batch's lowest that fits, and the greatest below it once none is left above. Gaps inside the batch's span fill
  first, the batch's own tablets being out of the lane.
- So **a stream sweeps its lane upward in key order** from where its first page began. A page of Big reads one tablet
  whole and stops in its next, and its stream's next page asks the rest of that run and the lane's next above it. The
  node's map read for the first runs on through the next within its sixteen pages, and a walk's runs read on into the
  next tablet's records where they lie within the run gap.
- **A stream left with nothing of its own takes from the back of the others' lanes**, a tablet at a time, as before.
  The batch's size is O187's.

Nothing on a node, on the wire or in `shoal-proto` changed. A node reads a page's tablets as it did.

## Design choices

- **The client places the batch, since the client knows it.** A page's tablets are the only ones a node may read its
  map ahead through, and the client is what chooses them. Taken together in key order, they are what the stream would
  ask next anyway.
- **The first tablet from the lane's front.** Concurrent scans deal in different orders, so they still begin in
  different places. A page answered part way puts its unread tablets back at the front, so the sweep goes on.
- **Above before below.** A page reads its tablets in ascending order, and its reads run on upward, so the stream
  moves the way they read.
- **Steals as they were.** A stealer still takes from the back of a lane, what its own streams reach last. O187's tail
  rests on that, and it is left alone.
- **No index of a lane by tablet.** `take_near` looks at the lane once a tablet, as `scan_lanes::take` already does
  from the front, and judges `fits` only for a tablet nearer than the nearest found. A lane is a few thousand tablets
  at most.

## Alternatives rejected

- **A page naming its stream's next tablets on the wire**, for the node to read its map ahead through and nothing else
  (O209's first way). Every capability bit of a hello is spent, so a client could not learn that a node reads the new
  section without a client lane version bump, after which old clients and new nodes refuse each other.
- **A floor of map pages a read, whatever its page's tablets** (O209's second way). On the lab a Zen1 member reads
  about an eighth of its tablets, so most of the pages past its own would be other members' tablets: the waste O181
  took away.
- **Dealing a scan's tablets to lanes in runs** ([O213](../../appendix/optimizations.md#o213-a-clusters-scan-deals-its-pages-shuffled-tablets-so-their-walks-read-on-past-other-pages-records)).
  It moves every member's share and makes a stealer's take coarser, so it needs its own A/B. This change takes the
  batch together within a lane and leaves the deal alone. **O213 was taken on 2026-12-17** ([its record](deal-in-runs.md)):
  runs along a member's slot, the lanes kept within a run of each other and steals unchanged. The Zen1 hosts listed
  `Inline` at 0.81 of the device bytes an entry and read Big alone 1.096 times as fast again.

## Invariants to uphold

- **A stream's batch past its first tablet is its own lane's nearest in key order**, and **a steal takes from the back
  of another lane**, so a tablet a stealer reaches is one the lane's own streams reach last.
- **A stream's page asks no more than twice the tablets its last page read into** (O187), whichever tablets they are.
- **Every tablet the scan has not finished is in exactly one place**: `take_near` removes the tablet it returns from
  its lane, as `scan_lanes::take` does.

## Limitations

- **Larger map reads take other members' pages.** A read runs on through the pages between its page's tablets, so the
  Zen1 members' map bytes a partition rose 1.12 times, 51.6 to 57.8, though their map reads fell 0.72 times.
- **Records read on and dropped rose on Keyword**, 9.9 to 51.5 a thousand partitions, a page ending before the
  tablets its runs read into. Its data reads fell more, 258 to 194.
- **A steal takes tablets one at a time from the back of a lane**, so a stealer's pages lie as far apart as before.
  Europa's own lane reads in key order, and europa's paced MiB a second while it reads rose 1.027 times.
- **The tablets a stream sweeps thin as a scan goes on**, as stealers take the lane's back, so its batch spreads out
  toward a scan's tail.

## Performance

### On the cluster

M23's Big rounds through client pages, `BIG_ONLY=1 AB_SIDES=1` in the order A B B A A B B A (2026-12-15, 02:45 to 04:38
UTC):
- **side A** is the commit before (`c5b2dc45`);
- **side B** is O209's, its predictions' commit (`386f6565`, the code `ad7a8ca8`);
- both were built for znver1 with one codegen unit in worktrees of their own (`target/lab/o209-ab/wt-before`,
  `wt-after`);
- every round is a fresh `m23` cluster on the lab's three hosts, preloaded and restarted, then Big's capture;
- every scan runs through client pages at the client's default of one stream a shard;
- the hosts run under `performance`, and every scan setting is the product's default.

The figures come from `ab-report.py big` and `pace`
([the report](../../../../shoal-spike-scan/results/o209/cluster-report.md), [the paces](../../../../shoal-spike-scan/results/o209/pace.md)).
The records read on come from each Zen1 node's own `scan.read_on` and `scan.kept` over Big alone's arm. The captures
are under `../shoal-benchmarks` at the same path, and every host was identical to its snapshot after.

| Figure | Front of the lane (A) | Nearest in key (B) | B/A | Ranges |
| --- | --- | --- | --- | --- |
| The Zen1 members' partitions a second, Big alone | 35,450 [35,030, 35,720] | 37,940 [37,710, 38,150] | 1.070 | disjoint |
| Big alone, partitions a second over its arm | 135,500 [134,300, 136,500] | 141,500 [141,100, 142,400] | 1.044 | disjoint |
| The whole scan of Big beside the cell, s | 33.45 [32.0, 34.0] | 31.7 [30.7, 32.4] | 0.948 | overlapping |
| The cell's read p99 beside the scan, ms | 2.91 [2.48, 2.92] | 2.90 [2.88, 2.93] | 0.998 | overlapping |
| The cell's insert p99 beside the scan, ms | 31.8 [28.5, 32.4] | 32.2 [31.1, 32.7] | 1.014 | overlapping |
| The Zen1 members' map bytes a read, Big alone | 24,720 [24,460, 24,990] | 38,240 [38,180, 38,520] | 1.547 | disjoint |
| Their map reads a 1,000 partitions | 2.09 [2.08, 2.11] | 1.51 [1.50, 1.53] | 0.719 | disjoint |
| Their map bytes a partition | 51.6 [51.5, 52.4] | 57.8 [57.3, 58.6] | 1.119 | disjoint |
| Their map pages from the scans' cache a page read | 0.135 [0.133, 0.138] | 0.296 [0.286, 0.298] | 2.193 | disjoint |
| Their records read on and kept a 1,000 partitions | 27.5 [26.3, 29.6] | 131.6 [123.6, 137.2] | 4.78 | disjoint |
| Their data reads a 1,000 partitions | 40.7 [40.5, 40.7] | 37.1 [36.9, 37.4] | 0.913 | disjoint |
| Their device's busy ms a MiB, Big alone | 3.50 [3.47, 3.56] | 3.30 [3.26, 3.33] | 0.944 | disjoint |
| Their device's KiB a read, Big alone | 29.0 [28.8, 29.1] | 31.8 [31.5, 32.0] | 1.098 | disjoint |
| Europa's paced MiB a second while it reads Big alone | 117.9 [117.1, 118.5] | 121.1 [120.8, 122.3] | 1.027 | disjoint |
| Europa's share of Big alone's pages | 0.744 [0.741, 0.746] | 0.736 [0.735, 0.737] | 0.989 | disjoint |
| Tablets europa took from another lane, Big alone's minute | 4,724 [4,685, 4,736] | 4,392 [4,328, 4,409] | 0.930 | disjoint |
| Big alone's pages a million partitions | 1,027 [1,026, 1,029] | 1,024 [1,023, 1,025] | 0.997 | disjoint |
| Node cpu ms a 1,000 partitions over its arm, Big alone | 14.52 [14.38, 14.65] | 14.06 [13.85, 14.21] | 0.969 | disjoint |
| Keyword alone, partitions a second over its arm | 429,900 [392,500, 438,000] | 535,900 [494,400, 546,500] | 1.247 | disjoint |
| The Zen1 members' data reads a 1,000 partitions, Keyword alone | 258 [228, 307] | 194 [169, 196] | 0.750 | disjoint |
| The cell alone, inserts a second | 1,705 [1,692, 2,493] | 1,713 [1,689, 1,871] | 1.005 | overlapping |

Against the rule, every clause holds. The Zen1 members read Big alone faster by disjoint ranges. Big alone over its arm
is faster, not slower, and the whole scan beside the cell and the cell's p99s beside it overlap. So O209 is taken.

**Where the gain comes from.**
- **Mostly records, not the map.** A Zen1 member's data reads fell 3.5 a thousand partitions, its map reads 0.6. A
  page's next tablets now lie a few of its shard's tablets on, and in each merge job their records lie right after its
  own, so O191's reading on reaches them: 131.6 records read on and kept a thousand partitions against 27.5. This is
  what [O213](../../appendix/optimizations.md#o213-a-clusters-scan-deals-its-pages-shuffled-tablets-so-their-walks-read-on-past-other-pages-records)
  was filed for, met within a lane rather than by the deal. Dealing in runs (O213, [its record](deal-in-runs.md)) then
  took the Zen1 members' records read on and kept from 141 to 265 a thousand partitions.
- **The map's reads larger and fewer.** 38.2 KB a read against 24.7, 1.51 a thousand partitions against 2.09, the
  scans' cache answering 0.296 of a page read against 0.135. Its bytes a partition rose 1.12 times, the pages between a
  page's tablets read with them.
- **The 970 EVOs' share buys more.** Each device kept its share, 75 ms busy a second, and spent 0.944 of the time a
  MiB, its reads 1.10 times as large. Their rate rose 7%, and europa took 7% fewer tablets from their lanes.
- **Keyword alone**, a table of small partitions, read a quarter fewer data reads a partition with its pages' tablets
  together in key order, and its node cpu a thousand partitions fell 0.83 times.

**The cell ran at its loaded rate on both sides**: about 1,740 inserts a second beside the scan and 32 ms at its
insert p99, against O208's 3,350 and 17.5 ms. Round 1 alone read 2,022. The 970 EVOs settle into a slower state under
a leg's writes, and this leg began a few minutes after the quick run's. Both sides ran in it, interleaved.

**Against the predictions**, written before the rounds
([the predictions](../../../../shoal-spike-scan/results/o209/predictions.md)):
1. **Held**: the Zen1 members' map bytes a read rose to 38.2 KB, inside 35 to 60.
2. **Held**: their map reads fell to 1.51 a thousand partitions, inside 0.8 to 1.6.
3. **Held**: their map pages from the cache rose to 0.296 a page read, inside 0.25 to 0.6.
4. **Held**: their map bytes a partition were 57.8, inside 40 to 75. It rose.
5. **Missed, the gain larger**: the Zen1 members read 7.0% more, 37,940 a second, past 0.5 to 2.5%. The prediction
   bounded the gain by the map's share of their reads, and missed the records' reading on.
6. **Missed, the gain larger**: Big alone over its arm rose 4.4%, disjoint, where under 1% overlapping was predicted.
   Europa's own lane read nearest in key order too, and its paced MiB a second rose 2.7%.
7. **Partly missed**: pages a million partitions and europa's share stayed within 2%, but europa took 7% fewer tablets
   from another lane, as the Zen1 members read more of their own.
8. **Partly missed**: the whole scan beside the cell, the cell's p99s and the cell alone overlap, but Keyword alone
   read 1.25 times as fast, disjoint.

## Tests

| Test | What breaks if O209 is reverted |
| --- | --- |
| `shoal-client`'s `scans::cluster::tests::a_streams_page_takes_its_lanes_tablets_nearest_in_key` | A stream's page takes its lane's front in the dealt order; it failed so before the change, its first page asking 64 tablets from 68 to 4088 |
| `scans::cluster::tests::a_stream_left_with_nothing_of_its_own_takes_from_the_back_of_another_lane` | Nothing: it pins the steals as they were, and fails if a steal is taken nearest in key order |
| `scans::cluster::tests::a_faster_member_reads_the_tail_rather_than_waiting_on_whole_batches` (O187's) | Nothing: it holds O187's tail in reach with the batch taken nearest in key order |

## Related

- [O209](../../appendix/optimizations.md#o209-a-pages-map-reads-ahead-only-through-its-batch-which-o187-made-a-few-tablets),
  found by [O187](batch-by-reach.md).
- [O181](map-ahead-own-tablets.md), the map read ahead only through a page's tablets; and
  [O191](../../appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job),
  the records read on into them.
- [O213](../../appendix/optimizations.md#o213-a-clusters-scan-deals-its-pages-shuffled-tablets-so-their-walks-read-on-past-other-pages-records),
  a scan's tablets dealt in runs, which this meets in part.
- [F153](../../features/cluster-scan-driver.md), the client's cluster driver.
- The predictions, written before the rounds: `shoal-spike-scan/results/o209/predictions.md`.
