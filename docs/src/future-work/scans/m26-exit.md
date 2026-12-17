# M26's exit on the lab

**Run 2026-11-18.** This is the record of [M26](milestones.md#m26-listing-a-buckets-objects)'s exit: a client's
listing of a cluster's bucket through its pages ([F158](../../features/bucket-listing-on-the-shard.md),
[F159](../../features/client-listing.md), [F161](../../features/bench-listings.md)), beside the reference cell, judged by
[W7's foreground budget](isolation.md#the-budget) as [M25's rounds](m25-exit.md) were, of a bucket of objects held inline
and of one of objects held as stripes, and each listed alone.

**The answers.**

- **Every listing listed every object once**: 262,144 entries of each bucket beside the cell in every round, and every
  whole listing of the 98 a round listed alone, none twice and none missing.
- **The budget holds at the medians beside a listing of either bucket**, as W7 defines it, though beside `Inline` by a
  hair. The cell's read p99 beside `Inline` was 3.43 ms against 3.14 ms before it, inside `max(1.10 × before,
  before + 0.1 ms)` (3.45 ms), its rounds' ratios 1.10 [1.07, 1.26] and two rounds of four within. Against the mean of
  its windows before and after, which the cell's own drift over a long arm moves too, it was 1.03 [0.945, 1.07]. Its
  insert p99 was 37.0 ms against 34.3, 1.07 [0.988, 1.13], three rounds of four within. Beside `Striped` both held in
  every round. No eviction pass of any kind ran, and no scan step passed 1 ms.
- **A whole listing carries its bucket to its client** in 30.5 s [24.1, 34.4] for `Inline` and 17.5 s [15.1, 23.6] for
  `Striped` beside the cell. Alone the cluster lists `Inline` at 26,463 entries a second [25,964, 27,201] and
  `Striped` at 95,020 [93,952, 98,119], europa answering 0.585 and 0.598 of the entries.
- **Two predictions missed, both of a listing's cost a device read**:
  - `Striped` listed 3.59 times as fast as `Inline` alone, where 0.75 to 1.33 was predicted;
  - `Inline`'s listing read 1,268 device bytes an entry on the 970 EVOs, where at most 1,000 was predicted.

  The premise of the first held: `Striped`'s whole rows walk 336 bytes an entry, as `Inline`'s fields records do. What
  differs is how they lie on the device. `Inline`'s fields records came from about one merge job a row, a few to a
  read, where `Striped`'s rows lie together; and 57% of `Striped`'s rows on the Zen1 hosts were still resident after the
  restart. Filed as [O191](../../appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job),
  left open and optional, as [decided with the user](#decided-with-the-user-2026-11-18).
- **The reference cell is unchanged by M26** on titan, every figure of four arms within before and after
  ([below](#the-reference-cell-before-and-after)).

## The question

Does the cell keep W7's budget beside a client's whole listing of a cluster's bucket, as it kept it beside a client's
whole scan of a table at M25? Does a listing list every live object once, of a bucket whose objects are held inline in
their rows and of one whose objects are stripes on devices? And how fast does a cluster list each, and at what cost a
device read?

## How it was judged

By W7 as M25's rounds were, on the medians over the rounds: the cell's read and its insert p99 over a whole listing's own
seconds within `max(1.10 × before, before + 0.1 ms)` of the window before it; no eviction pass begun by the process's
memory; no scan step past 100 µs beyond the remainders [Resolved #350](../../appendix/resolved/encode-copy-deadline.md)
left. Every listing's entries are checked against its bucket's objects: one listing beside the cell must list exactly
262,144, and listings back to back no fewer than a whole bucket each and fewer than one more, the last cut by the arm's
end.

The predictions were written before any round, and amended once after the quick pass and before any round
([predictions.md](../../../../shoal-spike-scan/results/m26-exit/predictions.md)).

## What was run

### The cluster, the driver and the build

- **The cluster**: a side cluster `m26` on the lab's three hosts, M23's cores, a factor of three, 6 GiB a node, every
  scan setting its default. europa (Ryzen 9 7945HX, an Optane at `/optane/shoal-m26`) runs six shards and leads by a
  weight of two; titan and hyperion (Ryzen Embedded V1756B, Zen1, a 970 EVO at `/xfs/shoal-m26`, 1 GbE) run five each.
  Each host had one pool device made for the run on its SSD and removed after it.
- **The schema**: shoal-spike-scan's `ListLab` (`src/listlab.rs`), the scans spikes' cell beside two buckets. `Inline` is
  bound to a pool of three copies holding objects of up to 16 KiB in their rows, and holds 262,144 objects of 16 KiB;
  `Striped` is bound to a pool of three copies on the pool devices holding none inline, and holds 262,144 of 64 KiB.
- **The driver**: the bench's, `m26 bench run` on europa, pinned to cpus 12 to 15 and their siblings. Every listing is a
  client's listing of the cluster through its pages, routed by topology, at `Quorum`, two pages a shard of every member
  (F154's defaults). The cell is the reference cell's mixture over the rounds' cell of 1,100,000 rows, its first 100,000
  preloaded.
- **The build**: the product at `c06b1eae`, one znver1 build in a clean worktree (`m26-node` sha256
  `e22152c9…62bc3`, `m26` `a8fa9eb5…af06a`).
- **The hosts**: the tmdb node stopped on each, the maintenance timers held, the governors at `performance`, all put back
  by the run. Every host was identical to its snapshot after the rounds.

The script is [m26-exit-lab.sh](../../../../shoal-spike-scan/results/m26-exit-lab.sh) and the tables come from
[m26-exit-report.py](../../../../shoal-spike-scan/results/m26-exit-report.py), which reads a capture through M23's report.

### The rounds

Four rounds, each on a cluster bootstrapped fresh and destroyed after:

- **load**: the cell's first 100,000 rows and every object of both buckets put, 64 in flight, then a few seconds of reads
  and a short arm listing each bucket while its rows were resident;
- **a restart**, every node, then a settle of 30 s, so every row starts from its archives or its WAL;
- **inline**: the cell (`rw50`) alone, then the cell beside a whole listing of `Inline` asked at 30 s, each warmed 100 s
  past the 970 EVOs' change of flush ([Resolved #351](../../appendix/resolved/the-cells-fall-is-the-drives.md)) and measured 60 s;
- **striped**: the cell beside a whole listing of `Striped`, the same way;
- **alone**: each bucket listed whole, back to back, for 120 s, nothing beside it.

### The quick passes

Three passes at a tenth of each bucket ran every capture first and settled three things before any round:

- the cell's capture beside a listing ran the bench's default object mixes too, since the dataset describes the bucket,
  and their puts would have changed it under its listing. Fixed in the bench at `c94fb56c`
  ([F161](../../features/bench-listings.md)): a run whose `scan` event lists a bucket takes no default object mix;
- a listing's preload put with eight in flight whatever the spec named, 358 objects a second. It takes the spec's largest
  `--concurrency` since `c06b1eae`, and the load asks 64: 726 a second;
- `Striped` held 65,536 objects, a quarter as dense over the 4,096 tablets as `Inline`, and a whole listing of a tenth of
  it beside the cell took a quarter of a second. It holds 262,144 since, and the predictions were amended to say so.

## The tables

Medians over the four rounds, the range beside each in brackets. The whole set is
[report.md](../../../../shoal-spike-scan/results/m26-exit/report.md), from the slimmed captures in
[shoal-spike-scan/results/m26-exit/captures](../../../../../shoal-benchmarks/shoal-spike-scan/results/m26-exit/captures), with the
inventory and the host changes.

### The cell beside a whole listing

| | Beside `Inline` | Beside `Striped` |
| --- | --- | --- |
| Read p99 before, ms | 3.14 [3.06, 3.46] | 1.20 [0.860, 1.29] |
| Read p99 during, ms | 3.43 [3.33, 4.36] | 0.839 [0.832, 0.909] |
| Read p99 after, ms | 3.70 [3.38, 4.96] | 1.44 [0.864, 3.20] |
| Read p99 during / before | 1.10 [1.07, 1.26] | 0.693 [0.653, 1.06] |
| Read p99 during / mean of before and after | 1.03 [0.945, 1.07] | 0.666 [0.381, 0.965] |
| Rounds within W7's read budget | 2 of 4 | 4 of 4 |
| Insert p99 before, ms | 34.3 [33.9, 35.4] | 44.4 [35.6, 45.3] |
| Insert p99 during, ms | 37.0 [33.8, 39.0] | 33.5 [31.6, 36.1] |
| Insert p99 during / before | 1.07 [0.988, 1.13] | 0.742 [0.722, 1.01] |
| Rounds within W7's insert budget | 3 of 4 | 4 of 4 |
| Reads a second before / during | 1,680 / 1,620 | 1,470 / 1,660 |
| Entries listed | 262,144 in every round | 262,144 in every round |
| Whole listing, s | 30.5 [24.1, 34.4] | 17.5 [15.1, 23.6] |
| Scan steps past 100 µs in the capture | 0 [0, 0] | 0.5 [0, 1] |
| Longest scan step, µs | 51 [40, 67] | 94.5 [85, 122] |
| `Resident` evictions | 0 | 0 |

The cell's windows before a listing of `Striped` sit just after its warmup, in an arm that follows `Inline`'s capture,
and were the heaviest of its arm in three rounds of four: its during windows are below its before and after alike.

The cell alone ran 1,620 reads a second [1,610, 1,670], its read p99 4.75 ms [3.75, 5.18] and its insert p99 35.6 ms
[33.3, 36.4], with the Zen1 hosts' SSDs busy 978 ms a second [978, 981] and europa's Optane 151. That is the cell's rate
after a restart on this cluster: M25's `Big` capture ran it at 1,699 reads a second with the same 978 ms.

### A bucket listed alone

| | `Inline` | `Striped` |
| --- | --- | --- |
| Entries a second | 26,463 [25,964, 27,201] | 95,020 [93,952, 98,119] |
| Pages a second | 30.3 [29.8, 31.2] | 109 [108, 112] |
| Entries a page | 872 [871, 874] | 873 [867, 873] |
| Whole listings in 120 s | 12 [11, 12] | 43 [43, 44] |
| Every whole listing every object once | 4 rounds of 4 | 4 rounds of 4 |
| europa's share of the entries | 0.585 [0.572, 0.592] | 0.598 [0.596, 0.610] |
| titan's / hyperion's | 0.207 / 0.212 | 0.197 / 0.201 |
| Device bytes an entry, Zen1 hosts | 1,268 [1,250, 1,280] | 462 [456, 483] |
| Device bytes an entry, europa | 1,010 [1,000, 1,020] | 466 [458, 471] |

Where those bytes went, from each member's own scan figures over its arm, the medians over the rounds:

| | `Inline` titan | `Inline` hyperion | `Inline` europa | `Striped` titan | `Striped` europa |
| --- | --- | --- | --- | --- | --- |
| Entries read from archives | 100% | 100% | 100% | 43% | 89% |
| Bytes walked an entry | 336 | 336 | 336 | 336 | 336 |
| Archived entries a device read | 3.02 | 3.02 | 3.54 | 21.7 | 45.5 |
| Map bytes an entry | 377 | 367 | 302 | 194 | 82.6 |
| Record bytes read an archived entry | 958 | 841 | 717 | 675 | 432 |

### The reference cell before and after

On titan (Zen1, the `performance` governor), a znver1 `shoal-workload` at `494ad3e7`, the commit before M26, against one
at `42b697e5`, eight rounds each of M25's four arms (`m24-ab-host.sh`). Every figure of every arm was within:

| Arm | Operations a second, after / before | Read p99, after / before |
| --- | --- | --- |
| The cell, `macro/grid/unsorted/r50/1024` | 0.993 | 1.003 |
| Its read-only twin, `r100` | 0.986 | 1.001 |
| The ephemeral get | 0.969 | 1.072 (the get's) |
| The cluster arm, `macro/cluster/overhead/nodes/1` | 1.004 | 0.991 |

The runs are in [shoal-spike-scan/results/m26-ab/8bb6430e](../../../../shoal-spike-scan/results/m26-ab/8bb6430e).

## Predictions against results

| Prediction | Result | Held |
| --- | --- | --- |
| 1. Every listing lists every object once | 262,144 of each bucket beside the cell in every round; every whole listing alone | Yes |
| 2. W7's read clause beside a listing of either bucket, at the median | 3.43 ms against 3.14 (budget 3.45) beside `Inline`, two rounds of four; 0.839 against 1.20 beside `Striped` | Yes, beside `Inline` by a hair |
| 3. W7's insert clause the same way | 37.0 ms against 34.3 (budget 37.7) beside `Inline`, three rounds of four; 33.5 against 44.4 beside `Striped` | Yes |
| 4. No `Resident` eviction pass during a listing, no step past 100 µs beyond #350's remainders | None; at most one step past 100 µs a capture, none past 1 ms | Yes |
| 5. The cluster lists `Inline` alone at 15,000 entries a second or more, europa answering the most | 26,463; europa 0.585 | Yes |
| 6. `Striped` lists within 0.75 and 1.33 times `Inline`'s entries a second | 3.59 times | **No** |
| 7. `Inline`'s listing reads at most 1,000 device bytes an entry on the 970 EVOs | 1,268 | **No** |

**Prediction 6** rested on `Striped`'s whole rows being about the size of `Inline`'s fields records. They are, 336 bytes
an entry walked each. But a listing is paced by its devices' share of busy time, and what it costs a device is how its
entries lie. `Striped`'s archived rows were read 21.7 to a read on the Zen1 hosts; `Inline`'s fields records 3.02. And 57%
of `Striped`'s rows on the Zen1 hosts were resident after the restart, read from no device: its 262,144 rows of about 340
bytes fit the WAL segments the load left open, where `Inline`'s 4 GiB of rows filled and sealed theirs.

**Prediction 7** said a client's pages read a tablet's map ahead for the next one (O181), so `Inline` would read less than
F155's walk did, up to 2,167 bytes an entry. It read 1,268 on the Zen1 hosts: less than that walk, more than predicted.
Its map cost 367 to 377 bytes an entry and its records 841 to 958, against 336 bytes walked. By reading: a WAL segment of
40 MiB holds about 2,500 rows of 16 KiB objects, so ~~a merge job writes less than one row a tablet~~ a merge job, one
shard's, writes about three rows of each of its tablets, and F155 writes each job's fields records together after its
whole records. A tablet's 64 fields records are spread over about ~~64~~ 21 jobs' stretches, and its map holds a run for
each.

**Since [O191](../../appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)**
(2026-12-07) a walk's runs read on into its page's next tablets' records and the page keeps them. On this harness, as
an A/B of two builds listing `Inline` alone, the cluster listed 45,600 entries a second against 41,092 and read 3.75
archived entries a read on the Zen1 hosts against 3.10, both apart, its device bytes an entry the same (1,049 against
1,040): a cluster's pages take shuffled tablets, so a run reads across other pages' records to reach its own page's
next tablet ([the record](../../../../shoal-spike-scan/results/o191/README.md)).

**Since [O190](../../appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page)**
(2026-12-17) a listing captures a row a get left resident as its fields. On this harness at 10 GiB a node, the cell
beside 50 listings of `Inline` whose every copy was got after the restart, four rounds of one build with the row
shared whole on side A, W7 held at the medians with O190: the cell's read p99 at 0.916 of its budget and its insert p99
at 0.845, against 1.01 and 0.977 shared whole, two rounds of four within the read clause on each side, as beside
`Inline` read from its archives here. A listing of the resident rows took about a second, europa answering nearly nine
entries in ten ([the record](../../../../shoal-spike-scan/results/o190/README.md)).

## What was found on the way

- **The bench's default object mixes beside a listing by its event**, fixed at `c94fb56c` by the quick pass, and a
  listing's preload's concurrency at `c06b1eae` ([F161](../../features/bench-listings.md)).
- **O191**, a listing of inline objects reading its fields records a few at a time, filed optional
  ([optimizations](../../appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)).
- **The cell's inserts answered `NotLeader` one to six times an arm** after a restart, as in M25's rounds: a write to a
  group whose lead moved during the settle, which the cell does not retry.

## What it says for the design

A listing is a scan, and it behaves as one: paced by its devices' share, answered by every member's executors in proportion
to their tablets, its pages full at 872 entries, and the cell beside it held to W7 at the medians. Whole rows and fields
records cost a page the same bytes walked; what separates two buckets is how their rows lie in the archives. A bucket of
large inline objects is the worst case for that, since its rows fill the WAL fastest and so are cut into the most merge
jobs: O191 is where a listing of it would gain.

## Decided with the user, 2026-11-18

Predictions 6 and 7 missed, both of what a listing of inline objects costs a device read, and the plan asked for any
miss to be taken to the user before M26 is delivered. The figures say the listing is correct, within W7's budget at the
medians, and at 26,463 entries a second for 16 KiB inline objects past its own prediction of 15,000; the misses are a
cost of where fields records lie, filed as O191.

**M26 is delivered**, its two misses recorded as they are, and **O191 is left open and optional**, to be measured on this
exit's harness before any of its three ways is taken. The other choices put to the user were to take O191 before
delivering and to run the rounds again with a control of the cell's own drift first.

## Limitations

- **One cluster, two buckets, one size each**: objects of 16 KiB held inline and of 64 KiB as stripes, 262,144 of each.
- **The read clause beside `Inline` holds at the medians by 0.02 ms**, and in two rounds of four. The cell's p99 after a
  listing was higher than during it in three rounds, the cell's own drift that M23 found over a long arm
  ([item 359](../../appendix/resolved/the-cells-own-climb.md)); this exit ran no control, so the drift is read from each
  arm's after window alone.
- **A whole listing beside the cell is 15 to 34 s**, so its during window holds about 25,000 to 55,000 of the cell's
  reads, enough for a p99, and fewer than a scan of `Big` gave M25.
- **`Striped`'s rows were partly resident**, which a cluster whose WAL had sealed them would not be.
- **The S3 endpoint has no listing**, so no other store was listed beside Shoal.

## Related

[M26](milestones.md#m26-listing-a-buckets-objects), [F158](../../features/bucket-listing-on-the-shard.md),
[F159](../../features/client-listing.md), [F161](../../features/bench-listings.md),
[F155](../../features/listing-fields-apart.md), [M25's exit](m25-exit.md), [W7](isolation.md#the-budget),
[W9](bucket-listing.md).
