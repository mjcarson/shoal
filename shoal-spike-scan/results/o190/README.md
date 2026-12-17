# o190-beside-the-cell: a listing of recently read rows beside the cell, on the lab

## What was measured

[O190](../../../docs/src/appendix/optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page)
(2026-12-06) made a listing's encode step capture a row a get left resident as its archive's bytes
(`MaybeLoaded::Accessible`) as its fields on the shard's loop. Before it, the step shared the row whole and the page's
fold copied it off the loop on the same thread. O190 was measured in process alone, and its lab check was left as
optional work ([its todo](../../../docs/src/appendix/todos.md#a-listing-of-recently-read-rows-beside-the-cell)): W7's
budget judged on the lab beside a listing of `Inline` whose every object was got after the restart, before and after
O190.

Decided with the user on 2026-12-17, before any code:

- **Every copy read, at 10 GiB a node.** A default get leaves only its leader's copy resident, and a listing's pages
  go to followers first, so the bench's new get pass
  ([F171](../../../docs/src/features/bench-get-pass-and-event-repeat.md), `--get-buckets`) gets every object once
  through each member at `One`. Every copy of 262,144 rows of 16 KiB counts about 4 GiB a node, past what M26's 6 GiB
  gave its rows.
- **One build, side A by an environment switch.** `m26-node` arms `faults::capture_resident_whole` when
  `M26_RESIDENT_WHOLE=1`, which a drop-in of its unit sets on every host for side A. Armed, a listing shares an
  `Accessible` row whole as before O190. It also shares a `Loaded` row whole, as before F158, and object 0 alone is
  one, put again by each capture's listing preload.
- **The listing repeated.** A whole listing of resident rows ends in about a second, so F171's `--event-repeat 50`
  lists `Inline` whole fifty times back to back between one `requested` and one `done` mark, the window W7 is read
  over.

The steps, in order:

1. **F171**, committed alone (`94ab6f35`), its tests and docs with it.
2. **The harness and [the predictions](predictions.md)**, committed before any lab run (`a3a12065`).
3. **A quick pass**, one round, side A then side B, one listing an arm, which set N to 50
   ([lab-quick-report.md](lab-quick-report.md)); the predictions amended with N alone (`68be03cd`).
4. **Four rounds**, ABBA by round ([lab-report.md](lab-report.md), from [`lab-report.py`](lab-report.py)).

The raw runs are in `../shoal-benchmarks/shoal-spike-scan/results/o190/lab/`: the slimmed captures, each arm's
`env/<label>.txt` (the environment every host's node ran with), and `o190-host-changes.txt`.

## How it was run

[`../o190-lab.sh`](../o190-lab.sh), 2026-12-17, the quick pass 07:43 to 07:51 UTC and the rounds 07:52 to 08:47 UTC:

- **The build**: one worktree at `a3a12065`, `m26-node` (sha256 `45815e7a…`) and `m26` (`53074721…`) built for znver1
  as one codegen unit into its own target dir. Every capture was driven by that `m26`, so the client is one build.
- **The cluster**: M26's side cluster `m26` on the lab's three hosts, M23's cores, a factor of three, 10 GiB a node,
  every scan setting its default. europa (Ryzen 9 7945HX, Optane) runs six shards and leads by a weight of two; titan
  and hyperion (Ryzen Embedded V1756B, Zen1, 970 EVO, 1 GbE) five each. `Inline` is bound to a pool of three copies
  holding objects up to 16 KiB inline, and holds 262,144 objects of 16 KiB.
- **A round**, on a cluster bootstrapped fresh:
  - **the load**: the cell's first 100,000 rows and every `Inline` object put, 64 in flight;
  - **each side in the round's order**: its environment written, every node restarted and settled 30 s; then a capture
    whose get pass got every object through each member at `One`, and the cell (`rw50`) warmed 100 s and measured 60 s,
    beside 50 whole listings of `Inline` asked at 30% of its measured time.
- **The hosts**: the tmdb node stopped on each, the maintenance timers held and the governors at `performance`, all
  put back by the run. Every host was identical to its snapshot after the rounds (`verify`), and its tmdb node was
  active again.

## The checks that the run measured what it says

Every one held in every arm, on both sides:

- **Each arm's nodes ran its side's environment**, every host (`env/o190-r<n>-<side>.txt`).
- **The get pass found every object** on every member: 262,144 gets, none missing, none with other bytes, none
  failed. europa took 3.6 to 6.3 s; titan and hyperion 37.4 to 39.6 s, about 113 MB/s over their links.
- **The listings read their rows from memory**: every member read every entry from memory and none from an archive.
- **Nothing was evicted**: no pass by the process's memory, by a shard's budget or at a floor, since each arm's
  restart. Resident memory peaked at about 6.2 to 6.3 GiB a node.
- **Every listing listed every object once**: 50 whole listings an arm, 13,107,200 entries, 50 × 262,144.
- **The sides were the sides**: side A walked 16,720 bytes an entry and side B 336, on every member.

## The tables

Medians over the four rounds, the range in brackets; B over A, and whether the sides' ranges are disjoint, which is
when a difference is a result. The whole table is [lab-report.md](lab-report.md).

### W7, the cell beside 50 listings

| | Side A, shared whole | Side B, fields (O190) | B / A | Disjoint |
| --- | ---: | ---: | ---: | --- |
| Read p99 before, ms | 3.58 [3.35, 4.09] | 3.92 [3.31, 5.22] | 1.095 | no |
| Read p99 during, ms | 4.12 [3.83, 4.44] | 4.03 [3.66, 4.33] | 0.977 | no |
| Read p99 after, ms | 3.93 [3.54, 4.24] | 3.79 [3.33, 4.00] | 0.963 | no |
| Read p99 during / before | 1.11 [1.05, 1.25] | 1.01 [0.828, 1.18] | 0.904 | no |
| Read p99 during / mean of before and after | 1.09 [0.99, 1.21] | 1.04 [0.953, 1.10] | 0.952 | no |
| **Read p99's share of W7's budget** | **1.01** [0.959, 1.14] | **0.916** [0.753, 1.07] | 0.904 | no |
| Rounds within W7's read budget | 2 of 4 | 2 of 4 | | |
| Insert p99 before, ms | 32.1 [31.2, 34.1] | 37.2 [31.4, 44.7] | 1.158 | no |
| Insert p99 during, ms | 35.0 [33.6, 35.4] | 34.1 [33.7, 35.0] | 0.976 | no |
| **Insert p99's share of W7's budget** | **0.977** [0.938, 1.01] | **0.845** [0.712, 0.998] | 0.865 | no |
| Rounds within W7's insert budget | 3 of 4 | 4 of 4 | | |
| Reads a second during | 1,652 [1,596, 1,684] | 1,651 [1,631, 1,697] | 0.999 | no |
| Reads in the window | 87,547 [84,182, 87,755] | 122,982 [113,712, 138,622] | 1.405 | yes |

A share of W7's budget is the p99 during over `max(1.10 × before, before + 0.1 ms)`: the clause holds at 1.0 or under.

**The windows before ran high on each round's second arm, whichever side.** Each round's second arm followed a
restart that merged the first arm's cell inserts, and its read p99 before was 5.22, 3.69, 4.37 and 4.09 ms (B, A, B,
A) against 3.48, 3.31, 3.35 and 3.48 ms first (A, B, A, B); its insert p99 before 44.7, 32.0, 42.8 and 34.1 ms
against 31.2 to 32.2. ABBA gave each side two of each.
So the shares move with the windows before more than with the listings: the read p99 **during** was 4.12 ms on side A
and 4.03 on side B, the ranges overlapping, and over the mean of its before and after it was 1.09 and 1.04.

### The listings

| | Side A, shared whole | Side B, fields (O190) | B / A | Disjoint |
| --- | ---: | ---: | ---: | --- |
| Entries a second | 249,084 [241,630, 263,668] | 177,029 [155,345, 198,495] | 0.711 | yes |
| Seconds a whole listing | 1.05 [0.994, 1.08] | 1.48 [1.32, 1.69] | 1.408 | yes |
| Pages an arm | 147,367 to 148,461 | 18,926 to 19,472 | | |
| Entries a page | 88 to 89 | 673 to 693 | | |
| Bytes walked an entry, every member | 16,720 | 336 | 0.020 | yes |
| europa's share of the entries | 0.878 to 0.895 | 0.853 to 0.878 | | |

### What it cost the shards

| | Side A, shared whole | Side B, fields (O190) | B / A | Disjoint |
| --- | ---: | ---: | ---: | --- |
| Zen1 hosts' loop ns an entry (captures and encodes, own cpu) | 1,459 [1,375, 1,539] | 1,701 [1,684, 1,725] | 1.166 | yes |
| europa's loop ns an entry | 601 [571, 631] | 675 [661, 738] | 1.124 | yes |
| Merge polls past 100 µs in the arm | 366 [354, 401] | 188 [178, 198] | 0.513 | yes |
| Scan steps past 100 µs by the wall, since the restart | 85 [60, 218] | 59 [44, 77] | 0.694 | no |
| Scan steps past 1 ms by the wall, since the restart | 1 [0, 7] | 0.5 [0, 2] | | no |
| Longest scan step by the wall, µs | 1,868 [313, 3,831] | 1,503 [700, 2,809] | | no |

Over the four arms a side, by each step's own cpu (the clause W7 judges a step by):

| | Side A | Side B |
| --- | ---: | ---: |
| Zen1 capture steps past 100 µs | 103 of 130,575, 7.9 a 10,000 | 84 of 148,211, 5.7 a 10,000 |
| Zen1 encode steps past 100 µs | 5 of 1,947,986 | 8 of 1,553,402 |
| europa capture steps past 100 µs | 33 of 1,012,263 | 5 of 919,322 |
| Capture steps past 1 ms | none | 3: two on europa in round 3 (the longer 2.13 ms), one on titan in round 2 (2.78 ms) |
| Longest capture step, own cpu, across the twelve member-arms | 148 µs | 2,784 µs; four of twelve past 0.5 ms |

The long capture steps by own cpu are #350's and #353's remainders, a capture of a few keys holding a Zen1 core, at
the rate [Resolved #353](../../../docs/src/appendix/resolved/capture-allocations.md#still-open) left (11.4 a 10,000
for `Big`'s). Most steps past 100 µs by the wall were the thread switched off its cpu. Side B's four capture steps
past 0.5 ms are not: each counted keys and no rows, no fault and no switch, and three were held by their view's rest
(the call to the table's storage, the view made, and what the capture dropped as its plan ended) and one by its
step's rest. Filed as [item 495](../../../docs/src/appendix/known-issues.md#495-a-listing-of-recently-read-rows-holds-a-capture-step-past-1-ms-on-its-own-cpu-a-few-times-an-arm-since-o190).

## The predictions, judged

Against [predictions.md](predictions.md), written before any run and amended with N alone:

| | Prediction | Measured | Met |
| --- | --- | --- | --- |
| 1 | Every whole listing lists every object once, both sides, every round | 50 × 262,144 in every arm | Yes |
| 2 | At least 99% of entries from memory on every member | Every entry, every member | Yes |
| 3 | The get pass finds every object; a Zen1 member's takes 40 s or more | Every object; 37.4 to 39.6 s | Half: found, at about 113 MB/s, near the link's speed |
| 4 | No eviction pass of any kind at 10 GiB | None | Yes |
| 5 | About 16.7 KB walked an entry on A, about 336 on B | 16,720 and 336 | Yes |
| 6 | Side B lists 1.2 to 2 times as fast as side A, the ranges apart | 0.711 times, the ranges apart | **No**: the other way |
| 7 | Side B's loop 100 to 300 ns an entry dearer on each host, the ranges apart | Zen1 hosts +242 ns, europa +74 ns, both apart | Half: europa's under 100 |
| 8 | No scan step past 1 ms; steps past 100 µs no more than #350's remainders; A's merges more polls past 100 µs | Steps past 1 ms on both sides by the wall, and three on side B by own cpu; by own cpu #353's rate; merges 366 against 188 | Half: the merges held, the 1 ms did not |
| 9 | W7's read and insert clauses hold at the medians on both sides, B within A's ranges | Read A 1.01 (missed by a hair), B 0.916; insert A 0.977, B 0.845; ranges overlapping | Half: A's read clause missed |
| 10 | A whole listing takes 1 to 4 s on side B, so N must be more than one | 1.48 s beside the warmed cell, 0.6 s in the quick pass | Yes |

**Prediction 6** came from O190's 1.41 times in process and side A's eight times as many pages. On the cluster beside
the cell it went the other way. Side B's pages hold 686 entries to side A's 88, and europa answered about 88% of
the entries on both sides, its six shards each about 26,000 entries a second on side B and 37,000 on side A, two pages
in flight a shard. A europa shard's loop costs only 12% more an entry on side B (675 ns against 601), so the loop's
cost does not account for 29% fewer entries a second, and the pages' own cpu was not split out per page in these
captures. Filed as [O236](../../../docs/src/appendix/optimizations.md#o236-a-listing-of-recently-read-rows-lists-about-29-slower-beside-the-cell-since-o190).

**Prediction 8** said no step past 1 ms, as M26's rounds saw none. Both sides had steps past 1 ms by the wall, the
thread switched off its cpu, and side B alone had three by its own cpu: item 495.

**Prediction 9** held for side B, O190, the tree as it is. Side A's read clause missed at the median by 0.013, the
cell's own drift between its windows, not its listing: its read p99 during the listings was the same as side B's.

## What it says

- **W7 holds beside a listing of recently read rows after O190, at the medians**, by about as much as it held beside
  M26's listing of the same bucket from its archives: the read clause in two rounds of four on each side, as M26's
  was beside `Inline`. The listing does not move the cell's p99 during it either way; the windows before it do.
- **O190 trades listing speed for the shards' time on the cluster.** Its fields capture costs the loop 74 to 242 ns
  more an entry, and the whole-row copies it took away halved the page merges' polls past 100 µs (188 against 366).
  But beside the cell it listed 29% slower, where in process it listed 41% faster (O236).
- **A listing of resident rows is fast and leans on europa.** About a second for 262,144 entries, europa answering
  nearly nine in ten, against M26's 30 s from archives with europa answering six in ten: a member whose pages come
  back sooner takes more of the other members' tablets.

## Limitations

- **Every copy was read**, so every page read rows read since the restart. A cluster whose clients read some copies
  would list a mix of resident and archived rows.
- **The nodes ran at 10 GiB**, not M26's 6 GiB, and held about 6.3 GiB at their peak.
- **The listing was repeated fifty times**, so W7 was judged over 50 to 85 s of listings, where one listing beside the
  cell lasts about a second.
- **Side A shares a loaded row whole too**, as before F158. Only object 0 was one, put again by each capture's listing
  preload.
- **The windows before** carried each round's second arm's restart merge, balanced by ABBA but not removed. No twin
  was run.
