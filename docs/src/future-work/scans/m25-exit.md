# M25's exit on the lab

**Run 2026-11-16.** This is the record of [M25](milestones.md#m25-scans-across-a-cluster)'s exit: a client's scan of a
cluster through its pages ([F153](../../features/cluster-scan-driver.md), [F154](../../features/bench-client-scans.md)),
beside the reference cell, judged by [W7's foreground budget](isolation.md#the-budget) as
[M23's rounds again](m23-exit.md#the-rounds-again) were; and the copies a scan reads, followers against leaders, as
[X38](copies-two-ways.md) read followers against voters.

**The answers.**

- **The budget holds beside a client's whole scan of either table**, as W7 defines it. The cell's insert p99 was 0.937
  [0.886, 1.00] times its window before beside `Big` and 1.04 [0.912, 1.09] beside `Keyword`. Its read p99 was 0.985
  [0.962, 1.06] and 1.00 [0.814, 1.06]. Every range overlaps the control's, no cell's feed wrapped, no arm's inserts
  fell inside its measured window, and no eviction pass of any kind ran. The read clause beside `Big`, which M23 held
  only against [item 359](../../appendix/resolved/the-cells-own-climb.md)'s twin, holds as W7 defines it. It held again
  on item 423's fix ([below](#the-rounds-again-on-item-423s-fix)): insert 0.977 and 1.06, read 1.02 and 1.04.
- **Every scan handed out every row once**: 3,000,000 of `Big` in every round, and of `Keyword` exactly the distinct
  rows its table held, 947,918 to 950,476, in every round. No member counted a floor wait, a barrier, a refused tablet
  or a copy that was not a voter.
- **A whole scan carries every row to its client** in 105 s [98.1, 111] for `Big` and 56.2 s [51.2, 65.5] for
  `Keyword` beside the cell. Europa answers half the pages beside `Big` and 0.58 of them beside `Keyword`, its streams
  taking from the others' lanes. The admin walk the earlier exits timed answers each page with its keys alone, so its
  times are a node's reads and not a scan's: 223 and 116 s at M23, and 28.2 and 4.95 s at
  [X38](copies-two-ways.md#the-figures) two days ago. Here europa's own pages were held to a quarter of its gigabit,
  though they never left the host: [item 423](../../appendix/resolved/own-host-scans-unpaced.md), found by this run.
  On its fix europa answered 0.62 of `Big`'s pages beside the cell. The scan took as long, 102 s and 56.7 s, and `Big`
  alone read 1.15 times as fast.
- **The step clause misses as M23 counted it**: 372 [319, 439] steps past 100 µs on their own cpu in a `Big` capture
  against the rounds again's 80 [65, 97], and 6.5 [4, 10] in a `Keyword` capture against 9.5. The steps that pass are
  the two kinds [Resolved #350](../../appendix/resolved/encode-copy-deadline.md#still-open) left open, as often a
  partition as before, met more often a capture:
  - europa answers two pages in three of `Keyword` alone, and its large resident partitions' steps pass 225 times a
    round where they passed 31;
  - a restart leaves four times as much of `Big` resident to encode, and its one-row partitions' rare slow encodes
    come with it, 18.7 in 100,000 partitions beside the cell against 16.9.

  Counted in 10,000 steps on their own cpu, as M24's exit read the clause, every arm is under 30, and **the clause is
  read as met with its remainders apart**, as [decided with the user](#decided-with-the-user-2026-11-16).
- **Item 423 is fixed and the rounds ran again on the fix** before M25 was delivered, as decided with the user. Europa's
  node had paced its own host's client as its gigabit ([Resolved #423](../../appendix/resolved/own-host-scans-unpaced.md)).
  On the fix it paced nothing. W7 held as it did and every row was read once
  ([the rounds again](#the-rounds-again-on-item-423s-fix)).
- **Followers and leaders cost the cell the same**, as X38 found of followers and voters. The cell's read and insert
  p99, its inserts and the paced stream overlap between the sides beside both tables. A leading copy answered 0.10 of
  `Big`'s pages and 0.20 of `Keyword`'s under `followers`, against 0.93 and 0.86 under `leaders`. Beside the cell the
  whole scans' ranges overlap. `Big` alone read 1.14 times as fast under `leaders`, by disjoint ranges. Europa leads by
  a weight of two, so under `leaders` its own lane is about 0.45 of the tablets against a third, and it reads them on
  its Optane at a quarter of a Zen1 host's cpu. **`followers` stays the default**, as
  [decided with the user](#decided-with-the-user-2026-11-16): the gain alone is the lab's lead weight's.

## The question

Does the cell keep W7's budget beside a whole scan of a cluster's table when the scan is a client's, its pages asked of
every member's executors and its rows handed to the client, as M23's rounds kept it beside every member's admin walk? Does
a scan through pages read every row once and as fast as the walk read? And does the copy a scan prefers, a follower's or a
leader's ([Q38](contract.md#questions-to-answer)), move the cell or the scan?

## How it was judged

By W7 as M23's rounds again were, and as decided with the user on 2026-11-04
([M23's exit](m23-exit.md#decided-with-the-user-2026-11-04)): the cell's insert p99 over a scan's own seconds within
`max(1.10 × before, before + 0.1 ms)` of the window before it, at the median over the rounds; its read p99 the same, beside
`Keyword` as W7 defines it and beside `Big` against [item 359](../../appendix/resolved/the-cells-own-climb.md)'s twin, the
cell's own climb over those seconds; no eviction pass begun by the process's memory; the loop's steps past 100 µs as the
rounds again counted them, their named remainders apart. A control after every two rounds, the cell alone where a round's
`Keyword` capture scans, after the same `Big` capture. Every scan's rows are checked against the table's.

The copies are judged as X38's were: each figure's median and range a side, and whether the sides' ranges are disjoint.

The predictions were written before any round
([predictions.md](../../../../shoal-spike-scan/results/m25-exit/predictions.md)).

## What was run

### The cluster, the driver and the build

- **The cluster**: M23's side cluster `m23` on the lab's three hosts, a factor of three, 6 GiB a node, every scan setting
  its default. europa (Ryzen 9 7945HX, an Optane at `/optane/shoal-m23`) runs six shards and leads by a weight of two;
  titan and hyperion (Ryzen Embedded V1756B, Zen1, a 970 EVO at `/xfs/shoal-m23`, 1 GbE) run five each.
- **The driver**: the bench's, `x16 bench run` on europa, pinned to cpus 12 to 15 and their siblings. Every scan is a
  client's scan of the cluster through its pages, routed by topology, at the table's level, `followers` first, two pages
  a shard of every member (F154's defaults); a capture's spec says `scan_path: pages`. The cell is the reference cell's
  mixture over the rounds' cell of 1,100,000 rows, its first 100,000 preloaded, with `Keyword` written into at 200 rows a
  second beside it.
- **The build**: the product at `15b631eb`, one znver1 build in a clean worktree (`x16-node` sha256
  `83b215ac…e932`, `x16` `5baf7cc8…222f`). The rounds again ran at item 423's fix, `9432f485`
  ([below](#the-rounds-again-on-item-423s-fix)).
- **The hosts**: the tmdb node stopped on each, the maintenance timers held, the governors at `performance`, all put back
  by the run. Every host was identical to its snapshot after the rounds and after each leg of the copies.

The script is [m23-lab.sh](../../../../shoal-spike-scan/results/m23-lab.sh), run from copies by two chains in turn
(below), and the tables come from [m23-report.py](../../../../shoal-spike-scan/results/m23-report.py) and
[ab-report.py](../../../../shoal-spike-scan/results/ab-report.py).

### The rounds

Eight rounds of M23's rounds again, each on a cluster bootstrapped fresh and destroyed after: the preload, a restart, the
`Big` capture (the cell alone, `Big` alone, `Keyword` alone, the cell beside a whole scan of `Big`), a restart, and the
`Keyword` capture (the cell beside a whole scan of `Keyword`). A control round after every two: the preload, the restart,
the `Big` capture, the restart, and the cell alone for 200 s (`CONTROL_SECS`) past the same 100 s warmup, longer than any
scan arm's seconds past its warmup.

### The copies

`Big`'s and `Keyword`'s side-rounds (`BIG_ONLY=1`, `KEYWORD_ONLY=1`, `AB_SIDES=1`), each a round's preload and its one
capture on a cluster of its own, in `A B B A A B B A`: A with `--scan-copies followers`, B with `--scan-copies leaders`,
one build on both sides.

## The tables

Medians over the rounds, the range beside each in brackets, and M23's rounds again (the admin walk at `b3a4d7ef`, on
the same cluster, cell and hosts) beside them. The whole set is
[report.md](../../../../shoal-spike-scan/results/m25-exit/rounds/report.md), from the slimmed captures in
[shoal-spike-scan/results/m25-exit/rounds](../../../../shoal-spike-scan/results/m25-exit/rounds), with each node's
environment, the host changes and every capture's node threads.

### The cell beside a whole scan

`rw50/b1/scan`, eight rounds:

| Figure | Beside `Big` | `Big`, M23 | Beside `Keyword` | `Keyword`, M23 |
| --- | --- | --- | --- | --- |
| A whole scan, s | 105 [98.1, 111] | 223 [190, 264] | 56.2 [51.2, 65.5] | 116 [97.6, 149] |
| A Zen1 host's 970 EVO, the scan's MiB a second | 3.53 [3.39, 3.90] | 3.20 [2.86, 3.42] | 0.462 [0.387, 0.481] | 0.402 [0.355, 0.464] |
| Its scans' busy ms a second | 33.1 [27.2, 33.9] | 42.8 [38.3, 45.4] | 64.9 [47.4, 69.4] | 68.7 [57.5, 72.7] |
| Europa's Optane, the scan's MiB a second | 6.98 [6.40, 7.22] | 2.20 [1.70, 2.74] | 0.892 [0.746, 0.969] | 0.147 [0.084, 0.238] |
| Read p99 ms, before to during | 3.27 to 3.29 | 5.11 to 5.81 | 3.87 to 3.89 | 7.30 to 7.00 |
| Read, during over before (W7) | 0.985 [0.962, 1.06] | 1.14 [1.10, 1.17] | 1.00 [0.814, 1.06] | 0.96 [0.861, 1.02] |
| Read, during over the mean of before and after | 1.01 [0.880, 1.18] | 1.09 [1.03, 1.13] | 1.01 [0.911, 1.05] | 0.998 [0.927, 1.02] |
| Read a second, during over before | 1.05 [0.934, 1.21] | 1.14 [1.07, 1.17] | 0.978 [0.812, 1.03] | 0.969 [0.913, 1.02] |
| Insert p99 ms, before to during | 34.7 to 32.8 | 40.9 to 42.3 | 32.1 to 33.3 | 41.9 to 42.0 |
| Insert, during over before (W7) | 0.937 [0.886, 1.00] | 1.04 [1.01, 1.07] | 1.04 [0.912, 1.09] | 1.00 [0.967, 1.06] |
| Insert a second, during over before | 0.996 [0.946, 1.01] | 1.02 [0.995, 1.04] | 1.01 [0.971, 1.04] | 1.00 [0.962, 1.03] |
| Inserts a second, before to during | 1,700 to 1,700 | 1,410 to 1,390 | 1,730 to 1,680 | 1,370 to 1,370 |
| The cell's inserts in its longest arm | 536,000 [522,000, 721,000] | 560,000 | 400,000 [397,000, 578,000] | 394,000 |
| The feed's wrap, and a fall inside the measured window | neither, any round | neither | neither, any round | neither |
| Members' peak resident memory over the node's | 0.586 [0.570, 0.625] | 0.655 | 0.511 [0.500, 0.571] | 0.583 |
| Rows handed out | 3,000,000, every round | | the table's distinct rows, every round | |

Rounds one and two ran with the cell at about 2,900 inserts a second and rounds three to eight at about 1,700, the
lab's drives in two states ([found on the way](#what-was-found-on-the-way)). Every judged arm was in one state over all
its windows, and the upper ends of the ranges are those two rounds.

The cell alone, the first arm after each restart (`rw50/b1/none`): read p99 3.65 ms [3.41, 4.54], insert p99 33.4 ms
[21.4, 34.6], 1,710 reads and as many inserts a second [1,660, 2,950]. The rounds again's were 6.40 ms, 40.4 ms and
1,420.

`Keyword`'s rows were held to its table by counting. Its preload is the first 904,716 rows of
`Keyword.jsonl`, and every arm's paced stream inserts the rows after them from the same place, so the table holds the
distinct rows of the preload and of the furthest any arm's stream reached. Those were 947,918 to 950,476 in the eight
rounds, and each round's scan handed out exactly its count. The dataset repeats 2,037 rows in that stretch, 2,038 in
round six's, which reached further.

### The control beside them

The cell alone's p99 a second, cut at each table's scans as the rounds marked them and set beside the scan arms' own
over their scans. The control's ranges are four rounds and the scan arms' eight:

| Figure, during over before | The cell alone, four rounds | Beside the scan, eight rounds | Ranges |
| --- | --- | --- | --- |
| Read p99 a second, over `Big`'s 105 s | 0.985 [0.963, 1.06] | 1.05 [0.934, 1.21] | overlap |
| Insert p99 a second, over `Big`'s | 1.01 [0.971, 1.46] | 0.996 [0.946, 1.01] | overlap |
| Read p99 a second, over `Keyword`'s 56 s | 1.02 [0.987, 1.04] | 0.978 [0.812, 1.03] | overlap |
| Insert p99 a second, over `Keyword`'s | 1.01 [0.979, 1.34] | 1.01 [0.971, 1.04] | overlap |

The control's insert ranges reach 1.46 and 1.34 by control round one. It was run again after the first chain stopped
(below), and its inserts fell 150 s into its arm, inside the measured window, as the drives changed state.

### A scan alone

`scan/Big/none` and `scan/Keyword/none`, each scanned whole back to back in the `Big` capture beside the paced stream:

| Figure | `Big` | `Big`, M23 | `Keyword` | `Keyword`, M23 |
| --- | --- | --- | --- | --- |
| The scan's MiB a second | 52.6 [52.0, 53.2] | 30.0 [26.7, 42.4] | 8.69 [7.67, 8.87] | 4.58 [3.28, 5.17] |
| A Zen1 host's 970 EVO, the scan's MiB a second | 18.8 [18.6, 19.0] | 13.3 [11.9, 14.4] | 2.31 [2.21, 2.37] | 1.44 [1.32, 1.56] |
| Its scans' busy ms a second | 74.7 [73.7, 75.0] | 69.3 [62.2, 74.6] | 72.9 [69.2, 73.4] | |
| Its busy ms a MiB, as the scans learned it | 3.97 [3.95, 3.98] | 5.21 [5.16, 5.22] | 31.7 [29.6, 33.0] | |
| Partitions a device read, the Zen1 hosts | 23.4 [23.2, 23.6] | 9.86 [9.83, 9.88] | | |
| Europa's Optane, the scan's MiB a second | 23.0 [21.7, 24.7] | 8.75 [6.97, 15.1] | 2.94 [2.88, 3.11] | 0.401 [0.263, 0.542] |
| A Zen1 host's node cpu a partition, µs | 50.8 [49.6, 51.3] | 63.9 [60.5, 68.8] | | |
| Europa's node cpu a partition, µs | 12.7 [11.9, 13.4] | 26.2 [16.6, 31.1] | | |

Through client pages the bench counts a row as a partition, so `Keyword`'s figures a partition are left out: its
partitions are 11 to 18 rows. Each Zen1 drive spent its 75 ms share a second on the scan alone, as under the walk, and read
1.4 times as much with it, its reads of `Big` taking 2.4 times the partitions each.

### Who answered the pages

Each member's share of a scan's pages, and the share a leading copy answered (F154's `led`), the rounds' scans beside
the cell and alone:

| | `Big` beside the cell | `Keyword` beside the cell | `Big` alone | `Keyword` alone |
| --- | --- | --- | --- | --- |
| europa | 0.500 [0.455, 0.512] | 0.579 [0.564, 0.593] | 0.381 [0.369, 0.395] | 0.669 [0.662, 0.674] |
| hyperion | 0.252 [0.249, 0.303] | 0.201 [0.189, 0.216] | 0.308 [0.301, 0.315] | 0.166 [0.158, 0.170] |
| titan | 0.246 [0.235, 0.252] | 0.218 [0.192, 0.235] | 0.313 [0.295, 0.316] | 0.166 [0.160, 0.168] |
| A leading copy | 0.102 [0.075, 0.120] | 0.189 [0.159, 0.203] | 0.031 [0.019, 0.055] | 0.244 [0.174, 0.276] |
| Pages a whole scan | 3,022 [3,019, 3,024] | 738 [722, 742] | | |

Over every capture, the controls' included, no member counted a page that waited for a floor, a barrier, a tablet or a
page refused, a floor refused or a copy that was not a voter (F152's figures, `scans.<member>.client`). At `One` a page
takes no barrier, and no answer's boundary ran ahead of the copy asked next.

### The loop's steps

Every scan step past 100 µs on its own cpu, the eight rounds summed by capture, arm and kind, every member together, beside
the rounds again on the same arms:

| Capture and arm | Kind | Past 100 µs | A 10,000 steps | A 100,000 partitions encoded | M23: past, a 10,000, a 100,000 |
| --- | --- | --- | --- | --- | --- |
| `Big`'s: the cell beside the scan | captures | 21 | 3.3 | | 14, 4.2 |
| | encode steps | 219 | 24.2 | 18.7 | 40, 1.7, 16.9 |
| `Big`'s: `Big` alone | captures | 104 | 6.2 | | 62, 9.6 |
| | encode steps | 714 | 29.4 | 20.5 | 87, 1.9, 18.8 |
| `Big`'s: `Keyword` alone | captures | 9 | 0.2 | | 5, 0.3 |
| | encode steps | 1,974 | 18.9 | | 437, 8.9 |
| `Keyword`'s: the cell beside the scan | captures | 2 | 0.6 | | 5, 1.5 |
| | encode steps | 53 | 11.1 | | 65, 7.3 |

Two things raised the counts, neither a page's work:

- **`Keyword` alone's 1,974 are europa's 1,804**, 225 a round where the rounds again counted 31. Europa answered two
  of `Keyword` alone's pages in three, where each member walked its own share before, and its steps of `Keyword`'s
  large resident partitions passed 100 µs in 22.2 of 10,000 against 16.6. Those are
  [Resolved #350](../../appendix/resolved/encode-copy-deadline.md#still-open)'s remaining europa steps. The Zen1
  hosts' passed 21 a round, as they did (23).
- **`Big`'s encode steps pass as often a partition as they did**, 18.7 and 20.5 in 100,000 against 16.9 and 18.8. A
  round's restart leaves four times as much of `Big` resident, 130,902 partitions of the scan beside the cell against
  32,758, as O149's segments, four times as long since 2026-11-09, would leave, and each resident partition is encoded.
  Since F137 a step takes about fifteen of `Big`'s one-row partitions, 15.0 rows at 1.23 µs of cpu a row beside the
  cell. The 189 steps past 100 µs on their own cpu took 10.7 rows at 23.8 µs a row, 22 of them with a page fault, and
  the longest took 1.7 ms of its own cpu for four rows with no fault and no switch. The rounds again's took one row at
  104 µs, the longest 0.5 ms. So a step that passes is one partition's, the light steps Resolved #350 left open, met
  in fifteen times as many steps a 10,000 and four times as many a capture.

Beside the cell a member's encode steps in the `Big` capture passed 9 a round at the median and 27 at most (europa,
round six), where M23's decision read none past six, and its captures three at most. In the `Keyword` capture none
passed more than six of either kind, as in the rounds again. Counted in
10,000 steps on their own cpu, as M24's exit read the clause, every arm is under 30: 15.6 beside `Big`, 6.8 beside
`Keyword`, 19.9 for `Big` alone and 12.8 for `Keyword` alone, captures and encode steps together.

### The copies: `Big`

Medians over four side-rounds a side, the range in brackets, read by `ab-report.py big` from
[copies/big](../../../../shoal-spike-scan/results/m25-exit/copies/big) (every round in its
[report.md](../../../../shoal-spike-scan/results/m25-exit/copies/big/report.md)). The guide is X38's `followers` two days before,
through the admin walk, which carried no rows: never a side.

| Figure | A: followers | B: leaders | Disjoint | Guide: X38's followers, the walk |
| --- | --- | --- | --- | --- |
| Whole scan beside the cell, s | 108 [106, 124] | 104 [102, 109] | no | 28.2 [28.1, 28.4] |
| `Big` alone, partitions a second | 53,600 [52,400, 55,800] | 61,400 [57,600, 62,300] | **yes**, 1.14 | 131,000 |
| `Big` alone, MiB a second | 52.8 [51.7, 55.0] | 60.4 [56.7, 61.4] | **yes** | 130.0 |
| europa's share of the pages, beside the cell | 0.512 [0.503, 0.528] | 0.548 [0.529, 0.582] | **yes** | 0.84 |
| europa's share, `Big` alone | 0.349 [0.347, 0.374] | 0.456 [0.421, 0.482] | **yes** | 0.69 |
| hyperion's and titan's, beside the cell | 0.245 and 0.243 | 0.216 and 0.226 | no | |
| Pages a leading copy answered, beside the cell | 0.104 [0.099, 0.155] | 0.927 [0.864, 0.939] | **yes** | 0.36 |
| Pages a leading copy answered, `Big` alone | 0.029 [0.017, 0.044] | 0.944 [0.898, 0.974] | **yes** | 0.26 |
| The cell's read p99 beside the scan, ms | 3.45 [3.32, 4.16] | 3.48 [3.39, 3.54] | no | 3.17 |
| The cell's insert p99 beside the scan, ms | 33.5 [33.0, 35.3] | 33.3 [33.0, 33.3] | no | 32.0 |
| The cell's inserts a second beside the scan | 1,684 [1,626, 1,692] | 1,691 [1,681, 1,699] | no | 1,727 |
| The cell alone: read p99, ms | 4.53 [3.73, 5.54] | 4.86 [4.78, 4.98] | no | 3.83 |
| The cell alone: insert p99, ms | 34.5 [33.3, 36.0] | 34.9 [34.4, 35.1] | no | 34.0 |
| The paced stream's insert p99 while the scan ran, ms | 29.2 [28.4, 30.7] | 29.2 [29.0, 29.5] | no | 28.4 |
| Zen1 partitions a device read, `Big` alone | 23.4 [23.4, 23.4] | 23.3 [23.0, 23.4] | no | 37.2 |
| Node cpu a 1,000 partitions, `Big` alone, ms | 100 [95.4, 103] | 85.7 [84.6, 91.6] | **yes** | 43.0 |
| Restart to every member up, s | 11.8 [10.8, 13.9] | 14.1 [10.2, 15.7] | no | |

Every scan beside the cell handed out 3,000,000 rows, and over the eight captures one page waited for a floor, 6.4 ms in
round four (A), and none gave one up. The long captures, view-held captures and steps past 100 µs by the wall overlap
between the sides.

Under `followers` every page a leading copy answered was europa's, as at X38: titan and hyperion answered none from a
copy that led. Under `leaders` titan's and hyperion's pages were their leading copies' 0.79 to 1.00 of the time, and
europa's 0.77 to 0.95 beside the cell and 0.95 to 1.00 alone. Europa leads by a weight of two, so its lane under
`leaders` is the tablets it leads, about 0.45 of `Big`, where under `followers` the deal gives it about a third. Alone,
where europa takes little from the others' lanes, that is all the difference: europa answered 0.46 of the pages against
0.35, from its Optane at a quarter of a Zen1 host's cpu a partition, and the scan read 1.14 times as fast at 0.86 times
the cpu a partition. Beside the cell europa took from the others' lanes on both sides, 0.51 and 0.55 of the pages, and
the whole scan's ranges overlap.

### The copies: `Keyword`

Medians over four side-rounds a side, read by `ab-report.py keyword` from
[copies/keyword](../../../../shoal-spike-scan/results/m25-exit/copies/keyword) (its
[report.md](../../../../shoal-spike-scan/results/m25-exit/copies/keyword/report.md)). The guide is X38's `followers` through
the walk, as above. A side-round's table holds its preload and its own capture's paced rows, about 927,000, where a
round's `Keyword` capture came after the `Big` capture's arms had written into it too, so its whole scan here is not
the rounds' 56 s.

| Figure | A: followers | B: leaders | Disjoint | Guide: X38's followers, the walk |
| --- | --- | --- | --- | --- |
| Whole scan beside the cell, s | 41.6 [35.3, 48.0] | 39.5 [26.1, 42.0] | no | 4.95 [4.7, 5.1] |
| Rows a second beside the cell | 22,100 [18,900, 25,800] | 23,200 [21,600, 34,300] | no | |
| europa's share of the pages | 0.622 [0.580, 0.632] | 0.645 [0.628, 0.664] | no | 0.905 |
| hyperion's and titan's | 0.192 and 0.191 | 0.171 and 0.180 | no | |
| Pages a leading copy answered | 0.204 [0.171, 0.221] | 0.858 [0.727, 0.899] | **yes** | 0.36 |
| The cell's read p99 beside the scan, ms | 5.14 [4.23, 5.47] | 4.82 [4.63, 5.26] | no | 3.51 |
| The cell's insert p99 beside the scan, ms | 36.6 [35.1, 38.3] | 35.3 [33.0, 36.3] | no | 33.0 |
| The cell's inserts a second beside the scan | 1,624 [1,574, 1,667] | 1,619 [1,616, 1,668] | no | 1,700 |
| The paced stream's insert p99, median second before, ms | 28.9 [27.5, 29.8] | 29.6 [28.8, 30.3] | no | 29.0 |
| The paced stream's insert p99, median second during, ms | 30.0 [30.0, 31.3] | 29.7 [29.0, 30.5] | no | 29.1 |
| Encode wall a resident partition, µs | 13.0 [11.2, 14.5] | 14.6 [13.5, 17.3] | no | 11.2 |
| Scan steps past 100 µs | 4 [2, 6] | 2.5 [2, 9] | no | |

`Keyword` alone, scanned back to back in each `Big` side-round's capture, read 92,600 rows a second [83,500, 93,000]
under `followers` and 93,300 [92,100, 93,800] under `leaders`, europa answering 0.667 [0.658, 0.675] and 0.680 [0.670,
0.707] of the pages: overlapping. Europa holds `Keyword`'s large partitions resident, and its streams take most of the
table on both sides.

Each scan's rows lay between the table's distinct rows when it was asked and when it was done, 926,044 to 936,334, a
scan seeing the rows written into tablets it had not reached. A side-round's paced stream is its table's only writer
after the preload and runs through the scan, so the count cannot be held exactly as the rounds' was. No member counted a
floor wait, a barrier or a refusal in any `Keyword` side-round.

Under `followers` every page a leading copy answered was europa's again, 0.30 to 0.35 of its own; under `leaders` titan's
and hyperion's were their leading copies' 0.78 to 1.00 of the time and europa's 0.66 to 0.84.

## Predictions against results

| Prediction | Result | Held |
| --- | --- | --- |
| 1. The insert clause holds, 0.97 to 1.08 beside both tables, its range overlapping the control's, no wrap and no fall | 0.937 beside `Big` and 1.04 beside `Keyword`, overlapping the control; no wrap, no fall in a judged window | **Held**, beside `Big` lower than its range |
| 2. The read clause beside `Big` reads as the rounds again did, 1.08 to 1.18, held against the twin; beside `Keyword` 0.90 to 1.03 | 0.985 beside `Big`, held as W7 defines it; 1.00 beside `Keyword` | **Missed beside `Big`, lower**: the climb item 359 named did not come. Held beside `Keyword` |
| 3. A whole scan of `Big` takes 190 to 280 s, about as long as the walk's | 105 s [98.1, 111] | **Missed, faster** than M23's walk, slower than X38's; neither walk carried a row |
| 4. A whole scan of `Keyword` takes 90 to 150 s | 56.2 s [51.2, 65.5] | **Missed, faster**, the same way |
| 5. Europa answers 0.6 to 0.9 of the pages | 0.500 beside `Big`, 0.579 beside `Keyword` | **Missed, lower** |
| 6. A leading copy answers 0.2 to 0.45 of the pages | 0.102 beside `Big`, 0.189 beside `Keyword` | **Missed, lower** |
| 7. No eviction pass by the process's memory; members peak at 0.55 to 0.70 of the node's | none; 0.586 beside `Big` and 0.511 beside `Keyword` | **Held**, beside `Keyword` a little under |
| 8. Steps past 100 µs on their own cpu as the rounds again counted them, 40 to 160 a `Big` capture and 4 to 25 a `Keyword` capture | 372 [319, 439] and 6.5 [4, 10] | **Missed for `Big`**, held for `Keyword` |
| 9. Every scan hands out every row once | every round, both tables | **Held** |
| 10. No barriers; floor waits in the hundreds a scan, under 2% given up | none of either | **Held**, with no floor wait at all |
| 11. The whole scan's time overlaps between the sides, both tables, beside the cell and alone | Beside the cell 108 and 104 s for `Big`, 41.6 and 39.5 s for `Keyword`; `Keyword` alone 92,600 and 93,300 rows a second; `Big` alone 1.14 times as fast under `leaders`, disjoint | **Held beside the cell and for `Keyword` alone. Missed for `Big` alone**: europa leads by a weight of two, so under `leaders` its lane is about 0.45 of `Big` against a third |
| 12. A leading copy's share is disjoint: under `leaders` 0.80 to 1.00 beside the cell, under `followers` 0.25 to 0.45 | `leaders` 0.927 and 0.858, `followers` 0.104 and 0.204, disjoint on both tables | **Held as disjoint**, `leaders` in its band at the median (`Keyword`'s round three at 0.727). **Missed for `followers`, lower**: europa took less of the scan than X38's unpaced walk did, so it reached fewer tablets it leads |
| 13. The cell's read and insert p99 beside the scan overlap between the sides | Overlapping on both tables; `leaders`' insert p99 0.99 and 0.97 times `followers'` | **Held** |
| 14. Europa's share of the pages is as large on both sides, 0.6 to 0.9 | `Big` beside the cell 0.512 and 0.548, disjoint; `Keyword` 0.622 and 0.645, overlapping | **Missed for `Big`**: under the band and larger under `leaders`. Held for `Keyword` |
| 15. On the fix europa takes more of every scan: 0.55 to 0.80 of `Big`'s pages beside the cell, 0.60 to 0.85 of `Keyword`'s | 0.616 of `Big`'s, 0.576 of `Keyword`'s | **Held for `Big`. Missed for `Keyword`**, as paced (0.579): even paced, europa set at most twelve rates an arm on `Keyword`'s small pages beside the cell |
| 16. The whole scan beside the cell is shorter: `Big` 60 to 100 s, `Keyword` 35 to 55 s | 102 s [79.8, 103] and 56.7 s [46.9, 80.3] | **Missed**: as long as paced, the ranges overlapping |
| 17. `Big` alone reads faster, 60 to 110 MiB a second; europa's share alone 0.40 to 0.65 | 60.5 MiB a second, 1.15 times as fast by disjoint ranges; europa 0.536 | **Held**, at the foot of its band |
| 18. No connection of europa's node is paced in any scan arm; titan's and hyperion's pace as before | europa: none in 32 arms; titan and hyperion at 31.25 MB/s as before | **Held** |
| 19. W7 holds as it did: insert 0.95 to 1.08, read 0.93 to 1.08, every range overlapping the paced rounds' and the control's | insert 0.977 and 1.06, read 1.02 and 1.04, every range overlapping both | **Held** |
| 20. Every scan hands out every row once; no floor wait or barrier beyond a handful | every round, both tables; no floor wait, barrier or refusal | **Held** |
| 21. In 10,000 steps the step clause stays under 30 on every arm; counted as M23 did, europa's `Keyword` steps rise with its share | 13.5, 6.7, 19.0 and 13.7; 420 a `Big` capture against 372 | **Held under 30**. Europa's `Keyword` share did not rise. Counted as M23 did, its steps rose with its share of `Big` instead: 37 a round of `Big` alone against 18 |

Of *what would surprise me*: no scan handed out a row twice or missed one, and no page was dropped below its floor.
Retransmissions were not sampled by this harness. A scan through pages took 3.7 times X38's walk of `Big` and 11 times
its walk of `Keyword`, past the 1.3 the predictions would have been surprised by. That surprise was written against a
walk that carries rows, and the walk carries keys alone. Two days and F151 apart, X38's europa read 0.84 of `Big`'s pages
unpaced, at about 90 MiB a second of keys. Here it answered half of them with every row, at 15 MiB a second, its
connections paced as its gigabit's (item 423).

The predictions on the scan's length and spread, 3 to 6, were written from M23's walk and X38's driver, and neither
carried the rows to its client. Under the client's driver, europa's pages paced, europa took half the scan rather than
0.84, and the scan took 105 s where X38's walk took 28. Prediction 8 counted a capture's steps as the node's alone. It
missed the two ways a capture's count follows what is scanned where: how much of `Big` a restart leaves resident, and
which member reads `Keyword`.

## What was found on the way

- **The first control's 330 s wrapped the cell's feed.** The chain's control ran the cell alone 330 s past its warmup, sized
  to the predicted length of a whole scan of `Big` (190 to 280 s). The scans took 98 to 128 s, and the cell inserts faster
  than it did at M23: a million inserts by 370 s of the arm, where M23's rounds again inserted 590,000 in 370 s. The script
  refused the capture by name and the run stopped after rounds one and two. The control was run again at 200 s, past the
  longest scan arm then seen (156 s past its warmup), and the rounds resumed at three (`ROUND_FROM`, `CONTROL_FIRST`, added
  to the script for it). The wrapped control's captures are kept apart in the LAB, outside the record.
- **The cell ran in three states of the lab's drives**, read from each Zen1 drive's writes a second over the cell
  alone. A commit needs one follower, so the cell runs at the faster Zen1 drive's pace.
  - In rounds one and two and the first control round, the cell's inserts fell about 70 s into each arm, inside its
    warmup, from about 3,500 a second to 2,900. [Item 351](../../appendix/resolved/the-cells-fall-is-the-drives.md) has
    a 970 EVO's flush slow after about 75 s of synced writes. Titan's drive wrote about 1,380 times a second after the
    fall and hyperion's about 1,920.
  - After the three minutes between the chains, control round one's `Big` capture ran at 3,400 a second with neither
    drive falling, both writing about 1,930 times a second. That held until 190 s into its fourth arm (01:31). Its
    cell arm, run next, fell 150 s in, inside its measured window.
  - From round three every arm fell about 70 s in to 1,700, both drives writing about 1,400 times a second.

  No judged arm changed state inside its windows. The governors stayed at `performance` and the drives under 50 °C.
  What moves a drive between the states is the drive's own, as item 351's change is.
- **Europa's own pages were paced as its gigabit's** ([item 423](../../appendix/resolved/own-host-scans-unpaced.md)). F147 judges the
  link a connection's answers leave by from its local address. The bench's client reaches europa's node at europa's
  address on its network, so europa's node paced those connections at a quarter of its gigabit: a link rate of 31.25
  MB/s among up to three streaming at once, 251 rates set over one arm's scans of `Big` alone. The kernel carried them
  over loopback, 3,207 MiB of them on `lo` in that arm. Since F151 a cluster's nodes pace, so X38's europa, two days
  before, was not paced. Beside the cell the Zen1 hosts sent about 8 MB/s each, under their own links' 31.25, and their
  drives' share bounds them.
- **The admin walk carries no rows.** A walk's page answers its keys and each partition's live rows
  (`WalkAnswer`, "the keys alone and what each partition holds, not the rows"). The interfaces bear it out: in M23's
  rounds again hyperion sent 91 MiB over an arm in which it walked 2.2 million of `Big`'s rows, about 2.2 GiB. So every
  scan time an exit took before this one is the time a node takes to read its table, and this one's is also the time it
  takes to carry it.
- **Through client pages a capture's scan figures say less than the walk's**: the bench's pages are counted in rows, and
  a page's resident and archived partitions, its hold, its pace and its reads are zero. The node's own figures carry each of
  them a member, which the tables above read.

## What it says for the design

- **A client's scan of a cluster costs the foreground what the walk did, or less.** What M25 adds to a page, its copy
  judged by its group, its floor and its level, runs at its admission and in the client, and the cell's tails moved no
  further beside a scan through pages than beside the walk or alone. At `One`, with copies keeping up, no page waited for
  a floor: Q38's floors cost nothing when nothing is behind.
- **The lanes put a scan where it is cheapest, as far as its pace lets them.** Europa's streams take from the others'
  lanes once their own is done, so it reads half of `Big` and three fifths of `Keyword` from its Optane, each Zen1
  drive staying at its share. Its pages ride loopback, and item 423 paced them as its gigabit's. On the fix europa took
  0.62 of `Big` beside the cell and 0.54 alone, against 0.50 and 0.38, and `Big` alone read 1.15 times as fast. The other
  side of it is that a member reading more of a table takes more of its steps: europa's `Keyword` steps, and on the fix
  its `Big` steps, are Resolved #350's remainders, and a scan's lanes decide where they land.
- **A capture's count of long steps follows what its scan encodes.** The steps that pass are a partition's rare slow
  encode, met at the same rate a partition since M23. A table a restart leaves more resident, as O149's longer segments
  do, passes more of them a capture, and a step of several partitions (F137) passes more of them a 10,000 steps, while
  neither moves the cell.

## For the user to decide

**The step clause.** It misses as M23's rounds again counted it, 372 against 80 a `Big` capture, on the two remainders
[Resolved #350](../../appendix/resolved/encode-copy-deadline.md#still-open) left open, each as often a partition as it
was: europa's `Keyword` steps, now that europa reads two thirds of `Keyword`, and `Big`'s light steps, now that a
restart leaves four times as much of `Big` resident. Beside the cell, in the `Big` capture, a member passed 9 a round at
the median and 27 at most, where M23's decision read none past six. Counted in 10,000 steps on their own cpu, as M24's
exit read the clause, every arm is under 30. Two ways:

- the clause is read as met, its remainders apart, as M23's and M24's were, and M25 is delivered; or
- one of the remainders is M25's, attributed and cut before M25 is delivered.

**[Item 423](../../appendix/resolved/own-host-scans-unpaced.md).** Europa's own pages were paced as its gigabit's, a quarter of a link they
never used. Its fix is small: judge a connection by its peer as well as its local address. It changes what europa does
beside the cell, though. Unpaced, europa takes more of a scan, as X38's walk did, and its shards, which lead most of the
cell's groups, take more of the scan's steps. These rounds measured the scan with europa paced. Three ways:

- fixed in M25, reproduced by a test first, and the rounds run again on the fix before M25 is delivered;
- fixed in M25 and these rounds kept, the record saying europa's share was paced;
- left open after M25.

**The copies' default.** M25's driver reads `followers` first, X38's tie with `voters`. `leaders` read `Big` alone 1.14
times as fast, by disjoint ranges, and cost the cell and the paced stream nothing measurable on either table. Beside
the cell neither table's scan differed. The difference is the lab's lead weight: europa leads by a weight of two, so
`leaders` hands the fastest host about 0.45 of the lanes, where `followers` deals it a third. A cluster whose leads
weigh evenly deals each member a third either way, and a leader's shard also takes its groups' writes. Two ways:

- `followers` stays the default: beside the cell the sides tie, and the gain alone is recorded as the lead weight's;
- `leaders` becomes the default, by the one disjoint range of a scan's speed.

## Decided with the user, 2026-11-16

1. **The step clause is met, its remainders apart**, as M23's and M24's were: counted in 10,000 steps on their own cpu,
   every arm is under 30, and what passes as M23 counted it is the two remainders
   [Resolved #350](../../appendix/resolved/encode-copy-deadline.md#still-open) leaves open, met as often a partition as
   before. They stay there.
2. **Item 423 is fixed in M25, reproduced by a test first, and the rounds are run again on the fix** before M25 is
   delivered. The copies are kept: the fix moved nothing that tells their sides apart. It is
   [Resolved #423](../../appendix/resolved/own-host-scans-unpaced.md), and the rounds again are
   [below](#the-rounds-again-on-item-423s-fix).
3. **`followers` stays the default.** Beside the cell the sides tie, and `Big` alone's gain under `leaders` is the lab's
   lead weight, recorded here.

## The rounds again on item 423's fix

**Run 2026-11-16, 08:45 to 12:48 UTC.** These are the same eight rounds with a control after every two, at
`CONTROL_SECS=200`, as decided with the user. They ran from the exit's worktree, moved to the fix's commit `9432f485` and
built again (`x16-node` sha256 `61df2b23…99dc`, `x16` `0b21da85…96e2`), into a LAB and an OUT of their own. The copies
were kept. Every host was identical to its snapshot after the run. Predictions 15 to 21 were written before it
([predictions.md](../../../../shoal-spike-scan/results/m25-exit/predictions.md#the-rounds-again-on-item-423s-fix)). The
whole set is [rounds-423/report.md](../../../../shoal-spike-scan/results/m25-exit/rounds-423/report.md), from the slimmed
captures beside it.

**The answers.**

- **W7 holds on the fix as it held paced.**
  - The cell's insert p99 was 0.977 [0.906, 0.999] times its window before beside `Big` and 1.06 [1.01, 1.09] beside
    `Keyword`. Its read p99 was 1.02 [0.846, 1.20] and 1.04 [0.936, 1.12]. All four are within `1.10 × before` at the
    median, and every range overlaps the paced rounds' and the control's.
  - No cell's feed wrapped, no arm's inserts fell and no eviction pass ran.
  - Every arm ran with the drives in one state, about 1,700 inserts a second, the controls included.
- **Europa's node paced nothing.** In every one of the 32 scan arms it set no rate and paced no connection (`link_paced`
  0). Titan and hyperion paced as before: a link rate of 31.25 MB/s, at most three connections streaming in `Big` alone
  and two beside the cell.
- **Europa takes more of `Big`, and `Big` alone reads 1.15 times as fast.**
  - Beside the cell europa answered 0.616 of `Big`'s pages, against 0.500 paced.
  - Alone it answered 0.536 against 0.381, reading 42.8 MiB a second from its Optane where it read 23.0.
  - `Big` alone read 60.5 MiB a second against 52.6, by disjoint ranges. Each Zen1 drive read as it did, 18.8 MiB a
    second at its 75 ms share.
  - `Keyword`'s shares did not move, 0.576 beside the cell and 0.673 alone. Its pages are small: even paced, europa set
    at most twelve rates an arm beside the cell.
- **The whole scan beside the cell is as long as it was**: 102 s [79.8, 103] for `Big` against 105 [98.1, 111], and
  56.7 s [46.9, 80.3] for `Keyword` against 56.2.
  - `Big`'s first three rounds took 79.8, 96.6 and 91.1 s, and the other five 101 to 103 s.
  - Europa read 8.82 MiB a second of `Big` beside the cell against 6.98, and each Zen1 drive 2.77 against 3.53, over as
    long a scan.
- **Every scan handed out every row once**: 3,000,000 of `Big` in every round. Every round's `Keyword` scan handed out
  exactly the table's distinct rows, 944,248 to 948,815. No member counted a floor wait, a barrier, a refusal or a copy
  that was not a voter.
- **The step clause reads as it did.** Counted in 10,000 steps on their own cpu, captures and encode steps together:
  - the cell beside `Big` 13.5, against 15.6 paced;
  - beside `Keyword` 6.7, against 6.8;
  - `Big` alone 19.0, against 19.9;
  - `Keyword` alone 13.7, against 12.8.

  Counted as M23 did, a `Big` capture passed 420 [399, 459] against 372 [319, 439], and a `Keyword` capture 7 [4, 9]
  against 6.5. The rise is europa's, following its share of `Big`: its encode steps of `Big` alone passed 37 a round
  against 18. The Zen1 hosts' passed 37 and 40 against 33 and 39.

  Beside the cell, in the `Big` capture, a member's encode steps passed 7 a round at the median and 18 at most (europa,
  round two), against 9 and 27. In the `Keyword` capture no member passed more than seven. These are the remainders
  [Resolved #350](../../appendix/resolved/encode-copy-deadline.md#still-open) leaves open, read apart as decided.

### The cell beside a whole scan, paced and on the fix

`rw50/b1/scan`, eight rounds each:

| Figure | Beside `Big`, paced | On the fix | Beside `Keyword`, paced | On the fix |
| --- | --- | --- | --- | --- |
| A whole scan, s | 105 [98.1, 111] | 102 [79.8, 103] | 56.2 [51.2, 65.5] | 56.7 [46.9, 80.3] |
| Europa's share of the pages | 0.500 [0.455, 0.512] | 0.616 [0.615, 0.623] | 0.579 [0.564, 0.593] | 0.576 [0.528, 0.608] |
| Pages a leading copy answered | 0.102 [0.075, 0.120] | 0.209 [0.167, 0.254] | 0.189 [0.159, 0.203] | 0.172 [0.154, 0.207] |
| Europa's Optane, the scan's MiB a second | 6.98 [6.40, 7.22] | 8.82 [8.78, 9.72] | 0.892 [0.746, 0.969] | 0.747 [0.585, 1.10] |
| A Zen1 host's 970 EVO, the scan's MiB a second | 3.53 [3.39, 3.90] | 2.77 [2.69, 3.07] | 0.462 [0.387, 0.481] | 0.446 [0.324, 0.493] |
| Read p99 ms, before to during | 3.27 to 3.29 | 3.50 to 3.72 | 3.87 to 3.89 | 3.94 to 4.19 |
| Read, during over before (W7) | 0.985 [0.962, 1.06] | 1.02 [0.846, 1.20] | 1.00 [0.814, 1.06] | 1.04 [0.936, 1.12] |
| Read a second, during over before | 1.05 [0.934, 1.21] | 1.05 [0.864, 1.12] | 0.978 [0.812, 1.03] | 1.03 [0.892, 1.24] |
| Insert p99 ms, before to during | 34.7 to 32.8 | 35.4 to 34.3 | 32.1 to 33.3 | 32.8 to 34.8 |
| Insert, during over before (W7) | 0.937 [0.886, 1.00] | 0.977 [0.906, 0.999] | 1.04 [0.912, 1.09] | 1.06 [1.01, 1.09] |
| Insert a second, during over before | 0.996 [0.946, 1.01] | 1.00 [0.976, 1.04] | 1.01 [0.971, 1.04] | 1.01 [0.976, 1.04] |
| Inserts a second, before to during | 1,700 to 1,700 | 1,680 to 1,650 | 1,730 to 1,680 | 1,690 to 1,660 |
| The feed's wrap, and a fall inside the measured window | neither | neither, any round | neither | neither, any round |
| Members' peak resident memory over the node's | 0.586 [0.570, 0.625] | 0.588 [0.577, 0.591] | 0.511 [0.500, 0.571] | 0.514 [0.507, 0.520] |
| Steps past 100 µs on their own cpu, the capture | 372 [319, 439] | 420 [399, 459] | 6.5 [4, 10] | 7 [4, 9] |
| Rows handed out | 3,000,000 | 3,000,000, every round | the distinct rows | the distinct rows, every round |

The cell alone, the first arm after each restart: read p99 4.33 ms [3.73, 5.25], insert p99 34.4 ms [32.9, 35.9], 1,670
reads and as many inserts a second [1,580, 1,700].

The control beside them, the cell alone's p99 a second cut at each table's scans:

| Figure, during over before | The cell alone, four rounds | Beside the scan, eight rounds | Ranges |
| --- | --- | --- | --- |
| Read p99 a second, over `Big`'s 102 s | 0.972 [0.775, 1.13] | 1.05 [0.864, 1.12] | overlap |
| Insert p99 a second, over `Big`'s | 0.997 [0.959, 1.04] | 1.00 [0.976, 1.04] | overlap |
| Read p99 a second, over `Keyword`'s 57 s | 0.998 [0.924, 1.05] | 1.03 [0.892, 1.24] | overlap |
| Insert p99 a second, over `Keyword`'s | 1.00 [0.988, 1.03] | 1.01 [0.976, 1.04] | overlap |

### A scan alone, paced and on the fix

`scan/Big/none` and `scan/Keyword/none` in the `Big` capture, beside the paced stream:

| Figure | `Big`, paced | On the fix | `Keyword`, paced | On the fix |
| --- | --- | --- | --- | --- |
| The scan's MiB a second | 52.6 [52.0, 53.2] | 60.5 [60.2, 61.7] | 8.69 [7.67, 8.87] | 8.82 [7.76, 8.94] |
| Partitions a second (`Keyword`: rows) | 53,400 [52,800, 54,000] | 61,400 [61,100, 62,700] | 90,600 [79,900, 92,400] | 91,900 [81,000, 93,200] |
| Europa's share of the pages | 0.381 [0.369, 0.395] | 0.536 [0.532, 0.540] | 0.669 [0.662, 0.674] | 0.673 [0.663, 0.680] |
| Hyperion's and titan's | 0.308 and 0.313 | 0.232 and 0.232 | 0.166 and 0.166 | 0.165 and 0.163 |
| Pages a leading copy answered | 0.031 [0.019, 0.055] | 0.140 [0.104, 0.177] | 0.244 [0.174, 0.276] | 0.237 [0.220, 0.270] |
| Europa's Optane, the scan's MiB a second | 23.0 [21.7, 24.7] | 42.8 [42.3, 43.5] | 2.94 [2.88, 3.11] | 3.14 [2.89, 3.17] |
| A Zen1 host's 970 EVO, the scan's MiB a second | 18.8 [18.6, 19.0] | 18.8 [18.7, 19.0] | 2.31 [2.21, 2.37] | 2.25 [2.13, 2.37] |
| Its scans' busy ms a second | 74.7 [73.7, 75.0] | 74.9 [74.1, 75.1] | 72.9 [69.2, 73.4] | 73.3 [68.9, 74.0] |
| Europa's node cpu a partition, µs | 12.7 [11.9, 13.4] | 8.71 [8.66, 8.87] | | |
| A Zen1 host's node cpu a partition, µs | 50.8 [49.6, 51.3] | 51.2 [51.0, 51.9] | | |

`Big` alone under `followers` on the fix read 61,400 partitions a second. That is what the copies' `leaders` side read
with europa paced, 61,400 [57,600, 62,300]. Both sides of the copies were paced, so their difference stands as measured.
What it would be on the fix was not run.

## Limitations

- **A client's page reports no held, paced or read time to the bench.** The bench's page figures are the admin walk's:
  through client pages each ~~reads~~ read 0.001, a time of nothing, until
  [Resolved #451](../../appendix/resolved/ordered-pages-recorded-by-tablet.md), since which a capture records none for them; the page's own time on
  its node is read from the node's scan figures, which every capture keeps a member.
- **The bench's `taken` a member is 0 through pages**: what a member's streams took from the others' lanes is not counted.
  The page's answering member is (`member`, `led`), and the shares above are read from those.
- **The bench counts a row as a partition through pages**, and a page's resident and archived partitions as none, so
  `Keyword`'s figures a partition are left out and `Big`'s resident partitions are read from the nodes' figures.
- **The first rounds ran in two states of the drives**, two rounds at about 2,900 inserts a second and six at 1,700, in
  one median. Each round is judged by its own windows, which were each in one state. The rounds again ran in one, about
  1,700.
- **Europa's share was paced in the first rounds and in the copies**, as its gigabit's, by item 423. In the copies it was
  paced the same on both sides. The rounds again ran on the fix; the copies did not run again, so `Big` alone's 1.14
  under `leaders` is a paced europa's.
- **What bounds a whole scan beside the cell was not measured apart.** On the fix europa took more of `Big` and each
  Zen1 drive read less, over as long a scan. Before the fix europa sent about 7 MiB a second of `Big` beside the cell,
  under a link rate of 31.25 MB/s shared by the two connections it paced.
- **No link counters**: this harness samples no TCP counters, so the retransmissions beside a scan were not read.
- **One build for both programs**, znver1, and one cluster: three nodes of three hosts at a factor of three.

## Related

- [M25](milestones.md#m25-scans-across-a-cluster) and its plan, [Finishing M25](whats-left-todo.md#finishing-m25)
- [M23's exit](m23-exit.md), whose rounds again these are, and [M24's exit](m24-exit.md)
- [X38: which copies a scan reads, two ways](copies-two-ways.md)
- [F152: a cluster node's scan page](../../features/cluster-scan-pages.md),
  [F153: a client's scan of a cluster](../../features/cluster-scan-driver.md),
  [F154: the bench scans through client pages](../../features/bench-client-scans.md)
- [Resolved #350](../../appendix/resolved/encode-copy-deadline.md), whose remainders the step clause reads apart
- [W7's budget](isolation.md#the-budget)
