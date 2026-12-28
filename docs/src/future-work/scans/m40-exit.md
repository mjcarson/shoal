# M40's exit on the lab

**Run 2026-12-27.** This is the record of [M40](milestones.md#m40-latency-levels-a-request-names)'s exit: the latency
levels as built ([F173](../../features/latency-levels-on-the-wire.md) to
[F181](../../features/latency-levels-latency-ring.md), reviewed at `m40-review`) judged on
[W43's four lab rows](latency-levels.md#acceptance-tests). The cell's rows ran on M23's side cluster, the Critical row in
process on europa, and the rebuild's and scrub's on the tmdb schema's side cluster, every one on the exit's build. The
predictions were written and committed before the counted runs
([exit-predictions.md](../../../../shoal-spike-scan/results/m40/exit-predictions.md)). Its addendum was written after
the quick passes and before the counted rounds.

**The answers.**

- **Row 1 is met.** At the exit's defaults the reference cell's read p99 during a whole scan of `Big` at Bulk was
  1.02 [1.00, 1.07] of before, and its insert p99 1.06 [1.05, 1.07], both inside W7's budget, over four rounds.
- **Row 2 is met both ways.** `Big` alone at the defaults read 960,700 partitions a second, 0.998 of the device's
  pace lifted and 0.829 of every Bulk limit lifted. europa's Optane answered 94% of its pages at the defaults, its gate
  open for 0.999 of its takes. Each Zen1 member read 35 MiB a second against 131 with every limit lifted: a quarter of
  its 1 GbE link, by [F177](../../features/latency-levels-at-a-link.md)'s design, not the device's gate.
- **Row 3 is unmet, as predicted.** A Critical get's p99 beside Standard gets at saturation was 631 µs [631, 642]
  against 250 alone, where its budget is 350. It is 0.609 of the same get at no level
  ([O253](../../appendix/optimizations.md#o253-a-critical-request-waits-for-the-busy-queues-poll-at-each-wake)).
- **Row 4 is met.** At saturation, 16 in flight, a failed device's moves settled in 126 s [122, 129] and a deep scrub
  of `fast` ended in 85.1 s [80.1, 90.1], against 75.6 and 68.1 s at 2 in flight. Each did the same Bulk I/Os at
  both loads. The scrub cost the gets beside it nothing measurable; a failed device cost them half their rate and four
  times their p99 at 2 in flight, ~~its cause not isolated~~ its cause isolated before delivery as the rebuild's own I/O at
its unpaced rate ([item 549](../../appendix/known-issues.md#549-a-failed-devices-rebuild-beside-light-gets-halves-their-rate-and-raises-their-p99-four-times),
[below](#item-549s-cause-isolated)).
- **The device's pace bought nothing W7 measures here.** With it lifted and the link's quarter kept (side C), the cell
  held to 1.02 and 1.04 and the whole scan beside it took 3.5 s, against 24.8 s at the defaults
  ([O255](../../appendix/optimizations.md#o255-a-shut-gates-pace-holds-a-whole-scan-beside-the-cell-to-a-seventh-of-its-rate-for-no-measured-gain)).
  What A broke was the link's quarter: the cell's read p99 1.37 of before.
- **Two items were found.** A scrub asked of a pool with nothing placed ~~is~~ was never called served
  ([item 548](../../appendix/resolved/empty-pool-scrub-served.md), fixed on 2026-12-28 before the merge),
  and alone a Critical get's p99 is now 1.18 of the same get at no level
  ([O254](../../appendix/optimizations.md#o254-alone-a-critical-gets-p99-is-a-fifth-above-the-same-get-at-no-level)).

## The question

M40 is not delivered until the levels are shown to keep W7's budget beside a Bulk scan, and to let one read at the
device's and the link's rate where nothing competes. Its rows ([W43](latency-levels.md#acceptance-tests)):

1. The reference cell within W7's budget beside a whole scan at Bulk, on every lab host.
2. A whole scan alone at Bulk reads at least three quarters of its rate with no pace.
3. A Critical get's p99 beside Standard gets at saturation within its p99 alone.
4. A rebuild and a scrub finish under Standard load at saturation, their floor held.

## How it was judged

**W7's budget** ([the budget](isolation.md#the-budget)), as X43 read it: a p99 beside the load within
`max(1.10 × alone, alone + 0.1 ms)` of the same arm's p99 before the load, at the median over rounds. A difference
between sides is a result only where their rounds are disjoint.

- **Row 1**: the cell's read and insert p99 over a whole scan of `Big`'s own seconds against the window before it,
  at side B, the defaults. The cell's reads and inserts reach every member, so one cell judges every host.
- **Row 2**: `Big` alone, partitions a second, side B over a side with Bulk's pace lifted. Decided with the user after
  the quick pass found the link's quarter binding on the Zen1 members, it is judged both ways: against C, the device's
  pace lifted and the link's quarter kept, as X43 read it, and against A, every Bulk limit lifted.
- **Row 3**: `levels_timing`'s Critical gets at 200 a second beside Standard gets at saturation against the same gets
  alone, by the budget, at the median over runs. Decided with the user before the runs: run now, the miss recorded as
  measured and O253 put to the user after, as M27's exit did.
- **Row 4**: each event of a `get100` arm at saturation finishes within its 1,200 s timeout, on every round. F180's
  figures show the floor: Bulk's device reads and its gate's takes over the event's window on each member.

## What was run

### The build and the hosts

- **The build**: the worktree `target/lab/m40-exit/wt-m23` at `2384ebc4`, the harness commit on the product at
  `4a52dd19` (`m40-review`), built with znver1 and one codegen unit. `x16-node` sha256 `da6d729c…72ed47de`, `x16`
  `58745bec…7bf603143`; `tmdb-dataset-node` `d226d93b…8ee10bc`, `tmdb-dataset-loader` `15b4ea59…11785f3f2`.
- **The cell's rows**: M23's side cluster `m23` on the lab's three hosts, X16's schema (the cell, `Big` and
  `Keyword`), a factor of three, 6 GiB a node. europa (Ryzen 9 7945HX) runs six shards on its Optane and leads by a
  weight of two; titan and hyperion (Ryzen Embedded V1756B, Zen1) run five each on their 970 EVOs at `/xfs/shoal-m23`.
  europa's link is 2.5 GbE and the Zen1 hosts' 1 GbE. The script is
  [m23-lab.sh](../../../../shoal-spike-scan/results/m23-lab.sh) in `BIGCELL_ONLY` with `PACED_RATE=0`, as X43's leg 4
  ran it, a side's `levels.bulk` written into its inventory.
- **The Critical row**: `levels_timing` (`shoal/tests/levels.rs`, ignored) on europa as F174 and F181 ran it: one
  shard on cpu 8, the client on cpus 12 to 14, storage on the Optane, the governor at performance and the tmdb node held
  by a trap.
- **Row 4**: the same script in `DRIVERS_ONLY`, the bench's copy of `tmdb_cluster.yaml` on the three hosts, two SSD
  pool devices a host, its roots moved, with `bulk` left out (`DRIVERS_NO_BULK=1`, [item 548](../../appendix/resolved/empty-pool-scrub-served.md), fixed since). The corpus is
  [exit-objects](../../../../shoal-spike-scan/results/m40/exit-objects/Posters.yaml): 8,192 objects of 1 MiB, 8 GiB a host
  at three copies against a 1 GiB object cache, so every get reads a device.
- **The hosts**: each lab run held the tmdb node on all three hosts, the maintenance timers and the governors, and put
  them back on every way out. Every host was identical to its snapshot after each run, and the tmdb cluster held its
  three copies with no plan beside the three it already had (items 508 and 510).

### The runs

| Run, 2026-12-27 (UTC) | What | Records |
| --- | --- | --- |
| Row 3, 06:21 to 06:35 | `levels_timing`, control and Critical, A B B A, every load | [exit-critical.jsonl](../../../../../shoal-benchmarks/shoal-spike-scan/results/m40/exit-critical.jsonl), [its report](../../../../shoal-spike-scan/results/m40/exit-critical-report.md) |
| The cell's quick pass, 06:35 to 06:45 | `Big` at a tenth, one round of B and one of C, C with `link_share: null` as well | [quick-cell](../../../../../shoal-benchmarks/shoal-spike-scan/results/m40-exit/quick-cell) |
| Row 4's probe and quick passes, 06:50 to 07:50 | `get100` at 16, 64 and 256; the events at 16; the scrub at 2; the scrub at 16 without `bulk` | [quick-drivers](../../../../../shoal-benchmarks/shoal-spike-scan/results/m40-exit/quick-drivers) |
| The cell's rounds, 07:51 to 12:36 | twelve side-rounds, `A C B B C A A C B B C A` | [m23](../../../../../shoal-benchmarks/shoal-spike-scan/results/m40-exit/m23); [A](../../../../shoal-spike-scan/results/m40/exit-w7-A.md), [B](../../../../shoal-spike-scan/results/m40/exit-w7-B.md), [C](../../../../shoal-spike-scan/results/m40/exit-w7-C.md), [B against C](../../../../shoal-spike-scan/results/m40/exit-big-BC.md), [B against A](../../../../shoal-spike-scan/results/m40/exit-big-BA.md), [the gate](../../../../shoal-spike-scan/results/m40/exit-gate.md) |
| Row 4's rounds, 12:37 to 13:24 | two rounds of `get100` at 2 and 16 in flight, beside no event, a failed device and a deep scrub | [m23](../../../../../shoal-benchmarks/shoal-spike-scan/results/m40-exit/m23); [the drivers](../../../../shoal-spike-scan/results/m40/exit-drivers.md) |

| Side | The nodes' `levels.bulk` |
| --- | --- |
| A | Every Bulk limit lifted: `device_time: 1s`, `link_share: null`, a disk's ceiling and trickle 64 GiB |
| B | The exit's defaults: a 5 ms hold, depth 16, 75 ms of a device's time a second, a quarter of each link |
| C | The device's pace lifted, the link's quarter kept: `device_time: 1s`, a disk's ceiling and trickle 64 GiB |

## Rows 1 and 2: the side cluster

### The cell beside a whole scan of `Big`

Medians and ranges over each side's four rounds; the window before is the cell's own seconds before the scan began.

| Figure | A | B | C |
| --- | --- | --- | --- |
| The cell's read p99, before, ms | 2.94 [2.91, 3.02] | 3.00 [2.98, 3.02] | 3.02 [2.92, 3.13] |
| Its read p99 during the scan, ms | 4.04 [3.98, 4.29] | 3.07 [3.02, 3.19] | 3.08 [3.05, 3.15] |
| During over before | 1.37 [1.34, 1.46] | **1.02 [1.00, 1.07]** | 1.02 [0.987, 1.05] |
| Its insert p99 during over before | 1.25 [1.15, 1.36] | **1.06 [1.05, 1.07]** | 1.04 [1.04, 1.05] |
| W7's budget held | no | **yes** | yes |
| The whole scan beside the cell, s | 2.9 [2.9, 3.1] | 24.8 [24.3, 25.2] | 3.5 [3.4, 3.6] |
| The cell's inserts a second beside it | 1,463 [1,416, 1,486] | 1,671 [1,668, 1,677] | 1,658 [1,620, 1,674] |

B and C are not disjoint on any of the cell's figures. A is disjoint from B on each, worse. The cell's feed never
wrapped inside an arm and its inserts never fell, on any side.

**Bulk's gate beside the cell** ([exit-gate.md](../../../../shoal-spike-scan/results/m40/exit-gate.md), F180's
`gate_open` and `gate_shut` over the arm): at B it was shut for 0.997 of europa's Bulk takes, 10,550 of 10,580. On the
Zen1 members it was shut for a median 0.67 of hyperion's and 1.00 of titan's, each member's range from all shut to about
half open across the rounds. At C and A a shut gate paces Bulk at a second of device time a second, which is no pace.

### `Big` alone

| Figure | A | B | C |
| --- | --- | --- | --- |
| Partitions a second | 1,159,000 [1,156,000, 1,164,000] | 960,700 [958,300, 966,600] | 963,100 [954,000, 970,100] |
| B over the side | 0.829 | 1 | 0.998 |
| europa's paced MiB/s while reading | 1,092 [1,090, 1,100] | 1,043 [1,041, 1,050] | 1,047 [1,040, 1,053] |
| hyperion's, titan's | 131.3, 131.4 | 35.3, 35.5 | 35.7, 35.5 |
| The gate open, of europa's Bulk takes | 1.000 | 0.999 [0.998, 1.000] | 1.000 |
| Of each Zen1 member's | 1.000 | 0.994 [0.991, 1.000] | 0.999 |
| `Keyword` alone, partitions a second | 1,939,000 | 1,854,000 [1,807,000, 1,862,000] | 1,896,000 |

**Row 2 is met against C**: B and C are not disjoint, 0.998, and the gate stayed open for every member's takes but a
few, so the device's pace does not hold a scan back where nothing competes. **It is met against A too**, at 0.829, but
not because each host reads at three quarters. europa's Optane answered 0.936 [0.933, 0.938] of `Big`'s pages at B
and 0.811 at A, reading at 0.96 of A's rate: a tablet's pages go to a copy whose lane is free, so the Zen1 members'
quarter moves pages to europa more than it slows the scan. Each Zen1 member reads at 0.27 of A's, 35 MiB a second against 131, a quarter of a 1 GbE link: F177 keeps
F147's share for Bulk's answers on every link always. The quick pass, at a tenth of `Big`, read 0.58 of the same side.
Its scan was short enough that the Zen1 members' share of it decided its rate.

## Row 3: a Critical get beside Standard saturation

[The report](../../../../shoal-spike-scan/results/m40/exit-critical-report.md), four runs, medians and ranges, µs:

| Load | The control's p99 | Critical's p99 | Critical over the control, paired by run |
| --- | --- | --- | --- |
| Alone | 213 [209, 228] | 250 [246, 278] | 1.18 [1.09, 1.32], disjoint |
| Beside Standard gets at saturation | 1,044 [1,016, 1,075] | **631 [631, 642]** | 0.609 [0.588, 0.621], disjoint |
| Beside a Bulk scan's pages | 912 [837, 960] | 789 [788, 824] | 0.884 [0.820, 0.946], disjoint |
| Beside both | 1,397 [1,269, 1,455] | 860 [846, 886] | 0.627 [0.581, 0.672], disjoint |

**Unmet**: the budget on 250 µs alone is 350 µs, and beside Standard a Critical get's p99 was 631. Its p50 was 398 µs
against 214 alone. Standard's rate beside the Critical gets was 0.973 [0.934, 1.01] of the control's. F181's runs found
619 µs beside Standard and 248 alone, so the exit's build reads as F181's beside the load: the two waits O253 names, its
frame's arrival and its queue's turn, are left. Alone, Critical is now a fifth above the control, where F174's and
F181's runs found them level (O254).

## Row 4: a rebuild and a scrub at saturation

The bench's copy of `tmdb_cluster.yaml`, `fast` alone ([item 548](../../appendix/resolved/empty-pool-scrub-served.md), fixed since),
on the exit's build: `get100` of the 8,192 1 MiB objects of
[exit-objects](../../../../shoal-spike-scan/results/m40/exit-objects/Posters.yaml), at 2 in flight and at 16. 16 is
saturation by the probe: 487 gets a second at 16, 504 at 64 and 506 at 256. Each event was asked 34.8 s into its
arm, on a cluster of its own, over two rounds. Its duration runs from its asking to its done. The gets' rate and p99
before and during it are the bench's. F180's figures are each member's over the event's window and four seconds
more, a level's device I/Os being every read, write and sync it put on the member's devices
([the report](../../../../shoal-spike-scan/results/m40/exit-drivers.md)).

| Figure | At 2 in flight | At 16, saturation |
| --- | --- | --- |
| A failed device: its moves settled after, s | 75.6 [75.1, 76.1] | **126 [122, 129]** |
| Gets a second before, during | 242, 130 | 413, 355 |
| Get p99 ms before, during | 21.3, 86.9 [76.5, 97.3] | 159, 224 [185, 263] |
| A deep scrub of `fast`: ended after, s | 68.1 [68.1, 68.1] | **85.1 [80.1, 90.1]** |
| Gets a second before, during | 223, 217 | 385, 385 |
| Get p99 ms before, during | 21.3, 23.4 | 161, 161 |
| No event: gets a second, get p99 ms | 243, 21.2 | 401, 182 [161, 203] |

| Event, in flight | europa: Bulk I/Os, its gate shut | titan | hyperion |
| --- | --- | --- | --- |
| A failed device, 2 | 11,000, 0.84 | 8,220, 0.016 | 3,230, 0.57 |
| A failed device, 16 | 11,000, 0.94 | 8,180, 0.027 | 3,400, 0.73 |
| A deep scrub, 2 | 12,200, 0.72 | 12,200, 0.11 | 12,300, 0.10 |
| A deep scrub, 16 | 12,200, 0.79 | 12,300, 0.12 | 12,300, 0.14 |

**Met**: both events ended in every round at saturation, far inside their 1,200 s. Each did the same Bulk I/Os at 16
as at 2 on every member. Its floor carried it where the gate was shut, as europa's was for 0.94 of its takes during
the failure; on titan, whose gate stayed open for nearly all of them, the open gate did. Saturation lengthened the
failure's moves 1.67 times and the scrub 1.25 times.

**What it cost the gets.** The scrub cost them nothing measurable at either load. A failed device cost them half
their rate and four times their p99 at 2 in flight, and 0.86 of their rate and 1.41 times their p99 at 16. Both are
disjoint, and the second is past W7's budget, which the predictions named a defect to file:
[item 549](../../appendix/known-issues.md#549-a-failed-devices-rebuild-beside-light-gets-halves-their-rate-and-raises-their-p99-four-times). The gets fell the second the device failed (267 a second to 109 within 4 s at 2 in flight), and
the bench's window ends before the moves settle. So the cause is not isolated: either the rebuild's I/Os at titan's
open gate, writes and syncs among them, or the failed device's own gets. [M23's exit](m23-exit.md#the-drivers-1)
measured a failure before M40 under `rw50` at 2 in flight, a different workload: its get p99 was 32.5 ms during
against 29.0 with no event.

## The predictions, judged

| Prediction | Result | Held |
| --- | --- | --- |
| 1. B: the cell's read p99 during over before, 1.00 to 1.10 | 1.02 [1.00, 1.07] | Yes |
| 2. B: its insert p99 during over before, 1.04, within the budget | 1.06 [1.05, 1.07] | Yes |
| 3. C: its read p99 during over before about 1.2, past the budget | 1.02 [0.987, 1.05], within it | **No** |
| 4. B: the whole scan beside the cell 20 to 30 s | 24.8 s [24.3, 25.2] | Yes |
| 5. B: `Big` alone over C's 0.95 or more | 0.998 | Yes |
| 6. B: the gate open for 0.98 of `Big` alone's takes (0.90 in the addendum) | 0.999 on europa, 0.994 on each Zen1 member | Yes |
| 7. B: the gate shut beside the cell for 0.85 of europa's takes and 0.6 of the Zen1 members' | 0.997; 0.67 and 1.00 at the medians | Yes |
| 8. A Critical get's p99 beside Standard 600 to 650 µs, unmet | 631 µs | Yes |
| 9. Its p99 alone 240 to 260 µs | 250 µs | Yes |
| 10. Standard's rate beside it 0.96 to 1.00 of the control's | 0.973 | Yes |
| 11. A device failed at 16 settles in 100 to 200 s (60 to 300 before the quick pass) | 126 s [122, 129] | Yes |
| 12. A deep scrub of `fast` at 16 ends in 60 to 180 s | 85.1 s [80.1, 90.1] | Yes |
| 13. Bulk at 16 during the scrub shut for most of europa's takes, open for most of the Zen1 members' (before the quick pass: shut more than open everywhere) | Shut 0.79 on europa; open 0.88 on titan and 0.86 on hyperion | Yes (its first form no) |
| 14. The gets at 16 during each event 0.5 to 0.9 of the no-event arm's | 0.885 beside the failure, 0.960 beside the scrub | **No**, for the scrub |
| 15. Each event's duration at 16 over its duration at 2, 2 to 8 times | 1.67 for the failure, 1.25 for the scrub | **No** |
| 16. (addendum) B: `Big` alone over A's 0.55 to 0.65, unmet | 0.829, met | **No** |
| 17. (addendum) A: the cell's read p99 during over before 2 to 4 | 1.37 [1.34, 1.46] | **No** |

**Prediction 3** took X43's C as its guide, where the cell's read p99 rose 1.22 beside a whole scan of 3.89 s. Here the
same scan of 3.5 s left it at 1.02. X43 ran on a lab branch before F174 put the levels into a shard's task queues, so
the likeliest difference is that a shard now runs the cell's Standard requests ahead of Bulk's steps; it was not
isolated. **Prediction 16** missed because the quick pass ran `Big` at a tenth,
which the Zen1 members' quarter decided; the whole of `Big` is mostly europa's. **Prediction 17** guessed the link's
cost to the cell at two to four times. It was 1.37. **Predictions 14 and 15** took the quick pass's failure, whose gets
fell to 0.92 of before, and the floor's pace for their guides. The counted scrub cost the gets nothing, and saturation
lengthened neither event much, since every Bulk I/O it needed was done at 16 as at 2.

## What was found on the way

- **[Item 548](../../appendix/resolved/empty-pool-scrub-served.md):
  a scrub asked of a pool with nothing placed ~~is~~ was never called served.** The bench's deep scrub asks every pool, and the
  tmdb schema's `bulk` has no bucket bound to it. The first quick pass's scrub ran out its 1,200 s, though every one of
  `fast`'s 90 groups had finished its deep pass within about 100 s. M23's exit's deep scrub, which it read as four
  thousand groups outlasting 600 s, ran on a cluster with the same `bulk`. Row 4 ran with `bulk` left out. Fixed on 2026-12-28
  before the merge: a pool with nothing placed is served at once ([Resolved #548](../../appendix/resolved/empty-pool-scrub-served.md)).
- **[Item 549](../../appendix/known-issues.md#549-a-failed-devices-rebuild-beside-light-gets-halves-their-rate-and-raises-their-p99-four-times): a failed device's rebuild beside light gets halves their rate and raises their p99 four
  times**, and 1.41 times at saturation, past W7's budget. A scrub of the same pool costs them nothing. Its cause, the
  rebuild's I/Os at an open gate or the failed device's own gets, ~~is not isolated~~ was isolated before delivery: the
  rebuild's own I/O ([below](#item-549s-cause-isolated)).
- **[O254](../../appendix/optimizations.md#o254-alone-a-critical-gets-p99-is-a-fifth-above-the-same-get-at-no-level):
  alone, a Critical get's p99 is a fifth above the same get at no level**, since `m40-review`, its cause not placed.
- **[O255](../../appendix/optimizations.md#o255-a-shut-gates-pace-holds-a-whole-scan-beside-the-cell-to-a-seventh-of-its-rate-for-no-measured-gain):
  a shut gate's pace holds a whole scan beside the cell to a seventh of its rate, for no gain W7 measured** on these
  solid state devices.

## What it says for the design

- **The levels in a shard and at a link keep W7's budget; the device's pace was not needed for it here.** Side C lifted
  the device's pace, kept the link's quarter, and held the cell as B did while its scan ran seven times faster. Side A
  lifted the link's quarter too and broke the budget: the Zen1 members' answers filled their 1 GbE links, which the
  cell's reads cross. Whether a solid state device's shut pace earns its cost elsewhere, beside heavier writes or on a
  970 EVO past its change of flush, is O255's to measure.
- **A Bulk scan alone runs at its device's rate, and at a quarter of a link.** The gate opens where nothing competes, as
  F175 meant. The link's quarter is always taken, so on a cluster whose scans cross 1 GbE links a whole scan alone is
  held to a quarter of what its links carry. Row 2 reads met on the whole scan because europa carries most of it.
- **A Critical get is still about 400 µs from its budget beside saturation.** O253's two changes are what is left.
- **Bulk's background work finishes under saturation.** A rebuild and a scrub did all their I/Os at 16 in flight as
  at 2, at the floor where the gate was shut and unpaced where it was open, lengthened by a quarter to two thirds. What
  an open gate costs a sparse Standard load beside a rebuild is item 549's to settle.

## Item 549's cause, isolated

Decided with the user (below): isolated before M40 is delivered, its fix after (`i549-cause`). The drivers' failure
arm, `get100` of 1 MiB objects at 2 in flight, on the exit's build as three sides, four rounds, 2026-12-27 21:48 to
23:30, the predictions and their addendum first
([predictions](../../../shoal-spike-scan/results/m40/i549-predictions.md),
[the report](../../../shoal-spike-scan/results/m40/i549-drivers.md)). Medians over the rounds and their ranges:

| Side | Gets during over before | Get p99 during over before | titan's Bulk gate shut | The moves settled after |
| --- | --- | --- | --- | --- |
| base, the defaults | 0.573 [0.515, 0.594] | 2.79 [2.59, 3.01] | 0.014 | 91.1 s [91.1, 101] |
| shut, `levels.bulk.hold: 1s` | **0.832** [0.821, 0.867] | **1.50** [1.33, 1.54] | 1.00 | unfinished at 400 s |
| ceiling, `recovery_ceiling: 16MiB` | **0.803** [0.790, 0.821] | **1.57** [1.45, 1.64] | 0.11 | 302 s [298, 309] |

**The cause is the rebuild's own I/O at its unpaced rate.** Shut and ceiling are each disjoint from base on both
figures and not from each other: holding the rebuild to its floor, or its bytes to 16 MiB a second with titan's gate
open, buys back most of the cost, which the failed device's own gets would not. A failed device's copies move by host,
so titan's are rewritten to its other pool device, `/xfs2`, whose gate is its own volume's (a device is its filesystem's
`major:minor`) though it shares titan's one 970 EVO with the tables and the other volume. It took too few Standard I/Os
to shut, and was open for 0.986 of the rebuild's takes at the defaults. What is left beside a slowed rebuild, 0.80 to
0.83 of the rate and 1.5 times the p99, is still past W7's budget, the failed device's own gets and the slowed rebuild
not told apart in it. A floor alone is too slow: shut, the moves were about a third done at 400 s.

The quick passes found the predicted hold side, `hold: 50ms`, leaving titan's gate open for 0.977 of its takes, and
`depth: 4` moving nothing (titan's Bulk I/Os are writes), so both were dropped and shut and ceiling put in before the
counted rounds. Every counted prediction of the addendum held; of the first predictions, base's p99 at 3 to 5 times
missed at 2.79, and the hold and depth sides' missed in the quick passes. The fix is item 549's, after delivery: a gate
kept by the drive under a volume, a lower solid state recovery ceiling, or O252's learned hold, each measured on this
harness. **The first, measured** (2026-12-28, [Resolved #549](../../appendix/resolved/device-gate-by-drive.md),
[the report](../../../shoal-spike-scan/results/m40/i549-fix-drivers.md)): the drive's gate moved nothing measurable, the
gets at 0.575 of their rate and 3.94 times their p99 at 2 in flight against 0.579 and 3.53, every pair overlapping.
Titan's drive carries almost none of the gets' reads, so its gate being its volume's was not what cost them; where they
wait is still item 549's (`i549-rest`).

## Decided with the user, 2026-12-27

~~These are put to the user, as M27's misses were~~ These were put to the user, as M27's misses were, and decided the
same day:

- **Row 3, unmet: M40 is delivered with the row recorded as measured.**
  [O253](../../appendix/optimizations.md#o253-a-critical-request-waits-for-the-busy-queues-poll-at-each-wake)'s two
  changes in glommio's fork, and
  [O254](../../appendix/optimizations.md#o254-alone-a-critical-gets-p99-is-a-fifth-above-the-same-get-at-no-level)'s
  bisect, stay optional, each to be taken as work of its own with its own A/B. The other choices were to take O253
  before delivery, or O253 and O254.
- **Row 2 against A: the link's quarter is kept**, and a gate that opens a link to a Bulk scan alone is filed as
  [X46](spikes.md#x46-a-links-gate-for-a-bulk-scan-alone-priced), after M40. X43 measured a link's gate worse beside
  Standard where two members answered one client; what one would buy a scan alone, and cost once a Standard connection
  starts, is unmeasured.
- **O255: measured after delivery**, beside heavier writes and on the 970 EVOs past their change of flush, the
  solid state shut pace's default kept meanwhile.
- **Item 548: ~~after delivery~~ fixed before the merge** (2026-12-28, [Resolved #548](../../appendix/resolved/empty-pool-scrub-served.md)). It touches only the
  admin's follow, not a node.
- **Item 549: its cause isolated before delivery**, its fix after ([above](#item-549s-cause-isolated)). Once it was
  isolated as the rebuild's own I/O at its unpaced rate, the user chose on 2026-12-28 to deliver M40 with it filed, its
  fix candidates each to be measured on the same harness, rather than fix it first.
- **Predictions 3, 14, 15, 16 and 17**: recorded as missed, with their reasons above.

## Limitations

- **One cluster for the cell's rows**, whose `Big` lives mostly on europa's Optane. A cluster whose scans are read
  from 970 EVOs over 1 GbE would read row 2 against A as unmet.
- **Row 3 is in process**, one shard on europa, not a cluster. Its Standard saturation is one client's.
- **Row 4 ran without `bulk`**, so the disks' rebuild and scrub were not measured. Each event ran two rounds, so a range is two figures. The gets' window ends at 90 s, before
  a failed device's moves settle, so how the gets recover after them is not measured.
- **The quick passes' figures are single rounds**, quoted as guides only.

## Related

[M40](milestones.md#m40-latency-levels-a-request-names), [W43](latency-levels.md),
[X43](latency-levels-priced.md#leg-4-the-whole-the-reference-cell-beside-a-whole-scan-of-big),
[W7](isolation.md#the-budget), [F173](../../features/latency-levels-on-the-wire.md) to
[F181](../../features/latency-levels-latency-ring.md), [M23's exit](m23-exit.md), [M27's exit](m27-exit.md).
