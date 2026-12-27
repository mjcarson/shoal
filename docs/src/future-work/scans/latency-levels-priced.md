# X43. Latency levels, priced

**Reported** (run 2026-12-24 and 25). Four legs on the lab, against
[the predictions](../../../../shoal-spike-scan/results/x43/predictions.md) written before any of them.

**The verdict.**
- **The latency ring stays.** Beside Standard gets at saturation, a Critical get whose read went to glommio's latency
  ring answered 318 µs sooner at its p99 than one on the main ring, 806 µs against 1,125, paired by run and disjoint.
  The clause would have dropped it under 20 µs, so `m40-latency-ring` is built ([F181](../../features/latency-levels-latency-ring.md), 2026-12-27).
- **A Critical queue alone buys less than predicted.** On the main ring it took a sixth off the control's p99 (0.84
  times), not half. The get's bundle still waits in the connection's tasks and the shard's relay, which run in queues
  the load shares, so M40's Critical level must reach them too.
- **A device, by kind:**
  - **europa's Optane takes the gate.** Every hold and depth kept W7's budget beside every stream, and Bulk alone
    read its whole unpaced rate. Beside Standard reads at 1,000 a second with no WAL, a 0.5 ms hold at depth 1 read
    1,121 MiB a second, 10.9 times today's pace, and held the budget.
  - **A 970 EVO takes the gate at a hold of 5 ms or more.** Beside Standard reads with no WAL, every such hold kept
    the budget at any depth, reading 1.28 times what today's pace reads beside them. Holds of 2 ms or less broke it.
    Beside a WAL whose flushes ran back to back the gate never opened, and read F128's share as today's pace does.
    Alone it read 803 MiB a second, 35 times today's pace.
  - **A disk keeps today's pace.** No hold and depth kept the budget on hyperion's or europa's disk at any rate, and
    titan's held it only at 40 a second, where its own alone was noisy. Bulk at `ioprio` idle beside unpaced reads,
    the predictions' surprise, cut a disk's Standard p99 to between 0.03 and 0.50 of best effort's, but held no
    budget either.
- **The whole takes the gate where nothing is written.** On M23's cluster the gate at 5 ms and depth 16 read `Big`
  alone at 952,900 partitions a second, 0.995 of the pace lifted and 5.9 times today's pace. Beside the cell it was
  shut for nine of europa's takes in ten, and the cell's read p99 rose 1.07 times during the scan, as under today's
  pace (1.06), where the pace lifted broke W7's budget (1.22). With M23's paced stream of 200 inserts a second beside
  it, the gate never opened.
- **A link keeps F147's share.** With two members answering a gigabit client, every gate left a Standard connection's p99 at 4.3
  to 4.5 ms, 3.7 to 3.8 times the share's 1.18, and `fq`'s bands at 5.3. The member whose Bulk stream filled the
  client's port beside titan's answered no Standard request, so its gate never shut. With one member a 5 ms gate held
  Standard as the share does (0.616 ms against 0.611), and opened to the whole link when nothing else was sent.
- **Shoal's code and defaults are unchanged.** The lab branch is thrown away. What it found goes to
  [Q63](contract.md#questions-to-answer) and M40.

## The question

[W43](latency-levels.md) proposes that a request name its latency need among a few levels, Critical, Standard and
Bulk, in place of a scan's fixed pace: a Bulk scan takes whatever a device and a link leave idle, and gives it back
the moment Standard work arrives. Before [Q63](contract.md) picks the levels and M40 builds them, X43 prices what the
design rests on, and its three clauses were fixed before any run:

- **A device.** If no hold and depth keeps the foreground p99 within W7's budget beside a Bulk scan on a kind of
  device, while a Bulk scan alone reads at least three quarters of its unpaced rate there, that kind of device keeps
  today's pace.
- **The latency ring.** If routing a Critical read to glommio's latency ring improves a Critical get's p99 by less
  than 20 µs, the ring change (`m40-latency-ring`) is dropped.
- **A link.** If a link's gate cannot hold a Standard connection's p99 beside a Bulk stream when two members answer
  one client, the link keeps F147's share.

**W7's budget**, as every leg reads it: a p99 beside the load within `max(1.10 × alone, alone + 0.1 ms)` of the
same stream's p99 alone, the medians over rounds.

## How it is run

**Decided with the user** (2026-12-24), before the run: the device's and the link's legs as standalone programs,
the cpu's and the whole on the engine's lab branch; the cpu's leg on europa alone; europa's `/` freed of its
incremental build state and a one-day sweep of the target directories before the whole's rounds.

**The lab branch** (`target/lab/x43/wt`, branch `x43-spike`, never merged), on glommio's own `x43-spike`:
- glommio marks a task queue's disk requests for the latency ring or a kernel I/O priority, and counts every file
  read, write and sync of a process not from a queue marked Bulk, in flight and when the last ended;
- the engine takes a bundle whose frame carries a Critical flag into its shard's Critical inbox ahead of the loop's
  own, and runs a partition read of one named table in a Critical task queue (`SHOAL_SPIKE_CRITICAL_TABLE`,
  `SHOAL_SPIKE_CRITICAL_RING`);
- a node's scan pace takes a gate in place of F119's ceiling and trickle (`SHOAL_SPIKE_GATE=<hold>,<depth>`):
  unpaced, sixteen reads deep, while none of the node's Standard I/O was in flight within the hold, and held to the
  depth and F128's share otherwise;
- `x43-device` and `x43-link` are the standalone legs' programs.

**The legs' programs**:
- **Leg 1** is a test binary of the branch, `shoal/tests/levels.rs`: one shard placed on cpu 8 of europa by
  `utils::place_timing`, storage on the Optane, under `performance` with its tmdb node held. Three tables: resident
  rows for the Standard gets, 100,000 small archived partitions of `Cold` read after a restart so each Critical get is
  a fresh key read from disk, and large partitions whose client pages are the Bulk load. Each Critical arm counts its
  gets through the Critical inbox and its reads through the Critical queue, and the control counts neither.
- **Leg 2** is `x43-device`, one glommio executor on a device's own XFS with `O_DIRECT`, its pace a copy of
  `TablePace`'s: F119's ceiling and trickle, and F128's share at a cost a byte it learns over windows of a mebibyte.
- **Leg 3** is `x43-link`, std TCP: `serve` on each member, `drive` on the client. A Standard connection sends
  64-byte requests at 2,000 a second, open loop, each answered with 1 KiB. A Bulk stream writes 1 MiB at a time under
  `TCP_NOTSENT_LOWAT`, as F147 does. Its modes are `unpaced`; `share`, F147's `SO_MAX_PACING_RATE` at a quarter
  of the member's link; `gate` at a hold, unpaced until the member has sent a Standard answer within the hold and paced
  to the share after, set again at most once a millisecond; and `fq`, `SO_PRIORITY` 6 for Standard and 1 for Bulk
  with each sender's root qdisc `fq` in place of `fq_codel`.
- **Leg 4** is `m23-lab.sh`'s `BIGCELL_ONLY` rounds on M23's side cluster: the reference cell beside a whole scan of
  `Big`, the cell alone and `Big` alone, a side a round, with no paced stream into `Keyword` (`PACED_RATE=0`).

**Changed during the run, and why.**
- **The device leg ran twice.** The first run (2026-12-24) found a fault of `x43-device`'s own: it took a paced read's
  share time whole, so once a learned cost made one read's time pass the share's burst, Bulk stalled for the rest of
  its arm. It was fixed to take a read a chunk at a time, as `ScanRead::take` does (`73a24ef8`), and the whole leg run
  again; the first run's lines are kept apart and not quoted.
- **Leg 4's `Big` alone was not alone.** M23's harness writes 200 inserts a second into `Keyword` beside every arm
  of a `Big` round. A copy of each on each of three members kept titan's 970 EVO at about 740 writes a second, one
  every 1.4 ms, inside the 5 ms hold, so the gate stayed shut through `Big`'s arm alone: in the quick pass B read
  100,789 partitions a second, A 102,135 and C 314,398, a round a side. The full rounds ran with the stream off, as
  prediction 17 assumed; with it off a check round of B read 341,717.
- **The 970 EVOs' WAL could not do 600 syncs a second.** One writer's 16 KiB write and `fdatasync` took about 3.3 ms,
  so it did about 300, flushing throughout. Each SSD round added a stream with no WAL, `n1000`, where the gate can open.
- **The link leg ran from two clients.** europa's port is 2.5 GbE (its bridge over `enp4s0`), so two gigabit members
  answering it never filled its port, and the two-member arms there priced nothing the clause asks. The leg ran again
  with hyperion as the client on its gigabit port, titan and europa the members, europa's Bulk stream sent at a
  quarter of its own 2.5 GbE under the share.

**The predictions** are [`predictions.md`](../../../../shoal-spike-scan/results/x43/predictions.md), committed
before any run, with the notes added since, none of which changed a prediction.

## The figures

### Leg 1, the cpu: a Critical get by its queue and its ring

Critical gets at 200 a second, open loop, each a fresh key of `Cold` read from the Optane, on one shard placed on
cpu 8 of europa under `performance`, its tmdb node held; four runs, `A B B A`, 20 s an arm; medians over the runs
with their ranges ([the report](../../../../shoal-spike-scan/results/x43/cpu-report.md)). Every Critical arm's
4,000 gets went to the Critical inbox and their 4,000 partition reads to the Critical queue; the control's to
neither.

| Critical get p99, µs | Control (no level) | Critical queue, main ring | Critical queue, latency ring |
| --- | --- | --- | --- |
| Alone | 216 [213, 219] | 219 [213, 227] | 222 [214, 228] |
| Beside Standard gets at saturation (1.10 M a second) | 1,343 [1,337, 1,351] | 1,125 [1,121, 1,143] | 806 [805, 822] |
| Beside a Bulk scan's pages (90 a second) | 958 [943, 988] | 932 [874, 964] | 882 [868, 889] |
| Beside both | 1,432 [1,418, 1,485] | 1,364 [1,264, 1,377] | 1,160 [1,048, 1,220] |

Paired by run, the latency ring took **318 µs [316, 321]** off a Critical get's p99 beside Standard gets at saturation
and 208 µs [147, 216] beside both, each disjoint; alone it made no difference (−2 µs [−8, +3]), and beside the Bulk
pages alone 59 µs [−11, +75], not disjoint. The Critical queue on the main ring took 214 µs [201, 230] off the
control beside saturation, 0.84 times it. Standard's rate with the Critical gets beside it was within 1% of the
control's on either ring.

### Leg 2, a device: the gate by hold and depth

`x43-device` on each device's own XFS, `O_DIRECT` through glommio. Standard 4 KiB reads at random offsets of a
16 GiB file (8 GiB on a disk), open loop and Poisson spaced, beside Bulk reads walking a file of their own in M23's
size mix. Each `s` stream had a WAL-like append and `fdatasync` asked at 600 a second beside it; the `n1000`
stream and every disk stream had none. The three hosts ran at once, a device at a time, two rounds in opposite orders,
15 s measured an arm after 3 s warm. Medians over the rounds, with their ranges
([the report](../../../../shoal-spike-scan/results/x43/device-report.md)). The gate is named
`g<hold µs>-d<depth>`. "Today's pace" is F119's ceiling and trickle with F128's 75 ms a second at the cost a byte
the arm learned, sixteen reads deep, as the engine's `TablePace` takes it.

**Bulk alone**, the clause's three quarters:

| Device | Unpaced, MiB a second | Today's pace | Of unpaced | The gate | Of unpaced |
| --- | --- | --- | --- | --- | --- |
| europa's Optane | 2,217 [2,210, 2,225] | 104 [103, 104] | 0.047 | 2,218 [2,213, 2,222] | 1.00 |
| hyperion's 970 EVO | 803 [802, 804] | 22.9 [22.6, 23.2] | 0.029 | 803 [802, 804] | 1.00 |
| titan's 970 EVO | 801 [799, 803] | 22.8 [22.7, 22.9] | 0.029 | 802 [802, 802] | 1.00 |
| europa's disk | 153 [153, 153] | 21.5 [21.3, 21.7] | 0.140 | 153 [153, 153] | 1.00 |
| hyperion's disk | 137 [137, 137] | 0.299 [0.290, 0.309] | 0.002 | 137 [137, 137] | 1.00 |
| titan's disk | 201 [201, 201] | 9.16 [9.15, 9.17] | 0.046 | 201 [201, 201] | 1.00 |

**Beside Standard reads at 1,000 a second with no WAL** (`n1000`), Standard's p99 in µs and Bulk's MiB a second:

| Device | Alone | Budget | Today's pace | Unpaced | Best cell holding the budget | Holds of 2 ms or less |
| --- | --- | --- | --- | --- | --- | --- |
| europa's Optane | 55.2 | 155 | 83.2, 103 | 149, 2,215 | `g500-d1`: 140, 1,121 | every one holds |
| hyperion's 970 EVO | 171 | 271 | 224, 21.6 | **481**, 800 | `g5000-d16`: 231, 27.6 | **353 to 904**, none holds |
| titan's 970 EVO | 173 | 273 | 227, 21.3 | **482**, 799 | `g5000-d16`: 236, 26.8 | **366 to 1,135**, none holds |

On a 970 EVO every hold of 5 ms or more held the budget at every depth: `g5000-d1` 230 µs at 15.9 MiB a second,
`g20000-d16` 224 at 21.7 (hyperion). Depth set Bulk's rate there, not Standard's tail. On the Optane depth set the
tail once the gate was shut: `g20000-d1` 44.7 µs, `d16` 83.7.

**Beside the WAL.** On the Optane the WAL did its 600 syncs a second, and every cell held the budget at every rate.
The best cells read 827 MiB a second beside Standard at 100 a second (`g500-d16`), 527 at 1,000 (`g500-d8`) and
104 at 10,000 (`g500-d16`), against today's pace's 103 to 106. Bulk unpaced held at 100 and 1,000 a second and broke
at 10,000 (150 µs against 144).

On a 970 EVO the WAL's one writer did 282 to 302 syncs a second of the 600 asked, each write and its flush back to
back. Standard's p99 alone was 5.0 to 6.0 ms, a flush's. The WAL's I/O was in flight the whole time, so the gate was
shut throughout every arm at every hold. Every cell and today's pace read 0.47 to 0.62 MiB a second: F128's share at a
cost a byte of about 156,000 ps, which the paced reads learned waiting behind the flushes, against 3,200 with no WAL.
Within the flushes' spread most cells held the budget: all 90 on titan, and 73 of 90 on hyperion. Bulk
unpaced broke the budget at 100 and 1,000 a second (1.23 to 1.39 times alone) and held at 10,000, where the flushes'
own tail set the p99.

**On the disks** (no WAL, Standard at 10, 40 and 100 a second, every disk under `mq-deadline`), Standard's p99 over
its alone:

| Disk | Stream | Alone p99, ms | Today's pace | Unpaced | Cells holding the budget | Today's pace, Bulk at idle | Unpaced, Bulk at idle |
| --- | --- | --- | --- | --- | --- | --- | --- |
| europa's | s10 | 28.2 | 1.39 | 64.2 | none of 30 | 1.43 | 1.93 |
| europa's | s40 | 17.0 | 2.43 | 106 | none of 30 | 1.35 | 3.75 |
| europa's | s100 | 25.0 | 1.73 | 42.9 | none of 30 | **0.97** | 2.86 |
| hyperion's | s10 | 17.3 | 1.22 | 4.44 | none of 30 | **1.06** | 1.73 |
| hyperion's | s40 | 18.8 | 1.30 | 5.56 | none of 30 | **1.03** | 2.33 |
| hyperion's | s100 | 26.5 | 1.29 | 4.86 | none of 30 | 1.43 | 2.20 |
| titan's | s10 | 17.2 | **0.86** | 4.52 | none of 30 | **1.02** | 2.21 |
| titan's | s40 | 25.9 | **0.89** | 2.94 | **17 of 30** | **0.73** | 1.48 |
| titan's | s100 | 26.7 | 1.38 | 6.53 | none of 30 | 1.47 | 1.83 |

Bold holds the budget. Titan's cells held only at 40 a second, where its alone p99 was half again its alone at 10. A
0.5 ms hold at depth 4, open almost always at that rate, read 134 MiB a second there and still held, so the budget
was the alone's spread, not the gate's hold. europa's disk tailed apart: Bulk unpaced took its Standard p99 to 1.8 s,
and every gate cell to between 57 and 83 ms against 17 to 28 alone.

**`ioprio` idle**, Bulk's reads in the idle class under the disk's `mq-deadline`:

| Disk | Unpaced, idle over best effort | Bulk kept, unpaced | Today's pace, idle over best effort |
| --- | --- | --- | --- |
| europa's | 0.03 to 0.07 | 0.37 to 0.80 | 0.55 to 1.03 |
| hyperion's | 0.39 to 0.45 | 0.60 to 0.97 | 0.79 to 1.11 |
| titan's | 0.28 to 0.50 | 0.52 to 0.95 | 0.82 to 1.19 |

**An NVMe under `mq-deadline`**, the priorities' pass after the rounds: two rounds, each NVMe switched from `none`
and put back after, Bulk at idle, against the same arm at best effort under `none` in the main rounds. The scheduler
alone left Standard's p99 alone 1.02 to 1.03 times `none`'s on the Optane, and 1.01 and 1.24 times on the 970
EVOs. Idle bought Standard's tail by taking Bulk's rate, not by ordering Standard past it:

| Device, Standard at 1,000 a second with no WAL | Arm | p99, idle over `none` | Bulk, MiB a second: `none`, idle |
| --- | --- | --- | --- |
| europa's Optane | `g500-d16` | 0.86 | 952, 771 |
| europa's Optane | `g5000-d16` | 0.64 | 118, 57.7 |
| europa's Optane | today's pace | 0.58 | 103, 35.9 |
| europa's Optane | unpaced | 0.85 | 2,215, 1,221 |
| hyperion's 970 EVO | `g500-d16` | 0.87 | 298, 208 |
| hyperion's 970 EVO | `g5000-d16` | 0.96 | 27.6, 6.37 |
| hyperion's 970 EVO | today's pace | 0.84 | 21.6, 1.96 |
| hyperion's 970 EVO | unpaced | 0.85 | 800, 260 |

titan's 970 EVO read as hyperion's. Beside the WAL every 970 EVO arm at idle was 0.84 to 1.10 times `none`'s, the
paced and gated arms' Bulk at 0.19 to 0.47 MiB a second; on the Optane at 10,000 a second the cells at idle read 2 to 4 MiB a second.

**The gate's contended share** (prediction 3) followed `1 − exp(−(rate + WAL) × hold)` within its band wherever no
WAL ran: 18 of 18 cells on each 970 EVO and 14 of 18 on the Optane. A steady WAL ends an I/O every period, so a hold
past its period never opened, whatever the formula said: every such cell, 20 a stream on the Optane and 15 on each
970 EVO, was shut throughout. On a 970 EVO the WAL's I/O never stopped, so the holds under its period were shut too.
On a disk the formula held at 10 a second on the Zen1 disks (27 and 29 cells of 30) and on none of europa's. From 40
a second the gate was shut more than the formula says, since each Standard read's own time on the disk, several ms,
adds to every hold.

### Leg 3, a link: the gate against F147's share and `fq`'s bands

`x43-link` on the lab's gigabit, four rounds in alternating orders, 30 s measured an arm after 5 s warm; medians over the rounds with their
ranges ([the report](../../../../shoal-spike-scan/results/x43/link-report.md)). A Standard connection to titan beside
a Bulk stream from titan (one member, `m1`), then from titan and the other member both (`m2`), titan answering every
Standard request. Driven first from europa, then from hyperion with europa the second member.

**Driven from hyperion**, whose gigabit port both members' streams share. Standard's p99 in ms:

| Arm | One member | Over the share's | Two members | Over the share's | Bulk, Mbit a second (titan + europa) | Retransmitted segments (titan, europa) |
| --- | --- | --- | --- | --- | --- | --- |
| Alone | 0.146 [0.145, 0.148] | | 0.147 [0.146, 0.148] | | | |
| Unpaced | 1.16 [1.16, 1.17] | 1.90 | **4.97** [4.82, 5.16] | 4.20 | 469 + 455 | 1,840, 1,074 |
| F147's share | 0.611 [0.388, 0.649] | 1.00 | 1.18 [0.948, 1.21] | 1.00 | 250 + 625 | 3.5, 1.5 |
| Gate, 1 ms | 1.12 [1.11, 1.13] | 1.84 | **4.51** [4.41, 4.60] | 3.81 | 268 + 657 | 470, 1,705 |
| Gate, 5 ms | 0.616 [0.494, 0.690] | 1.01 | **4.44** [4.32, 4.63] | 3.76 | 250 + 675 | 452, 1,562 |
| Gate, 20 ms | 0.689 [0.687, 0.689] | 1.13 | **4.34** [4.27, 4.53] | 3.67 | 250 + 675 | 413, 1,612 |
| `fq` | 1.20 [1.19, 1.21] | 1.96 | **5.32** [5.25, 5.39] | 4.49 | 517 + 407 | 1,576, 1,688 |

With one member a gate of 5 or 20 ms held Standard about as the share does. With two, every gate and `fq` left
Standard's p99 at 4.3 to 5.3 ms, 3.7 to 4.5 times the share's, the switch's port to hyperion full and both members
retransmitting hundreds of segments where the share retransmitted a few. europa's gate never shut: titan answered
every Standard request, so europa's stream ran unpaced into the port beside titan's paced one. The share itself rose
to 1.93 times its one-member p99, since europa's quarter is of its own 2.5 GbE: 625 Mbit a second, which with titan's
250 is 875 of the client's gigabit.

**Driven from europa**, whose port is 2.5 GbE:

| Arm | One member | Over the share's | Two members | Over the share's |
| --- | --- | --- | --- | --- |
| Alone | 0.141 [0.140, 0.143] | | 0.140 [0.139, 0.140] | |
| Unpaced | 1.15 [1.15, 1.16] | 2.41 | 1.15 [1.14, 1.16] | 2.73 |
| F147's share | 0.479 [0.456, 0.550] | 1.00 | 0.422 [0.338, 0.597] | 1.00 |
| Gate, 1 ms | 1.11 [1.10, 1.12] | 2.32 | 1.11 [1.10, 1.13] | 2.63 |
| Gate, 5 ms | 0.686 [0.685, 0.687] | 1.43 | 0.589 [0.461, 0.679] | 1.39 |
| Gate, 20 ms | 0.582 [0.480, 0.686] | 1.22 | 0.493 [0.474, 0.604] | 1.17 |
| `fq` | 1.36 [1.19, 1.89] | 2.84 | 1.18 [1.17, 1.25] | 2.80 |

Two gigabit members never filled europa's port, so its two-member arms read as its one-member arms do: titan's own
NIC was the only queue. There a gate of 20 ms came within 1.2 times the share's p99, and Bulk unpaced and `fq` each
left Standard's p99 at 1.15 to 1.36 ms with titan's Bulk at 925 Mbit a second. `fq`'s bands did not order titan's
Standard answers past its Bulk: what was left queued in the NIC's ring.

### Leg 4, the whole: the reference cell beside a whole scan of `Big`

M23's harness on its side cluster, twelve side-rounds (2026-12-25, 06:33 to 11:21) in the order
`A C B B C A A C B B C A`, each a `Big` round and a cell round. **A** is the product at `b1b871d6`, today's pace;
**B** is the lab branch at `42a9858f` with `SHOAL_SPIKE_GATE=5000,16`, the 970 EVO's hold and depth from leg 2 on
every member, europa's Optane among them; **C** is A with its pace lifted (`ceiling: 64GiB; trickle: 64GiB;
device_time: 1s`). No paced stream wrote into `Keyword` (`PACED_RATE=0`). The reports are
[`whole-big-AB.md`](../../../../shoal-spike-scan/results/x43/whole-big-AB.md),
[`whole-big-AC.md`](../../../../shoal-spike-scan/results/x43/whole-big-AC.md), the cell rounds'
[`whole-cell-AB.md`](../../../../shoal-spike-scan/results/x43/whole-cell-AB.md) and
[`whole-cell-AC.md`](../../../../shoal-spike-scan/results/x43/whole-cell-AC.md), W7's budget by side in
[`whole-w7-A.md`](../../../../shoal-spike-scan/results/x43/whole-w7-A.md) and its siblings, and the gate's takes in
[`whole-gate.md`](../../../../shoal-spike-scan/results/x43/whole-gate.md).

**A scan alone**, four rounds a side, partitions a second:

| Side | `Big` alone | Of C | `Keyword` alone | europa's scan, MiB a second | Zen1 hosts' scan, MiB a second |
| --- | --- | --- | --- | --- | --- |
| A, today's pace | 160,900 [159,400, 162,600] | 0.168 | 216,400 [193,300, 240,700] | 128 | 30.2 |
| B, the gate | **952,900** [938,700, 960,200] | **0.995** | 1,840,000 [1,761,000, 1,899,000] | 1,040 | 35.3 to 36.5 |
| C, the pace lifted | 957,600 [928,700, 972,500] | 1 | 1,882,000 [1,830,000, 1,897,000] | 1,030 | 36.3 to 36.6 |

B read `Big` alone 5.92 times as fast as A, disjoint, and as fast as C, the ranges overlapping. Its gate let on 0.986
to 1.000 of its takes unpaced through `Big` alone on every member, and all of them through `Keyword` alone.

**The cell beside a whole scan of `Big`**, judged as [M23's exit](m23-exit.md#how-it-was-judged) judged W7's
budget: the cell's p99 in the scan's *during* window over its *before* window in the same arm, within
`max(1.10 × before, before + 0.1 ms)`, at the median over rounds.

| Side | Read p99 before, ms | During, ms | During over before | Within the budget | Insert p99 during over before | Whole scan, s |
| --- | --- | --- | --- | --- | --- | --- |
| A | 3.53 [3.31, 3.83] | 3.76 [3.63, 3.95] | 1.06 [1.02, 1.12] | yes | 1.12 [1.08, 1.13] | 26.65 [26.2, 26.9] |
| B | 3.46 [3.38, 3.59] | 3.70 [3.56, 3.77] | 1.07 [0.993, 1.12] | yes | 1.04 [0.99, 1.13] | 26.65 [26.1, 27.2] |
| C | 3.47 [3.35, 3.57] | **4.24** [4.09, 4.50] | **1.22** [1.14, 1.35] | **no** | 1.16 [1.11, 1.28] | 3.75 [3.6, 3.9] |

Beside the cell B's gate was shut for 0.90 to 0.95 of europa's takes and 0.62 to 0.80 of the Zen1 members', and
europa answered 0.87 of the scan's pages, so B read as A did: its whole scan took A's 26.65 s, and the cell's read and
insert p99 during it overlapped A's (0.984 and 0.959 of A's). C's scan took a seventh of the time and broke the
read budget, disjoint from A. A's insert ratio, 1.12, sits just past 1.10, and B's range overlaps it.

**The cell alone**, in each side-round's cell round at 2,900 inserts and 2,900 reads a second warmed 100 s, was
every side's: read p99 2.147, 2.138 and 2.144 ms and insert p99 36.2, 36.6 and 36.5 ms for A, B and C, every pair
overlapping. The lab branch costs the cell nothing with no scan beside it.

**With M23's paced stream**, 200 inserts a second into `Keyword` as every earlier `Big` round ran, the gate stayed
shut through `Big` alone: in the quick pass, a round a side, B read 100,789 partitions a second, A 102,135 and C
314,398, and titan's 970 EVO took about 740 writes a second through that arm, one every 1.4 ms, inside the 5 ms hold.

## Against the predictions

| Prediction | Held? |
| --- | --- |
| 1. Today's pace holds the budget on the Optane, and not on a 970 EVO at 1,000 a second | **Half.** It held on the Optane at every rate. On a 970 EVO it held too: 224 and 227 µs against budgets of 271 and 273 with no WAL, and within the flushes' spread beside one |
| 2. Bulk unpaced breaks the budget on the 970 EVOs and the disks at every rate; on the Optane at 10,000 a second alone | **Held**, but for the 970 EVOs at 10,000 a second beside the WAL, where the flushes' tail was already the p99 (1.00 and 1.09 times alone) |
| 3. The gate's contended share follows `1 − exp(−(rate + WAL) × hold)` within `[−0.05, +0.15]` | **Only with no WAL.** 18 of 18 cells on each 970 EVO and 14 of 18 on the Optane. A steady WAL shut every hold past its period, and a 970 EVO's back-to-back flushes every hold; a disk's own reads shut it more than the formula from 40 a second |
| 4. On a 970 EVO the cells that hold are the ones almost never open: at 2 ms or more and depth 4 or less, under 1.5 times today's pace; on the Optane every cell of depth 4 or less holds, the shortest hold reading most | **In kind, not in its numbers.** A 970 EVO held at 5 ms or more, not 2, and at every depth, not 4 or less; at 1.28 times today's pace. The Optane's half held: every cell held, and the 0.5 ms hold read most |
| 5. Depth, not hold, sets the tail once the gate is shut; depth 1 within 1.10 times alone on a 970 EVO | **No on a 970 EVO**, where Standard's p99 at holds of 5 ms or more was flat across depth (230 and 231 µs at depths 1 and 16) and 1.34 times alone. Yes on the Optane: 44.7 µs at depth 1 and 83.7 at 16 |
| 6. No cell holds on a disk at 10 or 40 a second, and today's pace does not either | **Mostly.** None on hyperion's or europa's disk at any rate; 17 of 30 on titan's at 40 a second, where its alone p99 was half again its alone at 10. Today's pace held on titan's at 10 and 40 a second |
| 7. `ioprio` idle does little: 0.7 to 1.0 times best effort's p99 on a disk, the NVMe's cells within 10% under `mq-deadline` | **No, on the disks: the surprise.** Beside unpaced Bulk it took Standard's p99 to 0.28 to 0.50 of best effort's on the Zen1 disks and to 0.03 to 0.07 on europa's, Bulk keeping 0.37 to 0.97 of its rate. Beside today's pace, 0.55 to 1.19. On an NVMe under `mq-deadline` the two cells at idle were 0.57 to 0.86 of `none`'s on the Optane, Bulk reading 0.02 to 0.81 of its rate, and 0.82 to 1.10 on a 970 EVO, Bulk at a quarter to four fifths |
| 8. Bulk alone under the gate reads at least 0.95 times unpaced; today's pace 25 to 45 MiB a second on a 970 EVO, 90 to 130 on the Optane | **Held, but for a hair.** The gate 1.00 everywhere; today's pace 22.8 and 22.9 on the 970 EVOs, under the band, and 104 on the Optane |
| 9. Alone, the ring makes no difference | **Held.** −2 µs [−8, +3] |
| 10. Beside Standard gets at saturation, the latency ring takes more than 20 µs off | **Held.** 318 µs [316, 321] |
| 11. The Critical queue beats the control by half beside saturation, on either ring | **No.** 0.84 of the control on the main ring and 0.60 on the latency ring. Only the shard's inbox and the partition read were Critical: the connection's tasks and the relay were not |
| 12. Standard's rate within 5% of the control's | **Held.** 0.990 to 0.997 |
| 13. One member: unpaced past 5 times alone, the share 1.5 to 3 times, the gate within 1.2 times the share's | **Unpaced held; the share and the gate did not.** Unpaced 8.15 and 7.96 times alone, from europa and from hyperion; the share 3.39 and 4.19 times, past the band; the gate at 1, 5 and 20 ms 2.32, 1.43 and 1.22 times the share's from europa, and 1.84, 1.01 and 1.13 from hyperion |
| 14. One member: `fq` holds Standard better than the share | **No.** 2.84 and 1.96 times the share's p99, Bulk at 925 Mbit a second: what titan's qdisc ordered still queued in its NIC's ring |
| 15. Two members: only the share holds Standard's p99 | **Half.** From hyperion every gate and `fq` left Standard's p99 3.7 to 4.5 times the share's. The share's own p99 rose 1.93 times its one member's, past 1.3, since europa's quarter is of its own 2.5 GbE. From europa, whose port two gigabit members never fill, two members changed nothing. **By the clause, the link keeps F147's share** |
| 16. The two members' unpaced, gated and `fq` arms retransmit ten times the share's | **Held, a hundred times over.** 413 to 1,840 segments a member an arm against 1.5 and 3.5 under the share, from hyperion |
| 17. `Big` alone under the gate reads at least 0.9 times C, disjointly above A | **Held, with nothing written.** 952,900 partitions a second, 0.995 of C's, 5.92 times A's, disjoint. With M23's paced stream the gate never opened: B 100,789 against A's 102,135 in the quick pass |
| 18. Beside the cell the gate is shut nearly always: the scan 0.9 to 1.3 times A's, the read p99 below A's, the inserts overlapping | **Half.** Shut for 0.90 to 0.95 of europa's takes, 0.62 to 0.80 of the Zen1 members'; the scan 1.000 times A's, the inserts overlapping. The read p99 did not fall: 3.70 ms against 3.76, overlapping, since leg 2's 970 EVO cell held at depth 16, A's own |
| 19. C costs the cell's reads, and its scan takes under 0.8 times A's | **Held.** C's read p99 during the scan 4.24 ms against A's 3.76, disjoint, 1.22 times its before; its whole scan 0.141 times A's |

**What would surprise**, written before the runs: a hold that both holds and reads well on a 970 EVO beside 1,000 a
second did not happen; the latency ring making no difference did not; the gate holding Standard with two members
did not happen; **`ioprio` idle halving a disk's Standard tail happened**, and on europa's disk it cut it to a
thirtieth; B's whole scan faster than A's beside the cell did not happen (1.000 times).

## What it says for Q63 and M40

- **The levels replace the pace on an SSD, and not on a disk.** On the Optane the gate held W7's budget at every hold,
  depth and stream, read ten times today's pace beside a light stream and twenty-one times alone. On a 970 EVO it
  held at holds of 5 ms or more, read 1.28 times today's pace beside a steady stream and thirty-five times it alone. On a
  disk no hold held the budget on two disks of three, so a disk keeps today's pace by the clause.
- **The hold is a kind of device's, not one setting.** 0.5 ms kept the Optane's budget, and a 970 EVO needed 5 ms.
  An open gate costs a Standard read what sixteen Bulk reads ahead of it cost, which is the device's.
- **Depth matters where the hold is short.** On the Optane depth set Standard's tail once the gate was shut; on a 970
  EVO at 5 ms or more it set only Bulk's rate. The floor's depth can stay sixteen on a 970 EVO.
- **A WAL on the scan's device keeps the gate shut**, and the floor then reads F128's share at a cost the flushes
  inflate fifty-fold on a 970 EVO ([O250](../../appendix/optimizations.md#o250-a-devices-learned-scan-cost-counts-the-flushes-its-reads-wait-behind)).
  That is [X44](host-settings-priced.md)'s WAL apart again: where the WAL has a device of its own, the gate can open.
- **A disk's Bulk reads want the idle class**
  ([O251](../../appendix/optimizations.md#o251-a-disks-scan-reads-take-the-best-effort-class-where-idle-cuts-the-foregrounds-tail)).
  Beside today's pace it kept the budget on five disk streams of nine where best effort kept two, Bulk reading a
  fourteenth to two thirds of its paced rate. Beside unpaced Bulk it cut the tail two to thirty-three times, but kept no
  budget.
- **The real-time class is a capability's.** The kernel refuses it a process without `CAP_SYS_ADMIN` or
  `CAP_SYS_NICE` (`ioprio_check_cap`), and the lab's nodes run as the user `shoal` with neither, so Critical's
  `ioprio` is best effort's highest level unless a deployment grants one.
- **Critical must reach the connection.** The Critical queue and inbox took 0.84 of the control's p99 beside
  saturation, the latency ring 0.60. The rest of the wait was the bundle's way in, the connection's reader and the
  shard's relay, run in queues the saturating load shares, which M40's Critical level must also cover.
- **A link keeps F147's share**, and the share is of the sender's link. A 2.5 GbE member's quarter is 62% of a
  gigabit client's port, so two members' shares nearly fill it (875 Mbit a second): Standard's p99 under two shares was 1.18 ms against one share's 0.611. That is
  [F147](../../features/scan-link-pace.md#limitations)'s first limitation, a node that sees its own link alone, measured.

## Limitations

- **Legs 2 and 3 are standalone programs, not the engine.** Their pace and gate copy `TablePace`'s and F147's logic;
  a node's reads, its WAL's batches and its own sockets are leg 4's.
- **One WAL writer.** A 970 EVO's 300 syncs a second from one writer flushed back to back; a node's two shards' WALs
  batch differently. Beside the cell leg 4's gate found gaps on the Zen1 members for a fifth to two fifths of its takes.
- **Leg 4 ran one hold and depth on every member**, the 970 EVO's 5 ms and 16, on europa's Optane too, where leg 2
  found 0.5 ms enough; the lab branch reads one setting a node.
- **The contended share is sampled at the Bulk task's wakes**, each interval labelled by the state it ended in, so
  a deep cell, which wakes as each read completes, reads low.
- **The disks' rates are scaled down** to 10, 40 and 100 a second, since a disk serves 150 to 200 random reads a
  second, and they ran with no WAL, since every lab layout keeps the WAL on an SSD.
- **titan's disk at 40 a second** held its cells by an alone p99 half again its alone at 10, and is not read as the
  gate holding.
- **Retransmissions are each host's whole count** over the arm, its other connections' included.
- **Leg 1 ran on europa alone**, as decided with the user: the Zen1 hosts' cpus are not priced.
- **Leg 4's `Big` alone ran with nothing written.** With M23's paced stream of 200 inserts a second the gate never
  opened, and that case has one quick round a side.

## Found on the way

- **[O250](../../appendix/optimizations.md#o250-a-devices-learned-scan-cost-counts-the-flushes-its-reads-wait-behind)**:
  a device's learned scan cost a byte counts the time its reads wait behind the WAL's flushes, about 156,000 ps on a
  970 EVO beside one writer against 3,200 with none, so F128's share reads 0.5 MiB a second there.
- **[O251](../../appendix/optimizations.md#o251-a-disks-scan-reads-take-the-best-effort-class-where-idle-cuts-the-foregrounds-tail)**:
  a disk's scan reads take the best-effort class, where the idle class cut a foreground read's p99 beside unpaced
  Bulk to between 0.03 and 0.50 of it.
- **A gate that counts a WAL's syncs as Standard is shut by any steady write.** 200 inserts a second across three
  members kept a 970 EVO's Standard I/O within 5 ms of the next the whole time. ~~What a WAL's syncs count for is
  Q63's ([W43](latency-levels.md#questions-for-q63)).~~ Q63 kept every sync counted as Standard I/O
  ([the record](contract.md#q63-the-latency-levels-a-request-names-2026-12-25), 2026-12-25).
- **europa's disk tails apart under a scan.** Bulk unpaced took a Standard read's p99 to 1.8 s and the gate's cells
  to 57 to 83 ms, against 17 to 28 ms alone; the Zen1 disks' rose to 76 to 175 ms unpaced.
- **A paced walk's cost alone differed 45-fold between twin disks**: 107,000 to 145,000 ps a byte on hyperion's and
  7,800 on titan's, the same model, firmware and settings, so today's pace alone read 0.3 MiB a second on one and 9.2
  on the other. Its cause is not established.
- **europa's port is 2.5 GbE**, so no pair of gigabit members fills it; a two-member link arm needs a gigabit client.
- **`m23-lab.sh` built a relative `BUILD` into a directory nested inside it** (`cd $BUILD`, then
  `CARGO_TARGET_DIR=$BUILD/target/deploy`), and printed the old binaries' hashes. It makes `BUILD` and each side's
  tree absolute since.
- **`x43-device` took a paced read's share time whole**, which stalled Bulk past the share's burst; fixed before the
  run quoted (`73a24ef8`). The engine's `ScanRead::take` takes a read a chunk at a time already.

## Related

- [W43](latency-levels.md), the design this prices, and [Q63](contract.md#questions-to-answer), which settles it.
- [M40](milestones.md#m40-latency-levels-a-request-names), which builds it.
- [X18](table-reads-paced.md), the read tail by scan reads waiting ahead.
- [X44](host-settings-priced.md), the WAL on a device of its own.
- [F119](../../features/scan-pacing.md), [F128](../../features/device-time-pace.md) and
  [F147](../../features/scan-link-pace.md), the paces the levels would replace.
- [Item 449](../../appendix/resolved/scan-cost-taught-by-device-bytes.md), the cost the floor learns.
