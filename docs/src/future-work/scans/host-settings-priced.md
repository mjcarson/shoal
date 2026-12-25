# X44. Polled NVMe queues and the WAL apart, priced

**Reported** (run 2026-11-27). Twelve side-rounds on the lab, against
[the predictions](../../../../shoal-spike-scan/results/x44/predictions.md) written before any of them.

**The verdict.**
- **Polled NVMe queues: measured, not worth taking.** They bought a scan and the reference cell nothing measurable,
  and cost 3% more node cpu a partition. On Ubuntu's 7.0.0-34 a polled read through an LVM volume oopsed the kernel,
  and glommio has since stopped polling any device-mapper volume
  ([Resolved #465](../../appendix/resolved/polled-reads-through-device-mapper.md)).
- **The WAL on a device of its own: worth taking wherever a host has the device.**
  - With the cell's flushes off the drive a scan reads, a whole scan of `Big` beside the cell took 0.55 times as long.
  - `Big` scanned beside nothing but a light paced stream read 1.42 times as fast.
  - The cell's inserts answered 4 to 6 times sooner at their p99, at the same offered load.
  - The cell's reads beside a scan did not improve: the scan's share of its device's time sets their wait.
- **Shoal's code and defaults are unchanged.** Both levers are an operator's, and [Tuning](../../operations/tuning.md)
  now says what to do with each.

## The question

[W42](scan-speed.md#the-levers-in-the-order-they-land) named two levers that are not Shoal's code. The scans plan
placed both after M23 ([beside the gates](milestones.md#beside-the-gates)), to be priced on the rebuilt walk:

- **Polled NVMe queues on a host.**
  - *How glommio takes them up.* Glommio keeps an IOPOLL ring an executor. A file goes to it when the queue of the
    device its filesystem is on reads `io_poll` 1 and the device is neither rotational nor memory
    (`glommio/src/io/dma_file.rs`). Then every DMA read and write of it is reaped by polling, never by an interrupt:
    an archive's, a map run's and an order index's.
  - *Where it stood.* No lab drive had any on 2026-10-29
    ([what a partition costs](scan-speed.md#what-a-page-does-for-each-partition)), and runs have since cut the ring's
    share of a node's samples from about a quarter to under a tenth.
- **The WAL on a device of its own.**
  - *What lives where.* A node's `latency` root holds its WAL, its checkpoints, its control log and its tables'
    archive maps. Its `throughput` root holds the archives.
  - *Why it matters here.* On the lab both are one directory on one drive, so the cell's synced flushes land on the
    drive a scan reads: W42's factor A, worth 2.5 to 3.1 times on a Zen1 page.

What does each buy a scan, and what does it cost the reference cell beside it?

## How it is run

**Decided with the user** (2026-11-27), before the run:
- **Three sides on one build**, each side-round a Big round and then a cell round, in the order
  `A C B B C A A C B B C A` (`m23-lab.sh`'s `BIGCELL_ONLY`).
- **Side B: polled queues by booting.** Its drives are probed again with `nvme.poll_queues=4`, as the next two
  points say.
- **Side C: a null_blk for the WAL.** Its WAL device apart is a memory-backed null_blk on the Zen1 hosts.

**Polled queues need a drive probed again.** A live controller reset, the first plan, was tried on titan
(2026-11-27). With `poll_queues=4` written, the 970 EVO came back `8/0/0 default/read/poll queues`: the driver keeps
the queue count it was probed at. So:
- the Zen1 hosts, whose 970 EVO holds their root, are booted with `nvme.poll_queues=4` on the kernel's command line
  (a GRUB drop-in);
- europa's Optane, which is not its root's drive, is unbound from the driver and bound again, `/optane` and `/optane2`
  unmounted around it.

**The kernel.** Both Zen1 hosts had a newer kernel installed and not booted, so every boot of the run is pinned to one
kernel.
- ~~That was the kernel they ran (7.0.0-34), and they were to be left on it.~~ Since the second quick pass it is
  7.0.0-44, the newer one, decided with the user (2026-11-27). On 7.0.0-34 a polled read oopsed hyperion's kernel, as
  the quick passes below say.
- The hosts are left on 7.0.0-44, their own next-boot default anyway.

**When the hosts boot.** Every host is booted, or its Optane bound, once for the run before the first round. So no
side runs on a host that has been up for weeks while another runs on one booted that morning. A polled side's two
rounds run together, so each Zen1 host boots five times.

**The WAL apart is an upper bound.**
- *The device.* titan and hyperion each have one SSD. Their WAL's device apart is a null_blk of 6 GiB in memory, with
  XFS mounted with discard: a device whose flushes cost nothing, as a drive with power-loss protection nearly does.
- *Its life.* It is made fresh for each of the side's clusters.
- *What moves onto it.* The `latency` root is on it, so the control log and the archive maps move with the WAL, and
  the archives stay on `/xfs`.
- *europa.* europa's WAL stays on its Optane, which writes through and flushes nothing.

**Every side's cell is offered one load** ([F170](../../features/bench-offered-rate.md)): `rw50` at 5,800 operations a
second and `insert100` at 2,500. That is a change from the first rounds, and decided with the user:
- *Why.* The first rounds ran the reference cell as it always ran, a closed loop. On side C it ran 7,760 inserts a
  second against side A's 3,495, ran through its feed's million rows inside one arm, and the run stopped at round 2.
- *What a closed loop gets wrong here.* It sends a faster side more, so the scan beside it met a different foreground
  on each side.
- *The rates.* 5,800 is about 85% of the 6,900 side A held beside a scan in that first round. 2,500 is below side A's
  3,450 inserts a second at `rw50`, since its pure-insert ceiling was never measured.
- *What is held fixed.* The cell's operations a second are fixed on every side, and each side's latency is counted
  from each operation's slot.

**What each round records.** Each round's drives are read at its start, before its measured capture and after it
(`m23-dev-snap.sh`, read by `x44-report.py`):
- each NVMe drive's, volume's and null device's counters;
- each controller's interrupts;
- each drive's hardware queues by type, each device's `io_poll` and each NIC interrupt's cpus.

Every boot's queue split is in the run's host changes, and every round's end checks each host's kernel log for an oops.
A boot that polls nothing it should stops the run. So does a drive with a volatile write cache left fewer
interrupt-driven queues than it had, which is O171's cost.

**What the quick passes found** (2026-11-27), before the rounds:
- **The 970 EVOs grant poll queues on top of their eight.** Booted at `nvme.poll_queues=4`, each came up `8/0/4
  default/read/poll queues`. Each `/xfs` volume, a device-mapper device, read `io_poll` 1 at boot with no table
  reloaded.
- **europa's Optane gives queues up for them.** It caps at 31 queues for 32 cpus, so it came up `27/0/4` where it had
  `31/0/0`.
  - The first pass stopped there on the rule above, which then judged every drive alike.
  - The Optane writes through and flushes nothing, and lost nothing to fewer queues in O171. So the rule now stops only
    a drive that caches writes: the 970 EVOs report `write back`, the Optane `write through`.
- **A null_blk polls unless told not to.** It keeps a poll queue by default, so side C's archive maps would have been
  read on the poll ring. Its module is loaded with `poll_queues=0`, which the harness checks.
- **A polled read through device-mapper oopsed 7.0.0-34.**
  - *What happened.* In the second quick pass, a second into side B's first reads after a restart, hyperion's kernel
    hit a NULL pointer dereference in `update_io_ticks`. The call came from `dm_io_acct`, from `__dm_io_complete`,
    from `dm_poll_bio`, from io_uring's IOPOLL. The shard thread polling its ring died in the kernel.
  - *What it did.* The node then left 94 of 3,000 sampled reads unanswered over nine minutes, and the capture failed.
  - *Where it did not happen.* titan, the same machine and kernel at the same moment, and europa's Optane, which has no
    device-mapper above it, logged nothing.
  - *What is kept.* The report and the setup are kept for a fix (`shoal-spike-scan/results/x44/kernel/`), and Shoal's
    side was item 465, now [resolved](../../appendix/resolved/polled-reads-through-device-mapper.md):
    glommio never polls a stacked device since. A reproducer outside Shoal oopsed 7.0.0-34 and 7.0.0-38 within three
    seconds reading files on XFS, and ran 7.0.0-42, -44 and -48 clean so, but still oopsed 7.0.0-48 reading the
    volume itself.
  - *On 7.0.0-44.* The same side-round ran clean in the third quick pass, and every one of the twelve rounds ran clean
    on it: glommio's DMA files are XFS's, whose polled reads 7.0.0-41 and later no longer mark `REQ_NOWAIT`.
- **Every device-mapper volume polls once its drive does.** Each one on a Zen1 host reads `io_poll` 1 once its drive
  has poll queues, `/` among them.
- **The reboots renumber the Zen1 hosts' NIC interrupts.** Their cpu lists are unchanged, so the only difference
  `verify` finds is in `nic-irqs.txt`. Each boot chose cpus 5 and 6, both shards' cpus, on every side.

**The run.**
- *Its build and window.* One build, `de6b7d1d` (F170), built for znver1. The run began at 04:13 UTC with every host booted
  into its state, and its twelve side-rounds ended at 09:26.
- *How the hosts were held.* The nodes had 6 GiB each, buffered WALs and every scan setting at its default, under the
  `performance` governor with the tmdb nodes and the maintenance timers stopped.
- *What came back.* Every host matched its snapshot afterwards but for the NIC interrupts' numbering. Against the hosts
  as X44 found them, the Zen1 hosts' kernel moved from 7.0.0-34 to 7.0.0-44.
- *Where it lives.* The captures and reports are in `shoal-spike-scan/results/x44/` (`big-report-*.md`,
  `cell-report-*.md`, `devices-report.md`).

Medians and ranges over the four side-rounds a side follow; a difference counts only where the ranges are disjoint.

## The figures

### The drives

| A capture's drive, a second | A | B (polled) | C (WAL apart) |
| --- | --- | --- | --- |
| A Zen1 970 EVO's flushes, Big capture (hyperion's median to titan's) | 467 to 511 | 450 to 509 | 0.32 to 0.50 |
| A Zen1 970 EVO's flushes, cell capture (the same) | 555 to 674 | 565 to 676 | 0.31 to 0.47 |
| A Zen1 controller's interrupts a completed request, Big capture | 0.916 to 0.918 | 0.672 to 0.696 | 0.971 to 0.973 |
| europa's Optane's interrupts a completed request, Big capture | 0.954 | 0.843 | 0.948 |
| The null device's writes, Big and cell captures | | | 4,900 and 8,500 |

- **Each side's setting took.** Polling took about a quarter of the Zen1 drives' interrupts in a Big capture, the
  part its archive reads made. In the cell captures it took none: their requests are the WAL's writes and flushes,
  which are never polled.
- **The null device.** It caches nothing, so it was sent no flushes, and its use peaked at 4.93 to 4.98 GiB of its
  6 GiB.

### The cell beside a whole scan of `Big`, and `Big` alone

| Figure | A | B | B/A | C | C/A |
| --- | --- | --- | --- | --- | --- |
| Whole scan of `Big` beside the cell, s | 65.1 [49.6, 86.5] | 65.8 [49.0, 85.8] | 1.01 | 36.0 [35.2, 36.5] | **0.55** |
| The cell's insert p99 beside it, ms | 21.2 [18.4, 24.1] | 21.0 [18.2, 24.5] | 0.99 | 5.3 [4.6, 6.8] | **0.25** |
| The cell's read p99 beside it, ms | 3.06 [2.78, 3.49] | 3.08 [2.69, 3.55] | 1.01 | 3.19 [2.89, 3.48] | 1.04 |
| The paced stream's insert p99 during the scan, ms | 17.5 [15.1, 20.4] | 17.9 [15.3, 20.5] | 1.02 | 3.5 [3.3, 4.2] | **0.20** |
| `Big` alone, partitions a second | 65,360 [64,260, 66,210] | 65,330 [63,600, 66,020] | 1.00 | 92,740 [91,960, 92,950] | **1.42** |
| Node cpu a 1,000 partitions, `Big` alone, ms | 89.3 [87.6, 90.5] | **92.4** [91.5, 94.3] | **1.03** | 64.5 [64.0, 65.5] | **0.72** |
| europa's share of the pages beside the cell | 0.55 [0.54, 0.57] | 0.55 [0.53, 0.57] | 0.99 | 0.48 [0.48, 0.50] | **0.88** |
| Zen1 partitions a device read, `Big` alone | 23.2 [23.0, 23.3] | 23.1 [23.0, 23.2] | 1.00 | 22.6 [22.5, 22.9] | **0.97** |
| The cell alone, read p99, ms | 3.54 [2.92, 4.33] | 3.61 [2.76, 4.56] | 1.02 | 2.38 [2.35, 2.52] | **0.67** |
| The cell alone, insert p99, ms | 20.3 [18.1, 22.9] | 20.4 [17.8, 23.7] | 1.00 | 3.4 [3.2, 3.6] | **0.17** |

In bold, the ranges are disjoint from A's. The cell's operations a second were the offered rate on every side (2,900
inserts and 2,900 reads, within 0.2%).

### The cell alone, its own rounds

| Figure | A | B | C | C/A |
| --- | --- | --- | --- | --- |
| `rw50` insert p50, ms | 9.67 [8.86, 10.51] | 9.69 [8.82, 10.55] | 1.46 [1.44, 1.46] | **0.15** |
| `rw50` insert p99, ms | 19.7 [17.0, 21.9] | 19.5 [16.8, 21.8] | 3.07 [3.04, 3.12] | **0.16** |
| `rw50` read p99, ms | 2.11 [2.10, 2.13] | 2.11 [2.09, 2.14] | 2.12 [2.11, 2.13] | 1.01 |
| `insert100` insert p99, ms | 20.2 [17.1, 21.8] | 19.3 [16.8, 21.8] | 3.10 [3.00, 3.15] | **0.15** |
| WAL appends a sync, titan | 3.76 [3.76, 3.78] | 3.73 [3.71, 3.79] | 0.63 [0.62, 0.63] | **0.17** |

B moved no figure of the cell's own rounds past its ranges.

The run's operations failed six times in all, every one `NotLeader`: 2 on A, 3 on B, 1 on C. Each was a write meeting a
lead mid-hand-off, counted where it happened, since the bench retries nothing. The closed-loop quick passes had them
too.

## Against the predictions

| Prediction | Held? |
| --- | --- |
| 1. The poll ring takes the archives' reads: under half an interrupt a request on B, on every host | **No, in size.** It took them, 0.92 to 0.67 to 0.70 on the Zen1 hosts and 0.95 to 0.84 on europa, but never under half: the WAL's writes and flushes keep theirs, its flushes alone a fifth of a 970 EVO's requests in a Big capture |
| 2. A scan's own rate moves little: `Big` alone 1.0 to 1.2 times, the scan beside the cell 0.85 to 1.0 | **Held.** 1.00 and 1.01, the ranges overlapping; the second a hair past its band's top |
| 3. The shards spend more cpu on a scan, at least 1.3 times, disjointly | **No, in size.** 1.03 times, disjoint: a spinning executor costs far less than a scan's own work a partition |
| 4. The cell is unchanged on B | **Held.** Every cell figure of B's overlaps A's; the 970 EVOs kept their eight interrupt-driven queues |
| 5. The flushes leave the scan's drive on C, under a tenth of A's | **Held.** Under a thousandth |
| 6. The scan beside the cell takes 0.6 to 0.8 times A's | **Beyond its band.** 0.55: on C a scan beside the cell took 1.11 times the time its rate alone implies, where A's took 1.42 |
| 7. The cell beside the scan reads faster (read p99 under 2.5 ms) and inserts much faster | **Half.** Its insert p99 fell to a quarter, under 15 ms; its read p99 did not move (3.06 against 3.19 ms) |
| 8. `Big` alone is unchanged on C | **No.** 1.42 times as fast. "Alone" is the paced `Keyword` stream's 200 inserts a second beside the scan, whose syncs landed on the 970 EVO on A |
| 9. The cell alone inserts much faster and reads as before | **Held.** Insert p99 a sixth; `rw50`'s read p99 overlapping in its own rounds, though the Big round's cell alone read a third sooner |

## What it says for an operator

- **Polled NVMe queues buy a scan on Shoal's walk nothing.**
  - *Why.* A scan reads runs of about 23 partitions a read, so a 970 EVO serves only a couple of thousand of its reads
    a second. The pace binds the scan at its share of the device's time, and a read saved its interrupt saves a few
    µs of a read that takes about a hundred.
  - *What it costs.* The executors spin while reads are in flight, and that cost 3% more node cpu a partition.
  - *Where the risk is.* ~~Polling through device-mapper oopsed Ubuntu's 7.0.0-34 (item 465), so on an LVM root it
    needs a kernel known to poll there safely.~~ Glommio never polls a device-mapper volume since
    [Resolved #465](../../appendix/resolved/polled-reads-through-device-mapper.md), so on an LVM root polling reaches none
    of a node's files.
  - *How it is set.* It is set at boot, never by a live reset.
- **A WAL on a device of its own buys both.**
  - *Where a host has the device.* Point `latency_sensitive` at it and leave `throughput_sensitive` with the archives.
  - *What the lab's upper bound bought.* A scan beside a writing foreground ran at nearly its speed alone, and the
    foreground's synced writes answered several times sooner at their tail.
  - *What a real second drive would give.* It still pays a flush a sync, off the drive the archives are on. So the
    scan's gain is the same in kind, and the inserts' is smaller than the null device's.
  - *What moves with it.* The `latency` root carries the archive maps and the control log too.
- **What neither buys: the foreground's reads beside a scan.** With the flushes gone, the scan read faster within the
  same share of its device's time ([F128](../../features/device-time-pace.md)). So the cell's gets waited behind scan
  reads as long as they had waited behind flushes. Only a smaller share buys those reads anything, which is
  [X43](spikes.md#x43-latency-levels-priced)'s question ([answered](latency-levels-priced.md) 2026-12-25).

## Limitations

- **The null device flatters the WAL apart.** It is an upper bound: a second 970 EVO would still pay a flush a sync,
  so the cell's inserts on side C are faster than a real second drive would make them.
- **The polled side runs in blocks of two**, where the other two alternate round by round, since each switch is a
  boot.
- **One poll queue count.** `nvme.poll_queues=4` was the only count measured.
- **Polled through device-mapper on one kernel only.** The Zen1 hosts' archives are on LVM, so polling was measured
  through dm-linear on 7.0.0-44 alone, and europa's Optane, a partition, beside them. Since
  [Resolved #465](../../appendix/resolved/polled-reads-through-device-mapper.md) glommio never polls an LVM volume, so
  side B cannot be run again on these hosts as it was: a polled side now needs the archives on a plain partition.
- **The cell is offered a fixed load, not run as a closed loop**, unlike every M23 and M25 round before it. A side
  that answers faster carries no more load here, which is the comparison asked for, but these figures are not those
  rounds'.
- **europa keeps its WAL on its Optane** on side C, as every side does. Its drive flushes nothing, so the WAL apart is
  the Zen1 hosts' alone.

## Found on the way

- **A controller reset does not add poll queues on these hosts' kernel** (7.0). `poll_queues` is writable, but a
  reset keeps the queue count the drive was probed at, so an operator must set it at boot or bind the drive again.
- **[Resolved #465](../../appendix/resolved/polled-reads-through-device-mapper.md)**:
  on Ubuntu's 7.0.0-34 a polled read through a device-mapper volume oopsed the kernel, and glommio ~~polls any file
  whose device reads `io_poll` 1, an LVM volume's included~~ never polls a stacked device since.
- **[F170](../../features/bench-offered-rate.md)**: the bench's main load could not be offered a rate, so two sides
  that answer at different speeds never carried one load. Built for this run.
- **A null_blk polls by default**, and europa's Optane gives interrupt-driven queues up for poll queues where the 970
  EVOs add them; the harness handles both.

## Related

- [W42](scan-speed.md), whose factor A and levers this prices.
- [O171](../../appendix/optimizations.md#o171-a-nodes-syncs-sent-from-fewer-cpus-go-through-fewer-of-its-drives-queues),
  a drive's queues and a node's syncs.
- [O147](../../appendix/optimizations.md#o147-each-shards-io_uring-workers-run-on-the-shards-own-cpu), whose three-side
  A/B this copies.
- [F128](../../features/device-time-pace.md), the share that holds a scan to its device's time.
- [Tuning](../../operations/tuning.md), where an operator reads the result.
