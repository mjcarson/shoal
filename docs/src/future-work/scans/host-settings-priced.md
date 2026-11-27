# X44. Polled NVMe queues and the WAL apart, priced

**Filed 2026-11-27, not yet run.** This page holds X44's record: its run, its figures against
[the predictions](../../../../shoal-spike-scan/results/x44/predictions.md) written before it, and what each setting
says for an operator. The sections below the method are written once the run is in.

## The question

[W42](scan-speed.md#the-levers-in-the-order-they-land) named two levers that are not Shoal's code. The scans plan
placed both after M23 ([beside the gates](milestones.md#beside-the-gates)), to be priced on the rebuilt walk:

- **Polled NVMe queues on a host.** Glommio keeps an IOPOLL ring an executor. A file goes to it when the queue of
  the device its filesystem is on reads `io_poll` 1 and the device is neither rotational nor memory
  (`glommio/src/io/dma_file.rs`). Then every DMA read and write of it is reaped by polling, never by an interrupt:
  an archive's, a map run's and an order index's. No lab drive had any on 2026-10-29
  ([what a partition costs](scan-speed.md#what-a-page-does-for-each-partition)), and runs have since cut the ring's
  share of a node's samples from about a quarter to under a tenth.
- **The WAL on a device of its own.** A node's `latency` root holds its WAL, its checkpoints, its control log and
  its tables' archive maps. Its `throughput` root holds the archives. On the lab both are one directory on one
  drive, so the cell's synced flushes land on the drive a scan reads: W42's factor A, worth 2.5 to 3.1 times on a
  Zen1 page.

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

Both Zen1 hosts had a newer kernel installed and not booted, so every boot of the run is pinned to the kernel they ran
(7.0.0-34), and they are left on it. Every host is booted, or its Optane bound, once for the run before the first
round, so no side runs on a host that has been up for weeks while another runs on one booted that morning. A
polled side's two rounds run together, so each Zen1 host boots five times.

**The WAL apart is an upper bound.** titan and hyperion each have one SSD. Their WAL's device apart is a null_blk
of 6 GiB in memory, with XFS mounted with discard: a device whose flushes cost nothing, as a drive with power-loss
protection nearly does. It is made fresh for each of the side's clusters. The `latency` root is on it, so the
control log and the archive maps move with the WAL, and the archives stay on `/xfs`. europa's WAL stays on its
Optane, which writes through and flushes nothing.

**What each round records.** Each round's drives are read at its start, before its measured capture and after it
(`m23-dev-snap.sh`, read by `x44-report.py`):
- each NVMe drive's, volume's and null device's counters;
- each controller's interrupts;
- each drive's hardware queues by type, and each device's `io_poll`.

Every boot's queue split is in the run's host changes. A boot that polls nothing it should, or that leaves a drive
fewer interrupt-driven queues than it had (O171's cost), stops the run.

## The figures

To be written from the run.

## Against the predictions

To be written from the run.

## What it says for an operator

To be written from the run.

## Limitations

- **The null device flatters the WAL apart.** It is an upper bound: a second 970 EVO would still pay a flush a sync,
  so the cell's inserts on side C are faster than a real second drive would make them.
- **The polled side runs in blocks of two**, where the other two alternate round by round, since each switch is a
  boot.
- **One poll queue count.** `nvme.poll_queues=4` was the only count measured.

## Found on the way

- **A controller reset does not add poll queues on these hosts' kernel** (7.0). `poll_queues` is writable, but a
  reset keeps the queue count the drive was probed at, so an operator must set it at boot or bind the drive again.

## Related

[W42](scan-speed.md), whose factor A and levers this prices; [O171](../../appendix/optimizations.md#o171-a-nodes-syncs-sent-from-fewer-cpus-go-through-fewer-of-its-drives-queues),
a drive's queues and a node's syncs; [O147](../../appendix/optimizations.md#o147-each-shards-io_uring-workers-run-on-the-shards-own-cpu),
whose three-side A/B this copies; [Tuning](../../operations/tuning.md), where an operator reads the result.
