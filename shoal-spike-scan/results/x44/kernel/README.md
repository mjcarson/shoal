# X44's kernel oops: a polled read through device-mapper

Kept so a later session can write a fix for the kernel, or a reproducer worth sending upstream.
This is the evidence as found, the setup that hit it, what it points at, and a reproducer that confirmed it. Shoal's
side was item 465, ~~`docs/src/appendix/known-issues.md`~~ resolved since
(`docs/src/appendix/resolved/polled-reads-through-device-mapper.md`): glommio never polls a stacked device.

## What happened

**7.0.0-34** (2026-11-27 02:04:45 UTC): X44's second quick pass, side B, on hyperion.
- **The setup.** hyperion was booted with `nvme.poll_queues=4` on its kernel command line, and its 970 EVO came up
  `8/0/4 default/read/poll queues`. `/xfs`, an XFS on the LVM volume `ubuntu--vg-xfs` (`dm-1`, linear over
  `nvme0n1p3`), read `io_poll` 1 at boot with no table reloaded.
- **The oops.** A Shoal node's shard thread (`unnamed-8`, glommio's executor, pinned to cpu 5) was reading its tables'
  archives through glommio's IOPOLL ring. It hit a NULL pointer dereference inside `io_uring_enter`'s polling.
- **What it took down.** The thread died in the kernel. Its node stopped answering the reads that shard owned, and the
  bench timed out 94 of 3,000 sampled reads over nine minutes. The capture failed.
- **The other hosts.** titan, the same hardware, the same kernel and the same setup at the same moment, logged
  nothing. europa (7.0.0-38), whose polled Optane is a plain partition with no device-mapper above it, logged nothing.

```text
BUG: kernel NULL pointer dereference, address: 0000000000000028
#PF: supervisor read access in kernel mode
#PF: error_code(0x0000) - not-present page
Oops: Oops: 0000 [#1] SMP NOPTI
CPU: 5 UID: 101 PID: 4881 Comm: unnamed-8 Not tainted 7.0.0-34-generic #34-Ubuntu PREEMPT(lazy)
Hardware name:  /FS-FP5V, BIOS 5.13 07/10/2018
RIP: 0010:update_io_ticks+0x28/0xe0
Code: 90 90 0f 1f 44 00 00 89 d1 eb 1f 90 66 66 2e 0f 1f 84 00 00 00 00 00 66 66 2e 0f 1f 84 00 00 00 00 00 48 8b 47 10 48 8b 78 40 <48> 8b 57 28 ...
RDI: 0000000000000000 (the first argument, NULL; the fault reads 0x28 off it)
Call Trace:
 ? bdev_end_io_acct+0x73/0x280
 dm_io_acct+0x70/0x160
 __dm_io_complete+0x1b3/0x330
 dm_poll_bio+0xe6/0x110
 bio_poll+0x113/0x170
 iocb_bio_iopoll+0x32/0x50
 io_uring_classic_poll+0x25/0x50
 io_do_iopoll+0x213/0x440
 ? iomap_dio_bio_end_io+0x23/0x70
 ? __dm_io_complete+0x168/0x330
 io_iopoll_check+0xf6/0x1d0
 __do_sys_io_uring_enter+0x149/0x410
```

The whole report, with the boot that led to it, is `hyperion-7.0.0-34-boot.log` (from line 1123). The node's
own log of the window is `hyperion-7.0.0-34-node.log.gz`.

## What it points at

- **The faulting read.** `update_io_ticks(part, now, end)` is called with `part` NULL: the code loads a pointer from
  `[rdi+0x10]`, then `[rax+0x40]`, then faults at `[rdi+0x28]` with RDI 0. `dm_io_acct` is accounting a dm_io that
  `__dm_io_complete` finishes from `dm_poll_bio`, so on the polled path the block device it accounts against is gone
  or was never set.
- **A lead, checked since (see [The cause](#the-cause)): the bios are split.** The 970 EVO and the volume both report `max_sectors_kb` 128 and
  `max_hw_sectors_kb` 128 (`hyperion-host-facts.txt`). Shoal's walk reads an archive's runs whole, up to a mebibyte a
  read, 16 in flight a device, so the polled bios dm saw were split at 128 KiB. Splitting a polled bio, and completing
  a dm_io by polling while its clones complete elsewhere, is the delicate path to read first: `dm_poll_bio`,
  `dm_poll_dm_io`, `__dm_io_complete` and `dm_io_acct` in `drivers/md/dm.c`, against `bio_split_to_limits` and
  `REQ_POLLED`.
- **What issued them.** The reads were glommio's: `O_DIRECT` reads of XFS files through `IORING_SETUP_IOPOLL`, of
  512-byte aligned buffers, `read_at` and the fork's `read_into_at`. Merges' DMA writes were on the same ring.
  Buffered WAL writes and every `fdatasync` were on the interrupt-driven main ring.
- ~~**Not reproduced on demand yet.**~~ Reproduced on demand since, outside Shoal, within a second on both hosts
  ([The reproducer](#the-reproducer)). It had struck once, on one of two identical hosts, a second into the bench's
  first reads after a restart: `--preloaded`'s sampled gets of archived partitions, and the archive maps' pages they
  look up. Which reads were in flight, and whether any was past 128 KiB, is not known. Merges' writes may have been in
  flight too.

## The reproducer

`i465-repro.sh`, beside this file, reproduces it with fio alone, no Shoal: `O_DIRECT` reads polled through io_uring's
IOPOLL ring, of files on XFS on a dm-linear volume over an NVMe drive booted with poll queues. Run from the
repository root on europa, it works on titan and hyperion at once:

1. `snapshot`, then `hold`: tmdb's node is disabled (a polled boot would start it polling `/xfs`), and the
   maintenance timers are stopped.
2. `prepare`: a volume of its own, `ubuntu-vg/i465` (20 GiB of the free space beside `/xfs`, so the same dm-linear
   mapping over `nvme0n1p3`), XFS on it at `/mnt/i465`, and fio's files laid out. `/xfs` is never touched.
3. `boot <kver>`: installs that kernel if it is missing, then a GRUB drop-in boots it at `nvme.poll_queues=4`. It
   checks the boot's `8/0/4 default/read/poll queues` and `io_poll` 1 on the drive and on the volume.
4. `run <secs>`: the job below, with a bpftrace probe beside it, watched every ten seconds until the kernel reports a
   fault or the job ends. Each run's job, probe, kernel log, fio's output and verdict are kept in
   `../shoal-benchmarks/shoal-spike-scan/results/x44/kernel/repro/<host>-<kver>-<n>/`, and its line in `runs.txt`
   there.
5. `restore`, then `verify`: every change undone, the kernels it installed removed, tmdb's node started again.

The job, as `run 1800` writes it (`job` prints it):

```ini
[global]
ioengine=io_uring
hipri=1
fixedbufs=1
registerfiles=1
direct=1
directory=/mnt/i465
size=2g
rw=randrw
rwmixread=90
bssplit=4k/10:64k/10:128k/10:256k/20:512k/20:1m/30
iodepth=16
numjobs=8
cpus_allowed=0-7
cpus_allowed_policy=split
norandommap=1
randrepeat=0
time_based=1
runtime=1800
group_reporting=1

[i465]
```

- **Why this job.** It is glommio's reads of Shoal's archives: `O_DIRECT` through `IORING_SETUP_IOPOLL`
  (`hipri=1`), registered buffers and files, 16 in flight a ring as Shoal's walk has a device, one ring a cpu. Most
  reads are past the drive's 128 KiB request cap, each still one bio. A tenth are writes on the same ring, as merges'
  were.
- **The probe** counts device-mapper's two kinds of deferred work: `dm_wq_work` submits again the bios on
  `md->deferred`, and `dm_wq_requeue_work` the dm_ios a first-stage requeue keeps. It prints the first three of each
  as they happen, since an oops follows within a second.
- **The oops kills its thread inside an RCU read-side critical section.** Each host then stalls, logins and all, and
  the first run (no panics armed) needed both hosts powered off and on by hand. Since then a run sets
  `panic_on_rcu_stall`, `hung_task_panic`, `softlockup_panic`, `hardlockup_panic` and `kernel.panic=10`, but not
  `panic_on_oops`, so the oops reaches the journal first. The RCU stall a minute later panics the host, and the run
  reads the boot's kernel log once the host is back. kdump is not used: the hosts reserve its memory but have
  `USE_KDUMP=0`.
- **Knobs.** `BSSPLIT` sets the job's sizes, `JOBS` and `FIO_CPUS` its rings and their cpus, and `CONTEND=1` adds a
  busy loop on every cpu. `RAW=1` reads the volume itself, `filename=/dev/mapper/ubuntu--vg-i465` with
  `rw=randread` in place of the files, through the block device's own direct I/O (`block/fops.c`) rather than XFS's
  (iomap). fio is then run `--readonly`, which it takes on its command line only: a job that names it is refused.

## Results

Every run, from `runs.txt`: the time from fio's start to the first fault the kernel reports, and how often
`dm_wq_work` ran. `dm_wq_requeue_work` never ran in any. A run is clean when it lasted its whole time with no report
and fio ended `err=0`, each clean run reading 1.49 to 1.63 TB a host (fio's 1,387 to 1,516 GiB).

| Kernel | Load | titan | hyperion | `dm_wq_work`, titan / hyperion |
| --- | --- | --- | --- | --- |
| 7.0.0-34 | files, most past 128 KiB; no panics armed | oops at 0.9 s, seven in 7 s, then RCU stalls until powered off | oops at 1.1 s, the same | 3,390 / 1,647 |
| 7.0.0-34 | files, most past 128 KiB | oops at 0.5 s | oops at 2.7 s, then a panic and a boot | 2,519 / 5,435 |
| 7.0.0-34 | files, none past 128 KiB | clean, 30 min | clean, 30 min | 0 / 0 |
| 7.0.0-38 | files, most past 128 KiB | oops at 0.5 s | oops at 0.5 s | 3,200 / 2,607 |
| 7.0.0-42 | files, most past 128 KiB | clean, 30 min | clean, 30 min | 0 / 0 |
| 7.0.0-44 | files, most past 128 KiB | clean, 30 min | clean, 30 min | 0 / 0 |
| 7.0.0-48 | files, most past 128 KiB | clean, 30 min | clean, 30 min | 0 / 0 |
| 7.0.0-48 | the volume, most past 128 KiB | oops at 0.4 s | oops at 0.7 s | 2,462 / 3,419 |
| 7.0.0-48 | the volume, none past 128 KiB | clean, 30 min | clean, 30 min | 0 / 0 |

Every oops is the one above: `update_io_ticks+0x28`, `dm_io_acct`, a stale `? queue_work_on`, `__dm_io_complete`,
`dm_poll_bio`, the same code bytes and `RDI` 0. 7.0.0-48's first `RAW=1` run (its run 2) never ran: fio refused the
job's `readonly=1`.

## The cause

Read in upstream v7.0's source, then tested by the runs below. Each step is one line of the kernel:

1. **io_uring's first issue of a read is non-blocking.** It sets `IOCB_NOWAIT`, and `bio_set_polled`
   (`include/linux/bio.h`) then marks the polled bio `REQ_NOWAIT` as well as `REQ_POLLED`. iomap's direct I/O calls it
   for every polled read. A block device's own direct I/O, `__blkdev_direct_IO_async` (`block/fops.c`), marks a
   polled read `REQ_NOWAIT` from `IOCB_NOWAIT` itself.
2. **The drive cannot take the read whole.** dm-linear's clone of a read past 128 KiB reaches the 970 EVO's queue,
   whose `max_hw_sectors_kb` is 128, so it must be split. `bio_split_rw_at` (`block/blk-merge.c`) will not split a
   `REQ_NOWAIT` bio: "We can't sanely support splitting for a REQ_NOWAIT bio. End it with EAGAIN". The clone ends
   `BLK_STS_AGAIN`.
3. **Device-mapper requeues the polled bio and keeps using it.** `dm_poll_bio` completes the dm_io, and
   `__dm_io_complete` calls `dm_handle_requeue`. A polled `BLK_STS_AGAIN` on a dm_io dm did not split itself (dm-linear
   never does) clears `REQ_POLLED`, puts `io->orig_bio` on `md->deferred` and queues `md->work`: the stale
   `? queue_work_on` frame in the oops. `__dm_io_complete` then goes on to `dm_end_io_acct`, whose `dm_io_acct` reads
   `io->orig_bio->bi_bdev`.
4. **By then the bio may be gone.** `dm_wq_work` runs on another cpu and submits the bio again. It is still
   `REQ_NOWAIT`, so it ends `EAGAIN` again, now unpolled, and io_uring takes the read back to retry it from its
   worker. The bio is freed into its per-cpu cache, and `bio_put_percpu_cache` (`block/bio.c`) sets its `bi_bdev` to
   NULL ("Not necessary but helps not to iopoll already freed bios"). `dm_io_acct` passes that NULL to
   `bdev_end_io_acct`, and `update_io_ticks` faults reading its `bd_stamp` at offset 0x28.

What the runs add:

- **The deferred work ran thousands of times a second.** `dm_wq_work` ran 3,390 times on titan and 1,647 on hyperion
  in the second before their first oops, and `dm_wq_requeue_work` never: each a polled read sent back through
  `md->deferred`.
- **No read past 128 KiB, no deferral and no oops.** The same load on the same 7.0.0-34 boot, with every read and
  write at most 128 KiB (`BSSPLIT=4k/40:64k/30:128k/30`), ran 30 minutes clean on both hosts: `dm_wq_work` 0, no
  report, fio `err=0`, about 1.5 TB read a host. So the oops needs a polled bio the drive must split, as step 2 says.
- **7.0.0-41's iomap fix takes XFS's reads out of it, and leaves the race.** Ubuntu took "iomap: don't make
  REQ_POLLED imply REQ_NOWAIT" into 7.0.0-41 (its changelog; 7.0.0-41 itself is not in the archive, and -42 is
  the first tested). On 7.0.0-42, -44 and -48 the files' load ran 30 minutes clean and `dm_wq_work` never ran: a
  polled bio that is not `REQ_NOWAIT` is split, not ended `EAGAIN`. Reading the volume itself on 7.0.0-48, whose
  polled reads `block/fops.c` still marks `REQ_NOWAIT`, oopsed both hosts within a second after thousands of
  deferrals. With no read past 128 KiB the same reads of the volume ran 30 minutes clean on both hosts and
  `dm_wq_work` never ran, so on 7.0.0-48 too the drive's split is the trigger.

## The kernels

| Host | Kernel | Polled through dm | Result |
| --- | --- | --- | --- |
| hyperion | 7.0.0-34-generic (Ubuntu 7.0.0-34.34) | yes, `/xfs` on dm-1 | the oops above |
| titan | 7.0.0-34-generic | yes, `/xfs` on dm-1 | nothing logged |
| europa | 7.0.0-38-generic | no, `/optane` on a partition | nothing logged |
| titan, hyperion | 7.0.0-44-generic | yes, `/xfs` on dm-1 | nothing logged: X44's third quick pass, one polled side-round each (a Big round's preload, its restart and every arm, then a cell round), 2026-11-27 02:49 to 02:54 |

7.0.0-44 is the next kernel the Zen1 hosts had installed. ~~One clean pass is no proof it fixed the fault, which
struck once on one host of two.~~ It did not fix it, but it keeps XFS's reads away from it: X44's polled reads were
glommio's of XFS files, which 7.0.0-41 and later no longer mark `REQ_NOWAIT` ([Results](#results)). X44's rounds ran on
it, every round's end checking each host's kernel log, and logged nothing.

Under the reproducer:

| Kernel | Files on XFS on dm-linear | The dm-linear volume itself |
| --- | --- | --- |
| 7.0.0-34 | oops, both hosts, within 3 s | not run |
| 7.0.0-38 | oops, both hosts, within 1 s | not run |
| 7.0.0-42 | clean, 30 min, both hosts | not run |
| 7.0.0-44 | clean, 30 min, both hosts | not run |
| 7.0.0-48 | clean, 30 min, both hosts | oops, both hosts, within 1 s; clean, 30 min, with no read past 128 KiB |

No kernel tested is cleared to poll through device-mapper. The hosts were left on 7.0.0-48, their default, on
2026-12-11.

## Files

- `hyperion-7.0.0-34-boot.log`: `journalctl -k -b -1` of the boot that oopsed, ISO timestamps.
- `hyperion-7.0.0-34-node.log.gz`: the side node's journal from 02:03 on that boot.
- `hyperion-host-facts.txt`: the host's storage as it stands, taken on its next 7.0.0-34 boot (not polled):
  `lsblk`, `dmsetup table` and `info`, `xfs_info /xfs`, every queue attribute of `nvme0n1` and `dm-1`, nvme's and
  dm_mod's parameters.
- `i465-repro.sh`: the reproducer ([The reproducer](#the-reproducer)).
- `../shoal-benchmarks/shoal-spike-scan/results/x44/kernel/repro/`: what it wrote. `runs.txt` has a line a run, and
  `host-changes.txt` every change it made to a host. Each `<host>-<kver>-<n>/` holds the run's `job.fio`,
  `probe.bt` and `probe.txt`, `fio.txt`, `host.txt` (`uname` and the command line), `start.txt` (the boot and its
  uptime as fio started), `kernel.log` (the boot's whole kernel log) and `verdict.txt`. The first runs' verdicts and
  start times were written by hand from their journals, as `runs.txt` says.
