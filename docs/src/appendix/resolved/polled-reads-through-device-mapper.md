# 465. A polled read through device-mapper oopsed Ubuntu's 7.0.0-34 kernel

## Symptom

In [X44](../../future-work/scans/host-settings-priced.md)'s second quick pass (2026-11-27), hyperion was booted at
`nvme.poll_queues=4` on Ubuntu's 7.0.0-34, with `/xfs` on an LVM volume (`dm-1`, dm-linear over `nvme0n1p3`). A
second into side B's first reads after a restart, a shard thread died in the kernel:

```text
BUG: kernel NULL pointer dereference, address: 0000000000000028
CPU: 5 UID: 101 PID: 4881 Comm: unnamed-8 Not tainted 7.0.0-34-generic #34-Ubuntu PREEMPT(lazy)
RIP: 0010:update_io_ticks+0x28/0xe0
 dm_io_acct+0x70/0x160
 __dm_io_complete+0x1b3/0x330
 dm_poll_bio+0xe6/0x110
 bio_poll+0x113/0x170
 iocb_bio_iopoll+0x32/0x50
 io_uring_classic_poll+0x25/0x50
 io_do_iopoll+0x213/0x440
 io_iopoll_check+0xf6/0x1d0
 __do_sys_io_uring_enter+0x149/0x410
```

The node left that shard's reads unanswered, and the bench timed out 94 of 3,000 sampled reads over nine minutes.
titan, the same machine, kernel and setup at the same moment, logged nothing that time, and neither did europa's
Optane, polled with no device-mapper above it.

## Cause

**Shoal's part: glommio polled a stacked device.** Glommio sends every DMA read and write of a file to its
executor's IOPOLL ring when the queue of the file's device reads `io_poll` 1 (`DmaFile::open_at`). A device-mapper
volume's queue reads 1 once the drive under it has poll queues, so every archive, map and order index on an LVM
volume was polled, though nothing had asked for it but the drive's boot setting.

**The kernel's part: device-mapper accounts against a bio it has handed away.** Read in upstream v7.0's source, each
step one line of the kernel, then tested on the lab ([Evidence](#evidence)):

1. **io_uring's first issue of a read is non-blocking.** It sets `IOCB_NOWAIT`, and `bio_set_polled`
   (`include/linux/bio.h`), which iomap's direct I/O calls for every polled read, marks the bio `REQ_NOWAIT` as well
   as `REQ_POLLED`. A block device's own direct I/O, a read of the volume itself, marks it so too
   (`__blkdev_direct_IO_async`, `block/fops.c`).
2. **The drive cannot take a read past 128 KiB whole.** dm-linear's clone reaches the 970 EVO's queue, whose
   `max_hw_sectors_kb` is 128, and must be split. `bio_split_rw_at` (`block/blk-merge.c`) will not split a
   `REQ_NOWAIT` bio ("We can't sanely support splitting for a REQ_NOWAIT bio. End it with EAGAIN"), so the clone ends
   `BLK_STS_AGAIN`.
3. **Device-mapper requeues the bio, then keeps using it.** `dm_poll_bio` completes the dm_io through
   `__dm_io_complete`, whose `dm_handle_requeue` takes a polled `BLK_STS_AGAIN` on a dm_io it did not split (dm-linear
   never splits) as a requeue. It clears `REQ_POLLED`, puts `io->orig_bio` on `md->deferred` and queues `md->work`:
   the stale `? queue_work_on` frame in every oops. `__dm_io_complete` then goes on to `dm_end_io_acct`, whose
   `dm_io_acct` reads `io->orig_bio->bi_bdev`.
4. **By then the bio may be freed.** `dm_wq_work` runs on another cpu and submits the bio again. Still `REQ_NOWAIT`,
   it ends `EAGAIN` at once, now unpolled, and io_uring takes the read back to retry from its worker. The bio goes back
   to its per-cpu cache, and `bio_put_percpu_cache` (`block/bio.c`) sets its `bi_bdev` to NULL ("Not necessary but
   helps not to iopoll already freed bios"). `dm_io_acct` hands that NULL to `bdev_end_io_acct`, and
   `update_io_ticks` faults reading its `bd_stamp`, 0x28 bytes in.

The polling thread dies inside an RCU read-side critical section, so the host then stalls on RCU, its logins with it.

## Evidence

**Established by running it, outside Shoal** (2026-12-10 and 11), with `i465-repro.sh`
(`shoal-spike-scan/results/x44/kernel/`, whose README quotes the job): fio's `O_DIRECT` reads and writes through
`IORING_SETUP_IOPOLL` (`hipri=1`), eight rings of 16 in flight, of files on XFS on a dm-linear volume carved beside
`/xfs` on titan's and hyperion's 970 EVOs, booted at `nvme.poll_queues=4`. A bpftrace probe counts `dm_wq_work`, the
deferred work of step 3, and `dm_wq_requeue_work`, a split dm_io's. Every run's job, probe, kernel log and verdict is
in `../shoal-benchmarks/shoal-spike-scan/results/x44/kernel/repro/`, one line a run in `runs.txt`.

Every row reads and writes files on XFS, but for those reading the volume itself (`RAW=1`): `/dev/mapper/...`,
`O_DIRECT` and read only, through the block device's own direct I/O rather than iomap's.

| Kernel | Reads | Host | Result | `dm_wq_work` runs |
| --- | --- | --- | --- | --- |
| 7.0.0-34 | most past 128 KiB | titan | oops 0.9 s after fio started, then seven in 7 s and RCU stalls until powered off | 3,390 |
| 7.0.0-34 | most past 128 KiB | hyperion | oops at 1.1 s, the same | 1,647 |
| 7.0.0-34 | most past 128 KiB | titan | oops at 0.5 s (panics armed) | 2,519 |
| 7.0.0-34 | most past 128 KiB | hyperion | oops at 2.7 s, then a panic and a boot | 5,435 |
| 7.0.0-34 | none past 128 KiB | titan | clean for 30 minutes, fio `err=0` | 0 |
| 7.0.0-34 | none past 128 KiB | hyperion | clean for 30 minutes, fio `err=0` | 0 |
| 7.0.0-38 | most past 128 KiB | titan | oops at 0.5 s | 3,200 |
| 7.0.0-38 | most past 128 KiB | hyperion | oops at 0.5 s | 2,607 |
| 7.0.0-42 | most past 128 KiB | titan | clean for 30 minutes, fio `err=0` | 0 |
| 7.0.0-42 | most past 128 KiB | hyperion | clean for 30 minutes, fio `err=0` | 0 |
| 7.0.0-44 | most past 128 KiB | titan | clean for 30 minutes, fio `err=0` | 0 |
| 7.0.0-44 | most past 128 KiB | hyperion | clean for 30 minutes, fio `err=0` | 0 |
| 7.0.0-48 | most past 128 KiB | titan | clean for 30 minutes, fio `err=0` | 0 |
| 7.0.0-48 | most past 128 KiB | hyperion | clean for 30 minutes, fio `err=0` | 0 |
| 7.0.0-48 | most past 128 KiB, of the volume itself | titan | oops at 0.4 s | 2,462 |
| 7.0.0-48 | most past 128 KiB, of the volume itself | hyperion | oops at 0.7 s | 3,419 |
| 7.0.0-48 | none past 128 KiB, of the volume itself | titan | clean for 30 minutes, fio `err=0` | 0 |
| 7.0.0-48 | none past 128 KiB, of the volume itself | hyperion | clean for 30 minutes, fio `err=0` | 0 |

- **Every oops is X44's:** `update_io_ticks+0x28`, `dm_io_acct`, the stale `? queue_work_on`, `__dm_io_complete`,
  `dm_poll_bio`, the same code bytes, `RDI` 0.
- **Every oops followed thousands of deferrals,** and no first-stage requeue (`dm_wq_requeue_work` 0 in every run),
  as step 3 says of a dm_io dm-linear did not split.
- **No read past 128 KiB, no deferral and no oops.** On the same 7.0.0-34 boots, the same load with every read and
  write at most 128 KiB ran 30 minutes clean on both hosts, about 1.5 TB read each, and `dm_wq_work` never ran. The
  oops needs a polled bio the drive must split, as step 2 says.
- **7.0.0-41's iomap fix moves the trigger and leaves the race.** Through XFS, 7.0.0-42, -44 and -48 ran 30 minutes
  clean on both hosts and `dm_wq_work` never ran: with "iomap: don't make REQ_POLLED imply REQ_NOWAIT", which Ubuntu
  took into 7.0.0-41, XFS's polled bios are no longer `REQ_NOWAIT`, and the drive's split of one never ends `EAGAIN`.
  Reading the volume itself on 7.0.0-48, through `block/fops.c`, which still marks a polled read `REQ_NOWAIT`, oopsed
  both hosts within a second, the same oops after thousands of deferrals. With no read past 128 KiB the same reads
  of the volume ran 30 minutes clean on 7.0.0-48 and `dm_wq_work` never ran: the drive's split is still the trigger.
- **No kernel tested is cleared to poll through device-mapper.** Files on XFS run clean from 7.0.0-41 on, but the
  newest, 7.0.0-48, still oopses reading a volume itself, and 7.0.0-42 and -44 were not read so.

**Reverting glommio's guard** (dropping `!self.stacked` from `BlockDevice::takes_polled_io`) fails
`stacked_devices_never_poll` at `assertion failed: !dm_dev.takes_polled_io()`.

## The fix

**Glommio never polls a stacked device** (the fork's `a063f96`, `glommio/src/sys/sysfs.rs`).
- `BlockDevice` records whether a device is stacked: a non-empty `slaves/` of its own sysfs directory, or, for a
  partition, of its whole device's. A device-mapper volume, an md array and a partition of either are stacked.
- `BlockDevice::polls(major, minor)` is `io_poll && !rotational && !memory_device && !stacked`, and
  `DmaFile::open_at` asks it. A file on an LVM volume is opened `O_DIRECT` on the main ring, completing by interrupt,
  whatever the drive under it was booted with.
- The unused `is_md` and its `subcomponents` are gone.

**The operator is told** ([Tuning](../../operations/tuning.md)): polled queues are still not worth taking for Shoal,
and the page says no kernel tested polls through device-mapper safely. 7.0.0-34 and -38 oops reading files on XFS,
and 7.0.0-48, the newest, still oopses reading a volume itself.

**The reproducer is kept** for the kernel's report, with its README's reading of the source.

## Alternatives rejected

- **Polling a stacked device on the kernels cleared.** None is cleared. 7.0.0-41's iomap fix keeps XFS's polled
  reads away from the race, but 7.0.0-48 still oopses on a polled read that reaches it another way, and a kernel's
  version does not name the fix: Ubuntu took the iomap patch as a stable one, while upstream v7.0's `bio_set_polled`
  still marks a polled bio `REQ_NOWAIT`. And polling bought Shoal nothing measurable (X44), so an allowlist would
  keep a risk for no gain.
- **The operator's page alone.** A node polls whatever its devices say. A host booted with poll queues for another
  program would have Shoal's LVM volumes polled without anyone choosing it.
- **Capping a polled read at the device's request size**, so no polled bio is split. It removes this kernel's trigger,
  but splits every walk read of a run, up to a mebibyte, into many, and leaves dm's race to any other `EAGAIN`.
- **Never polling at all.** Simpler, but the fault is device-mapper's. A polled plain partition, as europa's Optane is,
  has no dm_io to requeue and has never faulted.

## Invariants to uphold

- **A stacked device is never polled.** `BlockDevice::takes_polled_io` holds `!stacked`, and anything that chooses
  the IOPOLL ring for a file asks `BlockDevice::polls`.
- **Stacking is read from sysfs's `slaves/`**, of a partition's whole device for a partition. A volume that lists no
  devices under it is not taken as stacked.

## Still open

- **The kernel's race.** Upstream v7.0's `__dm_io_complete` still accounts against `io->orig_bio` after handing it to
  `md->work`, and `bio_set_polled` still sets `REQ_NOWAIT`. Ubuntu's 7.0.0-48 still oopses on a polled read of a
  volume itself (`RAW=1`). It is not reported upstream yet; the reproducer and its README are kept for that.
- **Kernels after 7.0.0-48** are untested.
- **A polled plain partition still polls**, as europa's Optane does. No fault has been seen there, and X44 found it
  buys nothing either.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `stacked_devices_never_poll` (`../glommio`, `sys::sysfs`) | Without `!self.stacked` its dm volume, `dm-1` over a partition, polls: `assertion failed: !dm_dev.takes_polled_io()`. A partition of an md array polls too |
| `i465-repro.sh run` (`shoal-spike-scan/results/x44/kernel/`) | Not a test of glommio's guard but of the kernel, which no glommio change reaches: on 7.0.0-34 it oopses both lab hosts within 3 s, and on 7.0.0-48 with `RAW=1` within 1 s |

## Related

- [X44](../../future-work/scans/host-settings-priced.md), which found it and priced polling at nothing.
- [Tuning](../../operations/tuning.md#if-a-node-scans-while-it-takes-writes), the operator's advice.
- `shoal-spike-scan/results/x44/kernel/README.md`, the reproducer and the source read line by line.
