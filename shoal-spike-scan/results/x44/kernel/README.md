# X44's kernel oops: a polled read through device-mapper

Kept so a later session can write a fix for the kernel, or a reproducer worth sending upstream.
This is the evidence as found, the setup that hit it, and what it points at. Shoal's side is item 465
(`docs/src/appendix/known-issues.md`).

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
- **A lead, not checked: the bios are split.** The 970 EVO and the volume both report `max_sectors_kb` 128 and
  `max_hw_sectors_kb` 128 (`hyperion-host-facts.txt`). Shoal's walk reads an archive's runs whole, up to a mebibyte a
  read, 16 in flight a device, so the polled bios dm saw were split at 128 KiB. Splitting a polled bio, and completing
  a dm_io by polling while its clones complete elsewhere, is the delicate path to read first: `dm_poll_bio`,
  `dm_poll_dm_io`, `__dm_io_complete` and `dm_io_acct` in `drivers/md/dm.c`, against `bio_split_to_limits` and
  `REQ_POLLED`.
- **What issued them.** The reads were glommio's: `O_DIRECT` reads of XFS files through `IORING_SETUP_IOPOLL`, of
  512-byte aligned buffers, `read_at` and the fork's `read_into_at`. Merges' DMA writes were on the same ring.
  Buffered WAL writes and every `fdatasync` were on the interrupt-driven main ring.
- **Not reproduced on demand yet.** It struck once, on one of two identical hosts, a second into the bench's first
  reads after a restart: `--preloaded`'s sampled gets of archived partitions, and the archive maps' pages they look
  up. Which reads were in flight, and whether any was past 128 KiB, is not known. Merges' writes may have been in
  flight too.

## The kernels

| Host | Kernel | Polled through dm | Result |
| --- | --- | --- | --- |
| hyperion | 7.0.0-34-generic (Ubuntu 7.0.0-34.34) | yes, `/xfs` on dm-1 | the oops above |
| titan | 7.0.0-34-generic | yes, `/xfs` on dm-1 | nothing logged |
| europa | 7.0.0-38-generic | no, `/optane` on a partition | nothing logged |
| titan, hyperion | 7.0.0-44-generic | yes, `/xfs` on dm-1 | nothing logged: X44's third quick pass, one polled side-round each (a Big round's preload, its restart and every arm, then a cell round), 2026-11-27 02:49 to 02:54 |

7.0.0-44 is the next kernel the Zen1 hosts had installed. One clean pass is no proof it fixed the fault, which struck
once on one host of two. X44's rounds run on it, every round's end checking each host's kernel log, and any report is
kept whole under `kernel/` beside this file.

## Files

- `hyperion-7.0.0-34-boot.log`: `journalctl -k -b -1` of the boot that oopsed, ISO timestamps.
- `hyperion-7.0.0-34-node.log.gz`: the side node's journal from 02:03 on that boot.
- `hyperion-host-facts.txt`: the host's storage as it stands, taken on its next 7.0.0-34 boot (not polled):
  `lsblk`, `dmsetup table` and `info`, `xfs_info /xfs`, every queue attribute of `nvme0n1` and `dm-1`, nvme's and
  dm_mod's parameters.
