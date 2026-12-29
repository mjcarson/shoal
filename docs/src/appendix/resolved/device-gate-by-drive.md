# 549. A solid state device's gate was its volume's, not its drive's

## Symptom

Found by [M40's exit](../../future-work/scans/m40-exit.md#row-4-a-rebuild-and-a-scrub-at-saturation) (2026-12-27) and
filed as item 549. On the tmdb schema's side cluster, `get100` of 1 MiB objects, a failed pool device's moves cut the
gets beside them from 242 a second to 130 at 2 in flight, their p99 from 21.3 ms to 86.9, and at 16 in flight from 413 a
second to 355, their p99 from 159 ms to 224, past W7's budget. A deep scrub of the same pool cost them nothing.
[i549-cause](../../future-work/scans/m40-exit.md#item-549s-cause-isolated) (2026-12-27, four rounds a side at 2 in
flight) isolated the cause as the rebuild's own I/O at its unpaced rate: at the defaults the gets ran at 0.573 of their
rate before the failure and their p99 2.79 times; with every gate shut (`levels.bulk.hold: 1s`) at 0.832 and 1.50;
with the rebuild held to 16 MiB a second (`recovery_ceiling`) at 0.803 and 1.57.

The figure that named where it ran unpaced was titan's: its Bulk gate was open for 0.986 of the rebuild's takes at the
defaults (shut for 0.014), while hyperion's was shut for 0.57 and europa's for 0.84. **What this page fixes is that
gate's keying, a defect of its own; the gets' cost beside a rebuild it did not move** (*On the lab*, below), and that
stays item 549's on [Known Issues](../known-issues.md#549-a-failed-devices-rebuild-beside-light-gets-halves-their-rate-and-raises-their-p99-four-times).

## Cause

**A device's pace was keyed by its filesystem's `st_dev`, so every LVM volume of one drive had a gate of its own.**
`Paces::of_media` (`shoal-core/src/server/scans.rs`) found a path's device by `metadata().dev()` of it or the
nearest directory above it, and made or found the `TablePace` of that number. F175's gate on it is shut only by
Standard or Critical I/O counted on that same pace.

Titan and hyperion each have one 970 EVO, `nvme0n1`, split by LVM into `/` (`dm-0`, 252:0, where the tables' roots
are), `/xfs` (`dm-1`, 252:1, the first pool device) and `/xfs2` (`dm-2`, 252:2, the second). A failed device's copies
move by host, so the copies on titan's failed pool device were rewritten to `/xfs2`, 5.45 GiB. `/xfs2`'s pace saw
almost no Standard I/O of its own, since ~~the gets' reads and the WAL's syncs were counted on `/`'s pace and `/xfs`'s~~
the tables' WAL writes were counted on `/`'s pace, so its gate stayed open and the rebuild's writes went unpaced, up to
the solid state recovery ceiling of 256 MiB a second, on ~~the drive the gets read from~~ the drive the WAL writes to.
The fix's A/B found that titan's drive carries almost none of the gets' reads, which go to europa's and hyperion's
copies, so that open gate was not what cost them. A hold change could not reach it: `hold: 50ms` left titan's gate open for
0.977 of its takes, since the hold counts only from Standard I/O on the same pace.

The probe already walked from a filesystem's device to the disk under it (`devices/probe.rs`'s `disk_of`, through a
device mapper's slaves and a partition's parent) to read whether it is rotational, but only for that one fact; the pace
kept the volume's number. The defect is as old as F119's paces, which were made a device number each and said so as a
limitation (*a stack of device-mapper targets can give one disk two numbers, and so two paces*). It cost nothing
measurable until F175's gate let Bulk run unpaced wherever its pace saw no Standard I/O.

## Evidence

**Established by i549-cause's lab run and by reading the source, then reproduced by two tests** against the unfixed
keying (2026-12-28, `338166ef` with `Paces::of_volume` added as a seam still keyed by the volume, and the rows added).

- `two_volumes_of_one_drive_share_its_gate` names volumes 1 and 2 on drive 10, and volume 3 on drive 20
  (`Paces::with_drives`), and asks each volume's pace:

  ```text
  thread 'server::scans::tests::two_volumes_of_one_drive_share_its_gate' panicked at
  shoal-core/src/server/scans.rs:2807:9:
  two volumes of one drive have a pace each: 1 and 2
  ```

- `roots_on_volumes_of_one_drive_name_one_media` names two roots, on the temporary directory's filesystem and the
  crate's, as volumes of one drive, one `rotational` and one `solid_state`:

  ```text
  thread 'server::scans::tests::roots_on_volumes_of_one_drive_name_one_media' panicked at
  shoal-core/src/server/scans.rs:2843:14:
  two media for one drive were taken: Paces { ..., media: [(40, true), (31, false)], volumes: Mutex { data: [(40,
  18446744073709551615), (31, 18446744073709551615)], ... }, devices: Mutex { data: [], ... } }
  ```

After the fix both pass, with every other test of `server::scans` and `devices::probe` (30). The probe's new row,
`a_volumes_drive_is_the_whole_disk_under_it`, passes on europa before and after, since it tests the probe alone:
every block device sysfs lists is on a whole disk, `nvme0n1p3` and `dm-0` on `nvme0n1`, `nvme1n1p1` on `nvme1n1`,
and `/proc`'s anonymous device on none.

**On the lab** (2026-12-28, 06:51 to 08:06, four rounds a side, [the report](../../../shoal-spike-scan/results/m40/i549-fix-drivers.md),
its predictions and their addendum committed before the counted rounds in
[i549-fix-predictions.md](../../../shoal-spike-scan/results/m40/i549-fix-predictions.md)): the fix's parent, `338166ef`,
against the fix, `9c3b3718`, on i549-cause's harness at 2 and 16 in flight, titan's `/xfs` failed in every arm. Every
node of the fix's side keyed its volumes by their drive, titan's and hyperion's `/`, `/xfs` and `/xfs2` all as 259:0.
Medians over the rounds and their ranges:

| Figure | In flight | Before, a pace a volume | After, a pace a drive |
| --- | --- | --- | --- |
| Gets during the moves over before | 2 | 0.579 [0.495, 0.585] | 0.575 [0.516, 0.622] |
| Get p99 during over before | 2 | 3.53 [3.17, 5.76] | 3.94 [2.98, 4.86] |
| Titan's Bulk gate shut share | 2 | 0.013 [0.012, 0.025] | 0.028 [0.020, 0.042] |
| Gets during the moves over before | 16 | 0.855 [0.823, 0.891] | 0.882 [0.851, 0.898] |
| Get p99 during over before | 16 | 1.96 [1.20, 2.33] | 1.54 [1.17, 1.96] |
| The moves settled after | 16 | 103 s [91.1, 109] | **117 s [114, 123]** |

**The drive's gate changed nothing measurable in the gets beside the rebuild**, every pair overlapping, and W7's budget
of 1.10 times is missed at both. The one disjoint figure is the moves at 16 in flight, which settled about 14 s later.
The gate barely shuts on titan because its drive carries almost none of the gets' reads (about 1,600 on `/xfs` and
1,800 on `/xfs2` over an arm at 2 in flight), and its Standard I/O, about 130 a second during the failure, is the
tables' WAL on `/`, much of it the moves' own commits, which run in turn with each move's Bulk writes and so seldom end
within the 5 ms hold before the next one asks. So the fix is right about what a device is, and titan's per-volume gate
was not what let the rebuild cost the gets.

## The fix

**A device's pace is its drive's.** Every pace is keyed by the whole disk under the path's volume, so every volume of
one drive shares one gate.

- **`probe::drive_of(device)`** (`devices/probe.rs`) returns the whole disk's own number: `/sys/dev/block/M:m`
  names the block device, `disk_of` follows a device mapper's first slave and a partition's parent to the disk, and
  `/sys/class/block/<disk>/dev` gives its number. It returns none for an anonymous device ~~(btrfs, tmpfs, overlayfs,
  NFS)~~, which sysfs does not list, and for any device it does not list. Since
  [Resolved #541](root-media-unread.md) it takes the path too, and follows an anonymous device through the block device
  its mount names, as btrfs's names one, so it returns none only where the mount names none (tmpfs, overlayfs, NFS, ZFS). `probe` reads its disk through the same walk
  (`disk_name`) and is unchanged.
- **`Paces::of_media(path, rotational)`** resolves the path's volume, then `Paces::of_volume` maps it to its drive
  (`Paces::drive_of`) and makes or finds the drive's pace. A volume sysfs lists no drive under keeps its own number,
  as every pace was keyed before.
- **Each volume's drive is read once** and kept in the `Paces` (`volumes`), beside its paces. A pace is asked for at a
  table's or a slice's start and a root's at the node's, never by a query, so the lock costs no query.
- **One INFO line a volume**, as it is first seen: `a volume's I/O is paced by the drive under it`, with its path, its
  `major:minor` and its drive's, or `sysfs lists no drive under a volume, which is paced on its own`.
- **A root's named media is its drive's.** `Paces::with_media` maps each root by its drive, so two roots on volumes
  of one drive that name different media are refused at the start of a node whose scans are on, as two on one volume
  were, and said once at WARN by the object store's own paces with scans off (`own_paces`).
- **A test names a volume's drive** with `Paces::with_drives` (`cfg(test)`), read before sysfs.
- **An integration test finds a root's pace by its drive.** `utils::drive_of(path)` (`shoal/tests/utils.rs`) is
  `probe::drive_of` of the path's volume, or the volume's own number where sysfs lists none, as the node keys it.
  `ordered_pages.rs`'s two rows that read their index's or archives' device and `tablet_walk.rs`'s that reads its
  maps' did so by the filesystem's `st_dev`, and failed in the fix's workspace run on the Optane, whose XFS is a
  partition (259:1) of its drive (259:0); on europa's btrfs, an anonymous device, the two ~~are one~~ were one until
  [Resolved #541](root-media-unread.md) read btrfs through its mount, which keys it by `nvme0n1` too. `second_device_dir`
  takes a directory on another drive, not another volume, since two volumes of one drive are one device now.

What follows from it: **a device's depth, F128's floor share, the cost a byte its scans learn and a rotational disk's
ceiling and trickle are a drive's**, where they were a volume's. Two volumes of one drive no longer get a share each of
the drive's time, nor a ceiling each of a disk's bytes. `map_pace_beside` (`tables/walk.rs`, item 445), which gives a
scan page's map reads a pace of their own where its maps are on another device than its archives, now reads two
volumes of one drive as one device and paces them as one, which is what item 445 meant.

## Alternatives rejected

- **A lower solid state `recovery_ceiling`.** i549-cause measured 16 MiB a second holding the gets at 0.80 of their
  rate, but it settled the moves in 302 s against 91, on every device whether its drive is shared or not, and it leaves
  a gate open beside the drive's foreground. It stays a fallback for what is left
  ([item 549](../known-issues.md#549-a-failed-devices-rebuild-beside-light-gets-halves-their-rate-and-raises-their-p99-four-times)).
- **[O252](../optimizations.md#o252-a-solid-state-devices-hold-learned-from-what-an-open-gate-costs-its-standard-reads)'s
  learned hold.** A hold counts from Standard I/O on its own pace, so no hold reaches a volume the foreground never
  touches (50 ms left titan open for 0.977 of its takes). It is the other fallback.
- **The rebuild's destination paced as the source's**, or a move's writes counted on the failed device's pace. It mends
  this one path and leaves a scan of a table on `/xfs` beside gets on `/` with the same open gate.
- **Keying by the drive a pool device's `DeviceState` claims.** The claim probes only object devices; a table's roots
  and its WAL are found by path, and every path must reach one pace for the gate to see all of a drive's I/O.
- **Every device mapper slave a volume spans.** An LVM volume over two drives would need a pace that is two drives' at
  once, which no gate can be. It is keyed by its first slave, said under *Still open*.

## Invariants to uphold

- **Every path on one drive reaches one pace.** A new caller finds a pace through `Paces::of` or `of_media`, never by
  its own `st_dev`, or its I/O is counted on no pace the drive's other volumes see.
- **A pace's `device` is its drive's number, or a volume's where sysfs lists no disk under it.** Anything comparing
  two paces' devices (`map_pace_beside`) compares drives.
- **A media is its drive's.** Two roots on one drive name one media or none.
- **The drive is read at a pace's making, never on a query's path.**
- **A test or tool that finds a pace by its device names the drive** (`utils::drive_of` in the integration tests), never
  a path's `st_dev`, which differs from it on any partition or LVM volume.

## Still open

- **~~The rest of item 549, if the lab's A/B finds the gets beside a rebuild still past W7's budget with the drive's
  gate shut~~ All of item 549's cost.** The drive's gate left the gets beside a failed device's moves where they were,
  0.575 of their rate and 3.94 times their p99 at 2 in flight, past W7's budget. Where they wait is not established:
  the rebuild's source reads on europa and hyperion, whose gates were already shut for 0.6 to 0.96 of its takes, a
  link, or the failed device's own gets. It stays on
  [Known Issues](../known-issues.md#549-a-failed-devices-rebuild-beside-light-gets-halves-their-rate-and-raises-their-p99-four-times),
  drawn as `i549-rest`, with the fallbacks named on 2026-12-28: a lower solid state recovery ceiling (0.80 of the rate
  at 16 MiB a second, the moves settled in 302 s against 91) and
  [O252](../optimizations.md#o252-a-solid-state-devices-hold-learned-from-what-an-open-gate-costs-its-standard-reads)'s
  learned hold, which this A/B makes less likely to help, the source devices' gates being mostly shut already.
- **An anonymous device keeps a gate of its own volume**: ~~a btrfs subvolume's,~~ a tmpfs's, an overlay's, NFS's or
  a ZFS dataset's, whose mount names no block device. ~~europa's `/` is btrfs (`0:31`), so its paths there are paced
  apart from `nvme0n1`'s other partitions. Item 541 is the same probe failing to say whether such a device is
  rotational.~~ Since [Resolved #541](root-media-unread.md) a btrfs volume is followed through the block device its
  mount names, so europa's `/` (`0:31`) is paced as `nvme0n1`, and a root whose media stays unread is warned of.
- **A loop device is its own drive.** europa's `/optane2` is an XFS image on `/optane` through `loop0` (7:0), the
  side cluster's second pool device there, so its pace is apart from `/optane`'s (`nvme1n1`) though every byte of it
  lands on the Optane. Following a loop device to its backing file's drive is not done.
- **An LVM volume spanning drives is keyed by its first slave**, whichever `read_dir` lists first, so I/O on its other
  drive is counted on the first drive's pace.
- **A table root on a pool device's drive is still paced apart from that device's recovery ceiling**: the ceiling is
  the object store's, a slice's, and the pace is the drive's.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `shoal-core` `server::scans::tests::two_volumes_of_one_drive_share_its_gate` | Two volumes of one drive have a pace each, so a Standard read through one leaves Bulk open on the other, or the gate opens within the hold, or a volume on another drive is shut by it |
| `shoal-core` `server::scans::tests::roots_on_volumes_of_one_drive_name_one_media` | Two roots on volumes of one drive naming different media are taken, or a media named through one volume is not its drive's when the other volume asks |
| `shoal-core` `server::devices::probe::tests::a_volumes_drive_is_the_whole_disk_under_it` | A block device's drive is a partition or a device mapper target rather than the whole disk under it, a whole disk is not its own drive, or an anonymous device is given one |
| `ordered_pages.rs` `an_ordered_pages_index_reads_are_paced_by_the_device_it_lies_on`, `an_ordered_pages_index_reads_take_a_place_and_teach_their_device`, `tablet_walk.rs` `a_scans_map_reads_are_paced_by_the_device_the_map_lies_on` | Not the fix's own rows, but they find their roots' paces by `utils::drive_of`: reverted, on a partitioned drive (the Optane's `/optane/shoal-target`) each finds no pace for its root's drive and fails at its `expect` |

## Related

- [F175](../../features/latency-levels-at-a-device.md): a device's gate by level, which this keys by the drive.
- [F179](../../features/latency-levels-in-the-object-store.md): the object store's I/O counted on the same paces.
- [F119](../../features/scan-pacing.md) and [F128](../../features/device-time-pace.md): the pace a device and its share
  of the device's time, now a drive's.
- [Resolved #445](scan-map-reads-paced-by-their-device.md): a page's map reads paced by their own device, which now
  means their own drive.
- [M40's exit](../../future-work/scans/m40-exit.md#item-549s-cause-isolated): the isolation this fix follows.
