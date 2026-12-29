# 541. A root whose media the probe cannot read is read through its mount, or warned of

## Symptom

Found by M40's review (2026-12-27).

- **A btrfs, ZFS, NFS or overlay root was gated as solid state, with no ceiling.** Its filesystem sits on an anonymous
  device (major 0), which sysfs lists nothing under, so the probe found no disk, read no `rotational`, and called it
  solid state. [F175](../../features/latency-levels-at-a-device.md) gates every solid state device and gives it no
  ceiling, so a rotational disk under such a root read Bulk unpaced while its gate was open. Before M40 it had kept
  [O208](../optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device)'s 256 MiB a second.
- **Nothing said so.** A root's `media` overrides the probe, but nothing told an operator a root's media was a guess,
  and `shoaladm` rendered no `media` from an inventory.
- **Such a root kept a gate of its own volume.** Since [Resolved #549](device-gate-by-drive.md) a pace is the drive's,
  and `probe::drive_of` found no drive under an anonymous device, so a btrfs root was never shut by the Standard I/O of
  its drive's other partitions.
- **europa is one.** Its `/` is btrfs on an LVM volume, so `target/` and `/var/lib/reef` read `st_dev` 0:31,
  anonymous, though their mount names `/dev/mapper/ubuntu--vg-ubuntu--lv`, which is on `nvme0n1`.

## Cause

- **The probe looked for the disk by the filesystem's device number alone.** `disk_name` canonicalizes
  `/sys/dev/block/M:m`, which does not exist for an anonymous device. Both `probe` and `drive_of` stopped there.
- **The probe could not say it had not read the media.** `Facts` carried `rotational: bool`, false for a solid state
  disk and for no disk found alike, and `Paces::of_volume` took it as the kernel's word.

## Evidence

**Reproduced by tests before the fix**, at `1bd7cdf1` with the two rows below added and nothing else changed, run as
`reef test -p shoal-core --lib -- a_root_whose_media_the_probe_cannot_read_is_warned_of
an_anonymous_volumes_drive_is_its_mount_sources` in the repository's `target/` on europa's btrfs:

```text
test server::devices::probe::tests::an_anonymous_volumes_drive_is_its_mount_sources ... FAILED
test server::scans::tests::a_root_whose_media_the_probe_cannot_read_is_warned_of ... FAILED

---- server::devices::probe::tests::an_anonymous_volumes_drive_is_its_mount_sources stdout ----
thread '...' panicked at shoal-core/src/server/devices/probe.rs:513:38:
a btrfs volume is on no drive

---- server::scans::tests::a_root_whose_media_the_probe_cannot_read_is_warned_of stdout ----
thread '...' panicked at shoal-core/src/server/scans.rs:2980:9:
assertion `left == right` failed
  left: []
 right: ["/proc"]
```

The first is the crate's own directory on btrfs, whose drive `drive_of` could not find. The second is `/proc`,
an anonymous device whose mount names no block device: its pace was made gated and nothing was logged.

## The fix

**An anonymous device is followed through its mount's source, and a media nothing names is warned of.**

- **`probe::source_in(mountinfo, path)`** (`devices/probe.rs`) finds the mount a path is under in a mount table:
  the deepest mount point above it, the later of two lines at one point, since that one is mounted over the first,
  with its octal escapes read back. It matches by **path, never by device number**: a btrfs subvolume's `stat` gives
  0:31 where its mount's line says 0:30.
- **`probe::anonymous_disk(major, path)`** reads `/proc/self/mountinfo` for the canonical path, or the nearest
  directory above it that exists. Where the mount's source is an absolute path to a block device, as btrfs's
  `/dev/mapper/...` is, it takes that device's `rdev` and walks to its whole disk as `disk_name` does. It runs only
  for major 0, so nothing sysfs lists is read otherwise.
- **`probe` and `drive_of` fall back to it.** `probe` reads the disk's `rotational` and `write_cache` through it,
  and `drive_of(device, path)`, which gained the path, keys a btrfs root's pace by its drive. europa's `target/` and
  `/var/lib/reef` are now read and paced as `nvme0n1`.
- **`Facts::media_guessed`** is true where no disk's `rotational` was read and the filesystem is not tmpfs, which is
  memory. It is judged on the kernel's facts before a test's override, which clears it only where it names the path
  rotational, as `stand_in_rotational` does.
- **`Paces::of_volume` warns once a drive** where neither a root's media nor a claim decides and the probe guessed,
  unless `SHOAL_TEST_ROTATIONAL=1` names every device rotational. The WARN reads *the kernel names no media for a
  root's device, which is gated as solid state; name the root's media if it is a rotational disk*, with its path,
  filesystem and device. The pace is gated as before.
- **A device claim's label warning says so too.** A device whose media is guessed and whose class says `hdd` is
  warned *the kernel names no media for this device, on zfs, so it is served as solid state; its class says hdd,
  which it keeps*, no longer that the kernel calls it non-rotational.
- **`shoaladm`'s inventory names a root's media** as `latency_media` and `throughput_media` beside `latency` and
  `throughput`, at the deployment, a group or a node, and renders each as `storage.default.filesystem.*.media`.
  A media is taken only from the level that names its directory, so a node that moves its archives never takes the
  media another level named for its own directory. Archives that follow the logs take the logs' media.
  `validate` refuses a media named with no directory beside it, and one directory named two media. The wizard keeps
  both media as it read them while their directory is set, and offers no field for them.

What follows from it: on btrfs the probe now reads the disk's write cache too, where it read none, so a device test
on europa's `target/` whose override names no cache reads `nvme0n1`'s, as it already did on the Optane's XFS
([Resolved #457](test-disk-that-names-no-cache.md)). The device suites passed so on `target/`, under
`SHOAL_TEST_OBJECT_CACHE=64MiB` too, and under `SHOAL_TEST_ROTATIONAL=1` failed only
[item 252](../known-issues.md#252-f91s-journal-test-cannot-pass-under-shoal_test_rotational1)'s row, as before.

## Alternatives rejected

- **Reading a media the probe cannot read as rotational.** That would keep a ceiling for a disk under ZFS, but every
  btrfs root would take a disk's pace too: europa's test roots and reef's store would drop to 100 MiB a second, and
  every test on `target/` that counts on the gate would change. Decided with the user on 2026-12-29: resolve btrfs,
  warn for the rest.
- **A warning alone.** It would leave a btrfs root gated on its own volume and every btrfs root on europa warned of,
  when its mount names the drive outright.
- **Matching the mount table by device number.** btrfs gives a subvolume's files an anonymous device of their own:
  europa's `/` reads 0:31 under `stat` and 0:30 in `mountinfo`.
- **btrfs's own list of its devices** (`/sys/fs/btrfs/<fsid>/devices`). Finding the fsid takes an ioctl, and the
  mount table names the device as well, for btrfs and for anything else mounted from a block device.
- **A ceiling for a guessed device.** O208's 256 MiB a second is above a disk's rate, so it would not have kept a disk
  under ZFS paced, and a gated pace has no ceiling to keep.

## Invariants to uphold

- **A mount is found by its path, never by its number.** A btrfs subvolume's number is not its mount's.
- **Only an absolute source that is a block device names a disk.** tmpfs's, overlayfs's and NFS's sources are not
  paths to block devices, and a ZFS dataset's is relative, which must never be read against the working directory.
- **Detection warns and never overrules.** A root's named media and a device claim's finding decide a pace before the
  probe, and a guess is gated as solid state, as it was, with a warning.
- **A guess is judged on the kernel's facts.** A test's override of the filesystem's name never makes a guess of a
  disk the kernel named, nor hides a tmpfs's memory.
- **A root's media is named beside its directory in an inventory**, and taken with it.

## Still open

- **ZFS, NFS and overlayfs roots are still guessed**, gated as solid state and warned of once a drive. ZFS names a
  dataset, NFS a remote path and overlayfs its layers, none of them a block device.
- **A btrfs filesystem on several drives is keyed by the one its mount names**, as an LVM volume spanning drives is
  by its first slave ([Resolved #549](device-gate-by-drive.md)).
- **An object device whose media is guessed is served as solid state whatever its class says**
  ([item 552](../known-issues.md#552-an-object-device-whose-media-the-probe-cannot-read-is-served-as-solid-state-whatever-its-class-says)):
  the claim now warns of it truly, but the device still takes an SSD's recovery ceiling and executors.
- **The wizard offers no field for a root's media** ([Todos](../todos.md#media-in-the-inventory-wizard)).

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `shoal-core` `server::scans::tests::a_root_whose_media_the_probe_cannot_read_is_warned_of` | A root whose media the probe cannot read (`/proc`) is not warned of, is warned of twice, is not gated, or a tmpfs root or one naming its media is warned of |
| `shoal-core` `server::devices::probe::tests::an_anonymous_volumes_drive_is_its_mount_sources` | A btrfs volume is on no drive, or its media is guessed; runs only where the crate is on btrfs, as on europa |
| `shoal-core` `server::devices::probe::tests::a_path_is_under_its_longest_mount` | A path is matched to a shallower mount, to the first of two at one point, to one whose name only begins like its own, or an escaped space is not read back |
| `shoal-core` `server::devices::claim::tests::a_device_whose_media_is_guessed_is_warned_so` | A guessed device of class `hdd` is warned of as one the kernel calls non-rotational, or an `ssd` on a guess is warned of |
| `shoaladm` `deploy::inventory::tests::a_roots_media_comes_with_its_directory` | A media is taken onto a directory another level named, archives following the logs lose their media, or a media alone or two media for one directory are taken |
| `shoaladm` `deploy::render::tests::a_roots_media_is_rendered` | An inventory's media is not rendered beside its directory, or one is rendered where none is named |
| `shoaladm` `wizard::form::tests::the_wizard_keeps_a_roots_media` | An edit in the wizard drops a root's media, or keeps one whose directory was blanked |

## Related

- [F175](../../features/latency-levels-at-a-device.md), the gate by level at a device, and its root's `media`.
- [Resolved #549](device-gate-by-drive.md), a device's pace kept by its drive.
- [Resolved #457](test-disk-that-names-no-cache.md), a test that says the kernel names no write cache.
- [O208](../optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device), the ceiling F175
  removed for solid state.
- [F53](../../features/inventory-wizard.md), an inventory's storage at three levels.
