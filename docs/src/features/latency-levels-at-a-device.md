# F175. A device's gate by level

## Context

Before this step a device's scans were held to [F119](scan-pacing.md)'s ceiling and trickle and
[F128](device-time-pace.md)'s share of its time whether anything else used the device or not. F119's trickle bound
only while a get's read was in flight, and it never saw a WAL's syncs, a merge's writes or an order index's.
[X18](../future-work/scans/table-reads-paced.md) found the idle check never engaged: with the cell's rows warm a
device rarely had a get's read in flight, and the cell's inserts paid for the WAL's flushes on the scan's device. So a
scan alone on an idle Optane read at a quarter of what it could, and a scan beside a writing foreground was paced as
if the device were idle.

[X43](../future-work/scans/latency-levels-priced.md#leg-2-a-device-the-gate-by-hold-and-depth) measured a gate by
level on its lab branch (`3c7dc700`, `SHOAL_SPIKE_GATE=5000,16`). Its `Big` scan alone read 5.9 times today's
pace, 0.995 of unpaced, and the cell beside it held W7's budget as today's pace did.
[Q63](../future-work/scans/contract.md#q63-the-latency-levels-a-request-names-2026-12-25) settled the rest:

- a hold of 5 ms on every solid state device and a depth of sixteen;
- a disk keeps today's pace;
- every pace key goes into a block of Bulk's, with the old `scans.*` keys refused by name.

This is M40's third step (`m40-device`, [W43's device section](../future-work/scans/latency-levels.md#a-device)).
Two choices were made with the user on 2026-12-26:

- **A filesystem root may name its `media`**, `rotational` or `solid_state`, which overrides the kernel's probe. A
  node, or a test, can then keep today's pace on a device the kernel calls solid state.
- **`scans.link_share` moves to `levels.bulk.link_share` in this step**, so every old pace key is refused at once.
  `scans.link_speed` stays where it is for m40-link to place, which moved it to `networking.link_speed`
  ([F177](latency-levels-at-a-link.md)).

## What it does

- **Every I/O on a table's device is counted at its level** (`shoal-core/src/server/scans.rs`).
  - Each shard's `Slot` on the device's `TablePace`, one cache line of its own, holds Standard and Critical reads in
    flight, Standard writes in flight, Standard and Critical I/Os ended, and I/Os counted by level.
  - `TablePace::io(slot, level, IoKind)` returns a `DeviceIo` guard that counts the I/O as it starts and ends it as
    it drops. `foreground(slot, level)` is a read at its level.
  - Bulk I/O is counted and shuts nothing.

  | I/O | Where | Level |
  | --- | --- | --- |
  | A get's partition read | `fs/loader.rs`, `ArchiveMap::foreground_read(level)` | Its request's, as F174 resolved it |
  | A scan's or an ordered page's read | `PagePace`'s `ReadAt`, through `tables/walk.rs`, `walk/reads.rs` and the order index's `read_through` | Its page's |
  | A group WAL's batch, written and synced | The WAL's writer task, `wal/mod.rs`, its pace set as its shard opens replication | Standard |
  | A standalone table's intent log, written and synced | `StreamWriter`'s `write_helper`, `start_sync` and `sync_blocking`, `fs/stream.rs` | Standard |
  | A table's merges and compactions | `Compactor::run_job`: one guard for the job's whole run, on its archives' device and on its maps' if that is another | Standard |
  | An order index's commit and merge | `OrderIndex::commit` and `merge_reserved`, on the maps' device | Standard |

- **A solid state device's pace is a gate**, `TablePace::with_gate(hold)`, which `Paces::made` sets for every device
  that is not rotational. The gate times itself on Bulk's takes: no clock is read on the foreground's path.
  - `open(now)` is shut while any shard has a Standard or Critical read or a Standard write in flight, or while the
    sum of ended I/Os moved since the pace last looked. Either way it stamps `busy_at`.
  - Otherwise it is open once a hold has passed since `busy_at`, or at once on a device never seen busy.
  - **Open**, a Bulk take takes nothing, counted in `idle_bytes`, and Bulk keeps up to its depth of reads in flight,
    paced by nothing.
  - **Shut**, a Bulk take takes F128's share of the device's time alone, its floor, counted in `trickled_bytes`. A
    solid state device has no ceiling and no trickle. Before a cost is learned a shut gate holds Bulk to its depth
    alone.
  - `gate_takes()` counts the takes let through open and those held shut.
- **A rotational device keeps today's pace**, whatever else uses it: its ceiling, its trickle while a Standard or
  Critical read is in flight, and its share.
- **A device is the drive under a volume** since [Resolved #549](../appendix/resolved/device-gate-by-drive.md) (2026-12-28): every pace is keyed by the whole
  disk sysfs finds under a path's filesystem, through a device mapper's slaves and a partition's parent
  (`probe::drive_of`), so the Standard I/O of every volume on one drive shuts Bulk on all of them. ~~A device is its
  filesystem's `major:minor`, so each LVM volume of one drive has a gate of its own.~~ ~~A volume sysfs lists no drive
  under, an anonymous one, keeps a pace of its own.~~ An anonymous volume is followed through the block device its mount
  names, as btrfs's names one, since [Resolved #541](../appendix/resolved/root-media-unread.md); one whose mount names
  none (tmpfs, overlay, NFS, ZFS) keeps a pace of its own. A node logs each volume's drive once at INFO as it is first seen.
- **A scan's level reaches its pace.** `ScanAsk.latency` is `LatencyLevel::or_default(page.latency, page_kind(page))`
  as admission resolves it, so an ordered page is Standard and a scan, a listing and an aggregate are Bulk. It is
  carried in `WalkAsk.latency` to the page's `PagePace` as a `ReadAt`.
  - A Bulk page's reads go through the gate.
  - A Standard or Critical page is never held: `PagePace::take` returns at once, and `TablePace::read_at` takes no
    place, waits for nothing and teaches no cost. The read is counted as a foreground read at its level, so it shuts the
    gate to Bulk while it is in flight.
- **The settings** (`shoal-core/src/server/conf.rs`) are `levels.bulk`'s:

  ```yaml
  levels:
    bulk:
      hold: 5ms           # a solid state device stays shut to Bulk this long after Standard or Critical I/O
      device_time: 75ms   # Bulk's floor while shut, F128's share; a rotational device's share always
      depth: 16           # Bulk's reads in flight a device, raised to 4 if set under it (O155)
      link_share: 25%     # every scan answer's share of each link, F147's, until m40-link paces Bulk's alone (F177 did)
      disk:               # a rotational device's pace, F119's
        ceiling: 100MiB
        trickle: 2MiB
  ```

  - `levels.bulk.check()` refuses a zero floor, a zero ceiling or trickle and a link share of nothing by their new
    names. `settle_depth()` raises a depth under four with a WARN, as `settle_device_reads` did.
- **The old keys are refused by name.** `scans.ceiling`, `trickle`, `device_time`, `device_reads` and `link_share`
  are read only to be refused at the node's start (`Scans::check`):
  - with scans off as well as on;
  - whatever each holds, `null` included;
  - every one present named in the one refusal, each with the `levels.bulk` key that replaced it and what that key
    governs.

  None is ever written back.
- **A root's `media`** (`storage.default.filesystem.latency_sensitive.media`, `throughput_sensitive.media`, and a
  table's own) overrides the kernel's probe for that root's device.
  - `Storage::named_media()` lists every root that names one, and `Paces::with_media` maps each to its device before
    any pace is made, by its drive since [Resolved #549](../appendix/resolved/device-gate-by-drive.md): a media is the drive's, whichever volume names it.
  - Two roots on one ~~device~~ drive that name different media are refused by name at the start of a node whose scans are on
    (`ScanResources::new`). With `scans.enabled: false` a node makes no table pace and no root's media is checked
    for its tables; since [F179](latency-levels-in-the-object-store.md) the object store's own paces read them, and
    there such a pair is said once at WARN and every root's named media dropped, each object device's claim deciding
    its pace.
  - Left out, the probe decides, and `SHOAL_TEST_ROTATIONAL=1` makes every unnamed device rotational, as before.
  - **A root whose media the probe cannot read is warned of**, once a drive as its pace is made, since
    [Resolved #541](../appendix/resolved/root-media-unread.md): *the kernel names no media for a root's device, which
    is gated as solid state; name the root's media if it is a rotational disk*. It is gated as before.
    `SHOAL_TEST_ROTATIONAL=1` silences it.
- **shoaladm** passes an inventory's `levels` map through to every node's file as it passes `scans`, and the wizard
  keeps it across an edit. Since [Resolved #541](../appendix/resolved/root-media-unread.md) an inventory names each
  root's media too, as `latency_media` and `throughput_media` beside its directory, rendered as the root's `media`.

## Design choices

- **The gate is judged by Bulk's take, never by the foreground's end.** A get's read stays two relaxed atomics on its
  shard's own line at its start and two at its end, with no clock. An I/O begun and ended between two looks is seen
  by the moved sum of ended I/Os, and shuts the gate for a hold from the look that saw it. That errs on the shut side.
- **A shut gate is the floor alone.** Q63 gave a solid state device no ceiling, so
  [O208](../appendix/optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device)'s 256 MiB ceiling
  for one is gone, and `scan_ceiling` with it. A device whose cost is not yet learned is held to its depth alone.
- **A Standard write shuts the gate, but a disk's trickle binds only beside a read.** F119's trickle never saw a
  write, and Q63 kept a disk's pace as it was.
- **One depth, open or shut.** X43 found the floor's depth can stay sixteen, and Q63 settled one.
- **The intent log finds its own device's pace** (`ArchiveMap::log_pace`), since a table's latency root, where its
  intent log is, may be on another device than its throughput root, where its archives are.
- **A merge is counted as one job, not write by write.** glommio's `DmaStreamWriter` flushes inside `poll_write`,
  where no caller sees a write begin. A merge writing steadily keeps a 5 ms hold shut anyway.
- **A root names its media in its own block**, as a pool names its `media`, reusing `shoal_proto`'s `Media`, rather
  than as a list of devices: a root is what a node's configuration already names.

## Alternatives rejected

- **A clock read at every foreground I/O's end** to stamp the device's last busy time. It would put a clock read on
  every get's read, where the sum of ended I/Os costs a relaxed add on the shard's own line.
- **Reading the old keys as the new ones for a release.** Q63 chose refusal by name, so a configuration that set a
  ceiling on a solid state device is told it no longer has one, rather than silently paced otherwise.
- **Gating a rotational device too.** X43 found no hold and depth kept W7's budget on two disks of three.
- **Taking a retired key's `null` as absent**, which serde's `Option` does. `scans.link_share: null` turned the link's
  pace off, and read as absent it would pace every link at the new key's default of 25%. Each retired key is read by
  `Retired::present`, which takes any value as present.

## Limitations

- **A merge is counted as a whole job**, so a merge that pauses between writes keeps the gate shut through the pause.
- ~~**The link is still level-blind.** `levels.bulk.link_share` paces every scan answer, a Standard ordered page's
  among them, until [m40-link](../future-work/scans/latency-levels.md#a-link) paces Bulk's alone.~~ Since
  [F177](latency-levels-at-a-link.md) it paces a Bulk scan's answers alone.
- ~~**The object store's I/O on a device is not counted.** Its slices are m40-objects' work, so an object read on a
  table's device leaves the gate open.~~ Since [F179](latency-levels-in-the-object-store.md) every object I/O is counted at its level on its device's
  pace, in a slot of its executor's own, and the object store's Bulk pieces consult the same gate.
- **I/O outside the paths in the table is not counted**: a start's load and compaction of its intent logs, a
  snapshot's install, a restore, and a snapshot's cut's reads, which run beside the log on a cluster (left uncounted by
  [Resolved #521](../appendix/resolved/standard-reads-at-their-level.md), which counts the log's preparations and seals:
  counting the cut shuts the gate for every snapshot, which wants an A/B). None of the others runs beside a scan's
  foreground in the lab's workloads.
- ~~**A root whose device the probe cannot read is gated as solid state**, with no ceiling, a rotational disk under btrfs,
  ZFS, NFS or overlay among them (item 541). A root's `media` names it.~~ Since
  [Resolved #541](../appendix/resolved/root-media-unread.md) a btrfs root is read through the block device its mount
  names. **A ZFS, NFS or overlay root is still gated as solid state**, with no ceiling, and warned of once a drive at its
  pace's making. A root's `media` names it, as shoaladm's `latency_media` and `throughput_media` render it.
- ~~**A gate is a volume's.** Two LVM volumes of one drive have a gate each, so Bulk on a volume the foreground never
  touches runs unpaced beside it (item 549).~~ A gate is its drive's since [Resolved #549](../appendix/resolved/device-gate-by-drive.md), which did not
  move item 549's cost on the lab: a gate shuts on the Standard I/O of its own drive, and the gets beside titan's
  rebuild read from other members' drives. **An anonymous
  device ~~(btrfs, tmpfs, overlay, NFS)~~ whose mount names no block device (tmpfs, overlay, NFS, ZFS) still has a gate
  of its own volume**, a btrfs one being its drive's since [Resolved #541](../appendix/resolved/root-media-unread.md), a loop device is its own drive and not its
  backing file's, and an LVM volume spanning drives is its first drive's. The depth, the floor's share, the learned cost
  and a disk's ceiling and trickle are a drive's too, so two volumes of one drive share them.
- **Two roots on one ~~device~~ drive that name different media are refused only with scans on**; with scans off the object
  store warns and drops them ([F179](latency-levels-in-the-object-store.md#limitations)).
- **A Standard or Critical page is bounded by nothing at its device**: no place and no depth, only its own page's
  reads and `scans.pages_in_flight`.
- ~~**No SQE carries its level's I/O priority yet.** That is [m40-ioprio](../future-work/scans/latency-levels.md#a-device).~~
  Each read's and write's SQE carries its level's since [F176](latency-levels-io-priority.md).

## Invariants to uphold

- **Every I/O a foreground waits on, on a table's device, holds a `DeviceIo` guard at its level**, or
  `foreground_read`. A new write path on a table's device takes one, or the gate opens beside it.
- **No clock read on the foreground's path.** `TablePace::io` and its drop are relaxed atomics on the shard's own
  slot. Only a Bulk take reads the clock and stamps `busy_at`.
- **`busy_at == 0` means never seen busy**; every stamp is `now.max(1)`.
- **A Standard or Critical scan read never takes a place, never waits and never teaches a cost.**
- **A rotational device's take is today's**, byte for byte.
- **A guard's pace is cloned out of a `RefCell` before any await** (the WAL's writer task), and no guard is held
  under a live borrow.
- **The retired keys are refused, never read**, and never written back (`skip_serializing`).

## Performance

- **On a get's path** a read was one relaxed add at its start and one at its end. It is now two of each, on its shard's
  own line: one in flight and one counted by level.
- **A WAL batch and an intent log's write and sync** each add one guard, two relaxed adds at the start and two at the
  end, beside a write of at least a block.
- **No lab A/B was run for this step.** The expectation is X43's, on its branch: its `Big` scan alone read 5.9 times
  today's pace, 0.995 of unpaced, and the cell beside it held W7's budget as today's pace did. The product is
  measured at [M40's exit](../future-work/scans/m40-exit.md), on M23's harness: `Big` alone at the defaults read 0.998 of its rate with the
  device's pace lifted, its gate open for 0.999 of europa's Bulk takes and 0.994 of each Zen1 member's, and the cell
  beside a whole scan held W7's budget at 1.02 of before, its gate shut for 0.997 of europa's takes. With the device's
  pace lifted the cell held as well and the scan beside it ran seven times faster
  ([O255](../appendix/optimizations.md#o255-a-shut-gates-pace-holds-a-whole-scan-beside-the-cell-to-a-seventh-of-its-rate-for-no-measured-gain)).

## Tests

| Test | Where | What breaks if the feature is reverted |
| --- | --- | --- |
| `every_io_on_a_device_is_counted_at_its_level` | `shoal-core/src/server/scans.rs` | An I/O is counted at the wrong level, Bulk shuts the gate, or a Standard read or write leaves it open, or it opens before a hold past the I/O's end |
| `the_gate_holds_bulk_to_its_floor_while_standard_io_is_in_flight` | `shoal-core/src/server/scans.rs` | A shut gate lets Bulk past its share, or an open one holds it |
| `a_standard_scan_read_is_never_held_and_is_counted_as_the_devices_read` | `shoal-core/src/server/scans.rs` | A Standard scan read waits for a place, teaches a cost, or leaves the gate open |
| `a_devices_pace_follows_what_is_known_of_its_disk` | `shoal-core/src/server/scans.rs` | A solid state device is ungated, or a rotational one gated or given another ceiling |
| `a_roots_named_media_overrides_the_probe` | `shoal-core/src/server/scans.rs` | A root's media is ignored, or two roots on one device naming different media are taken |
| `two_volumes_of_one_drive_share_its_gate` (since [Resolved #549](../appendix/resolved/device-gate-by-drive.md)) | `shoal-core/src/server/scans.rs` | Two volumes of one drive have a gate each, so Standard I/O on one leaves Bulk open on the other |
| `roots_on_volumes_of_one_drive_name_one_media` (since Resolved #549) | `shoal-core/src/server/scans.rs` | Two roots on volumes of one drive naming different media are taken |
| `a_root_whose_media_the_probe_cannot_read_is_warned_of` (since [Resolved #541](../appendix/resolved/root-media-unread.md)) | `shoal-core/src/server/scans.rs` | A root whose media the probe cannot read is not warned of, is warned of more than once, or is not gated, or a tmpfs root or one naming its media is warned of |
| `a_roots_media_is_rendered` (since Resolved #541) | `shoaladm/src/deploy/render.rs` | An inventory's `latency_media` or `throughput_media` is not rendered as its root's `media` |
| `a_wal_batch_is_standard_io_on_its_device` | `shoal-core/src/server/wal/tests.rs` | A WAL's batch is not counted, or counted at another level |
| `an_old_scans_pace_key_is_refused_by_name` | `shoal-core/src/server/conf.rs` | An old key is read, taken as absent when `null`, refused without its new name, or written back |
| `a_disks_pace_is_read_as_sizes_and_refused_where_it_reads_nothing` | `shoal-core/src/server/conf.rs` | `levels.bulk.disk` is read otherwise, or a zero is taken |
| `a_bulk_floor_of_a_device_is_read_as_a_time_and_refused_where_it_reads_nothing` | `shoal-core/src/server/conf.rs` | `levels.bulk.device_time` is read otherwise, or a zero is taken |
| `a_bulk_depth_on_a_device_is_raised_to_its_floor` | `shoal-core/src/server/conf.rs` | A depth under four is kept |
| `a_bulk_scan_alone_on_a_solid_state_device_is_paced_by_nothing_and_held_beside_standard_reads` | `shoal/tests/scan_admission.rs` | A Bulk scan alone on a solid state device is paced, or one beside a held get is let through open, or the intent log's write is not counted at Standard |
| `a_scan_reads_only_in_idle_time_or_its_trickle` | `shoal/tests/scan_admission.rs` | A rotational device, its roots named so, is gated or loses its ceiling or trickle |
| `an_old_scans_pace_key_is_refused_by_name` | `shoal/tests/scan_admission.rs` | A node starts with an old key set, or refuses it without naming its new key |
| `a_node_file_carries_the_inventorys_scans` | `shoaladm/src/deploy/render.rs` | An inventory's `levels` is not rendered to a node's file |
| `a_draft_round_trips_an_inventory` | `shoaladm/src/wizard/form.rs` | The wizard drops an inventory's `levels` on an edit |
| `a_rendered_scans_section_reaches_the_engine` | `shoal-bench/tests/deploy_render.rs` | A rendered `levels` is not read by the engine as named |

The ordered pages' pacing tests in `shoal/tests/ordered_pages.rs` name their pages Bulk (`at_bulk()`, or
`.latency(LatencyLevel::Bulk)`), and those asserting a ceiling or a share binds alone name their roots rotational
(`utils::with_media`).

## Related

- [W43. Latency levels a request names](../future-work/scans/latency-levels.md), its device and settings sections
- [X43. Latency levels, priced](../future-work/scans/latency-levels-priced.md), leg 2
- [F119. Table reads paced by a device's idle time](scan-pacing.md),
  [F128. A scan's pace in its device's time](device-time-pace.md) and
  [F147. A scan's answers paced by a share of their link](scan-link-pace.md)
- [F173](latency-levels-on-the-wire.md) and [F174](latency-levels-in-the-shard.md), M40's first two steps, and
  [F176](latency-levels-io-priority.md), its fourth
- [O208](../appendix/optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device), struck
- [Resolved #549](../appendix/resolved/device-gate-by-drive.md): a device's gate kept by the drive under its volume
- [Resolved #541](../appendix/resolved/root-media-unread.md): a root's media read through its mount, or warned of
- [O250](../appendix/optimizations.md#o250-a-devices-learned-scan-cost-counts-the-flushes-its-reads-wait-behind)
  and [O252](../appendix/optimizations.md#o252-a-solid-state-devices-hold-learned-from-what-an-open-gate-costs-its-standard-reads)
