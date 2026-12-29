# F119. Table reads paced by a device's idle time

> **Since [F175](latency-levels-at-a-device.md)** a device's pace is a gate by level. A solid state device has no
> ceiling and no trickle: Bulk reads up to its depth paced by nothing while no Standard or Critical I/O was in flight
> within its hold, and is held to F128's share otherwise. A rotational device keeps this page's ceiling and trickle,
> named `levels.bulk.disk.ceiling` and `levels.bulk.disk.trickle`; the `scans.ceiling` and `scans.trickle` this
> page names refuse a node's start, naming their new keys.

A node now keeps a **pace for every device its tables' archives are on**, shared by every shard on
that device, and ~~**every archived record a scan's page reads is paced by it**~~ since
[F175](latency-levels-at-a-device.md) **every archived record a Bulk scan's page reads is paced by it**, a Standard or
Critical page's by nothing: taken from the device's ceiling, ~~`scans.ceiling`~~ `levels.bulk.disk.ceiling` since
F175, while no shard has a foreground read in flight on the device, and from its trickle, ~~`scans.trickle`~~
`levels.bulk.disk.trickle`, as well while one does; since F175 a rotational device's alone. Every partition read a get or a write
makes is counted in flight on its device from before it asks for a byte until its last is read. So a
scan reads a device as fast as its ceiling allows while the device has nothing else to read, slows
to its trickle the moment a get needs it, and never stops altogether. Unless named, the ceiling is
~~100 MiB a second~~ ~~256 MiB a second of a device the kernel calls solid state and~~ 100 MiB of a rotational disk
since [O208](../appendix/optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device),
a solid state device having none since F175,
and the trickle 2 MiB, ~~both provisional until X18~~ kept by M23 as the bounds
under a share of each device's busy time, 75 ms a second, since [F128](device-time-pace.md). A driver's page
reads as fast as it always did.

## Context

This is [W1](../future-work/scans/prerequisites.md#table-reads-paced-by-a-devices-idle-time)'s pace
row, the last of the four rows the scans plan's M23 begins with, built before M23 for scan pages
alone by the user's decision of 2026-10-29.

Table storage paced nothing. Compaction is unthrottled ([Compaction](../storage/compaction.md)), a
backup's copy runs in the default queue, and a walk's reads went as fast as their pages were asked
for ([F87](tablet-walk.md#limitations)). A table's archives share a device with its WAL and with every
get's partition read, so a scan reading at its device's speed would queue them all behind it.

The object store met this for its recovery: a background request waits until its slice has no
foreground request in flight, then draws its bytes from its device's ceiling
(`shoal-core/src/server/objects/executor.rs`, `background_gate`). X12 measured why that is the
shape: on the 970 EVO a scrub held to a fixed 50 MiB/s doubled the foreground's read p99, while one
issued only in the slice's idle time read at 385 MiB/s and left it alone
([S13](../object-storage/isolation.md#io-on-a-slice), [X12](../object-storage/recovery-scrub-rates.md)).
A scan is not a rebuild, so W1 adds one thing: a small trickle a scan always gets, so a device that
is never idle cannot starve it for ever ([W7](../future-work/scans/isolation.md#device)).

## What it does

### A pace a device

`TablePace` (`shoal-core/src/server/scans.rs`) is one device's pace:

- **a ceiling**, ~~`scans.ceiling`~~ `levels.bulk.disk.ceiling` since [F175](latency-levels-at-a-device.md), the bytes
  a second every shard's ~~scans~~ Bulk scans read of the device together, a rotational device's alone since F175;
- **a trickle**, ~~`scans.trickle`~~ `levels.bulk.disk.trickle` since F175, the bytes a second they read of it while
  any shard has a foreground read, since F175 a Standard or Critical one, in flight on it, a rotational device's alone;
- **a slot a shard** counting that shard's foreground reads in flight on the device, each slot on a
  cache line of its own.

The ceiling and the trickle are the object store's token bucket, `Ceiling`
(`shoal-core/src/server/devices/mod.rs`), which gains a burst: each holds at most a tenth of a
second's worth (`scans::burst_of`), never less than one credit. The object store's ceilings keep
their second's worth, unchanged.

A pace is made the first time a shard asks for the device a table's archives are on
(`Paces::of`, by the device number of the archive directory, or of the nearest directory above it
that exists, since [Resolved #549](../appendix/resolved/device-gate-by-drive.md) by the drive sysfs finds under that
number), kept in the node's `ScanResources`, and set once on each table's `ArchiveMap` once the
shard's tables are made (`FullArchiveMap::pace_every`). Every shard asking for one device is handed
the one pace. A node that answers no scans makes none.

### Foreground reads, counted

Every partition read the loader makes for a get or a write (`loader::read_partition`,
`shoal-core/src/server/tables/storage/fs/loader.rs`) holds a guard on its shard's slot from before it
asks its device for a byte until its last is read, retries included, on every way out. The guard is
dropped before the read's outcome is sent to the shard, so an outcome waiting for a full inbox is no
read of the device.

### A scan page's reads, paced

Before each archived record a scan's page reads, after its budget's draw
([F118](scan-budget.md)), the page waits until it holds the record's bytes ~~in credits of 64 KiB~~,
since [F128](device-time-pace.md) in as few chunks as its buckets hold whole, and its device time from the
device's share too (`PagePace::take`). Since [F125](page-reads-in-runs.md) a page's reader waits so
before it issues each read of a wave, for a run's whole span, and the merge before each read it makes
alone, each on a pace of its own of the one device. A ~~credit~~ chunk is taken:

| The device | The ~~credit~~ chunk is taken from |
| --- | --- |
| No shard has a foreground read in flight on it | The ceiling alone; with none there, the page waits as long as the ceiling needs |
| A shard has one | The trickle and the ceiling both; the trickle's bytes given back if the ceiling has none. With no trickle to take, the page asks again in a millisecond, by when the read may be done |

Since [F175](latency-levels-at-a-device.md) this table is a Bulk page's on a rotational device alone. A Bulk page on a
solid state device takes nothing while the device's gate is open, and its device time from F128's share alone while
it is shut (`TablePace::take`, `take_gated`). A Standard or Critical page takes nothing of any device.

A resident partition the page holds whole, and a deleted one's shadow, read nothing and wait for
nothing. The answer says how long the page's reads waited (`WalkAnswer::paced_us`, a part of
`read_us`, left out at zero, which a driver's page always is), and the bench keeps it by member
beside the wait for a capture ([F115](bench-scans.md)).

### Settings

| Setting | Means | Default |
| --- | --- | --- |
| ~~`scans.ceiling`~~ `levels.bulk.disk.ceiling` since [F175](latency-levels-at-a-device.md) | Bytes a second every shard's ~~scans~~ Bulk scans read of one ~~device~~ rotational device together, ~~named for every device~~ | ~~100 MiB~~ ~~by what the kernel says of the device's disk since [O208](../appendix/optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device): 256 MiB a solid state one, 100 MiB a rotational one~~ 100 MiB, a rotational device's alone since F175; a solid state device has none. ~~Provisional until [X18](../future-work/scans/spikes.md#x18-table-reads-paced-by-idle-time)~~ the bound under the share since [F128](device-time-pace.md) |
| ~~`scans.trickle`~~ `levels.bulk.disk.trickle` since F175 | Bytes a second they read of ~~it~~ a rotational device while a ~~foreground~~ Standard or Critical read is in flight on it | 2 MiB, ~~provisional until X18~~ kept by F128 |

Both are sizes (`50MiB`, `512KiB`). A node ~~that answers scans~~ refuses to start with either at zero,
since a scan reading at none would never end, or with a trickle past its ceiling, since every
trickled byte is drawn from the ceiling too; since F175 every node does, scans on or off (`BulkLevel::check`).
~~With no ceiling named, the trickle is held to the
smaller of the two a device could get, a rotational disk's (O208).~~ Since F175 the ceiling is a rotational device's
alone, 100 MiB unless named, and the trickle is held to it. The old keys, `scans.ceiling` and `scans.trickle`, refuse
a node's start by name, each naming its new key.

Since F128 two more settings join them: ~~`scans.device_time`~~ `levels.bulk.device_time` since F175, the share of
each device's busy time a second (75 ms), a solid state device's floor while its gate is shut, and
~~`scans.device_reads`~~ `levels.bulk.depth` since F175, the ~~scan~~ Bulk reads in flight on a device at once (~~four~~ sixteen since [O146](../appendix/optimizations.md#o146-four-scan-reads-a-device-held-a-scan-alone-to-two-thirds-of-its-rate), never fewer than four since [O155](../appendix/optimizations.md#o155-two-scan-reads-a-device-collapse-a-scans-rate-ninefold)).
Since F175 `levels.bulk.hold` joins them: how long a solid state device stays shut to Bulk after a Standard or
Critical I/O was last in flight on it, 5 ms unless set.

## Design choices

**The device's idle time, not the shard's.** W1 and W7 wrote that a scan reads while *its shard* has
no foreground read in flight. Shards whose archives are on one device share its queue: a scan's read
on one shard queues a get's read on another behind it all the same. So the check is every shard's
on the device; on the lab, where a node's archives are on one root, it is the node's.

**Every scan byte draws the ceiling, trickled ones too.** The ceiling then bounds the scans' share
of the device whatever the mix of idle and busy time, which matters because the idle check sees
reads, never a commit's flush. A trickle credit the ceiling cannot match is given back, so neither
bucket loses bytes nothing read. Since [F175](latency-levels-at-a-device.md) that holds for a Bulk byte of a
rotational device alone; a solid state device has no ceiling, and its gate counts a commit's flush.

**A tenth of a second at most in either bucket.** The object store's ceiling holds a second's
worth. A scan that waited out a busy second would then read 100 MiB at the device's speed, and
every flush of the WAL beside it would wait behind that burst; a tenth of a second's worth bounds
it at 10 MiB, which an NVMe device reads in a few milliseconds.

~~**Credits of 64 KiB.** One lock of the device's bucket a credit, never one a partition: a scan of
kilobyte partitions takes a lock every sixty-four of them. And a page reads at most a credit past
the moment its device turned busy.~~ Since [F128](device-time-pace.md) a read is taken in as few chunks as its
buckets hold whole, one lock of each bucket a chunk, which X17 found the credits' waits doubled a
partition's cost against
([O143](../appendix/optimizations.md#o143-a-paced-scan-pages-waits-for-credit-double-its-cost-a-partition));
a page still reads at most one chunk past the moment its device turned busy.

**A slot a shard, on a line of its own.** A get's read touches only its own shard's cache line, two
relaxed operations; a scan reads every slot, once a ~~credit~~ chunk. One counter for the device would bounce
its line between cores on every disk read.

**Set on the table's map, after its tables are made.** The loader and a page's reads both hold the
table's `ArchiveMap` already; a pace set there once, as the map's fold is (`set_folder`), reaches both
and changes no table type, no derive and no `D::new`.

**A millisecond's poll, the object store's.** A wait ~~asks the pace again every millisecond while
its device is busy~~ for the trickle alone asks the pace again every millisecond, the object store's
`IDLE_POLL`, so a scan resumes at its ceiling within a millisecond of the device going idle. Since
[F128](device-time-pace.md) every other wait is exact, its take's shortfall over its bucket's rate.

## Alternatives rejected

**A fixed rate.** X12 found a fixed rate both too slow when the device is idle and too fast when it
is not ([W7](../future-work/scans/isolation.md#alternatives-rejected)).

**The object store's gate as it is.** A slice that is never idle runs no background there, which a
rebuild can afford, being bounded by the device's idle time elsewhere. A scan on a table that is
never idle would never end; the trickle is W1's answer.

**A wake when a foreground read ends.** Waking the waiting scans from the read's end would put a
cross-thread wake on every get's read, which costs more than the scans' poll and sits on the query's
path.

**Pacing every table read through one bucket, compaction and backups included, now.** By the user's
decision the rows act on a scan's pages alone until M23 moves the drivers (since [F129](drivers-on-the-rebuilt-walk.md), its
reads still unpaced); compaction and a backup's
copy may draw on the same pace then ([W1](../future-work/scans/prerequisites.md#table-reads-paced-by-a-devices-idle-time)
lists them as what else gains).

**Sharing a pool device's recovery ceiling** where a table's root is on the same disk. That ceiling
bounds a rebuild, which restores a pool's durability; a scan taking from it could hold a rebuild back.
The two are kept apart, and the limitation is recorded.

## Limitations

- ~~**Only a scan's pages are paced.**~~ **Only a Bulk scan's pages are paced** since
  [F175](latency-levels-at-a-device.md), a Standard or Critical page never, and since
  [F179](latency-levels-in-the-object-store.md) the object store's Bulk pieces consult the same pace. A driver's page, an operator's walk, compaction and a backup's
  copy read as fast as they did.
- ~~**The idle check sees reads, not writes.** A commit's flush and a compaction's writes are not
  counted; the ceiling is what bounds a scan's share beside them, and X18 measures the write p99
  beside it ([W7](../future-work/scans/isolation.md#device)).~~ Since [F175](latency-levels-at-a-device.md) a solid
  state device's gate counts a WAL's batches and syncs, an intent log's writes and syncs, a merge and an order
  index's commit and merge as Standard I/O. **A rotational device's trickle still binds beside a read alone.**
- ~~**A device is its device number.** A btrfs subvolume or a stack of device-mapper targets can give
  one disk two numbers, and so two paces;~~ **A device is the drive under its number** since
  [Resolved #549](../appendix/resolved/device-gate-by-drive.md), through a device mapper's slaves and a partition's
  parent, so LVM volumes and partitions of one disk share one pace, ceiling and trickle. ~~A btrfs subvolume's number is
  anonymous and still has a pace of its own,~~ A btrfs subvolume's number is anonymous and is followed through the block
  device its mount names since [Resolved #541](../appendix/resolved/root-media-unread.md); a tmpfs, overlay, NFS or ZFS
  volume still has a pace of its own, as do a loop device and the drives past an LVM volume's first. And a table
  root on a pool device's disk is paced apart from that device's recovery ceiling.
- ~~**A device's ceiling knows only whether its disk is rotational** (O208). The probe tells a disk
  from a solid state device and nothing finer, so an Optane and a 970 EVO take one default, 256 MiB;
  the 970 EVO's share holds it far under that.~~ Since [F175](latency-levels-at-a-device.md) a solid state device has
  no ceiling. **Whether a device is gated knows only whether its disk is rotational**: the probe tells a disk from a
  solid state device and nothing finer, and a root's `media` overrides it.
- ~~**The index pages a page's view reads are not paced**; they are read before its steps, in its read
  task, as F117 left them. M23's plan step reads them.~~ Since
  [Resolved #392](../appendix/resolved/scan-map-reads-paced-and-read-ahead.md) they are: a scan page's
  every read of its archive map's runs takes its bytes from its device's pace and a place among its
  scan reads, as its reads of records do, and reads ~~sixteen pages ahead~~ up to sixteen pages a read ahead
  for its walk's next pages, since [O181](../appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss) only through the tablets its own page reads.
  Unpaced, they were a resident scan's every read of its device, a few hundred a second beside the
  intent logs' fdatasyncs, and [item 391](../appendix/resolved/paced-scan-reads-and-inserts.md)'s insert part.
- **A record looked up again after its archive moved** is read on what its first ~~credit~~ take was
  for.
- ~~**A page's last credit's unused part is not given back**: at most 64 KiB a page, and since
  [F125](page-reads-in-runs.md) as much again for each wave's reader.~~ Since F128 a page takes
  exactly what it reads.
- ~~**The defaults are provisional**, 100 MiB and 2 MiB a second, until X18 measures them on the 970
  EVO, the Optane and a disk.~~ X18 measured them (2026-10-30), and M23 kept them as the bounds under
  a share of each device's time ([F128](device-time-pace.md)). ~~A deployed node runs them whatever its operator wants, since an
  inventory renders no `scans` section.~~ Since 2026-10-30 an inventory's `scans:` sets them on every
  node it deploys ([the shoaladm page](../operations/shoaladm.md#scan-settings)), which is how X18
  moves them.
- ~~**No figure in a node's stats yet.** A pace's idle and trickled bytes and its foreground reads are
  read in process (`ShoalPool::scan_paces`); a node's counters of scans are M23's.~~ Since
  [F123](walk-and-scan-counters.md) a node's figures carry its paces' idle and trickled bytes
  (`ScanFigures`), and since F128 their busy time; the foreground reads in flight are read in
  process (`ShoalPool::scan_paces`).
- **A page waiting on a busy device wakes a thousand times a second**, a few microseconds each, ~~while
  it waits~~ since F128 only while the trickle holds it.
- **Every page waiting on a device shares its trickle**, a rotational device's since F175, and a page's answer has the admin read's
  deadline, 11 s (`ADMIN_TIMEOUT`). With every shard of a six shard node holding its two scan pages
  on one busy device, a page of the default mebibyte gets a twelfth of 2 MiB a second and takes
  about six seconds; one of the 4 MiB a scan's page may ask for would pass the deadline, be answered
  `Timeout` and be asked again. The bench's scan asks the default; a page that ends short at a time
  bound is [M23's](../appendix/todos.md#a-paced-scan-page-that-ends-short-at-a-time-bound). Since
  [F128](device-time-pace.md) a page that has waited a second for its device ends short at what it
  holds, and its waiter gives it up only once it has gone a whole deadline without progress.

## Invariants to uphold

- ~~**Every byte a scan's page reads of an archive is taken from its device's ceiling before it is
  read, and from its trickle too while any shard has a foreground read in flight on the device**,
  and since F128 its device time from the device's share.~~ Since [F175](latency-levels-at-a-device.md): **every byte
  a Bulk page reads of an archive on a rotational device is taken from its device's ceiling before it is read, from
  its trickle too while a Standard or Critical read is in flight on the device, and its device time from the
  device's share**; on a solid state device a Bulk byte takes nothing while the gate is open and its device time
  alone while it is shut; a Standard or Critical page's byte takes nothing.
- **One pace a device**, shared by every shard of the node whose tables' archives are on it.
- **A foreground read is counted from before it asks its device for a byte until its last is read**,
  on every way out, and never while its outcome waits to be sent.
- **A get's read touches only its own shard's slot.**
- ~~**While scans are answered the trickle is never zero and never past the ceiling.**~~ **On every node, scans on
  or off, a rotational device's trickle is never zero and never past its ceiling** (F175).
- **A driver's page is never paced** ~~until M23 decides how the drivers read~~: M23 moved the drivers
  onto the rebuilt walk unpaced, their pace the object store's ([F129](drivers-on-the-rebuilt-walk.md)).
- **A device's pages take from its pace in the order they came**, the head of its queue alone asking
  and keeping its turn through its own waits, since [Resolved #355](../appendix/resolved/scan-pages-served-in-turn.md): a bucket grants a take only
  once it holds all of it, so a page asking a whole burst among pages taking less waited until they
  stopped.

## Performance

On a query's path: a get or a write that reads a partition from its archive makes ~~two~~ four since F175, two at its
start and two at its end, relaxed atomic operations on its own shard's cache line, and one load of the test hold's flag. A read of a resident
partition, and every query on a node that answers no scans, does nothing new.

On a scan's: a lock of its device's bucket every ~~64 KiB~~ chunk since F128, and a millisecond's
poll while ~~it waits~~ its trickle holds it.
`a_scan_reads_only_in_idle_time_or_its_trickle`, on europa: beside a get's read held in flight, a
scan of 832 KiB of archived partitions took 1.51 s, 1.48 s of it paced, which is its trickle of
512 KiB a second past the tenth of a second it holds; with the device idle, the same scan took
22 ms. What the pacing costs and buys a foreground on the lab is measured with the other rows in
X16's window ([the plan's lab window](../future-work/scans/spikes.md#x16-the-walk-beside-the-foreground)).
~~No figure is claimed here before it.~~

**On the lab** ([X16](../future-work/scans/walk-beside-the-foreground.md), 2026-10-29): at the provisional defaults the pace never bound beside the
reference cell. A scan of an archived table read about 28 MiB a second a node, under a third of the
100 MiB ceiling, and the resident cell kept its devices' reads idle, so a page waited for its device
5.9 ms at p99 and the cell's tails were the walk's own: read p99 1.12 times its before beside the
scan, insert p99 1.63 times, against the walk's 1.13 and 1.60. The insert tail is the scan's reads
beside the WAL's flushes, which the idle check does not see; which ceiling holds it, and whether a
flush should count, is [X18](../future-work/scans/spikes.md#x18-table-reads-paced-by-idle-time)'s.

**Against a walk that reaches it** ([X18](../future-work/scans/table-reads-paced.md), 2026-10-30): on
X17's walk in runs, which reads several times every ceiling unpaced, the pace bound at every setting
tried, and the cell's tails grew with the ceiling. On the lab's SSDs only 32 MiB a second a device
held the insert p99 (1.07 times), and no pace held the read p99: 1.14 times at 32 MiB, 1.19 at 64,
1.36 to 1.65 at 128. The trickle never engaged: a scan read the same bytes a second with its trickle
at 1, 2 or 4 MiB or at its ceiling, since a warm foreground seldom has a read in flight on its
device. In device time a MiB is 2.3 ms of a 970 EVO, 0.65 ms of the Optane and about 125 ms of a
disk, where no byte pace bound a scan. A page's sixteen runs in flight against two moved the read p99
more in every pair's medians, the ranges overlapping. ~~What the settings' defaults become is M23's
plan's to decide~~ M23's plan, with the user on 2026-10-31, kept both and bounded the scans by a share
of each device's busy time as well, 75 ms a second ([F128](device-time-pace.md),
[Q34](../future-work/scans/contract.md#questions-to-answer)).

**A solid state device's ceiling past its share** ([O208](../appendix/optimizations.md#o208-a-devices-scan-byte-ceiling-is-one-figure-whatever-the-device),
2026-12-14): under the share the 100 MiB ceiling bound one device on the lab, europa's Optane, busy 63 ms a second of
its 75 while it read a scan of Big. With every member at 256 MiB it read at its share, 117 MiB a second, Big alone
read 1.130 times as many partitions a second on the cluster, and the cell's p99s beside the scan overlapped
([the record](../../../shoal-spike-scan/results/o208/README.md)). So a solid state device's default is 256 MiB since,
and a rotational disk's stays 100.

## Tests

| Test | Proves |
| --- | --- |
| `a_scan_reads_only_in_idle_time_or_its_trickle` (`shoal/tests/scan_admission.rs`) | W7's M23 row, proved now: beside a get's read held in flight, a scan of a tablet's archived partitions reads on the trickle alone, no faster than the trickle and its burst and no sooner than they allow, and says it waited; once the read is answered nothing counts it, and the same scan reads in idle time with no wait; and a read of a lost device stays counted only until it fails. With the gate removed it fails, "the scan trickled only 0 bytes" |
| `a_devices_pace_is_shared_by_its_shards` (`shoal-core/src/server/scans.rs`) | A read on any shard's slot makes the device busy for every shard's scans; an idle credit is the ceiling's alone, a busy one the trickle's and the ceiling's, the trickle's given back when the ceiling has none |
| `every_shard_on_a_device_shares_its_pace` (same) | Every shard asking for one device is handed one pace, a path not made yet its parent's |
| `a_page_waits_for_its_trickle_while_a_read_is_in_flight` (same) | A page's ~~credits~~ chunks come at the trickle while a read is in flight, at once while none is, and only a page that waited says so |
| `a_ceiling_holds_no_more_than_its_burst` (`shoal-core/src/server/devices/mod.rs`) | A bucket made with less than a second's worth holds no more, a request past it takes all of it, and a refund is held again up to it; `a_ceiling_lets_its_rate_through_and_no_more` holds the object store's ceiling unchanged |
| ~~`a_scans_pace_is_read_as_sizes_and_refused_where_it_reads_nothing`~~ `a_disks_pace_is_read_as_sizes_and_refused_where_it_reads_nothing` since [F175](latency-levels-at-a-device.md), a rotational device's alone (`shoal-core/src/server/conf.rs`) | The defaults, a pace read as sizes, and a pace of nothing or a trickle past its ceiling refused by name; ~~since O208 no ceiling named by default, a named one every device's, and a trickle past a disk's refused~~ since F175 a disk's 100 MiB and 2 MiB and a 5 ms hold by default, and an unknown key under `levels.bulk` refused |
| ~~`a_devices_ceiling_follows_what_the_kernel_says_of_it`~~ `a_devices_pace_follows_what_is_known_of_its_disk` since F175 (`shoal-core/src/server/scans.rs`) | ~~O208: a device's pace takes 256 MiB on a solid state disk and 100 MiB on a rotational one unless a ceiling is named for every device~~ Since F175 a solid state device's pace is gated with no ceiling, and a rotational one's keeps 100 MiB unless `levels.bulk.disk.ceiling` names another |
| `scan_pages_add_and_summarize_by_member` (`shoal-loadgen/src/window.rs`) | The bench keeps a page's paced time by member and summarizes it |

`faults::hold_partition_reads(table, held)` holds a table's partition reads in flight on their
device, counted as `faults::partition_reads_waiting`, so a test can keep a device busy as long as it
likes.

## Related

[W7](../future-work/scans/isolation.md#device) for the design;
[S13](../object-storage/isolation.md#io-on-a-slice) and [X12](../object-storage/recovery-scrub-rates.md)
for the evidence; [F88](recovery-and-moves.md) for the object store's ceiling it shares a bucket with;
[F117](scan-class.md) and [F118](scan-budget.md) for the queue and the budget a scan's page reads
under; [X18](../future-work/scans/spikes.md#x18-table-reads-paced-by-idle-time) for the measurement
that sets its defaults; [F128](device-time-pace.md) for the share of a device's time that bounds it
since M23; [F175](latency-levels-at-a-device.md) for the gate by level that replaced this pace on a solid state device.
