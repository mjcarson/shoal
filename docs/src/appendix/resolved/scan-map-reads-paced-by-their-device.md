# 445. A scan's reads of its table's map were paced and placed on its archives' device

## Symptom

A walk page's reads of its table's archive map go through its page's pace and take a place among a device's scan
reads ([Resolved #392](scan-map-reads-paced-and-read-ahead.md)). That pace was the device the table's **archives**
are on, but a map lies beside the table's other maps on the latency root.

Where the roots are on different devices, as on a node with its WAL and maps on an SSD and its archives on a disk:

- a scan's map reads were charged to the disk's share, at what the disk's reads have shown a byte costs;
- they waited for a place among the disk's scan reads;
- the disk never saw those reads, and the SSD's pace never counted them.

So a scan of a mixed node was slower than its devices made it, and spent the disk's share on nothing. It read nothing
wrong. This is [item 443](ordered-index-paced-by-its-own-device.md)'s mistake, in an older path. Found beside item
443 by M27's exit (2026-11-22).

## Cause

`PendingWalk::finish` built one `PagePace` for a scan's page, from `ArchiveMap::pace`, the archives' device's, and
handed it to every read the page made. `PageMapReads`, through which the map's cursors are admitted, took the same
pace, both in the merge's reads (`PageReads::head`) and in a wave's look ahead (`plan_reads`).
`ArchiveMap::maps_pace`, the maps' device's pace that item 443 added for the order index, was never asked.

## Evidence

**Reproduced before the fix** by `a_scans_map_reads_are_paced_by_the_device_the_map_lies_on` (`shoal/tests/tablet_walk.rs`):

- a table's archives are on a second device (`/dev/shm`, or `SHOAL_SECOND_DEVICE_DIR`), its maps on the test's own;
- 8,000 partitions are written, and a restart puts every one in its map's runs;
- the table is walked as a scan's pages of 64.

The scan read 229,376 bytes of its map, and the maps' device's pace took none of them:

```text
thread 'a_scans_map_reads_are_paced_by_the_device_the_map_lies_on' (2040715) panicked at shoal/tests/tablet_walk.rs:638:5:
assertion `left == right` failed: the maps' device paced other bytes than the map's reads
  left: 0
 right: 229376
```

## The fix

**A scan's page keeps a second pace for its map's reads** where its map lies on another device than its archives
(`PendingWalk::map_pace_beside`).

- **Which pace.** `ArchiveMap::maps_pace` is the maps' device's. The page takes it when that device's number is not
  its archives'. Where both roots share one device the page's own pace stands for both, as before.
- **Where it reports.** It reports to the page's watch, so its waits count as the page's progress, and a page its
  waiter gave up takes nothing more of it.
- **What takes it.** Every `PageMapReads` the page makes takes it: the merge's two reads of its map's head, and a
  wave's look ahead. So a map read takes its bytes from its own device's share and ceiling, holds a place among that
  device's scan reads, and teaches that device what a byte costs.
- **Waits summed.** The map pace's waits are summed with the page's own and its readers'. A page held back past its
  bound ends short by all its waits together, and its `paced` figure says all of them, as
  [Resolved #444](ordered-page-ends-short-when-paced.md) has an ordered page's.

The test now finds every byte of the map's reads, 229,376 of them, taken from the maps' device's pace, and nothing else
taken there.

## Alternatives rejected

- **One pace for the page, of whichever device the read touches.** A read of the map and one of a record would then
  share one place in a page's turn and one waited count, and each call site would have to say which device it reads.
  Two paces keep each read on its device's own turn, as the order index and the page's records already are.
- **No pace for map reads where the map is on a device other than the archives'.** Resolved #392 rejected leaving them
  unpaced: a quarter-link scan's map reads took about 50 ms of a device's 75 a second.
- **Moving the map beside the archives.** The map is on the latency root because a get reads it; moving it to a disk
  moves every point lookup's index read there.

## Invariants to uphold

- **A read is paced by the device its file lies on.** A map read takes `ArchiveMap::maps_pace`, and a record read
  `ArchiveMap::pace`, as item 443 has it for the order index.
- **A page's waits are summed across its paces** wherever a bound is judged or a figure kept: `paced_out` and the
  page's `paced`.
- **Every pace a page holds reports to the page's watch**, so a page given up takes and reads nothing more on any
  device ([item 355](scan-pages-served-in-turn.md)).

## Still open

- **A read of the map teaches the maps' device the cost of 4 KiB pages** read sixteen at a time, beside whatever
  else scans on it, such as an order index's pages. What that cost a byte holds a later scan to is item 449's.
- **A page's waits on two devices are summed**, not taken as the longer. A page whose map device and archives'
  device both held it back ends short a little sooner than either alone would have it.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_scans_map_reads_are_paced_by_the_device_the_map_lies_on` (`shoal/tests/tablet_walk.rs`) | A scan's map reads take nothing of the maps' device's pace: 0 bytes where the scan read 229,376 |
| `a_walk_reads_its_tables_map_ahead_and_counts_it` (`tablet_walk.rs`, Resolved #392) | Still passes: where the roots share a device the page's one pace paces the map, as before |
| `an_ordered_pages_index_reads_are_paced_by_the_device_it_lies_on` (`ordered_pages.rs`, Resolved #443) | Still passes, its second-device helper now shared from `utils.rs` |

## Related

- [Resolved #443](ordered-index-paced-by-its-own-device.md), the same mistake in the order index's reads, which added
  `ArchiveMap::maps_pace`.
- [Resolved #392](scan-map-reads-paced-and-read-ahead.md), which paced a scan's reads of its map.
- [F119](../../features/scan-pacing.md) and [F128](../../features/device-time-pace.md), a device's pace.
- [Item 449](../known-issues.md#449-a-devices-scan-cost-a-byte-is-taught-by-a-lone-small-records-whole-read-and-holds-every-later-scan-at-it),
  what a device's reads teach it.
- [M27's exit](../../future-work/scans/m27-exit.md), which found it.
