# 443. An ordered page's index reads were paced by the device its table's archives are on

## Symptom

An ordered page reads one tablet's range of its table's order index, and the index's pages it reads off their
device are paced after each step ([F166](../../features/ordered-pages.md)), as a scan's archived reads are
([F119](../../features/scan-pacing.md), [F128](../../features/device-time-pace.md)). The index lies beside the
table's maps, on the latency root, but **its reads took the pace of the device the table's archives are on**, the
throughput root's. Where the two roots are on one device nothing showed. Where they are apart, as M27's exit's
mixed layout has them (the WAL, the maps and the index on the SSD, the archives on the disk), every index page read
off the SSD was charged to the disk's pace, at what the disk's reads had shown a byte costs:

- a covering page, which reads no partition, waited the disk's share for reads the disk never saw: sixteen in flight
  read 0.86 pages a second on europa and 0.81 on titan, a page's median 11 s and its longest 37 s, against 254 a second
  where both roots are the SSD;
- a scan of whole rows at sixteen in flight, each page's index reads queued behind the other pages' takes of the
  disk's share, went sixty seconds without a page and gave up: `Timeout`, "no page of this scan moved it on for 60s",
  which ended the exit's pages leg on both hosts.

## Cause

F166 named the index's pace "the device the index lies on" and took it from the map the index lies beside
(`OrderIndex::pace`, through `ArchiveMap::pace`), but a map's pace is set from its **archives'** directory
(`pace_every`, `archive_dir`), the device every scan read of a record goes to. Nothing on a map named the device its
own files are on: the latency root's files were never paced apart from the throughput root's.

## Evidence

**Reproduced before the fix**, by M27's exit (2026-11-22) and then by a test.

The exit's pages leg on the mixed layout, europa's records (`/var/tmp/m27-exit/runs/pages-day-mixed.jsonl`): the
archived covering arm at sixteen in flight read 33 pages in 38 s with 362 reads of the SSD and none of the disk, and
the whole rows arm at sixteen in flight failed:

```text
Error:
   0: Server { query_id: Some(01a20316-fbf1-7cc1-8277-644ccd50a093), index: None, code: Timeout, msg: "no page of this scan moved it on for 60s" }
Location:
   shoal-spike-scan/src/bin/x21/inproc.rs:896
```

`an_ordered_pages_index_reads_are_paced_by_the_device_it_lies_on` starts a node whose archives are on another device
(`/dev/shm`, or `SHOAL_SECOND_DEVICE_DIR`) and reads a sensor's entries after a restart, through covering pages that
read no partition. With the index on its map's pace, as it was:

```text
thread 'an_ordered_pages_index_reads_are_paced_by_the_device_it_lies_on' panicked at shoal/tests/ordered_pages.rs:547:5:
assertion `left == right` failed: the archives' device paced the index's reads
  left: 12288
 right: 0
```

## The fix

A table's map keeps a second pace, the pace of the device **its own directory** is on (`ArchiveMap::maps_pace`, set
by `pace_every` from `maps_dir`, the same pace as the archives' where both roots are one device), and the order
index's reads take it (`OrderIndex::pace`). A node now makes a pace for the latency root's device too where it is
another, which counts what scans read of it as any device's pace does.

## Alternatives rejected

- **Leaving the index's reads unpaced.** A covering scan of a large range is a scan's read of a device the foreground
  writes its WAL to; F166 paced it for the same reason a walk is paced.
- **Moving the index beside the archives.** An index is read and written as a map is, small pages beside every
  commit, which is what the latency root is for.
- **A pace a file.** Every file on one device shares one share of that device's time, which is what a pace is.

## Invariants to uphold

- **A read is paced by the device the file it reads lies on**, never by another root's.
- **`ArchiveMap::pace` is the archives' device's, `ArchiveMap::maps_pace` the maps'**; the order index takes the second.

## Still open

- ~~**A scan's reads of its table's map are paced and placed on the archives' device** too, the same mistake in an
  older path: item 445.~~ They take their map's own device's pace since [Resolved #445](scan-map-reads-paced-by-their-device.md).
- ~~**An index read is charged at what the device's record reads have shown a byte costs**, learned from reads of
  partitions walked alone: on the SSD layout that cost holds a covering page at about 285 a second at one in flight.
  M27's exit records it.~~ An index read holds a place and teaches its device as any scan read does, and a record's
  read teaches the pages it reads, since [Resolved #449](scan-cost-taught-by-device-bytes.md).

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `an_ordered_pages_index_reads_are_paced_by_the_device_it_lies_on` (`shoal/tests/ordered_pages.rs`) | A covering page's index reads are taken from the archives' device's pace, 12,288 bytes of it |
| `a_covering_page_reads_no_partition` (`ordered_pages.rs`) | A covering page reads a partition, or its index reads stop |

## Related

- [F166](../../features/ordered-pages.md), the ordered page, whose pace this corrects.
- [F119](../../features/scan-pacing.md) and [F128](../../features/device-time-pace.md), a device's pace.
- [Resolved #444](ordered-page-ends-short-when-paced.md), found with it: a page of whole rows its device held back
  never ended short.
- [Resolved #392](scan-map-reads-paced-and-read-ahead.md), which paced a scan's reads of its map, ~~by the archives'
  device (item 445)~~ by the map's own device since [Resolved #445](scan-map-reads-paced-by-their-device.md).
