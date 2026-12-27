# 449. A device's scan cost a byte was taught by a lone small record's whole read, and held every later scan at it

## Symptom

A device's scans take a share of its busy time, 75 ms a second, at what their own reads have shown a byte costs
([F128](../../features/device-time-pace.md)). The cost is learned from windows of a mebibyte: the time any scan read
was in flight, over the bytes the scans read. On [M27's exit](../../future-work/scans/m27-exit.md) that learning went
wrong four ways for ordered reads:

- **A read taught its records' span, never what its device read.** A walk of one `Series` partition reads one record
  of about 150 bytes, and its read's whole latency was taught over those bytes. After each round's read of whole rows
  beside the reference cell, titan's and hyperion's 970 EVOs had learned 3.0 to 7.3 µs a byte; alone after a restart,
  0.06 to 0.88.
- **It climbed from nothing slowly.** A mebibyte of 150-byte records is about 7,000 reads, and each window raises the
  cost at most 1.75 times. In the first 120 s of the read beside the cell, titan's scans held its SSD busy 272 to 377
  ms a second against the share's 75, and the cell's read p99 rose to 2.96 ms from 0.84 (prediction 10).
- **An ordered page's index reads taught nothing.** They took their bytes from the pace after each step, but never
  held a place among the device's scan reads. So an ordered read of entries on a device no other scan had taught was
  held to no share at all.
- **It held every later scan on the device.** After each round's read of rows, the ordered kind alone read 429 entries
  a second where it read 284,585 after a restart, and 2.13 rows a second where it read 1,315.

## Cause

- **A scan read's place counted its records' bytes.** `TablePace::read` took the bytes a read covers, and the place's
  drop (`end_read`) taught them: a run's span, a chain's records (`chain_bytes`), a lone record's `entry.size`. A direct
  read reads whole blocks of its file's alignment, so a record of 150 bytes cost its device a block's read, and its
  latency was divided by 150.
- **An index page's read held no place.** `OrderIndex::page` read through `OrderRun::read_page` with no `ScanRead`
  around it. Only the step's `PagePace::take` afterwards counted it, and a take teaches nothing.

## Evidence

**Measured by M27's exit** (2026-11-22), each node's own scan figures a second on its side cluster
([side-report.md](../../../../shoal-spike-scan/results/m27-exit/side-report.md)): each device's learned cost, its scans'
busy time and its pages' waits, by capture.

**Reproduced before the fix by two tests** (`shoal/tests/ordered_pages.rs`):

```text
thread 'a_lone_small_records_read_teaches_its_device_the_block_it_read' (2049776) panicked at shoal/tests/ordered_pages.rs:634:5:
400 reads of small records taught their device no cost
thread 'an_ordered_pages_index_reads_take_a_place_and_teach_their_device' (2049777) panicked at shoal/tests/ordered_pages.rs:585:5:
the index's reads counted no busy time on its device
```

- **The first** reads 400 whole rows of about a hundred bytes, each partition a read of its own, from archives on a
  device nothing else reads. Their records came to some 40 KB, short of a learning window, so the device learned
  nothing.
- **The second** reads some 360 index pages cold under a share of 10 ms a second. The device counted no busy time,
  learned no cost, and never held a page to its share.

**Found while fixing it: the lab's drives align direct reads to 512 bytes.** europa's NVMe drives report 512-byte
logical blocks, and glommio aligns a file's direct reads to its device's logical block. With the first form of this fix,
a read rounded to its map's alignment, the first test's 400 reads on tmpfs came to 230,400 bytes, about 576 a read,
and still taught no cost. Put to the user on 2026-11-23, with what each unit does for performance, and decided: **a
read is charged and taught by blocks of at least 4 KiB**.

## The fix

1. **A read is charged and taught the whole blocks it touches** (`tables/walk.rs`: `device_bytes`,
   `record_device_bytes`, `chain_device_bytes`).
   - A block is the larger of its map's read alignment and `DEVICE_BLOCK`, 4 KiB: a flash device's page, which a
     read of one 512-byte sector costs about as much as.
   - A record is read with the checksum ahead of it, so a record of 4 KiB spans two pages.
   - Every scan read of records takes these bytes, both for its pace's take and for its place among the device's
     scan reads, which teaches them: a wave's runs and chains (`Issue::bytes`), a lone record (`read_one`), a chain
     read alone (`read`), and an overlay's chain.
2. **A wave's bound is counted in the same bytes.** A wave holds at most a second of its device's pace, and the
   planner now counts each partition's device bytes against that second, so scattered small records never plan many
   seconds of pace ahead.
3. **An index page's read holds a place among its device's scan reads** (`RangeRead::read_through`,
   `OrderIndex::page`).
   - An ordered page hands its range the device the index lies on, and its watch.
   - Each read of a page not cached then holds a `ScanRead` of 4 KiB while it is in flight. That counts the device
     busy and teaches it what a byte costs, as every other scan read does.
   - A page given up while a read of its index waited for its place ends there, `Deadline`, as any scan's does.

Both tests pass after it. The lone records filled a window and taught their device a cost. The index's reads counted
busy time, learned a cost, and then waited for their share.

## Alternatives rejected

- **The map's read alignment alone.** On the lab's 512-byte drives a lone record teaches 512 bytes, and its latency a
  byte stays about 8 times a page's, holding later scans 8 times as much. That is about a 3.4 times improvement for
  small records, where blocks of 4 KiB give 27 times. Decided against with the user.
- **A window closed by time**, which F128's first form was: one stalled read set every byte's cost
  ([F128](../../features/device-time-pace.md#alternatives-rejected)).
- **Teaching blocks but charging records' bytes.** Charged and taught apart, a device's time a read is no longer what
  the share takes, and small reads are undercharged by the ratio this fix removes.
- **A cost of two parts**, a time a read beside a time a byte, learned together. It fits a device far better than any
  one cost a byte, since a read's cost is mostly its fixed latency. But it is a new model of a device's pace, and
  belongs with [W43](../../future-work/scans/latency-levels.md)'s levels, which [X43](../../future-work/scans/spikes.md#x43-latency-levels-priced)
  prices.

## Invariants to uphold

- **A scan read is charged and taught the same bytes**: the whole blocks it touches, each the larger of its map's read
  alignment and `DEVICE_BLOCK`.
- **Every read a scan's page makes of a device holds a place among its scan reads while it is in flight**: its
  records', its map's ([Resolved #392](scan-map-reads-paced-and-read-ahead.md)) and its index's. That place is what
  counts the device busy and teaches its cost.
- **A wave's second of pace is counted in the bytes its reads are charged.**
- **A read is paced by the device its file lies on** ([Resolved #445](scan-map-reads-paced-by-their-device.md)), so
  what it teaches lands on that device.

## Still open

- **A cost a byte still overcharges large reads after small ones.** A cost learned from 4 KiB reads is their latency
  over 4 KiB, which a mebibyte's sequential read is charged at too. That is now 8 to 27 times less than before, but
  not gone. The cure is a cost of two parts, above.
- **Small reads count a page against the byte ceiling and trickle**, a rotational device's alone since
  [F175](../../features/latency-levels-at-a-device.md), a solid state device having neither. Beside a busy foreground, the trickle's 2 MiB a
  second holds lone small reads to about 512 a second, where it held 150-byte records, counted as their own bytes, to
  about 14,000.
- **The planner counts each partition's blocks apart**, so a wave of small records that lie together, which one run
  reads, is planned as many pages. That only binds on a device whose pace holds its scans back, and plans a shorter
  wave there.
- **A learned cost outlives the scans that taught it.** ~~[W43](../../future-work/scans/latency-levels.md) asks whether a
  scan's pace should bind at all while nothing else uses its device.~~ Since
  [F175](../../features/latency-levels-at-a-device.md) it binds a Bulk scan on a solid state device only while the
  device's gate is shut, and a Standard or Critical scan never; a rotational device's Bulk scans are held to it even alone.
- **A device's wakes taught it too.** A solid state drive left idle between a page's reads answered its next in a disk
  seek's time, and on titan's mixed layout that taught the SSD forty times its cost. Since
  [Resolved #467](scan-cost-taught-by-device-wakes.md) a read that may be waking a device that is no rotational disk
  teaches nothing.
- ~~**Not yet measured on the lab.** `m27-exit-again` runs the side cluster's rounds on the fixes: ordered scans alone as
  fast after a read of whole rows as after a restart, and no device past its share in a read's first minutes.~~
  **Measured on the lab** by [M27's exit again](../../future-work/scans/m27-exit-again.md#ordered-scans-alone) (2026-11-28), four rounds on the side
  cluster. Titan's and hyperion's SSDs settled at 26 to 35 ns a byte for ordered entries alone and 6 to 10 for whole
  rows at the median, after a read of rows and after a restart alike, where the first run's climbed to 2,235 to 7,102.
  Entries alone read 0.956 times as fast after the read of rows as after a restart, and whole rows 1.36 times. No
  device's scans passed 64.6 ms a second in a read's first 120 s or the 180 s after, the first run's titan 269 to 377.
  The cell's read p99 in a read of whole rows' first 300 s was 0.842 ms, the first run's 2.96. Beside the cell the
  Zen1 SSDs teach a read of entries about seven times what they teach alone (197 and 218 ns a byte), so a read of
  entries there is paced to 18,283 entries a second.

## Tests

| Test | What breaks if the fix is reverted |
| --- | --- |
| `a_lone_small_records_read_teaches_its_device_the_block_it_read` (`ordered_pages.rs`) | 400 lone reads of small records teach their device no cost: their records' 40 KB fill no window |
| `an_ordered_pages_index_reads_take_a_place_and_teach_their_device` (`ordered_pages.rs`) | A cold read of some 360 index pages counts no busy time on its device, learns no cost and is never held to its share |
| `a_read_teaches_the_whole_pages_its_device_read` (`tables/walk.rs`) | A lone record of 150 bytes is charged 150 bytes, not a page, on a device of 512-byte sectors; a record across a page's end one page |
| `a_page_its_device_holds_back_ends_short_at_its_bound` (`walk/reads.rs`) | Waves are planned by records' bytes, not the pages their reads take, so the page hands out more than a second's waves |

## Related

- [F128](../../features/device-time-pace.md), a device's share and its learned cost.
- [O197](../optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone), a read a partition for whole
  rows, which is how a small record came to be read alone. Since it was applied a page of whole rows reads a step's
  records in one wave, joined into runs where they lie together, so `a_lone_small_records_read_teaches_its_device_the_block_it_read`
  reads its 400 rows a page a row to keep each a lone read: a page of 64 came to a few dozen reads, short of a window.
- [Resolved #443](ordered-index-paced-by-its-own-device.md) and [#445](scan-map-reads-paced-by-their-device.md), the
  device a read is paced and taught on.
- [M27's exit](../../future-work/scans/m27-exit.md), which found it, and
  [W43](../../future-work/scans/latency-levels.md), which proposes a level a request names in place of a pace.
