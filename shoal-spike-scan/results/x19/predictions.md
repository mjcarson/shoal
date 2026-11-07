# X19's predictions, written before any of its runs (2026-11-07)

Spike [X19](../../../docs/src/future-work/scans/spikes.md#x19-the-edges) prices a scan at its edges. These are
what each edge is expected to show, written from a reading of the walk on ScanSupport with items 370 and 371
fixed (`f631775c` and the fix), before the spike build ran anything. The runs are held to them, as X20's and
item 359's were.

## The lines that would move a design, fixed before the run

| Decision | Moves if |
| --- | --- |
| **M24 splits a sorted partition across pages** | A page of a sorted partition the scan budget admits breaks W7 on its node: a hold of its shard's thread past 100 µs, a `Resident` eviction pass, or the reference cell's read or insert p99 on that shard past `max(1.10 × alone, alone + 0.1 ms)` beside back-to-back pages of it. If it breaks W7 only through work a split page would still do whole, an archived record's checksum and validation, a split moves nothing, and the record's format is what would have to change |
| **A listing's fields kept apart from inline bytes, before M26** | At the default threshold of 16 KiB a listing reads more than ten times the bytes its entries' listing fields hold, or lists fewer than 2,000 entries a second on one member at the product's pace on a 970 EVO |
| **W12's empty table line** | A scan of a table with no live row costs more than one page a hosting shard, with the counters W4 names, in a history a table is commonly in |

## Predictions

### E1, 4096 empty tablets

1. **Never written**: the archive map holds no run and no counter, every tablet's resident map is absent. The
   product walk takes 4096 pages, each a capture step, a spawned read and its answer, a few tens of
   microseconds each, and reads nothing from its device. The counters skip changes the reads nothing, since
   there are none, and the time little.
2. **A hundred rows**: the counters call about a hundred tablets held. Each of the rest still costs the product
   walk a page, and, once the rows are archived, an index page read for each run of the map whose span covers
   the tablet: the device is read for an empty tablet. The skip removes those reads.
3. **Every row of an unsorted table deleted, before a restart**: resident tombstones, so the counters call
   nearly every tablet held. Nothing is read of the archives (a tombstone shadows its record), and the skip
   saves nothing.
4. **The same, after a restart**: the compactor has removed every entry, so the counters are zero and the skip
   answers every tablet without a read. W4's claim holds.
5. **Every row of a sorted table deleted over its archive, after a restart**: dead chains, a record and a
   tombstone fragment each, still in the index, so the counters call every tablet that held a partition held.
   The product walk reads each chain, two reads a partition, to hand out nothing. W4's claim fails for this
   history until a merge rewrites the chains, which only a later write to the partition makes.

So: an empty table costs one page a hosting shard with the counters only where it was never written or its
deletes were compacted away; a sorted table emptied by deletes costs a read of every dead chain.

### E2, one sorted partition past a page

1. With four shards the budget is 32 MiB. Archived whole, a partition is handed out whole up to about 16 MiB
   (its read and its copy, `2S + 8`), and refused `ResponseTooLarge` by its key at once from about 16.5 MiB.
   Resident and overlaid partitions meet the same boundary, at about `2S`.
2. A resident partition is encoded in steps of at most 64 KiB, so its loop steps stay near 100 µs, but its
   pieces are folded and its page answered only once every step is done.
3. **An archived partition's page holds its shard's thread for the record whole**: its checksum and its
   validation are one synchronous call each over its bytes. At a few hundred MB/s a 15 MiB record holds the
   thread for tens of milliseconds, far past W7's 100 µs, and the cell's get p99 on that shard rises well past
   1.10 times beside back-to-back pages of it. A resident partition's steps do not; its fold over pieces does,
   in steps of 64 KiB, so its holds stay short.
4. So a huge partition breaks W7 when it is archived, through work a split page would still do whole: a split
   across pages does not cure it, and writing a large sorted partition's record in pieces would.

### E3, a listing of inline objects

1. Bytes walked a listed entry: the threshold plus about 250 bytes of the entry's other fields and the row's
   own; device bytes a listed entry about the same, runs reading the records together.
2. At 16 KiB that is about sixty-five times the entry's listing fields, past the line: fields kept apart
   becomes required before M26. At 1 KiB about five times.
3. At the product's pace a 970 EVO gives scans about 20 MiB a second, so a member lists about 1,200 entries a
   second at 16 KiB and about 15,000 at 1 KiB, cpu permitting; under 2,000 at 16 KiB, past the line again.
4. At 16 MiB a partition needs twice its bytes of a budget of 8 MiB a shard: a member of four shards refuses
   the listing by name at its first such entry.

### E4, a filter that keeps nothing

1. With items 370 and 371 fixed, a page that hands out nothing ends at its byte bound of what it read, a work
   bound equal to its answer bytes. With the spike's work bound a page reads that many bytes and ends with its
   cursor moved; a 64 MiB tablet takes 64, 16 and 4 pages at 1, 4 and 16 MiB.
2. Paced, a page's time is its work over its device's share: at about 100 MiB a second on the Optane, 10, 40
   and 160 ms. A page of 16 MiB of work holds its draw and its admission that long while handing out nothing.
3. Unpaced, the archived pages are bound by the device and the resident ones by the shard's cpu, and the
   longest step stays at the encode step's bound.
