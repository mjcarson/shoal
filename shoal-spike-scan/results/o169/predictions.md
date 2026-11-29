# O169's predictions

Written on 2026-11-29 before the run, at the commit that adds the measurement (`shoal/tests/read_faults.rs`) and
its run (`shoal-spike-scan/results/o169-lab.sh`). The record is
[O169](../../../docs/src/appendix/optimizations.md#o169-a-paced-walks-reads-into-fresh-heap-buffers-take-longer-in-flight)'s
entry; the report is `report.md` beside this file.

## What runs

E4's table, a million archived kibibyte partitions in sixteen hot tablets on europa's Optane, read paced by a node in
process four ways, each on a node started fresh so its device's cost a byte is learned from its own reads:

| Arm | Where a read buffer is freed |
| --- | --- |
| `walk` | On the test's tokio thread, which drops each in-process walk page: X19's product arm |
| `kept-none` | On the shard that read it, by its merge, since a filter keeps no row: X19's drop arm, through a client's scan |
| `partitions` | On the connection's executor once the body is written: another shard's whenever the page was routed, three in four with four shards |
| `partitions-1` | On the one shard's own thread once the body is written: held until written, freed where it was allocated |

Each arm runs at two paces, every node started fresh: `product`, the product's scan settings, and `share`, the ceiling
and the trickle lifted to 4 GiB a second so the device's share of busy time (75 ms a second) holds the scan. The second
was added after the quick round (2026-11-29, a tenth of the table), which found every arm held by the 100 MiB a second
ceiling at the product's pace, 1.05 to 1.06 s each, where X19's E4 was held by the device's share; at the share a read
longer in flight is a slower scan, as it was in E4.

Side A runs mimalloc at its default purge delay (10 ms), side B at a deployed node's 100 ms. Four timed rounds
alternate the sides (A B, B A, A B, B A) and the arms' and paces' order; one traced round a side follows.

## Predictions

1. **`walk` is busier a MiB than `kept-none`, disjoint, on side A**, by 2 to 5%, as X19's E4 found its pace waits
   2.5% longer. At the share its walk is as much longer; at the product's pace no arm's time moves, the ceiling
   holding them all (the quick round's finding).
2. **`walk`'s shards take more minor faults a MiB than `kept-none`'s**, about one a 4 KiB page of the buffers it
   reads, so on the order of 200 to 256 more a MiB, since a buffer freed on another thread is not reused by the
   shard's heap and its next read takes fresh pages.
3. **The traced round puts those faults where the reads are issued**: pins (no registers) on the shards' threads, or
   on io_uring's workers where a read was handed to one, and their time is at least half of `walk`'s extra busy time
   a MiB.
4. **Side B narrows `walk`'s extra faults and busy time but does not close them**: purging later lets a freed page be
   taken again warm, but a block freed on another thread waits for its heap to collect it.
5. **`partitions` pays as `walk` does**, its routed pages' buffers freed on another shard's thread, and
   **`partitions-1` paces as `kept-none` does**, since a buffer held until its body is written is freed where it
   was allocated.
6. So **a scan over the wire pays at a deployed node's purge delay**, and the pool is warranted: O200.

## How the result is read

- **Attributed to faults** if `walk`'s shards (with their io_uring workers) take more pins a MiB than
  `kept-none`'s and the time in them accounts for at least half of `walk`'s extra busy time a MiB.
- **Production pays** if `partitions` is busier a MiB than `kept-none`, disjoint, on side B.
- **The pool is warranted** only if both hold, and is then filed as O200 and not built in O169. If only `walk`
  pays, O169 closes with its attribution and the pool is not taken (decided with the user, 2026-11-29). If faults
  do not account for the extra time, O169 records what does or that it stays unattributed.
