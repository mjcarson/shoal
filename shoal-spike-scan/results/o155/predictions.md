# O155's attribution: predictions, written before the run (2026-11-08)

O155: two scan reads a device cut a scan of `Big` beside the cell from 12,876 partitions a second at sixteen
to 1,476 ([item 359](../../../docs/src/appendix/resolved/the-cells-own-climb.md)'s run). The run: `BIG_ONLY=1`
at `scans.device_reads` 2, 4, 8 and 16, two rounds each, on A6's build (`aafc050f`), which counts each
device's learned cost a byte and the scan reads and the pages' takes that waited for it. Read by
`ab-report.py pace` and `big`.

What item 359's two rounds already say, read with `ab-report.py pace` from their busy time, idle bytes and
reads (no wait figures then):

| Round | Arm | titan's busy ms a MiB | KiB a read | Big alone partitions/s | node cpu ms a 1,000 partitions |
| --- | --- | --- | --- | --- | --- |
| 16 reads | Big alone | 5.19 | 10.45 | 29,360 | 182 |
| 16 reads | beside the cell | 14.6 | 10.47 | | |
| 2 reads | Big alone | 17.5 | 10.44 | 8,780 | 614 |

## Predictions

1. **The share charges each read's whole latency once few overlap.** A device's busy time a MiB, and its
   learned cost a byte, rise as `device_reads` falls, about threefold from sixteen to two with the scan
   alone and about tenfold beside the cell, and a scan's rate falls with them: the share holds the busy
   time a second at 75 ms whatever the depth. Four reads lie between, eight near sixteen.
2. **Waiting reads poll, and their polls are the cpu.** With the scan of Big alone, every node's cpu a
   second stays about the same at every depth, so a partition's cpu rises as fast as the rate falls: at
   two, about 3.4 times sixteen's. Reads waiting for a place are many a second at two and few at sixteen,
   each waiting about a read's latency, a millisecond on a loaded 970 EVO; `SLOT_POLL` wakes each every
   250 µs, so a waiting read is about four wakeups a millisecond, each through the node-wide `Turns`
   mutex. Takes waiting their turn rise less, since a page's waves are fewer.
3. **A wave thins only beside the cell.** A read's KiB holds at about 10.5 with the scan alone at every
   depth and falls toward 5 at two beside the cell, where the higher cost leaves a second's bytes a smaller
   wave; pages ended short follow it, about half at two beside the cell and almost none alone.

If 2 holds, the fix the user allowed first applies: a read waiting for a place, and a take waiting its
turn, woken when a read ends or a turn moves, not polled. If 3 holds beside the cell, the second applies
too: a wave sized from a floor that a higher cost cannot thin. If neither holds and the cost alone moves
the rate, the depth's floor is the remedy, and the run is put to the user.
