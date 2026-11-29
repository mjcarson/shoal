# O166's run (2026-11-29)

A cluster of one's backups of four sorted partitions of 64 MiB in pieces, each backup cutting its group's snapshot,
beside a resident get on the same shard. At wire 23 a cut folds each partition into one record, as every build before
O166 cut one; at wire 24 it carries the partition's records as they lie, snapshot format 4. Both sides are one build,
since the format a cut writes follows the wire its cluster activated. The record is
[O166](../../../docs/src/appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record).
The log is `../shoal-benchmarks/shoal-spike-scan/results/o166/run.txt`. All of it ran on europa, the governor at
powersave as the host was, storage on the Optane's XFS, europa's tmdb node and reef running as they were.

| Log | What ran |
| --- | --- |
| `run.txt` | `page_holds` in release (`run.sh`), `PAGE_HOLD_PATHS=cut`: an arm a side in the order 23, 24, 24, 23, each a fresh cluster of one, its shard on cpu 8 (`PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7`), its control thread on cpu 9 and the client under `taskset -c 9-14`, mimalloc at a purge delay of 100 ms. Each arm writes four partitions of 64 MiB at the 1 MiB bound and a cell of 50 lines, merges them, times the cell's gets 3 s alone, then 8 s beside backups one after another, each behind a line of the cell written and merged, so its cut is new. Each backup is timed from its ask to its record beside its files, and its files are removed after it |

| Arm | Backups in 8 s, median | Cell alone: p99, max, past 1 ms in 3 s | Cell beside: p99, max | Beside: past 1 ms, past 5 ms |
| --- | --- | --- | --- | --- |
| wire 23, folded, round 1 | 9, 907 ms | 35 µs, 2,065 µs, 1 | 98 µs, 118,769 µs | 81, 37 |
| wire 24, pieces carried, round 2 | 19, 433 ms | 35 µs, 2,051 µs, 1 | 164 µs, 2,071 µs | 70, 0 |
| wire 24, pieces carried, round 3 | 19, 433 ms | 35 µs, 2,101 µs, 2 | 166 µs, 2,139 µs | 59, 0 |
| wire 23, folded, round 4 | 8, 1,008 ms | 36 µs, 2,046 µs, 2 | 143 µs, 143,840 µs | 257, 32 |

Each partition was 85 records at the 1 MiB bound. Folded, a cut held the shard for each partition's fold in one poll
of its compactor: the cell's longest get waited 119 and 144 ms, and 37 and 32 waited past 5 ms. The shard was on its
cpu for 4.0 and 3.9 s of the 4.2 and 4.6 s its slow gets spanned. Carried as pieces, no get waited past 5 ms, and the
longest, 2.07 and 2.14 ms, is the cell's own longest alone, about 2.1 ms on both sides. The backups took less than half
as long, 433 ms against 907 and 1,008. So twice as many ran in the 8 s, and their reads and copies beside the cell
raised its p99 from 98 and 143 µs to 164 and 166. The slowest gets past 1 ms beside them each waited about 1.9 ms for
the shard's cpu behind another of the node's own threads there, an io_uring worker (`iou-wrk`) or a glommio thread
(`unnamed-4`, `unnamed-6`), the same wait the cell's longest get met alone: the threads `resources.io_worker_cpus: own`
leaves on a shard's cpu (O147, O170), not the cut.
