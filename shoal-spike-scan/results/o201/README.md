# O201's runs (2026-12-12)

A get's merge of a sorted partition in pieces under rows written over its archive unread, beside a resident get on
the same shard, before and after the loader decodes each piece in its own task. The record is
[O201](../../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call).
Every log is in `../shoal-benchmarks/shoal-spike-scan/results/o201/`, at the name below. All of it ran on europa,
its tmdb node running, storage on the Optane's XFS.

| Log | What ran |
| --- | --- |
| `repro-before.txt` | `shoal/tests/piece_merges.rs` against the tree before (`8854378e`, with the test and `faults::stretch_piece_decodes` in `decode_read`'s loop), each piece's decode stretched 20 ms, failing: a get of the cell waited 344.6 ms beside a merge of 17 pieces decoded in 340 ms |
| `repro-after.txt` | The same test at O201's commit (`58e0d2a6`), passing: the cell's longest get 41.7 ms beside the same 340 ms, 27 gets of it landing beside the merge against 18 |
| `r<round>-<side>.txt` | `page_holds` in release (`run.sh`), `PAGE_HOLD_PATHS=overlay`: four partitions of 64 MiB in records of at most 1 MiB, 85 records each, taken in turn on one shard. Before each get a line was written over the next one's archive unread (`faults::blind_sorted_inserts`), so the get of one of its archived lines merged every piece under that line. Each line ends its log (`intent_log_size: 1`), and a merge takes it into its piece (`fragment_max_chain: 0`), so the merged partition can be evicted before it comes round again (`resources.memory` 192 MiB). Beside it ran the cell's gets of a resident partition of 50 lines. The shard was on cpu 8 (`PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7`), the client under `taskset -c 9-14`, mimalloc at a purge delay of 100 ms. Before is `8854378e` with the after's harness copied in (`../shoal-o201-before`); after is O201's commit, each built into its own target dir on the Optane |
| `profile-run.txt`, `profile-after.data` | One more after round under `sudo -n perf record -e cycles:u -F 4000 -k mono -C 8`, the shard's cpu: the same figures (the cell's longest get 33.3 ms, 38 past 5 ms) |
| `profile-slow.txt`, `profile-slow-windows.txt` | The 20 slowest gets of the cell the run listed (each past 32 ms, their starts on CLOCK_MONOTONIC), and the measuring shard's samples (`unnamed-5`) inside their windows by symbol, then over the whole run |

| Side | Merges in 8 s | Cell alone: p99, max | Cell beside: p99, max | Beside: past 1 ms, past 5 ms | A merge's cost to its shard's cpu |
| --- | --- | --- | --- | --- | --- |
| before, round 1 | 86 | 44 µs, 111 µs | 134 µs, 59,579 µs | 85, 85 | 92.5 ms |
| after, round 2 | 79 | 45 µs, 81 µs | 605 µs, 31,561 µs | 39, 38 | 100.5 ms |
| after, round 3 | 79 | 45 µs, 110 µs | 603 µs, 31,800 µs | 41, 39 | 100.5 ms |
| before, round 4 | 86 | 45 µs, 154 µs | 134 µs, 59,939 µs | 85, 85 | 92.6 ms |

Every get merged its partition in every round (86 of 86 and 79 of 79 took past 5 ms), and the shard's budget evicted
126 and 117 partitions beside the cell. Before, every merge held the shard about 60 ms in one call, and one get of
the cell waited for nearly each. After, the merge's decode runs a piece a poll in the loader's task, and the cell's
slow gets halved in number and length. Those that remain are not the merge. Of the shard's samples inside the 20
slowest, 2,502 of 2,624 are one `BTreeMap<String, MaybeRow<Line>>` dropped (`IntoIter::dying_next` 1,725, its
`drop` 543, `drop_glue` 146, its dying handles 88). Nearly all the rest are `mi_free` and its segment calls. That
is the eviction of a merged partition, freed on the loop in one call of about 30 ms, filed as
[O229](../../../docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop).
Before, the same drops ran under each merge's own 60 ms.

What O201 costs: a get of the cell waits for a piece's decode poll where it waited for no merge before, so its p99
beside rose from 134 to 604 µs. The merges ran 8% fewer, each costing its shard 8.6% more cpu. Over the profiled
run 15% of the shard's cpu was `BTreeMap::insert` and its node handles: each piece's own tree as rkyv builds it,
and the joined tree grown a row at a time at its edge. No profile of the before side was taken to set beside it.
