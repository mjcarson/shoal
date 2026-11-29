# O165's runs (2026-11-29)

A get's load of a sorted partition in pieces, beside a resident get on the same shard, before and after the
loader checks each piece in its own task. The record is
[O165](../../../docs/src/appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call).
Every log is in `../shoal-benchmarks/shoal-spike-scan/results/o165/`, at the name below. All of it ran on europa,
the governor at powersave as the host was, storage on the Optane's XFS.

| Log | What ran |
| --- | --- |
| `repro-before.txt` | `shoal/tests/piece_checks.rs` against the tree before (`e6551e46`), each piece's validation on the loop stretched 20 ms by `faults::stretch_piece_check`, failing: a get of the cell waited 344 ms beside a load of 17 pieces checked in 340 ms. Below it, the cell's waits after with each yield tried |
| `r<round>-<side>.txt` | `page_holds` in release (`run.sh`), `PAGE_HOLD_PATHS=get`: four partitions of 64 MiB in records of at most 1 MiB, 85 records each, got one line at a time in turn on one shard whose rows hold one of them (`resources.memory` 96 MiB), so every get loads every piece of its partition, beside the cell's gets of a resident partition of 50 lines. The shard on cpu 8 (`PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7`), the client under `taskset -c 9-14`, mimalloc at a purge delay of 100 ms. Before is `e6551e46` with the after's harness copied in; after is O165's commit |
| `run.log` | The rounds' rows as they ran, before, after, after, before |

| Side | Loads in 8 s | Cell alone: p99, max | Cell beside: p99, max | Beside: past 1 ms, past 5 ms |
| --- | --- | --- | --- | --- |
| before, round 1 | 211 | 44 µs, 125 µs | 67 µs, 4,582 µs | 210, 0 |
| after, round 2 | 204 | 44 µs, 141 µs | 135 µs, 302 µs | 0, 0 |
| after, round 3 | 203 | 44 µs, 130 µs | 135 µs, 294 µs | 0, 0 |
| before, round 4 | 211 | 45 µs, 317 µs | 67 µs, 4,617 µs | 211, 0 |

Before, every load held the shard about 4.6 ms in one call, its 85 pieces' validation, and one get of the cell
waited for it: 210 gets past 1 ms for 211 loads. After, no get of the cell passed 302 µs. Its p99 rose from 67 to
135 µs: a get's path through the shard waits a piece for each queue it wakes, about 55 µs a piece here, where it
waited for none of most loads before. The loads ran 3% fewer, the loader sleeping between pieces. Each load cost
the shard about 38 ms of its cpu both before and after, the read's checksums among it, which the loader runs as
before.
