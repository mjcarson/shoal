# O227 and O229's runs (2026-12-23)

A write into a sorted partition held in place in pieces, and an eviction of a loaded one, beside a resident get on the
same shard: before either change, with O227's, and with O229's after it. The records are
[O227](../../../docs/src/appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call)
and
[O229](../../../docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop).
Every log is in `../shoal-benchmarks/shoal-spike-scan/results/o227/`, at the name below. All of it ran on europa, its
tmdb node running, storage on the Optane's XFS, the governor `powersave` as for O201's runs.

| Log | What ran |
| --- | --- |
| `o227-repro-before.txt`, `o227-repro-before-2-4.txt` | `shoal/tests/piece_merges.rs`'s O227 rows against the tree before (`8afc7fd8`, with the rows and [`faults::stretch_piece_decode`](code:shoal-core/src/server/faults.rs::stretch_piece_decode) in [`deserialize_resident`](code:shoal-core/src/server/tables/persistent/sorted.rs::deserialize_resident)'s loop), each piece's decode stretched 20 ms, failing: a get of the cell waited 343.0 ms beside an insert into a copy held in place in 17 pieces, 343.0 ms beside an insert into one evicted, and 343.8 ms beside a cluster's applied insert |
| `o227-order-before.txt` | The bundle row's first form, against O227's first build: a get later in the bundle read line 20's archived body under the writes before it, which parked on the decode |
| `o227-repro-after.txt`, `o227-repro-after-2-4.txt` | The same rows on O227's tree as committed (`e50e6385`), passing: 81.0, 20.8 and 81.2 ms |
| `i504-*.txt` | Item 504's two rows on `8afc7fd8`, on O227's tree before the fix and after: one partition listed where two |
| `o229-repro-before.txt` | [`piece_merges::an_evicted_loaded_partition_is_freed_a_piece_at_a_time`](code:shoal/tests/piece_merges.rs::an_evicted_loaded_partition_is_freed_a_piece_at_a_time) on O227's tree with a stretch of each 100 rows dropped in one call, failing: a get of the cell waited 421 ms beside a free of 21 pieces in 420 ms |
| `o229-pm-after.txt`, `o229-deferral.txt` | `piece_merges` at O229's commit (`3f8528f2`), passing: the free's row at 80 ms, and the deferral's row |
| `workspace.log` | The workspace run that counted O227 and O229 (`92da16c4`, `/optane/shoal-target`, europa's tmdb node stopped): 3,930 tests, two failing ([flaky tests](../../../docs/src/appendix/flaky-tests.md#runs), O227's run) |
| `i501-fixture-alone.txt` | Item 501's fixture row run alone three times after it, europa's tmdb node running: failing twice |
| `i506-*.txt`, `i506-rows.rs` | [Item 506](../../../docs/src/appendix/known-issues.md#506-a-delete-of-an-archived-row-of-a-sorted-partition-in-pieces-comes-back-after-a-restart-on-xfs)'s investigation. O227's bundle row fails from the workspace build on the Optane's XFS (six times in six) and passes from the repository's build on btrfs. Ported to `8afc7fd8`, it fails there on XFS. A delete into the partition with nothing read first is lost on XFS and kept on btrfs. The same two binaries with their test directories swapped between the filesystems by a symlink (`i506-swap.txt`). Every merge held across the restart keeps the delete on both (`i506-merges-held.txt`). `i506-rows.rs` is the rows, appended to that worktree's `piece_merges.rs` |
| `r<round>-<side>.txt` | `page_holds` in release (`run.sh`), `PAGE_HOLD_PATHS=insert,overlay`: four partitions of 64 MiB in records of at most 1 MiB, taken in turn on one shard. `insert` gets one archived line of the next, which holds it in place in pieces, then inserts one line into it, which deserializes it. `overlay` is O201's: a line written over the next one's archive unread, then a get that merges every piece under it. Each line ends its log (`intent_log_size: 1`) and a merge takes it into its piece (`fragment_max_chain: 0`), so a loaded partition is evicted before it comes round again (`resources.memory` 192 MiB). Beside it ran the cell's gets of a resident partition of 50 lines. The shard was on cpu 8, the client under `taskset -c 9-14`, mimalloc at a purge delay of 100 ms and no purge budget, as O201's runs. Before is `8afc7fd8` (`../shoal-o227-before`), o227 is `e50e6385` (`../shoal-o227-mid`), each with the after's harness copied in, and after is `92da16c4`, each built into its own target dir on the Optane with one codegen unit |
| `profile-run.txt`, `profile-after.data` | One more after round under `sudo -n perf record -e cycles:u -F 4000 -k mono -C 8`, the shard's cpu: the same figures (the cell's longest get 2.1 ms beside inserts, 3.5 ms beside merges, none past 5 ms) |
| `profile-slow-windows.txt` | The 20 slowest gets of the cell in each arm the run listed (their starts on CLOCK_MONOTONIC), and the measuring shard's samples inside their windows by symbol, then over the whole arm |

## The rounds

| Side, round | Arm | Rounds in 8 s | Cell alone: p99, max | Cell beside: p99, max | Beside: past 1 ms, past 5 ms | Budget evicted |
| --- | --- | --- | --- | --- | --- | --- |
| before, 1 | insert | 6,867 | 33 µs, 148 µs | 1,308 µs, 52,374 µs | 3,151, 9 | 8 |
| o227, 2 | insert | 81 | 33 µs, 2,218 µs | 1,151 µs, 17,574 µs | 3,306, 40 | 120 |
| after, 3 | insert | 81 | 34 µs, 149 µs | 1,156 µs, 2,280 µs | 2,084, 0 | 120 |
| after, 4 | insert | 82 | 33 µs, 125 µs | 1,152 µs, 2,052 µs | 2,066, 0 | 120 |
| o227, 5 | insert | 81 | 33 µs, 116 µs | 1,162 µs, 17,881 µs | 3,316, 40 | 120 |
| before, 6 | insert | 6,900 | 33 µs, 133 µs | 1,305 µs, 48,659 µs | 3,136, 9 | 8 |
| before, 1 | overlay | 83 | 34 µs, 133 µs | 646 µs, 18,465 µs | 46, 40 | 123 |
| o227, 2 | overlay | 86 | 34 µs, 134 µs | 575 µs, 18,292 µs | 42, 42 | 126 |
| after, 3 | overlay | 88 | 34 µs, 526 µs | 605 µs, 2,745 µs | 44, 0 | 129 |
| after, 4 | overlay | 89 | 33 µs, 135 µs | 601 µs, 2,828 µs | 44, 0 | 132 |
| o227, 5 | overlay | 86 | 34 µs, 133 µs | 576 µs, 18,818 µs | 42, 42 | 126 |
| before, 6 | overlay | 83 | 34 µs, 146 µs | 650 µs, 18,991 µs | 48, 41 | 123 |

**O227.** At O227 every insert deserialized its partition (81 of 81, each past 5 ms), and the cell's longest get beside
them was 17.6 and 17.9 ms, 34 and 37% of before's 52.4 and 48.7 ms. Those are an eviction's drop, as beside the merges:
with O229 too the longest was 2.3 and 2.1 ms. Before, an insert into a copy held in place deserialized all 64 of its
pieces on the loop in one call of about 50 ms, and the cell waited for each. **Before's insert arm did not deserialize
at every round**: 9 of about 6,900 inserts took past 5 ms, and the shard's budget evicted 8 partitions where O227's
build evicted 120. The write that deserializes a held copy where it stands counts it at its held bytes, its eviction
takes its loaded size off, and the counter fell until nothing was evicted, so the four partitions stayed loaded and
each round's get and insert found them resident. That is filed as
[item 505](../../../docs/src/appendix/known-issues.md#505-a-write-that-deserializes-a-held-copy-where-it-stands-leaves-the-copy-counted-at-its-held-bytes).
O227's decode lands at the loaded size with the held bytes given back, so its side evicts as the merges' does. So
before's longest get is one deserialize, comparable, and its counts are not.

**O229.** Beside the merges the cell's longest get fell from 18.5 and 19.0 ms before, and 18.3 and 18.8 ms at O227, to
2.7 and 2.8 ms, and its gets past 5 ms from 40 to 42 a run to none. Beside the inserts, likewise, from 17.6 and 17.9 to
2.3 and 2.1 ms. The merges ran 83 to 89 in 8 s on every side, and the shard's budget evicted as many partitions. The
cell's p99 beside the merges was 646 and 650 µs before, 575 and 576 at O227, 601 to 615 after: the freeing task's
pieces cost a get some of what O227 gave back.

## The profile

Under perf the after side's figures held (`profile-run.txt`). Of the shard's samples inside the 20 slowest gets beside
the inserts (2.1 ms and under), 130 of 137 are the freeing task's pieces ([`FreeInPieces::free_piece`](code:shoal-core/src/server/memory.rs::FreeInPieces::free_piece) 58, `mi_free` 64,
and the rows' drops and mimalloc's segments under them), and beside the merges (3.5 ms and under), 156 of 199
(`free_piece` 82, `mi_free` 66). Every sample of the tree's iterator in them is the task's (`free_piece` and the
`dying_next` it calls), none a drop of the tree whole from `evict`. Over each arm the freeing is 14 and 16% of the
shard's samples (6,165 of 43,663, and 6,875 of 43,185). Its pieces often run
one after another for a while: the shard's samples run in freeing with no other sample between them for more than a
millisecond 287 times over the insert arm and 483 times over the merges', up to 14 ms. No get waited past 3.5 ms, so the
loop came in between, but a get beside the task waits for some of its pieces, filed as
[O246](../../../docs/src/appendix/optimizations.md#o246-a-get-beside-an-evicted-trees-freeing-waits-out-several-of-its-pieces).
