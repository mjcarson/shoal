# O228's runs (2026-12-23)

A get of a partition in pieces with a fragment over it, beside a resident get on the same shard: before the change and
after it. The record is
[O228](../../../docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each).
Every log is in `../shoal-benchmarks/shoal-spike-scan/results/o228/`, at the name below. All of it ran on europa,
storage on the Optane's XFS, the governor `powersave` as for O201's and O227's runs, its tmdb node running but for the
workspace run.

| Log | What ran |
| --- | --- |
| `o228-repro-before.txt` | `shoal/tests/piece_merges.rs`' two O228 rows against the tree before (`40fc17f6`, `../shoal-o228-before`, with the rows and [`faults::stretch_piece_decode`](code:shoal-core/src/server/faults.rs::stretch_piece_decode) once a record in [`fold_chain`](code:shoal-core/src/server/tables/storage/fs/compactor.rs::fold_chain)), each record's decode stretched 20 ms, failing: a get of the cell waited 370.5 ms beside a get's read of 17 pieces under a fragment, 18 records in 360 ms, and 371.6 ms beside a get's merge of the same chain under a resident row |
| `o228-pm-after.txt` | `piece_merges` whole on the change, 13 passing, the two O228 rows at 20.7 and 20.6 ms, one record's decode |
| `o228-bounded_records.txt`, `o228-persistent_sorted_table.txt`, `o228-piece_checks.txt`, `o228-read_faults.txt` | The suites the change touches, on the change: every row passing |
| `o228-piece_merges-rotational.txt`, `o228-bounded_records-rotational.txt`, `o228-piece_merges-objcache.txt`, `o228-bounded_records-objcache.txt` | `piece_merges` and `bounded_records` again with `SHOAL_TEST_ROTATIONAL=1` and with `SHOAL_TEST_OBJECT_CACHE=64MiB`: 13 and 20 passing each time |
| `workspace.log`, `workspace.log.status` | The workspace run that counted O228 (`edd38261`, `/optane/shoal-target`, europa's tmdb node stopped, `target/lab/o228/ws.sh`): 3,933 tests, 3,932 passing and one failing, O227's row that [item 506](../../../docs/src/appendix/known-issues.md#506-a-delete-of-an-archived-row-of-a-sorted-partition-in-pieces-comes-back-after-a-restart-on-xfs) fails on the Optane's XFS ([flaky tests](../../../docs/src/appendix/flaky-tests.md#runs), O228's run) |
| `r<round>-<side>.txt` | `page_holds` in release (`run.sh`), `PAGE_HOLD_PATHS=chain`: the `get` path's four partitions of 64 MiB in records of at most 1 MiB (85 each), each with one line blind-inserted after they were archived and merged as a fragment over its pieces (`fragment_max_chain: 3`, the archive pass an hour apart), so each round's get of an archived line of the next reads its 85 records and the fragment over them. Beside it ran the cell's gets of a resident partition of 50 lines. The shard was on cpu 8, the client under `taskset -c 9-14`, mimalloc at a purge delay of 100 ms and no purge budget, as O227's runs. Before is `40fc17f6` (`../shoal-o228-before`) with the after's harness copied in, after is `edd38261`, each built into its own target dir on the Optane with one codegen unit. After each run its arm reads the map: every partition still lay under its fragment, so no pass folded one mid-run |

## The rounds

| Side, round | Gets in 8 s | Cell alone: p99, max | Cell beside: p99, max | Beside: past 1 ms, past 5 ms | A get's cost to its shard's cpu | Under a fragment after |
| --- | --- | --- | --- | --- | --- | --- |
| before, 1 | 48 | 35 µs, 182 µs | 249 µs, 287,946 µs | 48, 48 | 167.4 ms, 878 minor faults | 4 of 4 |
| after, 2 | 93 | 33 µs, 235 µs | 602 µs, 720 µs | 0, 0 | 86.3 ms, 13 minor faults | 4 of 4 |
| after, 3 | 93 | 33 µs, 145 µs | 588 µs, 1,010 µs | 1, 0 | 85.9 ms, 22 minor faults | 4 of 4 |
| before, 4 | 48 | 33 µs, 136 µs | 244 µs, 340,362 µs | 47, 47 | 169.2 ms, 1,008 minor faults | 4 of 4 |

Every get of the arm read its partition (`gets that read their partition, past 5 ms`: 48 of 48 before, 93 of 93
after), and the shard's budget evicted 71 partitions a run before and 138 after, about one and a half a get.

**The longest get.** Before, each get's read folded the whole chain in one poll of the loader and the loop validated and
deserialized the fold in one call, and the cell waited for both: 287.9 and 340.4 ms, one get of the cell past 5 ms at
each of the arm's gets. After, the cell's longest get was 0.72 and 1.01 ms, 0.25 and 0.30% of before's, none past 5 ms:
one record's decode or one fragment's fold, each about 1 ms of the get's 86 ms. **The criterion, the longest at most
half of before's, is met** at both rounds.

**A get costs its shard half the cpu.** Before folded and serialized the chain, then validated and deserialized it
again, with about 900 minor faults a get from the fold's new buffers; after decodes each record once and folds the
fragment over the copy. So the arm made 93 gets in 8 s where it made 48.

**The cell's p99 beside rose**, from 244 and 249 µs to 588 and 602 µs. The shard decodes for nearly the whole run, and
each get of the cell now waits for at most the step in flight, where before only the 47 or 48 that met one of the arm's
gets waited, each for the whole of it. O201's merges show the same (134 µs to 604).

## Not measured

A base of one record under fragments, which the read still folds whole, and the other readers of a chain (a snapshot
cut, a scrub, an export, an archive pass), which O228 does not touch.
