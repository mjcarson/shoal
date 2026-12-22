# O223: a client page's cut and its look in two polls

[O223](../../../docs/src/appendix/optimizations.md#o223-a-client-pages-cut-and-its-look-and-a-chunks-rows-and-its-serialize-share-one-poll)
gives a client page that cuts a partition inside its archived records a step between its cut and its look
(`Steps::between` in `split_archived`, `shoal-core/src/server/tables/walk.rs`). The step reads the clock every
time, where an offer reads it once in sixteen, so at O224's 40 µs budget a poll that held the cut (about 64 µs, the
window's last record validated) ends before the look (about 45 µs, a record's live rows counted). No step was added
before a chunk's serialize, as decided with the user before the code: the row loop's step that crosses 64 KiB falls on
the row that fills a chunk already. Built at `accb3f7a`; the predictions were committed with it, before any run
([predictions.md](predictions.md)).

## In process: page_holds on europa

O224's set-up (2026-12-22): the shard on cpu 8 alone (`PAGE_HOLD_EXCLUDE_CORES=0,...,7`), the harness under
`taskset -c 9-14`, storage on the Optane (`SHOAL_PAGE_HOLD_DIR=/optane/o223`), mimalloc at a purge delay of 100 ms,
governor powersave, europa's tmdb node running on its own cpus. One archived 64 MiB partition in records of 1 MiB, a
client's pages of 1,000 rows back to back for 8 s beside a resident cell's gets on the same shard
(`PAGE_HOLD_PATHS=client`). Side A is a release binary built at `e0ff7dec` (O224 applied) in a worktree of its own,
side B one built at `accb3f7a`; both run at the node's default budget, 40 µs. Eight runs, A B B A B A A B, each binary
run from its own tree. [page-holds.md](page-holds.md) is `report.py`'s table; the outputs are in
`../shoal-benchmarks/shoal-spike-scan/results/o223/page-holds/`.

| Figure, median [range] of four runs a side | A, before O223 | B, O223 | Ranges |
| --- | --- | --- | --- |
| Merge polls past 100 µs a run | 302 [211, 569] | 0 [0, 0] | disjoint |
| Longest merge poll | 147 [139, 152] µs | 83 [82, 86] µs | disjoint |
| Long polls held most by `fit` or `chunk` (client-long-polls) | 249.5 [182, 478] | 1.5 [1, 2] | disjoint |
| Long polls with a get across their end (scan-long-polls-with-a-get) | 223 [182, 485] | 1.5 [1, 2] | disjoint |
| Task polls past 100 µs a run, each held most by `chunk` | 1 [1, 1] | 1.5 [1, 2] | overlapping |
| Longest task poll | 116 [106, 139] µs | 130 [101, 155] µs | overlapping |
| Every get beside the pages, p99 | 87.5 [83, 93] µs | 94.5 [94, 98] µs | disjoint |
| Every get beside the pages, max | 650 [601, 686] µs | 692 [621, 745] µs | overlapping |
| Every get alone, p99 | 35 [33, 36] µs | 35 [34, 36] µs | overlapping |
| Pages beside the gets | 752 [731, 774] | 752 [731, 774] | overlapping |
| A page's cost on its shard's cpu | 10,486 [10,032, 10,778] µs | 10,501 [10,219, 10,786] µs | overlapping |

**What it shows.**

- **A client page's merge holds no poll past 100 µs.** Every merge poll that had passed it on A was a cut and a look
  together (held most by `fit` in 181 to 477 a run, by `look` in 1 to 8). On B none passed 100 µs in any run, the
  longest 82 to 86 µs, a cut's own.
- **What is left is a chunk alone.** One or two task polls a run pass 100 µs on either side, each held most by
  `chunk`, its draw, serialize and place, at 97 to 129 µs of a 101 to 155 µs poll at a run's mean. A run's one such
  poll took 18 or 19 page faults, and two of them 71 or 72 between them: 19 pages are 76 KiB, about a chunk's root for
  64 KiB of rows. So such a chunk is likely one whose root was made in memory the allocator had purged and faulted in
  fresh; that is not established, since a poll under 100 µs is not recorded and no chunk's faults were counted apart.
  A step before it would end nothing, since the poll is the chunk. Every one had a get in flight across its end, so
  both criteria are unmet by those polls alone, and they are filed as
  [O244](../../../docs/src/appendix/optimizations.md#o244-a-chunks-serialize-alone-holds-a-scans-task-past-100-µs-about-once-a-run).
- **Every get's p99 beside the pages rose** from 87.5 to 94.5 µs, the ranges apart in eight runs alternating, inside
  W7's read clause (alone + 0.1 ms, 135 µs here). O224's own runs of side A's code at 40 µs had put it at 87 to 98 µs,
  so B lies inside what A's code has shown on another day, and outside what it showed beside B's runs. Why splitting
  one 109 µs poll into two of 64 and 45 µs raises the p99 is not established: a get reaped at the io poll between them
  waits for the look's whole poll before it runs
  ([O242](../../../docs/src/appendix/optimizations.md#o242-a-queue-woken-while-another-runs-waits-for-that-queues-next-poll)),
  as a get reaped after the single poll waited for the next scan poll, and more gets meet a poll of 40 to 100 µs. The
  max did not move.
- **The pages did not slow**: 731 to 774 pages in each 8 s window on both sides, and a page's cost on its shard's cpu
  within each other's range, though B ends one more poll a page.

## The predictions judged

| # | Prediction | Held? |
| --- | --- | --- |
| 1 | The long merge polls fall to about none, the longest a cut's own under 110 µs | **Yes**: 302 a run to 0, the longest 147 to 83 µs |
| 2 | The long polls with a get across their end fall to the task's, no more than 2 a run | **Yes**: 223 to 1.5 [1, 2], every one a task's |
| 3 | The task's long polls do not move, 0 or 1 a run, each `chunk` alone | **In part**: they did not move (1 against 1.5, overlapping), each `chunk` alone, but B had 2 in two runs, and the longest 155 µs, past O224's 102 to 105 |
| 4 | The pages' rate and cost do not move | **Yes**: 752 pages on both sides, a page's cost overlapping |
| 5 | Every get's p99 stays inside W7's read clause, no direction predicted | **Yes**, inside it on both sides; it rose 7 µs, the ranges apart |

## The node's criteria

- **client-long-polls** (no merge poll held most by `fit` and no task poll held most by `chunk` passes 100 µs):
  **unmet**. Its merge half is met in every B run; its task half is not, 1 or 2 chunk polls a run, carried by O244 as
  decided with the user before the runs.
- **scan-long-polls-with-a-get** (no merge or task poll past 100 µs has a get in flight across its end): **unmet**, by
  the same chunk polls: 1 or 2 a run on B, every one a task's, against 182 to 485 on A.

## Files

- [predictions.md](predictions.md): written before the runs.
- [report.py](report.py): O224's report, its sides named by each run's file (`r<n>-A.txt`, `r<n>-B.txt`)
  (`python3 -I shoal-spike-scan/results/o223/report.py <dir>`); [page-holds.md](page-holds.md) is its report.
- The outputs: `../shoal-benchmarks/shoal-spike-scan/results/o223/page-holds/`.
