# O193's predictions, written before any lazy run

Written on 2026-12-08, after side A's sizing round and before any run of the lazy rule, against
[O193's acceptance](../../../docs/src/appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits).
`inproc.sh` runs [`what_an_index_of_many_commits_costs`](code:shoal/tests/order_runs.rs::what_an_index_of_many_commits_costs) (`shoal/tests/order_runs.rs`) on europa: a standalone node
of two shards, intent logs rotated at 16 KiB, four million writes a shape, four rounds, sides `tiered` (the rule held
to tiering, as before O193), `lazy` (a stretch right above the oldest run taken into it once it holds a quarter of
the oldest run's entries) and `lazy2` (at a half).

## What the sizing round measured, at `c8381168`

One round on europa at powersave, the tmdb node running:

| | `grow` | `bounded` |
| --- | ---: | ---: |
| commits an index | 13,587 and 13,808 | 13,326 and 13,328 |
| most runs an index held | 21 and 22 | 21 and 21 |
| runs an index, mean over the load | 10.8 | 10.3 |
| an entry's rewrites | 5.86 | 5.34 |
| a covering page's index pages from the device | 1.44 (every page of 64 sensors) | 6.44 |

An index of `bounded` holds about 131,000 live keys, at about 157 entries a commit: about 835 commits' worth.

## What the model says at this shape

[`merge::plan`](code:shoal-core/src/server/tables/storage/fs/order_index/merge.rs::plan) over 13,500 commits of one size, every merge taken at once (my simulation, the one the plan quotes):

| | tiering | lazy, R = 4 | lazy, R = 2 |
| --- | --- | --- | --- |
| `grow`: most / mean / at rest / rewrites | 20 / 10.0 / 12 / 5.88 | 19 / 8.9 / 10 / 7.39 | 19 / 9.4 / 11 / 6.17 |
| `bounded` (835 commits' worth): the same | 20 / 10.0 / 12 / 5.30 | 13 / 6.9 / 9 / 6.94 | 16 / 8.3 / 7 / 5.48 |

The model's tiering rewrites are the sizing round's (5.88 against 5.86, 5.30 against 5.34). Its runs are a run or
two below the measured ones, since the node's merges land beside its commits.

## Predictions

1. **`bounded`, most runs an index held: `lazy` 13 to 16 against `tiered` 20 to 23, the ranges apart.** Criterion 3.
2. **`bounded`, runs an index on average over the load: `lazy` about 0.7 of `tiered`'s, apart; `lazy2` about 0.85,
   apart.**
3. **`bounded`, a covering page's index pages from the device: `lazy` 0.70 to 0.85 of `tiered`'s, apart.** Criterion
   4. A sensor's first page reads a page of each run, but the small runs' pages are found cached after the first few
   sensors, so the fall is in the large runs alone, less than the fall in runs.
4. **`bounded`, rewrites: `lazy` about 1.3 times `tiered`'s (6.9 against 5.3), `lazy2` within 1.05.** At this live
   set, R = 4 costs rewrites the model at 300 commits' worth did not.
5. **`grow`, rewrites: `lazy` 1.2 to 1.3 times `tiered`'s, within criterion 5's 1.35.** `lazy2` 1.03 to 1.1.
6. **`grow`, most runs: `lazy` no more than `tiered`'s, the ranges overlapping; runs on average 0.85 to 0.95 of
   `tiered`'s.**
7. **`grow`, a covering page's index pages from the device: within 10% of `tiered`, the ranges overlapping.**
8. **Writes a second on both shapes: `lazy` within 5% of `tiered`, the ranges overlapping.** The merges run on the
   shards' compactor queues and the load is held by its client, so the extra rewrites show in the process's cpu a
   write, up by a few percent, before they show in its rate.
9. **No run fails a write, and every covering page reads no partition.**
