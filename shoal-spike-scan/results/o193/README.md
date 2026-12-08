# O193: an order index's oldest run takes in the stretch above it

## What was measured

[O193](../../../docs/src/appendix/optimizations.md#o193-an-order-indexs-runs-grow-as-the-log-of-its-commits) is
F162's finding that an order index's runs grow with the log of its commits. Tiering counts merges, not entries, so
an index gains a level each time its commits grow fourfold, even once its live entries stop growing, and holds about
three runs a level. Each run costs a covering ordered page an index page and a probe its filter's false positives.

Planned on 2026-12-08 with the user, who chose **lazy leveling with a size ratio of 4** over leveling above level 2
and over a log behind the delta (the model's figures for each are on
[F162's page](../../../docs/src/features/order-index-storage.md#alternatives-rejected)). Built in this order:

1. **O193's acceptance** put on its reef node before any code.
2. **Item 484 and the harness, side A** (`c8381168`).
   - Reading the index for the harness found its page-read figures never counted
     ([Resolved #484](../../../docs/src/appendix/resolved/order-index-page-reads-counted.md)).
   - [`what_an_index_of_many_commits_costs`](code:shoal/tests/order_runs.rs::what_an_index_of_many_commits_costs)
     in `shoal/tests/order_runs.rs` is a standalone node of two shards whose intent logs rotate at 16 KiB. Four
     million writes to a declared table commit each shard's index about 13,500 times.
   - Two sizing rounds set the log and the load: a million writes at 64 KiB made 830 commits an index, too few for
     the rules to part.
3. **[The predictions](predictions.md)**, written before any run of the lazy rule.
4. **The rule** (`7d6a2cd3`), [`merge::plan`](code:shoal-core/src/server/tables/storage/fs/order_index/merge.rs::plan)
   with a ratio. [`faults::hold_lazy_merges`](code:shoal-core/src/server/faults.rs::hold_lazy_merges) holds every
   index to tiering, and [`faults::set_absorb_ratio`](code:shoal-core/src/server/faults.rs::set_absorb_ratio) sets
   another share, so `tiered`, `lazy` and `lazy2` (a half) run in one binary.
5. **In process on europa**, four rounds of both shapes, each side in turn (`inproc.sh`), read by `inproc-report.py`
   into [inproc-report.md](inproc-report.md).

The raw runs are in `../shoal-benchmarks/shoal-spike-scan/results/o193/`: `inproc/` (the A/B) and `sizing/` (side
A's two rounds).

## How it was run

`inproc.sh`, 2026-12-08 06:48 to 07:23, the binary built at `7d6a2cd3` (sha256 `8d91e33e786ef71e`):

- **The node.** A standalone node of two shards kept off physical cores 12 to 15, the client on cpus 12 to 14,
  glibc's allocator. Storage on the Optane's XFS, a fresh directory each run.
- **The host.** Europa's tmdb node and maintenance timers were stopped and the governor set to `performance`, all
  put back after. `reef.service` was untouched.
- **Each run:**
  1. Load one shape, eight bundles of 256 writes in flight.
  2. Sample every index's runs each quarter second while it loads.
  3. Wait for the index to come to rest, then restart the node so its page cache is cold.
  4. Read the first covering ordered page of 256 sensors, one in flight.
- **`grow`** writes every sensor's next day in turn, 4,096 sensors × 1,024 days: every write a new entry, as X21's
  readings are.
- **`bounded`** writes random days of 4,096 sensors × 64 days, one write in eight a delete. An index's live entries
  stop growing at about 131,000, about 850 of its commits' worth, and its removals pile up.
- **The sides.** `tiered` holds the rule as it was before O193. `lazy` is the tree: a stretch of four right above the
  oldest run is taken into it once it holds a quarter of the oldest's entries. `lazy2` takes it in at a half.

## What it measured

Medians [ranges] over four rounds, each side against `tiered`, and whether the ranges are disjoint. Every run wrote
every write and no covering page read a partition.

### `bounded`

| Figure | `tiered` | `lazy` | `lazy2` | `lazy` / `tiered` | `lazy2` / `tiered` |
| --- | ---: | ---: | ---: | ---: | ---: |
| most runs an index held | 21 [21, 21] | **15** [15, 15] | 17 [17, 17] | 0.714, apart | 0.810, apart |
| runs an index, mean over the load | 10.59 [10.40, 10.64] | **8.02** [7.90, 8.21] | 9.27 [9.22, 9.56] | 0.758, apart | 0.876, apart |
| a covering page's index pages from the device | 6.72 [5.61, 10.21] | **2.58** [2.33, 3.41] | 3.74 [3.65, 4.07] | 0.385, apart | 0.557, apart |
| covering pages a second, one in flight | 654 [345, 818] | **4,729** [2,144, 5,784] | 1,762 [1,441, 1,829] | 7.23, apart | 2.69, apart |
| rewrites an entry | 5.32 [5.26, 5.34] | 6.65 [6.62, 6.67] | 5.42 [5.42, 5.42] | 1.250, apart | 1.018, apart |
| writes a second | 90,491 [88,623, 94,135] | 91,414 [87,401, 94,202] | 91,862 [87,489, 94,970] | 1.010, overlap | 1.015, overlap |
| the process's cpu a write, µs | 25.82 [25.24, 26.15] | 25.72 [25.21, 26.36] | 25.60 [25.10, 26.31] | 0.996, overlap | 0.992, overlap |

### `grow`

| Figure | `tiered` | `lazy` | `lazy2` | `lazy` / `tiered` | `lazy2` / `tiered` |
| --- | ---: | ---: | ---: | ---: | ---: |
| most runs an index held | 21.5 [21, 22] | 20.5 [20, 21] | 20.5 [20, 21] | 0.953, overlap | 0.953, overlap |
| runs an index, mean over the load | 10.85 [10.53, 10.95] | 10.11 [9.96, 10.31] | 10.53 [10.48, 10.78] | 0.931, apart | 0.970, overlap |
| a covering page's index pages from the device | 6.96 [6.82, 7.20] | 5.68 [5.61, 5.93] | 6.85 [6.22, 9.56] | 0.817, apart | 0.985, overlap |
| covering pages a second, one in flight | 587 [555, 625] | 788 [749, 822] | 598 [363, 711] | 1.343, apart | 1.018, overlap |
| rewrites an entry | 5.87 [5.86, 5.87] | 6.93 [6.93, 6.93] | 6.34 [6.16, 6.34] | 1.182, apart | 1.080, apart |
| writes a second | 54,626 [40,860, 56,597] | 56,810 [55,421, 59,167] | 51,087 [47,781, 60,452] | 1.040, overlap | 0.935, overlap |
| the process's cpu a write, µs | 34.39 [33.88, 40.90] | 33.81 [33.18, 34.24] | 35.13 [33.02, 35.96] | 0.983, overlap | 1.022, overlap |

Every index made the same commits on each side, 13,316 to 13,320 on `bounded` and 13,597 to 13,645 on `grow`, and
about as many merges. The runs at rest and after the restart, which step with the commits' count, overlap on every
side.

## What it says

- **Where an index's live entries stop growing, its runs stop growing.** `bounded` held at most 15 runs where tiering
  held 21, and 8.0 on average where tiering held 10.6.
- **A covering page's index reads fall more than its runs do.** A sensor's first page found the small runs' pages
  cached after the first few sensors, so its device reads are the large runs'. Tiering keeps three of each large
  level; the lazy rule folds them into the oldest. So `bounded`'s covering page read 2.6 index pages from the device
  where tiering's read 6.7, and answered seven times as many pages a second, each paced by its device.
- **It costs rewrites, which this load did not feel.** An entry was rewritten 1.25 times as often on `bounded` and
  1.18 on `grow`. The writes a second and the process's cpu a write were the same on every side: a merge runs on its
  shard's compactor queue, and the process's cpu a write is mostly the client's and the write's own. A saturated
  shard's inserts, X21's rule 1, would feel it first, and were not measured here.
- **A half of the oldest is the cheaper trade on rewrites, and the smaller gain.** `lazy2` rewrote within 2% of
  tiering on `bounded` and 8% on `grow`, for 17 runs at the most and 3.7 device pages a covering page. R = 4 was
  kept, as chosen: its reads fall twice as far for a cost this load did not show.
- **While an index's entries keep growing it helps less, but it helps.** `grow` held about a run fewer and read 18%
  fewer index pages a covering page, at 18% more rewrites.

## The predictions judged

| | Prediction | Measured | Judged |
| --- | --- | --- | --- |
| 1 | `bounded`, most runs: `lazy` 13 to 16 against 20 to 23, apart | 15 against 21, apart | **held** |
| 2 | `bounded`, mean runs: `lazy` about 0.7, `lazy2` about 0.85, apart | 0.758 and 0.876, apart | **held** |
| 3 | `bounded`, index pages from the device: `lazy` 0.70 to 0.85, apart | 0.385, apart | **missed**, by more: the large runs fall more than the runs |
| 4 | `bounded`, rewrites: `lazy` about 1.3, `lazy2` within 1.05 | 1.250 and 1.018 | **held** |
| 5 | `grow`, rewrites: `lazy` 1.2 to 1.3, `lazy2` 1.03 to 1.1 | 1.182 and 1.080 | **held in part**: `lazy` just under its range, within criterion 5's 1.35 |
| 6 | `grow`, most runs no more, overlapping; mean 0.85 to 0.95 | 20.5 against 21.5, overlapping; 0.931 | **held** |
| 7 | `grow`, index pages from the device within 10%, overlapping | 0.817, apart | **missed**, by more |
| 8 | writes a second within 5%, overlapping; cpu a write up a few percent | 1.010 and 1.040, overlapping; cpu 0.996 and 0.983 | **held in part**: no cpu cost showed |
| 9 | no write fails, no covering page reads a partition | none, none | **held** |

Five held, two held in part and two missed, both by doing better than predicted.

## Limits

- **In process, on one host.** A Zen1 host's merges cost two to three times europa's an entry (F162's timing), so
  the rewrites' cost is likelier to show there. No lab cluster was run: a merge is background work on its shard, not
  on a node's query path, as for O191 and O192.
- **Small commits.** At 16 KiB logs a commit held about 154 entries, where X21's held 35,000. The runs follow the
  commits' count, so the rule's shape is the same; but each merge here is small, and the cost of a merge into a large
  oldest run on a shard under load is not what this measured.
- **The client's cpu is in the cpu a write.** The process's cpu is counted whole, so the merges' share of it is
  small; a shard's own cpu, as O192 timed it, was not.
- **A covering page's first page only**, cold after a restart. A sensor's later pages find most of their index pages
  cached.
