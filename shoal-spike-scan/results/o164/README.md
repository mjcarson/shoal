# O164's before and after (2026-11-29)

What a scan's page of one archived large partition holds its shard for, before and after
[O164](../../../docs/src/appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones)
packed a large partition's pieces in its index slot. Every log is in
`../shoal-benchmarks/shoal-spike-scan/results/o164/`, at the name below.

## How it ran

- **The timing:** `page_holds::what_a_large_partitions_page_holds_its_shard_for`, in release, in process on europa.
  - One shard, placed on cpu 8 by `PAGE_HOLD_EXCLUDE_CORES=0,1,2,3,4,5,6,7`.
  - The client under `taskset -c 9-14`, mimalloc at a purge delay of 100 ms.
  - Storage on the Optane's XFS (`/optane/o164`), emptied before every arm.
  - The governor at powersave, as the host was. The tmdb node and reef were running, as for item 375's runs.
- **The sides:**
  - **Before:** a worktree at `945c947d`, O164's start, given the after's `page_holds.rs` so both run one harness. Its
    node's memory is three times a 1 GiB partition, and it prints a partition's record count, which a build before
    O164 does not report.
  - **After:** `e6551e46`, O164 (`ad69fb3b`) with [Resolved #474](../../../docs/src/appendix/resolved/pieces-folded-in-one-pass.md).
  - Each side was built with `cargo test --release -p shoal --test page_holds --no-run` into a target directory of
    its own, one after the other.
- **The arms:** the record bound is 1 MiB. Rounds ran before, after, after, before.
  - 256 MiB through an admin walk's whole page and a client's scan (`PAGE_HOLD_PATHS=walk,client`).
  - 1 GiB through a client's scan alone, since a walk's whole page of it is past the budget the harness gives.
  - Each arm runs 3 s of resident gets alone, then 8 s of them beside back-to-back pages.

| Log | What ran |
| --- | --- |
| `before-256-r1.txt`, `before-256-r2.txt` | 256 MiB, both paths, before |
| `after-256-r1.txt`, `after-256-r2.txt` | The same, after |
| `before-1024-r1.txt`, `before-1024-r2.txt` | 1 GiB, a client's scan, before |
| `after-1024-r1.txt`, `after-1024-r2.txt` | The same, after |
| `first-run-ad69fb3b/` | The first run, with O164 alone as after. Its first after arm at 1 GiB never finished, and was stopped after forty minutes. `merge-fold-profile.txt` is `sudo perf record -t` of its shard's thread for 5 s, which found [item 474](../../../docs/src/appendix/resolved/pieces-folded-in-one-pass.md). |

## What it found

| 1 GiB, a client's scan | Before | After |
| --- | --- | --- |
| Records | 128 | 945 |
| A page's longest merge poll | 1,843 and 1,880 µs | 245 and 280 µs |
| Merge polls past 1 ms in 8 s | 127 and 127 | 0 and 0 |
| Gets past 1 ms beside the pages, in 8 s | 195 and 193 | 0 and 0 |
| Longest get beside the pages | 2,797 and 3,329 µs | 537 and 590 µs |
| Gets' p99 beside the pages | 33 and 33 µs | 55 and 52 µs |
| Pages in 8 s, and each page's own cpu on its shard | 129, 62.3 ms | 946, 8.6 ms |

| 256 MiB | Before | After |
| --- | --- | --- |
| Records | 128 | 337 |
| Longest merge poll, an admin walk | 260 and 252 µs | 201 and 151 µs |
| Longest merge poll, a client's scan | 319 and 286 µs | 142 and 145 µs |
| Gets past 1 ms beside a client's scan, in 8 s | 0 and 3 | 0 and 2 |

- **A record's verify and fold is the hold, and it follows the record.** At 1 GiB the before side's records were
  8 MiB of counted rows, and each page's merge held its shard about 1.8 ms on each, which put 194 resident gets a
  run past 1 ms. Within the 1 MiB bound none passed 300 µs, and no get passed 1 ms.
- **The scan's own cost did not move.** Pages in 8 s times a page's cpu is about 8 s on both sides, the shard busy
  the whole window: the same bytes verified and folded, in smaller holds.
- **The gets' p99 beside the pages rose, 33 to about 53 µs.** That is seven times as many holds of 100 to 300 µs in
  place of 128 of 1.8 ms: more gets wait behind a short hold, and none behind a long one.
- **At 256 MiB the before side's records were 2 MiB**, and the longest merge poll about halved. Item 471's merge
  polls of about 200 µs a 1 MiB record are what is left on both paths.
- **The after side's 1 GiB arms built their partition in about 4.3 minutes, the before side's in 10.5.** That is
  item 474's fold in one pass, not O164: the before side folds its 128 pieces through a walk of the whole partition
  at each.
