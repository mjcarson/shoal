# O218's predictions

Written 2026-12-19, before any round of [`inproc.sh`](inproc.sh) but its quick passes, at the commit that adds this
file. [O218](../../../docs/src/appendix/optimizations.md#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds)'s
stall, a merge poll held by a huge-page fault that compacts the host's memory itself, was established by
[O215](../o215/README.md)'s trace. Here O192's harness runs `on` at 256 in flight at a node's allocator setting, a
process a side, three runs a process, its first run's heap cold: `huge` as deployed, `small` with mimalloc's arenas
never madvised for huge pages (`MIMALLOC_ALLOW_LARGE_OS_PAGES=0`), and `defer` as deployed with the host's THP
`defrag` at `defer`. The quick passes (one 8 s window a side) gave `huge` 30 merge polls past 1 ms with 213
compaction stalls in its window, and `small` and `defer` none, `defer` with 169 fallbacks to small pages.

**The A/B** (`NAME=ab`, four processes a side in `huge small defer defer small huge ...`, untraced):

1. **`huge` keeps the stall.** At least half of its processes' first runs have a merge poll past 10 ms of its own
   cpu, and every `huge` run with one has compaction stalls in its window (`vmstat_window.compact_stall` > 0).
2. **`small` has none of it.** No merge poll of any `small` run passes 5 ms of its own cpu; its process holds no
   huge page (`anon_huge_mib_end` 0), and its windows' huge-page faults (`thp_fault_alloc`, the host's whole) are
   under 50 each.
3. **`defer` has none of it either, and keeps most of its huge pages.** No merge poll of any `defer` run passes
   10 ms; its windows' compaction stalls are under 5 each, its fallbacks to small pages (`thp_fault_fallback`) more
   than none in most runs, and its process's huge pages at the window's end at least half of `huge`'s at the median.
4. **What is left of a merge's polls past 1 ms is O215's rest.** In first runs `huge`'s are at least three times
   `small`'s and `defer`'s at the median; in the runs after, at least one and a half times. `small`'s and
   `defer`'s are within a factor of two of each other.
5. **The foreground barely moves.** Inserts a second within 5% across the sides at the median, and `small`'s cpu an
   insert within 3% of `huge`'s; `huge`'s insert p99.9 in first runs above `small`'s and `defer`'s at the
   median.
6. **The host compacts for `huge`, and kcompactd for `defer`.** `huge`'s first runs' windows hold tens to hundreds
   of compaction stalls, fewer in the runs after; `defer`'s hold kcompactd's wakes (`compact_daemon_wake`) instead;
   the host's free 2 MiB blocks fall across `huge`'s and `defer`'s windows and not across `small`'s.

**The attribution** (`TRACE=1 ORDER="huge small defer" NAME=traced`, the kernel's stack sampled every 200 µs in each
poll open past 1 ms):

7. **`huge`'s long polls are inside compaction.** Every `huge` merge poll past 10 ms is named for huge-page faults,
   and most of its stack samples are under `try_to_compact_pages`. The leaves are mostly migration's copy and its
   scans (`isolate_migratepages_block`, `isolate_freepages_block`, `migrate_pages_batch` and the page copy under
   it), and a lock's spin (`native_queued_spin_lock_slowpath`) is under a fifth of compaction's samples.
8. **`defer`'s faults zero, never compact.** No `defer` stack sample is under `try_to_compact_pages`; what its
   huge-page faults hold is the 2 MiB page's zeroing (`clear_page_erms` or `kernel_init_pages`), under 1 ms each.
9. **`small`'s long polls are O215's rest.** None is named for huge-page faults: mimalloc's collection and the apply
   stretch's rehash (O238), as O215 found.

## Added before the filled rounds (2026-12-19)

The first A/B (`NAME=ab`) let the host's state drift: its first three processes began with 1,072 to 1,357 free 2 MiB
blocks and its last nine with about 4,000, after the first `defer` process's fallbacks had woken kswapd and
kcompactd. Only process 1, a `huge` one, compacted. So the A/B and the trace run again with `FILL_BLOCKS=800`: before
each process the host's page cache is filled from the Optane's build trees until its free 2 MiB blocks are no more than
800, as europa held them at this session's start. A quick pass so filled gave `huge` 335 merge polls past 1 ms with
1,398 compaction stalls and 86% of its long polls' stack samples in compaction, and `defer` and `small` none.
Predictions 1 to 9 are graded on the filled runs (`abfill`, `tracedfill`), and the unfilled ones are reported beside
them. One more:

10. **Filled, every `huge` process's first run stalls.** Each of the four has merge polls past 10 ms and compaction
    stalls in its window, and no `defer` or `small` run has either.
