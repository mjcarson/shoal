# O218: a shard's huge-page fault stalls, attributed with and without huge pages, and the host's `defrag` at `defer`

[O218](../../../docs/src/appendix/optimizations.md#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds) found merge
polls of tens of milliseconds on mimalloc's huge-page arenas, and [O215](../o215/README.md)'s trace named them
huge-page faults that compact the host's memory themselves. Its criterion asked for `/proc/vmstat`'s compaction and
huge-page fault counters around each run and a long poll's kernel stack, in the same harness at a purge delay of
100 ms, with and without huge pages. This record takes them, and measures the host's THP `defrag` at `defer`, which
keeps huge pages but never compacts inside a fault.

Everything ran on europa (Ryzen 9 7945HX, 44 GiB, kernel 7.0.0-48, THP `enabled` and `defrag` at `madvise`,
khugepaged's `defrag` 1 and `max_ptes_none` 511, 8 GiB of swap of which about 6 GiB in use) on 2026-12-19, in
process: `shoal/tests/merge_holds.rs`'s `what_a_merge_holds`, a cluster of one of four shards, `on` at 256 in flight,
new 1 KiB partitions, a 10 s warmup and a 30 s window, the client on cpus 12 to 15, mimalloc at a node's setting
(`MIMALLOC_GENERIC_COLLECT=1000000`, `MIMALLOC_PURGE_DELAY=100`, `MIMALLOC_PURGE_BUDGET=50`), the governor at
`performance`, `shoal-tmdb` and its timers held by [`inproc.sh`](inproc.sh). Each side is a process of three runs,
its first run's heap cold:

- `huge`, as deployed: mimalloc madvises its arenas `MADV_HUGEPAGE` (`allow_large_os_pages` 2), so under `defrag`
  at `madvise` a fault in them that finds no free 2 MiB block reclaims and compacts before it returns;
- `small`, `MIMALLOC_ALLOW_LARGE_OS_PAGES=0` ([O157](../../../docs/src/appendix/optimizations.md#o157-a-nodes-heap-on-transparent-huge-pages)'s lever): no arena madvised, so
  under THP `madvise` no huge page at all;
- `defer`, as deployed with the host's `/sys/kernel/mm/transparent_hugepage/defrag` at `defer` while the process
  runs, put back to `madvise` as it ends and on every way out: a fault takes a free huge page or falls back to small
  ones and wakes kswapd and kcompactd, and khugepaged collapses later. (`defer+madvise` is no such lever: under it a
  `MADV_HUGEPAGE` range compacts in the fault as under `madvise`.)

Every run's line carries, since this record, the host's `/proc/vmstat` compaction, huge-page fault, direct reclaim
and swap counters moved across its warmup and across its window, the host's free 2 MiB blocks (buddyinfo's order 9
and twice its order 10) at its start, its window's start and its end, the process's `AnonHugePages` and the host's
THP settings. The traced runs put [`o218-polls.bt`](../o218-polls.bt) on the shards' cpus: O215's tracer, with each
poll's start on its line and the kernel's stack sampled every 200 µs in each poll open past 1 ms.
[`report.py`](report.py) joins each poll past 1 ms of its own cpu to its trace line, names it as O215's
`trace-report.py` does, and joins it to its stacks. The predictions, [predictions.md](predictions.md), were committed
before any round (`179b27ab`), and an addendum before the filled rounds (`b1227899`).

## The criterion is met

The counters are in every run's line (`vmstat_warmup`, `vmstat_window`, `free_2mib_blocks`), the kernel's stacks in
every traced long poll, and the sides are with huge pages, without them, and with `defer`, at a purge delay of
100 ms. What holds the long polls is a huge-page fault's direct compaction, and it holds them only on a host with no
free 2 MiB block to give: [the filled A/B](abfill-report.md), [the filled trace](tracedfill-report.md), and the two
first runs, unfilled, beside them ([ab](ab-report.md), [traced](traced-report.md)).

## On a host whose cache is full

[abfill-report.md](abfill-report.md): `FILL_BLOCKS=800 NAME=abfill`, four processes a side in `huge small defer
defer small huge ...`, each begun on a host whose page cache was filled from the Optane's build trees until its free
2 MiB blocks were no more than 800, as europa held them at this session's start. Medians and ranges over each
process's first run, its heap cold, four a side:

| Figure | huge | small | defer |
| --- | ---: | ---: | ---: |
| merge polls past 1 ms | **643 [560, 955]** | 11.5 [10, 15] | 11.5 [7, 16] |
| merge polls past 10 ms | 50 [23, 91] | 0 [0, 0] | 0 [0, 0] |
| longest merge poll, ms | 55.9 [38.2, 73.0] | 3.38 [3.12, 3.57] | 1.69 [1.54, 3.09] |
| insert p99.9, ms | 27.1 [22.1, 35.2] | 11.0 [10.6, 11.5] | 11.5 [10.8, 12.2] |
| insert max, ms | 123 [89, 141] | 71 [63, 83] | 65 [61, 69] |
| inserts a second | 117,475 [100,169, 120,404] | 122,298 [118,622, 125,869] | 118,874 [109,108, 123,376] |
| cpu an insert, µs | 47.4 [46.4, 51.2] | 46.2 [45.2, 46.8] | 47.3 [45.7, 47.9] |
| compaction stalls in the window | 4,928 [3,698, 5,932] | 0 | 0 |
| of them failed | 4,358 [3,511, 5,487] | 0 | 0 |
| direct reclaim stalls in the window | 1,583 [1,258, 1,843] | 1 [0, 33] | 0 |
| huge-page faults / fallbacks in the window | 816 / 1,300 | 0 / 0 | 1,976 / 351 |
| the process's huge pages at the end, MiB | 1,365 [1,152, 2,126] | 0 | 2,387 [2,334, 2,454] |
| free 2 MiB blocks at the window's start | 24.5 [7, 26] | 737 [696, 781] | 82 [25, 644] |

Every row but inserts a second, cpu an insert and `defer`'s free blocks has `huge`'s range apart from both others'.
In the runs after, its heap warm, `huge` kept 52 [18, 744] merge polls past 1 ms against 10 [7, 14] and
10 [7, 13], the ranges apart, with 345 [66, 2,653] compaction stalls a window against none, and polls past 10 ms in
six of eight runs, the longest 116 ms; the foreground's figures no longer differed.

- **The stall buys little.** Nearly nine in ten of `huge`'s direct compactions failed, and its windows' faults fell
  back to small pages more often than they got a huge one (1,300 against 816 at the median), so the process held
  fewer huge pages than `defer`'s, which never compacted in a fault: kcompactd, woken by each fallback, made free
  blocks behind it, and `defer`'s faults took 1,976 huge pages a window and fell back 351 times.
- **`small` and `defer` hold what is left of O215's rest**: mimalloc's collection at its ceiling and the apply
  stretch's rehash ([O238](../../../docs/src/appendix/optimizations.md#o238-a-merges-map-of-a-jobs-partitions-grows-by-doubling-inside-one-item)), about ten polls past 1 ms a run, none past 3.6 ms.
- **The foreground pays only in its tail.** Inserts a second and cpu an insert are within 5% across the sides at the
  median, the ranges overlapping, so huge pages bought this harness's inserts no measurable cpu; `huge`'s first runs'
  insert p99.9 was 2.4 to 2.5 times the others'.

## What holds them: compaction inside a huge-page fault

[tracedfill-report.md](tracedfill-report.md): `FILL_BLOCKS=800 TRACE=1 ORDER="huge small defer" NAME=tracedfill`,
one process a side. Every merge poll past 1 ms kept whole was joined to its trace line (784 of 784), and those past
about 1.2 ms of wall had stack samples.

- **`huge`**: 520 of its first run's 526 polls past 1 ms and 187 of the 203 after were named for huge-page faults,
  95 to 96% of their cpu, 2.32 s of it compaction and 0.18 s direct reclaim. 63 of its 65 polls past 10 ms were named
  so; the other two were the apply stretch's rehash with 18.7 and 6.3 ms of huge-page faults inside it, its new table
  faulted in. Of the 10,425 stack samples in its long polls, past each one's first millisecond:

  | Doing | Share |
  | --- | ---: |
  | compaction (`try_to_compact_pages`, from `__alloc_pages_direct_compact` in `do_huge_pmd_anonymous_page`) | 89.5% |
  | direct reclaim | 4.6% |
  | the huge-page fault's own rest | 2.6% |
  | zeroing a page (`kernel_init_pages`) | 1.8% |
  | anything else, user space among it | 1.5% |

  Of compaction's samples, 68.6% were under `migrate_pages`, moving folios to free a block (the copy itself,
  `copy_mc_enhanced_fast_string` under `folio_mc_copy`, 16.9% of compaction's samples; finding free pages to move
  them to, `isolate_freepages_block`, 6.9%), 24.0% under `isolate_migratepages`, choosing
  what to move, and 4.8% resetting compaction's skip bits. What it moved was the host's page cache: of migration's
  samples that moved a folio, 1,292 moved a file's (`filemap_migrate_folio`) and 6 an anonymous one. Spin locks
  were 13.9% of compaction's samples, nearly all a lock released with interrupts back on
  (`_raw_spin_unlock_irqrestore` in `isolate_migratepages_block`, `folio_batch_move_lru` and
  `fast_isolate_freepages`, where a sample taken with them off lands); of every stack the huge process's trace
  sampled, 12 held `native_queued_spin_lock_slowpath`, 9 of them in direct reclaim and one in compaction.

  Its longest, 59.0 ms of cpu in a merge's load phase, held one huge-page fault of 58.8 ms, 58.2 ms of it compaction:

  ```text
  isolate_freepages_block ← isolate_freepages ← compaction_alloc_noprof ← compaction_alloc ← migrate_folio_unmap
    ← migrate_pages_batch ← migrate_pages ← compact_zone ← compact_zone_order ← try_to_compact_pages
    ← __alloc_pages_direct_compact ← __alloc_pages_slowpath.constprop.0 ← __alloc_frozen_pages_noprof ← alloc_pages_mpol
    ← vma_alloc_folio_noprof ← vma_alloc_anon_folio_pmd ← __do_huge_pmd_anonymous_page ← do_huge_pmd_anonymous_page
    ← __handle_mm_fault ← handle_mm_fault ← do_user_addr_fault ← exc_page_fault ← asm_exc_page_fault
  ```

  (29 of its 290 samples; the next, 28 and 20, were compaction's skip bits reset in `__reset_isolation_pfn` and a
  page-cache folio's copy in `filemap_migrate_folio`.)
- **`defer`**: no sample in compaction or reclaim. Its 27 polls past 1 ms were mimalloc's collection (15) and the
  apply stretch's rehash (12); none of the 1,902 huge-page faults of its first run made a poll past 1 ms.
- **`small`**: none in compaction either: 16 collections and 12 of the apply stretch's polls, its longest 5.4 ms.

The probes show in a few stacks, `kprobe_ftrace_handler` under `handle_mm_fault` (the tracer's own probe on the
fault, its symbol misnamed `inet_diag_init`), 8 of the huge process's 11,781 samples, and 2 of the 15 in small's longest poll.

## When the host has free huge pages, nothing stalls

[ab-report.md](ab-report.md) and [traced-report.md](traced-report.md), the same sides with no fill, each process begun
on the host as the one before it left it. Processes 1 to 3 began with 1,111 to 1,357 free 2 MiB blocks: `huge`'s first
run used them up in its warmup (104 at its window's start) and then held 208 merge polls past 1 ms, 70 past 10 ms and
the longest 105 ms, with 5,670 compaction stalls in its window, and its third run 167, 107 and 136 ms. `defer`'s
first run met the same host (62 blocks at its window's start), fell back 805 times, woke kcompactd 84 times and
stalled none, its longest 3.3 ms. From process 4 the host began each process with about 4,000 free blocks, and no
side compacted again: every `huge` run after that kept 8 to 14 polls past 1 ms and none past 2.3 ms, and the
traced pass compacted on no side.

Two things moved the host between processes, so an A/B of a host's memory needs each side begun on the same host:

- **A `defer` process leaves the host free huge pages.** Its fallbacks wake kswapd and kcompactd, which reclaim and
  compact behind it; the host went from about 1,100 to about 4,000 free blocks across the first `defer` process and
  stayed there.
- **A `small` process leaves it fragmented.** It frees 4 KiB pages scattered among the page cache's, so the process
  after a `small` one began with 366 to 874 free blocks, and after a `huge` or `defer` one, whose exit frees whole
  2 MiB pages, with 2,036 to 3,654 (the filled A/B's fills, before each read).

## What it means for a node

A deployed node meets this on any host whose page cache has taken its free memory, which every lab host's has (titan
and hyperion each held about 10.3 of its 14.1 GiB in cache on the evening of 2026-12-19, and one free 2 MiB block or
none in its Normal zone) and europa's has whenever it has run for a while: a
node's heap growing after its start, and every refault of what its purge returned, then compacts the host's page cache
inside a shard's poll, tens of milliseconds at a time, and mostly fails to get the huge page it compacted for. Huge
pages off (O157's lever) ends it and loses the huge pages, whose tails O157 measured on the lab; the host's `defrag`
at `defer` ends it and keeps them, more of them in this harness than `madvise` did. It is a host's setting, beside
every process the host runs, and its measure beside the cell's tails on the lab is
[O240](../../../docs/src/appendix/optimizations.md#o240-the-hosts-thp-defrag-at-defer-beside-the-cells-tails).

## The predictions

Graded on the filled runs, as the addendum says.

1. **Held.** Every `huge` first run had merge polls past 10 ms (23, 91, 72 and 28), and every `huge` run with one had
   compaction stalls in its window.
2. **Held.** `small`'s longest merge poll was 3.6 ms; its process held no huge page, and its windows no huge-page
   fault.
3. **Held but for its fallbacks.** No `defer` poll passed 3.1 ms and no window stalled; its huge pages at the end were
   1.75 times `huge`'s at the median, not half; but it fell back in 6 of its 12 runs, every first run and two after,
   half and not most.
4. **Held.** `huge`'s first runs' polls past 1 ms were 56 times `small`'s and `defer`'s, its runs after 5.2 times;
   `small`'s and `defer`'s were equal.
5. **Held.** Inserts a second 1.041 and 1.012 of `huge`'s in first runs, 1.003 and 1.004 after; `small`'s cpu an
   insert 0.973 and 0.999; `huge`'s first-run insert p99.9 27.1 ms against 11.0 and 11.5.
6. **Half held.** `huge`'s first runs' windows held thousands of compaction stalls (3,698 to 5,932), not tens to
   hundreds, and fewer after (345); `defer`'s held kcompactd's wakes in three of four first runs. But the free
   blocks fell across `small`'s windows (702 to 81, 781 to 289), its small pages taking them as its heap grew, and not
   across `huge`'s, which its warmup had already used up (7 to 26 at the window's start).
7. **Held, but for two polls.** 63 of `huge`'s 65 polls past 10 ms were named for huge-page faults, and the other two
   were the apply stretch's rehash, mostly huge-page faults inside it; 89.5% of the samples were in compaction, its
   leaves migration and isolation, spin locks 13.9%, and 12 samples of the whole trace in a lock's slow path.
8. **Held.** No `defer` sample was in compaction; no `defer` poll past 1 ms was held by a fault, the longest's four
   huge-page faults 8 µs together.
9. **Held.** `small`'s long polls were collections and the apply stretch.
10. **Held.** Every `huge` process's first run stalled (23 to 91 polls past 10 ms, 3,698 to 5,932 compaction stalls),
    and no `defer` or `small` run had either.

The unfilled A/B failed predictions 1 and 10's premise: only one of its four `huge` processes, the first, met a host
without free huge pages.

## Files

Here: [predictions.md](predictions.md), [inproc.sh](inproc.sh), [report.py](report.py),
[ab-report.md](ab-report.md), [traced-report.md](traced-report.md), [abfill-report.md](abfill-report.md),
[tracedfill-report.md](tracedfill-report.md), and beside them [`o218-polls.bt`](../o218-polls.bt). In
`../shoal-benchmarks/shoal-spike-scan/results/o218/inproc/`: each name's processes (`<n>-<side>.jsonl`, `.txt`,
`.env` and, traced, `.trace`), the quick passes, each build's log, the fill's file list, and `summary.txt`,
which names each binary and its sha256 (the binaries, 364 MB in `bin/`, are kept beside them uncommitted, as every
record's are).
