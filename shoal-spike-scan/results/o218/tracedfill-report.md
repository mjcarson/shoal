# O218's tracedfill: a merge's long polls and the host's memory, a side at a time

`FILL_BLOCKS=800 TRACE=1 ORDER="huge small defer" NAME=tracedfill sh shoal-spike-scan/results/o218/inproc.sh` at `b1227899`, traced, each process begun on a host whose cache was filled to 800 free 2 MiB blocks, read by `python3 -I shoal-spike-scan/results/o218/report.py <inproc> tracedfill`. The data is `../shoal-benchmarks/shoal-spike-scan/results/o218/inproc/tracedfill/`.

3 processes, 9 runs, from `inproc/tracedfill/`.

## Every run

| Process | Side | Run | Merge polls past 1 ms | Past 10 ms | Longest, ms | Inserts a second | p99.9, ms | Max, ms | Compaction stalls | Fails | kcompactd wakes | THP faults | Fallbacks | Reclaim stalls | Swap out | Free 2 MiB blocks | Huge pages, MiB | defrag |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | --- |
| 1 | huge | 1 | 526 | 40 | 59.0 | 83,865 | 41.25 | 88.9 | 3622 | 3392 | 0 | 686 | 950 | 1206 | 0 | 380, 20, 18 | 1150 | madvise |
| 1 | huge | 2 | 171 | 24 | 40.3 | 107,496 | 20.93 | 129.7 | 1840 | 1715 | 0 | 174 | 554 | 577 | 20088 | 26, 19, 18 | 712 | madvise |
| 1 | huge | 3 | 32 | 1 | 24.2 | 97,684 | 13.59 | 102.0 | 208 | 202 | 0 | 121 | 62 | 70 | 0 | 83, 28, 19 | 560 | madvise |
| 2 | small | 1 | 10 | 0 | 4.8 | 108,297 | 11.56 | 85.4 | 0 | 0 | 1 | 0 | 0 | 0 | 2620 | 715, 715, 75 | 0 | madvise |
| 2 | small | 2 | 9 | 0 | 5.4 | 99,927 | 13.14 | 63.5 | 0 | 0 | 0 | 0 | 0 | 0 | 6658 | 78, 78, 78 | 0 | madvise |
| 2 | small | 3 | 9 | 0 | 4.0 | 109,306 | 11.47 | 75.7 | 0 | 0 | 2 | 0 | 0 | 0 | 3143 | 78, 78, 79 | 0 | madvise |
| 3 | defer | 1 | 8 | 0 | 4.6 | 97,675 | 13.98 | 56.0 | 0 | 0 | 28 | 1807 | 96 | 0 | 828 | 224, 32, 77 | 1876 | defer |
| 3 | defer | 2 | 10 | 0 | 1.9 | 108,529 | 11.27 | 45.0 | 0 | 0 | 2 | 422 | 4 | 0 | 0 | 94, 89, 70 | 1476 | defer |
| 3 | defer | 3 | 9 | 0 | 1.7 | 111,186 | 11.50 | 67.6 | 0 | 0 | 0 | 212 | 0 | 0 | 0 | 198, 162, 88 | 996 | defer |

## Each process's first run, its heap cold

Medians and ranges over 1 huge, 1 small, 1 defer runs; each side against huge, and whether the ranges are apart.

| Figure | huge | small | defer | small / huge | defer / huge |
| --- | ---: | ---: | ---: | ---: | ---: |
| merge polls past 1 ms | 526 [526, 526] | 10 [10, 10] | 8 [8, 8] | 0.019, apart | 0.015, apart |
| merge polls past 10 ms | 40 [40, 40] | 0 [0, 0] | 0 [0, 0] | 0.000, apart | 0.000, apart |
| longest merge poll, ms | 59.03 [59.03, 59.03] | 4.848 [4.848, 4.848] | 4.618 [4.618, 4.618] | 0.082, apart | 0.078, apart |
| inserts a second | 83,865 [83,865, 83,865] | 108,297 [108,297, 108,297] | 97,675 [97,675, 97,675] | 1.291, apart | 1.165, apart |
| insert p99, ms | 10.63 [10.63, 10.63] | 7.836 [7.836, 7.836] | 8.951 [8.951, 8.951] | 0.737, apart | 0.842, apart |
| insert p99.9, ms | 41.25 [41.25, 41.25] | 11.56 [11.56, 11.56] | 13.98 [13.98, 13.98] | 0.280, apart | 0.339, apart |
| insert max, ms | 88.89 [88.89, 88.89] | 85.41 [85.41, 85.41] | 55.98 [55.98, 55.98] | 0.961, apart | 0.630, apart |
| cpu an insert, µs | 60.76 [60.76, 60.76] | 52.64 [52.64, 52.64] | 57.22 [57.22, 57.22] | 0.866, apart | 0.942, apart |
| huge pages at the end, MiB | 1,150 [1,150, 1,150] | 0 [0, 0] | 1,876 [1,876, 1,876] | 0.000, apart | 1.631, apart |
| resident at the end, MiB | 4,884 [4,884, 4,884] | 6,062 [6,062, 6,062] | 5,756 [5,756, 5,756] | 1.241, apart | 1.178, apart |
| free 2 MiB blocks at the window's start | 20 [20, 20] | 715 [715, 715] | 32 [32, 32] | 35.750, apart | 1.600, apart |
| free 2 MiB blocks at its end | 18 [18, 18] | 75 [75, 75] | 77 [77, 77] | 4.167, apart | 4.278, apart |
| window's compact_stall | 3,622 [3,622, 3,622] | 0 [0, 0] | 0 [0, 0] | 0.000, apart | 0.000, apart |
| window's compact_fail | 3,392 [3,392, 3,392] | 0 [0, 0] | 0 [0, 0] | 0.000, apart | 0.000, apart |
| window's compact_daemon_wake | 0 [0, 0] | 1 [1, 1] | 28 [28, 28] | -, apart | -, apart |
| window's thp_fault_alloc | 686 [686, 686] | 0 [0, 0] | 1,807 [1,807, 1,807] | 0.000, apart | 2.634, apart |
| window's thp_fault_fallback | 950 [950, 950] | 0 [0, 0] | 96 [96, 96] | 0.000, apart | 0.101, apart |
| window's pswpout | 0 [0, 0] | 2,620 [2,620, 2,620] | 828 [828, 828] | -, apart | -, apart |
| window's direct reclaim stalls | 1,206 [1,206, 1,206] | 0 [0, 0] | 0 [0, 0] | 0.000, apart | 0.000, apart |

## The runs after it

Medians and ranges over 2 huge, 2 small, 2 defer runs; each side against huge, and whether the ranges are apart.

| Figure | huge | small | defer | small / huge | defer / huge |
| --- | ---: | ---: | ---: | ---: | ---: |
| merge polls past 1 ms | 101.5 [32, 171] | 9 [9, 9] | 9.5 [9, 10] | 0.089, apart | 0.094, apart |
| merge polls past 10 ms | 12.5 [1, 24] | 0 [0, 0] | 0 [0, 0] | 0.000, apart | 0.000, apart |
| longest merge poll, ms | 32.28 [24.23, 40.33] | 4.695 [4.002, 5.389] | 1.769 [1.666, 1.871] | 0.145, apart | 0.055, apart |
| inserts a second | 102,590 [97,684, 107,496] | 104,617 [99,927, 109,306] | 109,858 [108,529, 111,186] | 1.020, no | 1.071, apart |
| insert p99, ms | 8.608 [8.088, 9.129] | 8.172 [7.559, 8.784] | 7.46 [7.408, 7.512] | 0.949, no | 0.867, apart |
| insert p99.9, ms | 17.26 [13.59, 20.93] | 12.3 [11.47, 13.14] | 11.38 [11.27, 11.5] | 0.713, apart | 0.659, apart |
| insert max, ms | 115.8 [102, 129.7] | 69.59 [63.47, 75.71] | 56.3 [44.96, 67.64] | 0.601, apart | 0.486, apart |
| cpu an insert, µs | 54.98 [53.24, 56.72] | 54.07 [52.24, 55.89] | 52.62 [52.07, 53.16] | 0.983, no | 0.957, apart |
| huge pages at the end, MiB | 636 [560, 712] | 0 [0, 0] | 1,236 [996, 1,476] | 0.000, apart | 1.943, apart |
| resident at the end, MiB | 6,317 [6,314, 6,320] | 6,324 [6,165, 6,482] | 6,670 [6,624, 6,716] | 1.001, no | 1.056, apart |
| free 2 MiB blocks at the window's start | 23.5 [19, 28] | 78 [78, 78] | 125.5 [89, 162] | 3.319, apart | 5.340, apart |
| free 2 MiB blocks at its end | 18.5 [18, 19] | 78.5 [78, 79] | 79 [70, 88] | 4.243, apart | 4.270, apart |
| window's compact_stall | 1,024 [208, 1,840] | 0 [0, 0] | 0 [0, 0] | 0.000, apart | 0.000, apart |
| window's compact_fail | 958.5 [202, 1,715] | 0 [0, 0] | 0 [0, 0] | 0.000, apart | 0.000, apart |
| window's compact_daemon_wake | 0 [0, 0] | 1 [0, 2] | 1 [0, 2] | -, no | -, no |
| window's thp_fault_alloc | 147.5 [121, 174] | 0 [0, 0] | 317 [212, 422] | 0.000, apart | 2.149, apart |
| window's thp_fault_fallback | 308 [62, 554] | 0 [0, 0] | 2 [0, 4] | 0.000, apart | 0.006, apart |
| window's pswpout | 10,044 [0, 20,088] | 4,900 [3,143, 6,658] | 0 [0, 0] | 0.488, no | 0.000, no |
| window's direct reclaim stalls | 323.5 [70, 577] | 0 [0, 0] | 0 [0, 0] | 0.000, apart | 0.000, apart |

## The traced runs

| Process | Side | Run | Merge polls past 1 ms | Kept whole, a merge's | Joined | With stacks | Huge-page faults | Compactions | Reclaims | Collections |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | huge | 1 | 526 | 526 | 526 | 475 | 1627 | 3588 | 1190 | 49 |
| 1 | huge | 2 | 171 | 171 | 171 | 151 | 724 | 1825 | 572 | 61 |
| 1 | huge | 3 | 32 | 32 | 32 | 26 | 182 | 208 | 70 | 57 |
| 2 | small | 1 | 10 | 10 | 10 | 9 | 0 | 0 | 0 | 62 |
| 2 | small | 2 | 9 | 9 | 9 | 8 | 0 | 0 | 0 | 60 |
| 2 | small | 3 | 9 | 9 | 9 | 7 | 0 | 0 | 0 | 61 |
| 3 | defer | 1 | 8 | 8 | 8 | 7 | 1902 | 0 | 0 | 60 |
| 3 | defer | 2 | 10 | 10 | 10 | 10 | 352 | 0 | 0 | 63 |
| 3 | defer | 3 | 9 | 9 | 9 | 6 | 158 | 0 | 0 | 64 |

## huge: what held its merge polls past 1 ms

| Runs | Cause | Polls | Longest cpu, µs | Its share of their cpu | Compaction, µs | Reclaim, µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| first | huge-page faults | 520 | 59,029 | 96% | 1,669,805 | 116,005 |
| first | own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905 | 4 | 23,200 | 17% | 20,632 | 6,539 |
| first | collection | 2 | 1,085 | 86% | 0 | 0 |
| after | huge-page faults | 187 | 40,331 | 95% | 648,821 | 64,633 |
| after | collection | 8 | 1,448 | 88% | 0 | 0 |
| after | own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905 | 8 | 7,580 | 38% | 7,246 | 3,211 |

Its long merge polls' 10,425 stack samples, past each poll's first millisecond, by what they were doing:

| Doing | Samples | Share |
| --- | ---: | ---: |
| compaction | 9,334 | 89.5% |
| direct reclaim | 482 | 4.6% |
| a huge-page fault, the rest | 266 | 2.6% |
| zeroing a page | 186 | 1.8% |
| another fault | 72 | 0.7% |
| user space | 65 | 0.6% |
| other kernel | 20 | 0.2% |

Of them, compaction's 9,334 by the step compaction was in, and by their leaf:

| Step | Samples | Share | | Leaf | Samples | Share |
| --- | ---: | ---: | --- | --- | ---: | ---: |
| migrate_pages | 6,405 | 68.6% | | copy_mc_enhanced_fast_string | 1,575 | 16.9% |
| isolate_migratepages | 2,237 | 24.0% | | kernel_init_pages | 805 | 8.6% |
| __reset_isolation_suitable | 444 | 4.8% | | isolate_freepages_block | 646 | 6.9% |
| lru_add_drain_cpu_zone | 183 | 2.0% | | __pageblock_pfn_to_page | 575 | 6.2% |
| get_pfnblock_bit | 14 | 0.1% | | _raw_spin_unlock_irqrestore in isolate_migratepages_block | 413 | 4.4% |
| __pageblock_pfn_to_page | 14 | 0.1% | | __reset_isolation_pfn | 370 | 4.0% |
| putback_movable_pages | 12 | 0.1% | | _raw_spin_unlock_irqrestore in folio_batch_move_lru | 369 | 4.0% |
| __compact_finished | 7 | 0.1% | | isolate_migratepages | 330 | 3.5% |
| compact_zone | 6 | 0.1% | | isolate_migratepages_block | 288 | 3.1% |
| release_free_list | 5 | 0.1% | | pfn_to_online_page | 251 | 2.7% |
| __reset_isolation_pfn | 2 | 0.0% | | get_pfnblock_bit | 248 | 2.7% |
| pageblock_skip_persistent | 2 | 0.0% | | __nr_to_section | 231 | 2.5% |

Of migration's samples, by what it moved: migration's own (isolating, unmapping, finding free pages) 5,107, the page cache's folios 1,292, anonymous folios 6.

Zeroing's samples by their leaf: kernel_init_pages 186.

Its longest merge poll: process 1, run 1, 59.0 ms of cpu in load, held by huge-page faults: 1 huge-page faults of 58,812 µs, 58,165 µs of compaction and 441 µs of reclaim. Its 290 samples' commonest stacks, leaf first:

- 29 samples: isolate_freepages_block ← isolate_freepages ← compaction_alloc_noprof ← compaction_alloc ← migrate_folio_unmap ← migrate_pages_batch ← migrate_pages ← compact_zone ← compact_zone_order ← try_to_compact_pages ← __alloc_pages_direct_compact ← __alloc_pages_slowpath.constprop.0 ← __alloc_frozen_pages_noprof ← alloc_pages_mpol ← vma_alloc_folio_noprof ← vma_alloc_anon_folio_pmd ← __do_huge_pmd_anonymous_page ← do_huge_pmd_anonymous_page ← __handle_mm_fault ← handle_mm_fault ← do_user_addr_fault ← exc_page_fault ← asm_exc_page_fault
- 28 samples: __reset_isolation_pfn ← __reset_isolation_suitable ← compact_zone ← compact_zone_order ← try_to_compact_pages ← __alloc_pages_direct_compact ← __alloc_pages_slowpath.constprop.0 ← __alloc_frozen_pages_noprof ← alloc_pages_mpol ← vma_alloc_folio_noprof ← vma_alloc_anon_folio_pmd ← __do_huge_pmd_anonymous_page ← do_huge_pmd_anonymous_page ← __handle_mm_fault ← handle_mm_fault ← do_user_addr_fault ← exc_page_fault ← asm_exc_page_fault
- 20 samples: copy_mc_enhanced_fast_string ← folio_mc_copy ← __migrate_folio.isra.0 ← filemap_migrate_folio ← move_to_new_folio ← migrate_folio_move ← migrate_pages_batch ← migrate_pages_sync ← migrate_pages ← compact_zone ← compact_zone_order ← try_to_compact_pages ← __alloc_pages_direct_compact ← __alloc_pages_slowpath.constprop.0 ← __alloc_frozen_pages_noprof ← alloc_pages_mpol ← vma_alloc_folio_noprof ← vma_alloc_anon_folio_pmd ← __do_huge_pmd_anonymous_page ← do_huge_pmd_anonymous_page ← __handle_mm_fault ← handle_mm_fault ← do_user_addr_fault ← exc_page_fault ← asm_exc_page_fault

## small: what held its merge polls past 1 ms

| Runs | Cause | Polls | Longest cpu, µs | Its share of their cpu | Compaction, µs | Reclaim, µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| first | collection | 6 | 1,469 | 87% | 0 | 0 |
| first | own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905 | 4 | 4,847 | 52% | 0 | 0 |
| after | collection | 10 | 1,418 | 88% | 0 | 0 |
| after | own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905 | 8 | 5,388 | 65% | 0 | 0 |

Its long merge polls' 128 stack samples, past each poll's first millisecond, by what they were doing:

| Doing | Samples | Share |
| --- | ---: | ---: |
| user space | 66 | 51.6% |
| another fault | 36 | 28.1% |
| other kernel | 16 | 12.5% |
| zeroing a page | 10 | 7.8% |

Zeroing's samples by their leaf: kernel_init_pages 10.

Its longest merge poll: process 2, run 2, 5.4 ms of cpu in apply, held by own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905: 0 huge-page faults of 0 µs, 0 µs of compaction and 0 µs of reclaim. Its 15 samples' commonest stacks, leaf first:

- 8 samples: user space
- 2 samples: get_kprobe ← kprobe_ftrace_handler ← inet_diag_init ← handle_mm_fault ← exc_page_fault ← asm_exc_page_fault
- 2 samples: kernel_init_pages ← post_alloc_hook ← get_page_from_freelist ← __alloc_frozen_pages_noprof ← alloc_pages_mpol ← vma_alloc_folio_noprof ← alloc_anon_folio ← do_anonymous_page ← handle_pte_fault ← __handle_mm_fault ← handle_mm_fault ← do_user_addr_fault ← exc_page_fault ← asm_exc_page_fault

## defer: what held its merge polls past 1 ms

| Runs | Cause | Polls | Longest cpu, µs | Its share of their cpu | Compaction, µs | Reclaim, µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| first | own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905 | 4 | 4,617 | 52% | 0 | 0 |
| first | collection | 4 | 1,358 | 87% | 0 | 0 |
| after | collection | 11 | 1,434 | 90% | 0 | 0 |
| after | own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905 | 8 | 1,871 | 87% | 0 | 0 |

Its long merge polls' 72 stack samples, past each poll's first millisecond, by what they were doing:

| Doing | Samples | Share |
| --- | ---: | ---: |
| user space | 42 | 58.3% |
| another fault | 17 | 23.6% |
| other kernel | 10 | 13.9% |
| zeroing a page | 3 | 4.2% |

Zeroing's samples by their leaf: kernel_init_pages 3.

Its longest merge poll: process 3, run 1, 4.6 ms of cpu in apply, held by own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905: 4 huge-page faults of 8 µs, 0 µs of compaction and 0 µs of reclaim. Its 14 samples' commonest stacks, leaf first:

- 2 samples: lruvec_stat_mod_folio ← __folio_mod_stat ← folio_add_new_anon_rmap ← do_anonymous_page ← handle_pte_fault ← __handle_mm_fault ← handle_mm_fault ← do_user_addr_fault ← exc_page_fault ← asm_exc_page_fault
- 2 samples: kernel_init_pages ← post_alloc_hook ← get_page_from_freelist ← __alloc_frozen_pages_noprof ← alloc_pages_mpol ← vma_alloc_folio_noprof ← alloc_anon_folio ← do_anonymous_page ← handle_pte_fault ← __handle_mm_fault ← handle_mm_fault ← do_user_addr_fault ← exc_page_fault ← asm_exc_page_fault
- 2 samples: _raw_spin_unlock_irqrestore ← folio_batch_move_lru ← __folio_batch_add_and_move ← folio_add_lru ← folio_add_lru_vma ← do_anonymous_page ← handle_pte_fault ← __handle_mm_fault ← handle_mm_fault ← do_user_addr_fault ← exc_page_fault ← asm_exc_page_fault