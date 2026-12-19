# O218's traced: a merge's long polls and the host's memory, a side at a time

`TRACE=1 ORDER="huge small defer" NAME=traced sh shoal-spike-scan/results/o218/inproc.sh` at `179b27ab`, traced, each process begun on the host as the one before it left it, read by `python3 -I shoal-spike-scan/results/o218/report.py <inproc> traced`. The data is `../shoal-benchmarks/shoal-spike-scan/results/o218/inproc/traced/`.

3 processes, 9 runs, from `inproc/traced/`.

## Every run

| Process | Side | Run | Merge polls past 1 ms | Past 10 ms | Longest, ms | Inserts a second | p99.9, ms | Max, ms | Compaction stalls | Fails | kcompactd wakes | THP faults | Fallbacks | Reclaim stalls | Swap out | Free 2 MiB blocks | Huge pages, MiB | defrag |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | ---: | --- |
| 1 | huge | 1 | 12 | 0 | 1.8 | 102,704 | 12.27 | 61.1 | 0 | 0 | 0 | 2003 | 0 | 0 | 0 | 3517, 2451, 491 | 2196 | madvise |
| 1 | huge | 2 | 9 | 0 | 2.1 | 108,115 | 12.14 | 68.7 | 0 | 0 | 0 | 290 | 0 | 0 | 0 | 473, 405, 281 | 1438 | madvise |
| 1 | huge | 3 | 9 | 0 | 1.8 | 108,736 | 12.10 | 56.6 | 0 | 0 | 0 | 185 | 0 | 0 | 0 | 245, 220, 190 | 978 | madvise |
| 2 | small | 1 | 10 | 0 | 5.0 | 95,461 | 13.43 | 82.6 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 3527, 3527, 3527 | 0 | madvise |
| 2 | small | 2 | 9 | 0 | 2.8 | 105,082 | 12.17 | 50.1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 3531, 3531, 3531 | 0 | madvise |
| 2 | small | 3 | 8 | 0 | 4.2 | 104,689 | 12.04 | 66.1 | 0 | 0 | 0 | 0 | 0 | 0 | 0 | 3531, 3531, 3531 | 0 | madvise |
| 3 | defer | 1 | 9 | 0 | 1.5 | 96,019 | 12.37 | 44.4 | 0 | 0 | 0 | 1899 | 0 | 0 | 1080 | 3494, 2472, 618 | 2190 | defer |
| 3 | defer | 2 | 7 | 0 | 2.9 | 109,818 | 11.96 | 62.6 | 0 | 0 | 0 | 448 | 0 | 0 | 0 | 604, 549, 235 | 1434 | defer |
| 3 | defer | 3 | 8 | 0 | 2.7 | 109,466 | 11.58 | 57.6 | 0 | 0 | 0 | 224 | 0 | 0 | 0 | 297, 246, 209 | 1044 | defer |

## Each process's first run, its heap cold

Medians and ranges over 1 huge, 1 small, 1 defer runs; each side against huge, and whether the ranges are apart.

| Figure | huge | small | defer | small / huge | defer / huge |
| --- | ---: | ---: | ---: | ---: | ---: |
| merge polls past 1 ms | 12 [12, 12] | 10 [10, 10] | 9 [9, 9] | 0.833, apart | 0.750, apart |
| merge polls past 10 ms | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | -, no | -, no |
| longest merge poll, ms | 1.817 [1.817, 1.817] | 4.987 [4.987, 4.987] | 1.532 [1.532, 1.532] | 2.745, apart | 0.843, apart |
| inserts a second | 102,704 [102,704, 102,704] | 95,461 [95,461, 95,461] | 96,019 [96,019, 96,019] | 0.929, apart | 0.935, apart |
| insert p99, ms | 8.162 [8.162, 8.162] | 8.972 [8.972, 8.972] | 8.457 [8.457, 8.457] | 1.099, apart | 1.036, apart |
| insert p99.9, ms | 12.27 [12.27, 12.27] | 13.43 [13.43, 13.43] | 12.37 [12.37, 12.37] | 1.094, apart | 1.008, apart |
| insert max, ms | 61.09 [61.09, 61.09] | 82.57 [82.57, 82.57] | 44.39 [44.39, 44.39] | 1.352, apart | 0.727, apart |
| cpu an insert, µs | 55.11 [55.11, 55.11] | 57.9 [57.9, 57.9] | 56.27 [56.27, 56.27] | 1.051, apart | 1.021, apart |
| huge pages at the end, MiB | 2,196 [2,196, 2,196] | 0 [0, 0] | 2,190 [2,190, 2,190] | 0.000, apart | 0.997, apart |
| resident at the end, MiB | 6,050 [6,050, 6,050] | 5,521 [5,521, 5,521] | 5,745 [5,745, 5,745] | 0.913, apart | 0.950, apart |
| free 2 MiB blocks at the window's start | 2,451 [2,451, 2,451] | 3,527 [3,527, 3,527] | 2,472 [2,472, 2,472] | 1.439, apart | 1.009, apart |
| free 2 MiB blocks at its end | 491 [491, 491] | 3,527 [3,527, 3,527] | 618 [618, 618] | 7.183, apart | 1.259, apart |
| window's compact_stall | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | -, no | -, no |
| window's compact_fail | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | -, no | -, no |
| window's compact_daemon_wake | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | -, no | -, no |
| window's thp_fault_alloc | 2,003 [2,003, 2,003] | 0 [0, 0] | 1,899 [1,899, 1,899] | 0.000, apart | 0.948, apart |
| window's thp_fault_fallback | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | -, no | -, no |
| window's pswpout | 0 [0, 0] | 0 [0, 0] | 1,080 [1,080, 1,080] | -, no | -, apart |
| window's direct reclaim stalls | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | -, no | -, no |

## The runs after it

Medians and ranges over 2 huge, 2 small, 2 defer runs; each side against huge, and whether the ranges are apart.

| Figure | huge | small | defer | small / huge | defer / huge |
| --- | ---: | ---: | ---: | ---: | ---: |
| merge polls past 1 ms | 9 [9, 9] | 8.5 [8, 9] | 7.5 [7, 8] | 0.944, no | 0.833, apart |
| merge polls past 10 ms | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | -, no | -, no |
| longest merge poll, ms | 1.925 [1.75, 2.1] | 3.49 [2.825, 4.154] | 2.819 [2.714, 2.924] | 1.813, apart | 1.464, apart |
| inserts a second | 108,425 [108,115, 108,736] | 104,886 [104,689, 105,082] | 109,642 [109,466, 109,818] | 0.967, apart | 1.011, apart |
| insert p99, ms | 7.772 [7.56, 7.983] | 8.009 [7.929, 8.089] | 7.672 [7.593, 7.75] | 1.031, no | 0.987, no |
| insert p99.9, ms | 12.12 [12.1, 12.14] | 12.1 [12.04, 12.17] | 11.77 [11.58, 11.96] | 0.999, no | 0.971, apart |
| insert max, ms | 62.64 [56.58, 68.7] | 58.08 [50.08, 66.08] | 60.1 [57.65, 62.56] | 0.927, no | 0.959, no |
| cpu an insert, µs | 53.13 [52.88, 53.38] | 53.82 [53.76, 53.88] | 52.69 [52.58, 52.8] | 1.013, apart | 0.992, apart |
| huge pages at the end, MiB | 1,208 [978, 1,438] | 0 [0, 0] | 1,239 [1,044, 1,434] | 0.000, apart | 1.026, no |
| resident at the end, MiB | 6,595 [6,479, 6,711] | 6,230 [6,198, 6,262] | 6,552 [6,505, 6,599] | 0.945, apart | 0.994, no |
| free 2 MiB blocks at the window's start | 312.5 [220, 405] | 3,531 [3,531, 3,531] | 397.5 [246, 549] | 11.299, apart | 1.272, no |
| free 2 MiB blocks at its end | 235.5 [190, 281] | 3,531 [3,531, 3,531] | 222 [209, 235] | 14.994, apart | 0.943, no |
| window's compact_stall | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | -, no | -, no |
| window's compact_fail | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | -, no | -, no |
| window's compact_daemon_wake | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | -, no | -, no |
| window's thp_fault_alloc | 237.5 [185, 290] | 0 [0, 0] | 336 [224, 448] | 0.000, apart | 1.415, no |
| window's thp_fault_fallback | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | -, no | -, no |
| window's pswpout | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | -, no | -, no |
| window's direct reclaim stalls | 0 [0, 0] | 0 [0, 0] | 0 [0, 0] | -, no | -, no |

## The traced runs

| Process | Side | Run | Merge polls past 1 ms | Kept whole, a merge's | Joined | With stacks | Huge-page faults | Compactions | Reclaims | Collections |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | huge | 1 | 12 | 12 | 12 | 10 | 2003 | 0 | 0 | 62 |
| 1 | huge | 2 | 9 | 9 | 9 | 9 | 288 | 0 | 0 | 62 |
| 1 | huge | 3 | 9 | 9 | 9 | 8 | 158 | 0 | 0 | 61 |
| 2 | small | 1 | 10 | 10 | 10 | 8 | 0 | 0 | 0 | 57 |
| 2 | small | 2 | 9 | 9 | 9 | 9 | 0 | 0 | 0 | 63 |
| 2 | small | 3 | 8 | 8 | 8 | 7 | 0 | 0 | 0 | 62 |
| 3 | defer | 1 | 9 | 9 | 9 | 7 | 1899 | 0 | 0 | 58 |
| 3 | defer | 2 | 7 | 7 | 7 | 7 | 447 | 0 | 0 | 66 |
| 3 | defer | 3 | 8 | 8 | 8 | 6 | 182 | 0 | 0 | 65 |

## huge: what held its merge polls past 1 ms

| Runs | Cause | Polls | Longest cpu, µs | Its share of their cpu | Compaction, µs | Reclaim, µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| first | collection | 8 | 1,373 | 91% | 0 | 0 |
| first | own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905 | 3 | 1,816 | 74% | 0 | 0 |
| first | huge-page faults | 1 | 1,269 | 27% | 0 | 0 |
| after | collection | 10 | 1,482 | 89% | 0 | 0 |
| after | own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905 | 7 | 2,099 | 77% | 0 | 0 |
| after | other faults and huge-page faults and madvise and munmap | 1 | 1,431 | 28% | 0 | 0 |

Its long merge polls' 56 stack samples, past each poll's first millisecond, by what they were doing:

| Doing | Samples | Share |
| --- | ---: | ---: |
| user space | 52 | 92.9% |
| another fault | 4 | 7.1% |

Its longest merge poll: process 1, run 2, 2.1 ms of cpu in apply, held by own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905: 3 huge-page faults of 269 µs, 0 µs of compaction and 0 µs of reclaim. Its 5 samples' commonest stacks, leaf first:

- 3 samples: user space
- 1 samples: rethook_try_get ← aggr_pre_handler ← kprobe_ftrace_handler ← inet_diag_init ← handle_mm_fault ← exc_page_fault ← asm_exc_page_fault
- 1 samples: __rmqueue_pcplist ← rmqueue_pcplist ← rmqueue.isra.0 ← get_page_from_freelist ← __alloc_frozen_pages_noprof ← alloc_pages_mpol ← vma_alloc_folio_noprof ← alloc_anon_folio ← do_anonymous_page ← handle_pte_fault ← __handle_mm_fault ← handle_mm_fault ← do_user_addr_fault ← exc_page_fault ← asm_exc_page_fault

## small: what held its merge polls past 1 ms

| Runs | Cause | Polls | Longest cpu, µs | Its share of their cpu | Compaction, µs | Reclaim, µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| first | collection | 6 | 1,253 | 83% | 0 | 0 |
| first | own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905 | 4 | 4,987 | 51% | 0 | 0 |
| after | collection | 9 | 1,626 | 86% | 0 | 0 |
| after | own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905 | 8 | 4,154 | 73% | 0 | 0 |

Its long merge polls' 116 stack samples, past each poll's first millisecond, by what they were doing:

| Doing | Samples | Share |
| --- | ---: | ---: |
| user space | 52 | 44.8% |
| another fault | 34 | 29.3% |
| other kernel | 20 | 17.2% |
| zeroing a page | 10 | 8.6% |

Zeroing's samples by their leaf: kernel_init_pages 10.

Its longest merge poll: process 2, run 1, 5.0 ms of cpu in apply, held by own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905: 0 huge-page faults of 0 µs, 0 µs of compaction and 0 µs of reclaim. Its 15 samples' commonest stacks, leaf first:

- 4 samples: do_user_addr_fault ← exc_page_fault ← asm_exc_page_fault
- 2 samples: user space
- 2 samples: kernel_init_pages ← post_alloc_hook ← get_page_from_freelist ← __alloc_frozen_pages_noprof ← alloc_pages_mpol ← vma_alloc_folio_noprof ← alloc_anon_folio ← do_anonymous_page ← handle_pte_fault ← __handle_mm_fault ← handle_mm_fault ← do_user_addr_fault ← exc_page_fault ← asm_exc_page_fault

## defer: what held its merge polls past 1 ms

| Runs | Cause | Polls | Longest cpu, µs | Its share of their cpu | Compaction, µs | Reclaim, µs |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| first | collection | 5 | 1,253 | 86% | 0 | 0 |
| first | huge-page faults | 3 | 1,301 | 22% | 0 | 0 |
| first | own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905 | 1 | 1,532 | 72% | 0 | 0 |
| after | own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905 | 8 | 2,924 | 65% | 0 | 0 |
| after | collection | 7 | 1,551 | 83% | 0 | 0 |

Its long merge polls' 59 stack samples, past each poll's first millisecond, by what they were doing:

| Doing | Samples | Share |
| --- | ---: | ---: |
| user space | 44 | 74.6% |
| another fault | 11 | 18.6% |
| other kernel | 3 | 5.1% |
| zeroing a page | 1 | 1.7% |

Zeroing's samples by their leaf: kernel_init_pages 1.

Its longest merge poll: process 3, run 2, 2.9 ms of cpu in apply, held by own work: shoal-core/src/server/tables/storage/fs/compactor.rs:1905 to shoal-core/src/server/tables/storage/fs/compactor.rs:1905: 2 huge-page faults of 194 µs, 0 µs of compaction and 0 µs of reclaim. Its 8 samples' commonest stacks, leaf first:

- 4 samples: user space
- 1 samples: count_memcg_events ← handle_mm_fault ← do_user_addr_fault ← exc_page_fault ← asm_exc_page_fault
- 1 samples: do_user_addr_fault ← exc_page_fault ← asm_exc_page_fault