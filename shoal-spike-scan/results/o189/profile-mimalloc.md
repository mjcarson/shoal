
## archived, items of 64 B, 200,000 rows: the shard's cycles by part, 24.37 G

| Part | User, M | Kernel, M | Share |
| --- | ---: | ---: | ---: |
| reactor | 2593.4 | 8826.4 | 46.9% |
| merge | 6336.8 | 21.8 | 26.1% |
| reader | 1931.5 | 914.5 | 11.7% |
| other | 1201.6 | 1416.0 | 10.7% |
| task | 754.4 | 4.2 | 3.1% |
| writer | 22.3 | 176.1 | 0.8% |
| capture | 147.1 | 22.2 | 0.7% |

Other threads on the shard's cpu: swapper 2454.4 M, HeapHelper 15.9 M, kworker/8:2-mm_ 12.7 M, zsh 1.3 M, kworker/8:1H-kb 1.2 M.

### The merge's user cycles, 6336.8 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| the merge's own | 3211.0 | 50.7% |
| map cursor | 1161.7 | 18.3% |
| allocator | 921.4 | 14.5% |
| waves | 474.8 | 7.5% |
| copy | 381.8 | 6.0% |
| fold | 88.2 | 1.4% |
| hand-out | 52.1 | 0.8% |
| validation | 14.6 | 0.2% |
| drop | 13.8 | 0.2% |
| pace | 12.2 | 0.2% |
| encode round trip | 4.3 | 0.1% |
| clock | 1.0 | 0.0% |

Their leaves, the most cycles first:

- 36.5% `the merge's own: ?`
- 12.6% `the merge's own: {async_fn#0}`
- 5.9% `map cursor: {async_fn#0}<shoal_core::server::tables::walk::PageMapReads>`
- 5.0% `copy: libc:memmove`
- 3.2% `waves: <shoal_core::server::tables::walk::reads::PageReads>::take`
- 3.1% `map cursor: <shoal_core::server::tables::storage::fs::index::page::PageView>::change`
- 3.1% `map cursor: <shoal_core::server::tables::storage::fs::index::Scan>::next_with::<shoal_core::server::tables::walk`
- 1.9% `allocator: non_null<alloc::alloc::Global, shoal_core::server::tables::partitions::RecordBytes>`
- 1.5% `allocator: wrap_index`
- 1.4% `allocator: next<alloc::vec::into_iter::IntoIter<core::result::Result<shoal_core::server::tables::partitions::Re`
- 1.2% `allocator: remove<shoal_core::server::tables::partitions::RecordBytes, alloc::alloc::Global>`
- 0.9% `copy: copy_nonoverlapping<(shoal_core::server::tables::storage::fs::map::ArchiveEntry, u64)>`
- 0.8% `map cursor: <shoal_core::server::tables::storage::fs::index::Source>::next_with::<shoal_core::server::tables::wa`
- 0.7% `map cursor: <shoal_core::server::tables::walk::ArchivedWalk>::next_with::<shoal_core::server::tables::walk::Page`
- 0.7% `map cursor: write<shoal_core::server::tables::walk::reads::Ahead>`

### The readers' user cycles, 1931.5 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| pace and places | 545.6 | 28.2% |
| the reader's own | 510.4 | 26.4% |
| allocator | 242.4 | 12.5% |
| clock | 217.2 | 11.2% |
| io | 175.6 | 9.1% |
| copy | 91.4 | 4.7% |
| checksum | 72.7 | 3.8% |
| channel | 64.3 | 3.3% |
| drop | 12.0 | 0.6% |

Their leaves, the most cycles first:

- 12.9% `pace and places: <shoal_core::server::tables::partitions::RecordBytes>::read`
- 9.0% `the reader's own: ?`
- 4.7% `copy: libc:memmove`
- 4.4% `the reader's own: {async_fn#0}`
- 4.4% `clock: [vdso] [unknown]`
- 3.3% `clock: libc:clock_gettime`
- 2.0% `checksum: <shoal_core::server::tables::storage::fs::map::ArchiveMap>::verified_range`
- 1.8% `pace and places: {async_block#0}`
- 1.8% `pace and places: replace<shoal_proto::shared::protocol::stats::PollHolds>`
- 1.7% `io: shoal_core::server::tables::storage::fs::map::read_heap::{closure#0}`
- 1.7% `the reader's own: bytes::bytes::owned_clone`
- 1.4% `io: new<core::cell::RefCell<glommio::sys::source::InnerSource>>`
- 1.4% `pace and places: lock`
- 1.3% `the reader's own: atomic_add<i32, i32>`
- 1.3% `the reader's own: swap`

### The shard thread's kernel cycles, 11381.2 M

| Part | What the kernel was doing | Cycles, M | Share |
| --- | --- | ---: | ---: |
| reactor | io_uring submit | 3312.8 | 29.1% |
| reactor | io_uring reap and wake | 1568.7 | 13.8% |
| reactor | io_uring enter | 1267.3 | 11.1% |
| reactor | syscall entry and exit | 628.4 | 5.5% |
| reactor | interrupts | 605.1 | 5.3% |
| other | syscall entry and exit | 568.2 | 5.0% |
| reader | clock syscall | 559.4 | 4.9% |
| reactor | sleep and wake | 485.1 | 4.3% |
| reactor | timers | 436.7 | 3.8% |
| other | clock syscall | 373.9 | 3.3% |
| reactor | other | 365.8 | 3.2% |
| other | io_uring reap and wake | 192.3 | 1.7% |
| reader | syscall entry and exit | 184.6 | 1.6% |
| other | interrupts | 138.0 | 1.2% |
| writer | syscall entry and exit | 111.4 | 1.0% |
| reactor | page faults | 98.1 | 0.9% |
| reader | interrupts | 76.2 | 0.7% |
| other | other | 75.4 | 0.7% |
| reader | other | 64.5 | 0.6% |
| reactor | clock syscall | 58.5 | 0.5% |
| writer | interrupts | 39.5 | 0.3% |
| other | io_uring submit | 38.3 | 0.3% |
| reader | timers | 17.9 | 0.2% |
| other | timers | 15.1 | 0.1% |
| other | page faults | 14.6 | 0.1% |

Their leaves, the most cycles first:

- 4.1% `other: entry_SYSRETQ_unsafe_stack`
- 2.8% `syscall entry and exit: entry_SYSCALL_64`
- 2.5% `syscall entry and exit: entry_SYSCALL_64_after_hwframe`
- 2.3% `io_uring enter: __do_sys_io_uring_enter`
- 1.9% `io_uring enter: xas_load`
- 1.8% `io_uring enter: fget`
- 1.6% `interrupts: __raw_spin_lock_irqsave`
- 1.5% `io_uring submit: io_submit_sqes`
- 1.4% `syscall entry and exit: arch_exit_to_user_mode_prepare.isra.0`
- 1.4% `io_uring enter: mutex_lock`
- 1.3% `clock syscall: update_curr`
- 1.3% `io_uring reap and wake: __unmap_range`
- 1.3% `io_uring reap and wake: __io_submit_flush_completions`
- 1.3% `syscall entry and exit: do_syscall_64`
- 1.2% `clock syscall: task_sched_runtime`

## resident, items of 64 B, 200,000 rows: the shard's cycles by part, 11.15 G

| Part | User, M | Kernel, M | Share |
| --- | ---: | ---: | ---: |
| merge | 4047.2 | 15.2 | 36.4% |
| capture | 2062.3 | 101.1 | 19.4% |
| other | 1114.3 | 773.8 | 16.9% |
| encode | 1589.0 | 275.5 | 16.7% |
| task | 638.4 | 9.8 | 5.8% |
| reactor | 101.2 | 247.1 | 3.1% |
| writer | 10.0 | 165.2 | 1.6% |

Other threads on the shard's cpu: swapper 66.2 M.

### The merge's user cycles, 4047.2 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| the merge's own | 2244.4 | 55.5% |
| map cursor | 975.9 | 24.1% |
| allocator | 307.9 | 7.6% |
| copy | 224.8 | 5.6% |
| hand-out | 202.2 | 5.0% |
| waves | 46.0 | 1.1% |
| drop | 35.9 | 0.9% |
| pace | 5.0 | 0.1% |
| encode round trip | 5.0 | 0.1% |

Their leaves, the most cycles first:

- 53.2% `the merge's own: ?`
- 5.5% `map cursor: {async_fn#0}<shoal_core::server::tables::walk::PageMapReads>`
- 5.4% `copy: libc:memmove`
- 4.7% `map cursor: <shoal_core::server::tables::storage::fs::index::page::PageView>::change`
- 4.0% `map cursor: <shoal_core::server::tables::walk::reads::PageReads>::head::<shoal_core::server::tables::walk::PageM`
- 2.2% `map cursor: <shoal_core::server::tables::storage::fs::index::Scan>::next_with::<shoal_core::server::tables::walk`
- 2.1% `map cursor: <shoal_core::server::tables::storage::fs::index::Source>::next_with::<shoal_core::server::tables::wa`
- 1.9% `allocator: wrap_index`
- 1.9% `allocator: remove<shoal_core::server::tables::partitions::RecordBytes, alloc::alloc::Global>`
- 1.8% `hand-out: {closure#3}`
- 1.5% `hand-out: write<(u64, core::option::Option<shoal_core::server::tables::walk::Captured>)>`
- 1.4% `hand-out: shoal_core::server::tables::walk::whole`
- 1.3% `map cursor: <shoal_core::server::tables::walk::ArchivedWalk>::next_with::<shoal_core::server::tables::walk::Page`
- 1.1% `waves: core::ptr::drop_glue::<shoal_core::server::tables::walk::reads::ReadState>`
- 0.9% `the merge's own: shoal_core::server::tables::walk::captured_held`

### The shard thread's kernel cycles, 1587.6 M

| Part | What the kernel was doing | Cycles, M | Share |
| --- | --- | ---: | ---: |
| other | clock syscall | 431.3 | 27.2% |
| other | syscall entry and exit | 200.4 | 12.6% |
| encode | clock syscall | 132.0 | 8.3% |
| encode | syscall entry and exit | 107.6 | 6.8% |
| writer | syscall entry and exit | 105.2 | 6.6% |
| other | other | 86.3 | 5.4% |
| reactor | io_uring submit | 75.5 | 4.8% |
| reactor | io_uring enter | 65.8 | 4.1% |
| capture | syscall entry and exit | 55.4 | 3.5% |
| writer | interrupts | 39.8 | 2.5% |
| other | interrupts | 35.7 | 2.2% |
| reactor | io_uring reap and wake | 35.0 | 2.2% |
| capture | clock syscall | 30.4 | 1.9% |
| reactor | sleep and wake | 25.2 | 1.6% |
| reactor | timers | 20.2 | 1.3% |
| other | timers | 20.2 | 1.3% |
| encode | other | 15.4 | 1.0% |
| encode | interrupts | 15.4 | 1.0% |
| reactor | syscall entry and exit | 15.1 | 1.0% |
| capture | other | 10.3 | 0.6% |
| merge | interrupts | 10.2 | 0.6% |
| writer | timers | 10.1 | 0.6% |
| writer | sleep and wake | 10.1 | 0.6% |
| reactor | clock syscall | 5.2 | 0.3% |
| task | page faults | 5.1 | 0.3% |

Their leaves, the most cycles first:

- 7.4% `other: entry_SYSRETQ_unsafe_stack`
- 7.3% `syscall entry and exit: entry_SYSCALL_64_after_hwframe`
- 4.2% `clock syscall: update_se`
- 4.2% `clock syscall: update_curr`
- 4.1% `clock syscall: task_sched_runtime`
- 3.5% `clock syscall: _copy_to_user`
- 3.5% `syscall entry and exit: entry_SYSCALL_64`
- 3.2% `clock syscall: _raw_spin_lock`
- 2.9% `clock syscall: update_rq_clock`
- 2.9% `interrupts: _raw_spin_unlock_irqrestore`
- 2.9% `syscall entry and exit: do_syscall_64`
- 2.5% `syscall entry and exit: arch_exit_to_user_mode_prepare.isra.0`
- 2.2% `clock syscall: _task_rq_lock`
- 1.9% `clock syscall: __x64_sys_clock_gettime`
- 1.6% `syscall entry and exit: kernel_init_pages`

## archived, items of 1000 B, 50,000 rows: the shard's cycles by part, 20.45 G

| Part | User, M | Kernel, M | Share |
| --- | ---: | ---: | ---: |
| reactor | 2581.5 | 9605.8 | 59.6% |
| reader | 1909.1 | 868.5 | 13.6% |
| other | 1138.0 | 1192.9 | 11.4% |
| merge | 2256.0 | 16.0 | 11.1% |
| task | 520.5 | 32.0 | 2.7% |
| writer | 7.6 | 165.3 | 0.8% |
| capture | 129.7 | 23.6 | 0.7% |

Other threads on the shard's cpu: swapper 2381.8 M, 2.1.332 17.1 M, zsh 4.9 M, kworker/8:2-mm_ 4.5 M, ksoftirqd/8 1.6 M.

### The merge's user cycles, 2256.0 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| the merge's own | 1004.7 | 44.5% |
| map cursor | 461.9 | 20.5% |
| allocator | 430.8 | 19.1% |
| waves | 193.3 | 8.6% |
| copy | 97.6 | 4.3% |
| fold | 21.1 | 0.9% |
| validation | 14.4 | 0.6% |
| drop | 10.5 | 0.5% |
| hand-out | 9.7 | 0.4% |
| pace | 7.3 | 0.3% |
| encode round trip | 3.1 | 0.1% |
| clock | 1.7 | 0.1% |

Their leaves, the most cycles first:

- 31.7% `the merge's own: ?`
- 11.1% `the merge's own: {async_fn#0}`
- 5.0% `map cursor: {async_fn#0}<shoal_core::server::tables::walk::PageMapReads>`
- 3.4% `copy: libc:memmove`
- 3.3% `map cursor: <shoal_core::server::tables::storage::fs::index::page::PageView>::change`
- 2.8% `allocator: non_null<alloc::alloc::Global, shoal_core::server::tables::partitions::RecordBytes>`
- 2.8% `map cursor: <shoal_core::server::tables::storage::fs::index::Scan>::next_with::<shoal_core::server::tables::walk`
- 2.8% `waves: <shoal_core::server::tables::walk::reads::PageReads>::take`
- 1.5% `allocator: remove<shoal_core::server::tables::partitions::RecordBytes, alloc::alloc::Global>`
- 1.3% `waves: pop<shoal_core::server::tables::walk::reads::Answer>`
- 1.3% `map cursor: <shoal_core::server::tables::walk::ArchivedWalk>::next_with::<shoal_core::server::tables::walk::Page`
- 1.0% `allocator: push_mut<shoal_core::server::tables::partitions::RecordBytes, alloc::alloc::Global>`
- 1.0% `waves: pop_spin<shoal_core::server::tables::walk::reads::Answer>`
- 0.9% `allocator: _mi_page_malloc_zero`
- 0.8% `waves: poll_next<shoal_core::server::tables::walk::reads::Answer>`

### The readers' user cycles, 1909.1 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| the reader's own | 573.0 | 30.0% |
| pace and places | 469.8 | 24.6% |
| clock | 252.9 | 13.2% |
| allocator | 223.2 | 11.7% |
| io | 171.9 | 9.0% |
| copy | 89.6 | 4.7% |
| channel | 71.1 | 3.7% |
| checksum | 46.8 | 2.4% |
| drop | 10.8 | 0.6% |

Their leaves, the most cycles first:

- 10.1% `pace and places: <shoal_core::server::tables::partitions::RecordBytes>::read`
- 8.0% `the reader's own: ?`
- 5.2% `the reader's own: {async_fn#0}`
- 4.7% `copy: libc:memmove`
- 4.7% `clock: [vdso] [unknown]`
- 4.6% `the reader's own: write<core::result::Result<shoal_core::server::tables::partitions::RecordBytes, shoal_core::server::`
- 3.8% `clock: libc:clock_gettime`
- 2.7% `io: shoal_core::server::tables::storage::fs::map::read_heap::{closure#0}`
- 2.5% `pace and places: {async_block#0}`
- 1.7% `clock: <std::sys::pal::unix::time::Timespec>::sub_timespec`
- 1.7% `the reader's own: atomic_add<i32, i32>`
- 1.7% `the reader's own: swap`
- 1.6% `channel: <futures_core::task::__internal::atomic_waker::AtomicWaker>::register`
- 1.5% `the reader's own: atomic_add<usize, usize>`
- 1.3% `the reader's own: bytes::bytes::owned_clone`

### The shard thread's kernel cycles, 11904.2 M

| Part | What the kernel was doing | Cycles, M | Share |
| --- | --- | ---: | ---: |
| reactor | io_uring submit | 3616.3 | 30.4% |
| reactor | io_uring reap and wake | 1889.7 | 15.9% |
| reactor | io_uring enter | 1277.1 | 10.7% |
| reactor | interrupts | 812.1 | 6.8% |
| reactor | syscall entry and exit | 586.5 | 4.9% |
| reader | clock syscall | 554.8 | 4.7% |
| reactor | sleep and wake | 507.7 | 4.3% |
| other | syscall entry and exit | 494.3 | 4.2% |
| other | clock syscall | 409.1 | 3.4% |
| reactor | timers | 400.7 | 3.4% |
| reactor | other | 341.8 | 2.9% |
| reader | syscall entry and exit | 132.5 | 1.1% |
| reactor | page faults | 121.9 | 1.0% |
| writer | syscall entry and exit | 113.2 | 1.0% |
| other | interrupts | 97.4 | 0.8% |
| other | io_uring reap and wake | 84.9 | 0.7% |
| reader | other | 76.7 | 0.6% |
| other | other | 74.6 | 0.6% |
| reader | interrupts | 61.4 | 0.5% |
| reactor | clock syscall | 52.1 | 0.4% |
| writer | interrupts | 28.6 | 0.2% |
| task | page faults | 24.5 | 0.2% |
| reader | io_uring reap and wake | 22.0 | 0.2% |
| reader | timers | 15.2 | 0.1% |
| other | io_uring submit | 14.1 | 0.1% |

Their leaves, the most cycles first:

- 3.8% `other: entry_SYSRETQ_unsafe_stack`
- 2.4% `syscall entry and exit: entry_SYSCALL_64`
- 2.2% `syscall entry and exit: entry_SYSCALL_64_after_hwframe`
- 2.0% `io_uring enter: fget`
- 2.0% `io_uring enter: __do_sys_io_uring_enter`
- 1.9% `io_uring enter: xas_load`
- 1.7% `io_uring reap and wake: __unmap_range`
- 1.6% `io_uring submit: io_submit_sqes`
- 1.5% `interrupts: __raw_spin_lock_irqsave`
- 1.2% `clock syscall: update_curr`
- 1.2% `syscall entry and exit: membarrier_private_expedited`
- 1.2% `io_uring reap and wake: __io_submit_flush_completions`
- 1.2% `io_uring reap and wake: task_work_add`
- 1.1% `clock syscall: _copy_to_user`
- 1.1% `syscall entry and exit: arch_exit_to_user_mode_prepare.isra.0`

## resident, items of 1000 B, 50,000 rows: the shard's cycles by part, 4.99 G

| Part | User, M | Kernel, M | Share |
| --- | ---: | ---: | ---: |
| merge | 1520.4 | 24.7 | 31.0% |
| other | 834.7 | 665.9 | 30.1% |
| encode | 606.2 | 229.0 | 16.7% |
| capture | 497.0 | 15.2 | 10.3% |
| task | 349.9 | 4.9 | 7.1% |
| writer | 15.1 | 138.1 | 3.1% |
| reactor | 20.3 | 67.4 | 1.8% |

Other threads on the shard's cpu: swapper 30.4 M.

### The merge's user cycles, 1520.4 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| the merge's own | 737.3 | 48.5% |
| map cursor | 437.3 | 28.8% |
| allocator | 157.3 | 10.3% |
| hand-out | 96.8 | 6.4% |
| copy | 56.1 | 3.7% |
| waves | 15.3 | 1.0% |
| drop | 15.2 | 1.0% |
| encode round trip | 5.1 | 0.3% |

Their leaves, the most cycles first:

- 46.5% `the merge's own: ?`
- 8.3% `map cursor: <shoal_core::server::tables::walk::reads::PageReads>::head::<shoal_core::server::tables::walk::PageM`
- 7.1% `map cursor: {async_fn#0}<shoal_core::server::tables::walk::PageMapReads>`
- 4.4% `map cursor: <shoal_core::server::tables::storage::fs::index::page::PageView>::change`
- 3.7% `copy: libc:memmove`
- 2.7% `hand-out: {closure#3}`
- 2.3% `map cursor: <shoal_core::server::tables::storage::fs::index::Scan>::next_with::<shoal_core::server::tables::walk`
- 2.0% `map cursor: <shoal_core::server::tables::storage::fs::index::Source>::next_with::<shoal_core::server::tables::wa`
- 1.7% `hand-out: shoal_core::server::tables::walk::whole`
- 1.3% `allocator: wrap_index`
- 1.3% `hand-out: write<(u64, core::option::Option<shoal_core::server::tables::walk::Captured>)>`
- 1.0% `allocator: remove<shoal_core::server::tables::partitions::RecordBytes, alloc::alloc::Global>`
- 0.7% `allocator: mi_free_block_local`
- 0.7% `map cursor: core::ptr::drop_glue::<<shoal_core::server::tables::storage::fs::index::MergeCursor>::next_with<shoa`
- 0.7% `map cursor: lower_bound`

### The shard thread's kernel cycles, 1145.1 M

| Part | What the kernel was doing | Cycles, M | Share |
| --- | --- | ---: | ---: |
| other | clock syscall | 404.1 | 35.3% |
| other | syscall entry and exit | 150.4 | 13.1% |
| encode | clock syscall | 112.9 | 9.9% |
| writer | syscall entry and exit | 98.6 | 8.6% |
| encode | syscall entry and exit | 70.3 | 6.1% |
| other | other | 56.3 | 4.9% |
| other | interrupts | 39.9 | 3.5% |
| reactor | io_uring submit | 30.4 | 2.7% |
| encode | other | 25.5 | 2.2% |
| writer | interrupts | 24.6 | 2.1% |
| reactor | io_uring reap and wake | 15.4 | 1.3% |
| other | timers | 15.2 | 1.3% |
| encode | interrupts | 15.0 | 1.3% |
| merge | timers | 9.7 | 0.8% |
| reactor | other | 6.2 | 0.5% |
| reactor | clock syscall | 5.2 | 0.5% |
| merge | sleep and wake | 5.2 | 0.5% |
| encode | timers | 5.2 | 0.5% |
| capture | syscall entry and exit | 5.2 | 0.5% |
| writer | sleep and wake | 5.1 | 0.4% |
| reactor | io_uring enter | 5.1 | 0.4% |
| capture | clock syscall | 5.1 | 0.4% |
| reactor | timers | 5.1 | 0.4% |
| writer | page faults | 5.0 | 0.4% |
| merge | interrupts | 4.9 | 0.4% |

Their leaves, the most cycles first:

- 7.0% `clock syscall: task_sched_runtime`
- 6.7% `other: entry_SYSRETQ_unsafe_stack`
- 5.6% `clock syscall: update_curr`
- 4.9% `clock syscall: _copy_to_user`
- 4.8% `clock syscall: update_rq_clock`
- 4.4% `syscall entry and exit: entry_SYSCALL_64_after_hwframe`
- 3.9% `syscall entry and exit: arch_exit_to_user_mode_prepare.isra.0`
- 3.5% `interrupts: _raw_spin_unlock_irqrestore`
- 3.5% `clock syscall: update_se`
- 3.1% `clock syscall: _raw_spin_lock`
- 3.0% `syscall entry and exit: entry_SYSCALL_64`
- 2.6% `clock syscall: update_curr_fair`
- 2.2% `syscall entry and exit: do_syscall_64`
- 2.2% `clock syscall: __rcu_read_lock`
- 2.2% `syscall entry and exit: kernel_init_pages`

## archived, items of 1000 B, 200,000 rows: the shard's cycles by part, 54.46 G

| Part | User, M | Kernel, M | Share |
| --- | ---: | ---: | ---: |
| reactor | 5808.0 | 23907.3 | 54.6% |
| reader | 6161.6 | 3558.0 | 17.8% |
| merge | 7909.9 | 485.4 | 15.4% |
| other | 1868.5 | 2533.3 | 8.1% |
| task | 1415.7 | 9.4 | 2.6% |
| writer | 37.9 | 573.7 | 1.1% |
| capture | 154.0 | 39.6 | 0.4% |

Other threads on the shard's cpu: swapper 6173.1 M, HeapHelper 63.8 M, kworker/8:2-mm_ 29.2 M, JITWorker 26.2 M, lsb_release 4.1 M.

### The merge's user cycles, 7909.9 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| the merge's own | 3504.7 | 44.3% |
| allocator | 1414.2 | 17.9% |
| map cursor | 1393.3 | 17.6% |
| waves | 769.6 | 9.7% |
| copy | 481.5 | 6.1% |
| validation | 110.1 | 1.4% |
| fold | 105.9 | 1.3% |
| hand-out | 87.9 | 1.1% |
| drop | 27.1 | 0.3% |
| pace | 10.8 | 0.1% |
| encode round trip | 3.4 | 0.0% |
| clock | 1.3 | 0.0% |

Their leaves, the most cycles first:

- 30.8% `the merge's own: ?`
- 11.6% `the merge's own: {async_fn#0}`
- 5.3% `map cursor: {async_fn#0}<shoal_core::server::tables::walk::PageMapReads>`
- 4.5% `copy: libc:memmove`
- 3.1% `allocator: non_null<alloc::alloc::Global, shoal_core::server::tables::partitions::RecordBytes>`
- 3.1% `map cursor: <shoal_core::server::tables::storage::fs::index::page::PageView>::change`
- 3.0% `waves: <shoal_core::server::tables::walk::reads::PageReads>::take`
- 2.5% `map cursor: <shoal_core::server::tables::storage::fs::index::Scan>::next_with::<shoal_core::server::tables::walk`
- 1.4% `allocator: remove<shoal_core::server::tables::partitions::RecordBytes, alloc::alloc::Global>`
- 1.2% `allocator: next<alloc::vec::into_iter::IntoIter<core::result::Result<shoal_core::server::tables::partitions::Re`
- 1.2% `allocator: wrap_index`
- 1.2% `allocator: push_mut<shoal_core::server::tables::partitions::RecordBytes, alloc::alloc::Global>`
- 1.0% `waves: pop<shoal_core::server::tables::walk::reads::Answer>`
- 1.0% `waves: poll_next<shoal_core::server::tables::walk::reads::Answer>`
- 0.8% `copy: copy_nonoverlapping<(shoal_core::server::tables::storage::fs::map::ArchiveEntry, u64)>`

### The readers' user cycles, 6161.6 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| the reader's own | 1637.2 | 26.6% |
| pace and places | 1483.3 | 24.1% |
| clock | 769.5 | 12.5% |
| allocator | 751.2 | 12.2% |
| io | 699.9 | 11.4% |
| checksum | 291.2 | 4.7% |
| copy | 280.4 | 4.6% |
| channel | 222.2 | 3.6% |
| drop | 26.7 | 0.4% |

Their leaves, the most cycles first:

- 10.1% `pace and places: <shoal_core::server::tables::partitions::RecordBytes>::read`
- 7.4% `the reader's own: ?`
- 4.6% `copy: libc:memmove`
- 3.8% `the reader's own: write<core::result::Result<shoal_core::server::tables::partitions::RecordBytes, shoal_core::server::`
- 3.5% `the reader's own: {async_fn#0}`
- 3.4% `clock: [vdso] [unknown]`
- 3.0% `io: shoal_core::server::tables::storage::fs::map::read_heap::{closure#0}`
- 2.4% `pace and places: {async_block#0}`
- 2.4% `clock: libc:clock_gettime`
- 2.0% `checksum: <shoal_core::server::tables::storage::fs::map::ArchiveMap>::verified_range`
- 1.8% `the reader's own: swap`
- 1.8% `checksum: _mm_aesenc_si128`
- 1.7% `the reader's own: bytes::bytes::owned_clone`
- 1.5% `clock: <std::sys::pal::unix::time::Timespec>::sub_timespec`
- 1.4% `channel: <futures_core::task::__internal::atomic_waker::AtomicWaker>::register`

### The shard thread's kernel cycles, 31106.9 M

| Part | What the kernel was doing | Cycles, M | Share |
| --- | --- | ---: | ---: |
| reactor | io_uring submit | 10594.0 | 34.1% |
| reactor | io_uring reap and wake | 4576.3 | 14.7% |
| reactor | io_uring enter | 2497.1 | 8.0% |
| reactor | interrupts | 1985.8 | 6.4% |
| reactor | syscall entry and exit | 1223.7 | 3.9% |
| reader | io_uring reap and wake | 1155.3 | 3.7% |
| reader | clock syscall | 1011.8 | 3.3% |
| other | syscall entry and exit | 1011.2 | 3.3% |
| reactor | timers | 951.7 | 3.1% |
| reactor | sleep and wake | 904.6 | 2.9% |
| reader | interrupts | 711.0 | 2.3% |
| reactor | other | 685.5 | 2.2% |
| other | clock syscall | 675.6 | 2.2% |
| writer | syscall entry and exit | 411.4 | 1.3% |
| reactor | page faults | 383.6 | 1.2% |
| other | io_uring reap and wake | 337.3 | 1.1% |
| reader | syscall entry and exit | 305.0 | 1.0% |
| other | interrupts | 290.2 | 0.9% |
| merge | io_uring reap and wake | 265.1 | 0.9% |
| reader | other | 176.9 | 0.6% |
| merge | interrupts | 144.5 | 0.5% |
| other | other | 140.4 | 0.5% |
| reader | io_uring submit | 129.9 | 0.4% |
| reactor | clock syscall | 104.9 | 0.3% |
| writer | interrupts | 102.4 | 0.3% |

Their leaves, the most cycles first:

- 2.9% `io_uring reap and wake: __unmap_range`
- 2.8% `other: entry_SYSRETQ_unsafe_stack`
- 1.9% `syscall entry and exit: entry_SYSCALL_64`
- 1.8% `io_uring enter: __do_sys_io_uring_enter`
- 1.6% `interrupts: __irqentry_text_start`
- 1.5% `io_uring enter: fget`
- 1.3% `interrupts: __raw_spin_lock_irqsave`
- 1.3% `io_uring enter: xas_load`
- 1.3% `syscall entry and exit: entry_SYSCALL_64_after_hwframe`
- 1.2% `io_uring submit: io_submit_sqes`
- 1.1% `io_uring submit: blk_mq_submit_bio`
- 1.1% `io_uring reap and wake: task_work_run`
- 1.1% `io_uring reap and wake: task_work_add`
- 1.1% `syscall entry and exit: do_syscall_64`
- 1.1% `syscall entry and exit: arch_exit_to_user_mode_prepare.isra.0`

## resident, items of 1000 B, 200,000 rows: the shard's cycles by part, 13.36 G

| Part | User, M | Kernel, M | Share |
| --- | ---: | ---: | ---: |
| merge | 4571.6 | 70.9 | 34.8% |
| encode | 2294.4 | 268.4 | 19.2% |
| capture | 2247.3 | 75.1 | 17.4% |
| other | 1099.7 | 735.4 | 13.7% |
| task | 852.5 | 5.1 | 6.4% |
| reactor | 139.9 | 449.0 | 4.4% |
| writer | 44.3 | 503.5 | 4.1% |

Other threads on the shard's cpu: swapper 71.4 M.

### The merge's user cycles, 4571.6 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| the merge's own | 2157.0 | 47.2% |
| map cursor | 1450.1 | 31.7% |
| allocator | 414.9 | 9.1% |
| hand-out | 267.7 | 5.9% |
| copy | 171.6 | 3.8% |
| waves | 69.7 | 1.5% |
| drop | 25.3 | 0.6% |
| encode round trip | 10.2 | 0.2% |
| clock | 5.1 | 0.1% |

Their leaves, the most cycles first:

- 45.7% `the merge's own: ?`
- 9.1% `map cursor: {async_fn#0}<shoal_core::server::tables::walk::PageMapReads>`
- 7.5% `map cursor: <shoal_core::server::tables::walk::reads::PageReads>::head::<shoal_core::server::tables::walk::PageM`
- 3.8% `map cursor: <shoal_core::server::tables::storage::fs::index::page::PageView>::change`
- 3.8% `copy: libc:memmove`
- 2.9% `map cursor: <shoal_core::server::tables::storage::fs::index::Source>::next_with::<shoal_core::server::tables::wa`
- 2.7% `map cursor: <shoal_core::server::tables::storage::fs::index::Scan>::next_with::<shoal_core::server::tables::walk`
- 2.2% `hand-out: {closure#3}`
- 1.7% `allocator: wrap_index`
- 1.4% `hand-out: shoal_core::server::tables::walk::whole`
- 1.4% `allocator: remove<shoal_core::server::tables::partitions::RecordBytes, alloc::alloc::Global>`
- 1.3% `waves: core::ptr::drop_glue::<shoal_core::server::tables::walk::reads::ReadState>`
- 1.1% `hand-out: write<(u64, core::option::Option<shoal_core::server::tables::walk::Captured>)>`
- 0.9% `map cursor: write<shoal_core::server::tables::walk::reads::Ahead>`
- 0.9% `map cursor: <shoal_core::server::tables::walk::ArchivedWalk>::next_with::<shoal_core::server::tables::walk::Page`

### The shard thread's kernel cycles, 2107.4 M

| Part | What the kernel was doing | Cycles, M | Share |
| --- | --- | ---: | ---: |
| other | clock syscall | 421.4 | 20.0% |
| writer | syscall entry and exit | 345.3 | 16.4% |
| reactor | io_uring submit | 227.3 | 10.8% |
| other | syscall entry and exit | 197.1 | 9.4% |
| encode | clock syscall | 136.4 | 6.5% |
| writer | interrupts | 109.0 | 5.2% |
| encode | syscall entry and exit | 86.6 | 4.1% |
| other | other | 71.2 | 3.4% |
| reactor | io_uring reap and wake | 56.1 | 2.7% |
| merge | timers | 55.7 | 2.6% |
| reactor | io_uring enter | 54.6 | 2.6% |
| reactor | sleep and wake | 35.6 | 1.7% |
| other | interrupts | 35.5 | 1.7% |
| reactor | timers | 35.1 | 1.7% |
| encode | interrupts | 25.2 | 1.2% |
| reactor | syscall entry and exit | 25.0 | 1.2% |
| writer | page faults | 24.7 | 1.2% |
| encode | other | 20.2 | 1.0% |
| capture | timers | 20.2 | 1.0% |
| capture | syscall entry and exit | 19.9 | 0.9% |
| writer | sleep and wake | 19.6 | 0.9% |
| reactor | interrupts | 15.3 | 0.7% |
| capture | clock syscall | 15.1 | 0.7% |
| capture | interrupts | 15.0 | 0.7% |
| other | timers | 10.2 | 0.5% |

Their leaves, the most cycles first:

- 4.7% `syscall entry and exit: kernel_init_pages`
- 4.5% `io_uring submit: io_wq_worker_cancel`
- 4.1% `clock syscall: task_sched_runtime`
- 4.0% `syscall entry and exit: entry_SYSCALL_64`
- 3.8% `other: entry_SYSRETQ_unsafe_stack`
- 3.4% `clock syscall: _raw_spin_lock`
- 2.9% `syscall entry and exit: entry_SYSCALL_64_after_hwframe`
- 2.6% `syscall entry and exit: arch_exit_to_user_mode_prepare.isra.0`
- 2.4% `clock syscall: update_se`
- 2.2% `interrupts: __raw_spin_lock_irqsave`
- 2.1% `clock syscall: _task_rq_lock`
- 2.0% `clock syscall: update_rq_clock`
- 1.9% `syscall entry and exit: _copy_from_iter`
- 1.7% `io_uring submit: io_acct_for_each_worker`
- 1.7% `clock syscall: _copy_to_user`
