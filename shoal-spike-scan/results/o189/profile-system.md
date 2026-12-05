
## archived, items of 64 B, 200,000 rows: the shard's cycles by part, 25.07 G

| Part | User, M | Kernel, M | Share |
| --- | ---: | ---: | ---: |
| reactor | 2700.9 | 8817.8 | 45.9% |
| merge | 6690.4 | 30.8 | 26.8% |
| reader | 2046.3 | 884.9 | 11.7% |
| other | 1194.5 | 1343.5 | 10.1% |
| task | 1003.5 | 2.4 | 4.0% |
| writer | 32.0 | 148.3 | 0.7% |
| capture | 142.9 | 33.3 | 0.7% |

Other threads on the shard's cpu: swapper 2355.0 M, kworker/8:2-eve 8.7 M, HeapHelper 4.8 M, zsh 2.1 M, kworker/8:1-xfs 1.1 M.

### The merge's user cycles, 6690.4 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| the merge's own | 3189.9 | 47.7% |
| allocator | 1295.5 | 19.4% |
| map cursor | 1100.6 | 16.5% |
| waves | 487.8 | 7.3% |
| copy | 383.6 | 5.7% |
| fold | 102.2 | 1.5% |
| hand-out | 77.7 | 1.2% |
| pace | 14.6 | 0.2% |
| drop | 14.5 | 0.2% |
| validation | 12.0 | 0.2% |
| encode round trip | 8.5 | 0.1% |
| clock | 3.6 | 0.1% |

Their leaves, the most cycles first:

- 34.3% `the merge's own: ?`
- 11.1% `the merge's own: {async_fn#0}`
- 6.0% `allocator: libc:malloc`
- 5.2% `map cursor: {async_fn#0}<shoal_core::server::tables::walk::PageMapReads>`
- 4.6% `copy: libc:memmove`
- 3.5% `waves: <shoal_core::server::tables::walk::reads::PageReads>::take`
- 2.6% `map cursor: <shoal_core::server::tables::storage::fs::index::page::PageView>::change`
- 2.4% `map cursor: <shoal_core::server::tables::storage::fs::index::Scan>::next_with::<shoal_core::server::tables::walk`
- 1.9% `allocator: non_null<alloc::alloc::Global, shoal_core::server::tables::partitions::RecordBytes>`
- 1.4% `allocator: next<alloc::vec::into_iter::IntoIter<core::result::Result<shoal_core::server::tables::partitions::Re`
- 1.3% `allocator: remove<shoal_core::server::tables::partitions::RecordBytes, alloc::alloc::Global>`
- 1.2% `allocator: wrap_index`
- 1.2% `allocator: libc:cfree`
- 1.0% `allocator: libc:realloc`
- 0.9% `copy: copy_nonoverlapping<(shoal_core::server::tables::storage::fs::map::ArchiveEntry, u64)>`

### The readers' user cycles, 2046.3 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| pace and places | 556.1 | 27.2% |
| the reader's own | 542.3 | 26.5% |
| allocator | 358.4 | 17.5% |
| clock | 210.7 | 10.3% |
| io | 156.5 | 7.6% |
| checksum | 73.9 | 3.6% |
| copy | 73.3 | 3.6% |
| channel | 65.7 | 3.2% |
| drop | 9.5 | 0.5% |

Their leaves, the most cycles first:

- 12.5% `pace and places: <shoal_core::server::tables::partitions::RecordBytes>::read`
- 9.8% `the reader's own: ?`
- 7.1% `allocator: libc:malloc`
- 5.0% `the reader's own: {async_fn#0}`
- 4.8% `clock: [vdso] [unknown]`
- 3.6% `copy: libc:memmove`
- 2.8% `pace and places: {async_block#0}`
- 2.2% `checksum: <shoal_core::server::tables::storage::fs::map::ArchiveMap>::verified_range`
- 2.2% `the reader's own: bytes::bytes::owned_clone`
- 2.2% `clock: libc:clock_gettime`
- 1.6% `allocator: ok_or_else<glommio::sys::dma_buffer::OwnedDmaBuffer, shoal_core::server::errors::ServerError, shoal_`
- 1.5% `pace and places: replace<shoal_proto::shared::protocol::stats::PollHolds>`
- 1.5% `channel: <futures_core::task::__internal::atomic_waker::AtomicWaker>::register`
- 1.4% `io: <shoal_core::server::tables::storage::fs::map::ArchiveMap>::get_archive::{closure#0}`
- 1.4% `the reader's own: swap`

### The shard thread's kernel cycles, 11260.9 M

| Part | What the kernel was doing | Cycles, M | Share |
| --- | --- | ---: | ---: |
| reactor | io_uring submit | 3221.7 | 28.6% |
| reactor | io_uring reap and wake | 1677.9 | 14.9% |
| reactor | io_uring enter | 1318.2 | 11.7% |
| reactor | interrupts | 634.2 | 5.6% |
| reader | clock syscall | 588.6 | 5.2% |
| reactor | syscall entry and exit | 586.7 | 5.2% |
| other | syscall entry and exit | 535.1 | 4.8% |
| reactor | sleep and wake | 495.5 | 4.4% |
| reactor | timers | 388.8 | 3.5% |
| other | clock syscall | 377.9 | 3.4% |
| reactor | other | 342.9 | 3.0% |
| other | io_uring reap and wake | 180.9 | 1.6% |
| other | interrupts | 132.2 | 1.2% |
| reader | syscall entry and exit | 131.1 | 1.2% |
| reactor | page faults | 86.7 | 0.8% |
| other | other | 82.7 | 0.7% |
| writer | syscall entry and exit | 81.4 | 0.7% |
| reader | other | 78.7 | 0.7% |
| reader | interrupts | 66.8 | 0.6% |
| reactor | clock syscall | 65.0 | 0.6% |
| writer | interrupts | 43.3 | 0.4% |
| other | io_uring submit | 20.8 | 0.2% |
| merge | timers | 15.2 | 0.1% |
| capture | clock syscall | 15.0 | 0.1% |
| writer | sleep and wake | 14.9 | 0.1% |

Their leaves, the most cycles first:

- 4.0% `other: entry_SYSRETQ_unsafe_stack`
- 3.0% `syscall entry and exit: entry_SYSCALL_64`
- 2.3% `io_uring enter: __do_sys_io_uring_enter`
- 2.1% `syscall entry and exit: entry_SYSCALL_64_after_hwframe`
- 2.0% `io_uring enter: xas_load`
- 1.9% `io_uring enter: fget`
- 1.7% `interrupts: __raw_spin_lock_irqsave`
- 1.5% `clock syscall: update_curr`
- 1.4% `io_uring enter: mutex_lock`
- 1.3% `io_uring reap and wake: __unmap_range`
- 1.2% `io_uring submit: io_submit_sqes`
- 1.2% `io_uring reap and wake: task_work_run`
- 1.2% `clock syscall: task_sched_runtime`
- 1.2% `io_uring reap and wake: __io_submit_flush_completions`
- 1.1% `io_uring reap and wake: task_work_add`

## resident, items of 64 B, 200,000 rows: the shard's cycles by part, 12.04 G

| Part | User, M | Kernel, M | Share |
| --- | ---: | ---: | ---: |
| merge | 4588.5 | 24.9 | 38.3% |
| capture | 2048.4 | 79.5 | 17.7% |
| encode | 1704.2 | 309.2 | 16.7% |
| other | 1251.8 | 641.1 | 15.7% |
| task | 890.4 | 4.9 | 7.4% |
| reactor | 120.1 | 220.0 | 2.8% |
| writer | 10.0 | 148.6 | 1.3% |

Other threads on the shard's cpu: swapper 49.6 M.

### The merge's user cycles, 4588.5 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| the merge's own | 2333.6 | 50.9% |
| map cursor | 1066.7 | 23.2% |
| allocator | 563.1 | 12.3% |
| hand-out | 302.3 | 6.6% |
| copy | 251.9 | 5.5% |
| waves | 35.3 | 0.8% |
| drop | 25.6 | 0.6% |
| pace | 10.0 | 0.2% |

Their leaves, the most cycles first:

- 49.8% `the merge's own: ?`
- 6.6% `map cursor: {async_fn#0}<shoal_core::server::tables::walk::PageMapReads>`
- 5.5% `copy: libc:memmove`
- 5.2% `map cursor: <shoal_core::server::tables::walk::reads::PageReads>::head::<shoal_core::server::tables::walk::PageM`
- 4.4% `allocator: libc:malloc`
- 3.6% `map cursor: <shoal_core::server::tables::storage::fs::index::page::PageView>::change`
- 2.5% `map cursor: <shoal_core::server::tables::storage::fs::index::Scan>::next_with::<shoal_core::server::tables::walk`
- 2.2% `hand-out: {closure#3}`
- 2.1% `allocator: remove<shoal_core::server::tables::partitions::RecordBytes, alloc::alloc::Global>`
- 1.8% `map cursor: <shoal_core::server::tables::storage::fs::index::Source>::next_with::<shoal_core::server::tables::wa`
- 1.6% `hand-out: shoal_core::server::tables::walk::whole`
- 1.5% `hand-out: write<(u64, core::option::Option<shoal_core::server::tables::walk::Captured>)>`
- 0.9% `allocator: libc:realloc`
- 0.8% `hand-out: write<shoal_core::server::tables::walk::WalkedPartition>`
- 0.7% `waves: core::ptr::drop_glue::<shoal_core::server::tables::walk::reads::ReadState>`

### The shard thread's kernel cycles, 1428.2 M

| Part | What the kernel was doing | Cycles, M | Share |
| --- | --- | ---: | ---: |
| other | clock syscall | 313.2 | 21.9% |
| other | syscall entry and exit | 196.3 | 13.7% |
| encode | clock syscall | 121.6 | 8.5% |
| encode | syscall entry and exit | 106.8 | 7.5% |
| other | other | 90.9 | 6.4% |
| reactor | io_uring submit | 90.4 | 6.3% |
| writer | syscall entry and exit | 89.3 | 6.3% |
| writer | interrupts | 49.4 | 3.5% |
| other | interrupts | 40.7 | 2.8% |
| reactor | io_uring enter | 39.8 | 2.8% |
| encode | other | 35.8 | 2.5% |
| capture | clock syscall | 30.0 | 2.1% |
| reactor | sleep and wake | 29.5 | 2.1% |
| encode | interrupts | 25.4 | 1.8% |
| capture | syscall entry and exit | 25.0 | 1.8% |
| reactor | syscall entry and exit | 19.5 | 1.4% |
| reactor | io_uring reap and wake | 15.3 | 1.1% |
| merge | io_uring reap and wake | 15.2 | 1.1% |
| encode | timers | 14.7 | 1.0% |
| reactor | other | 10.5 | 0.7% |
| reactor | timers | 9.9 | 0.7% |
| writer | sleep and wake | 9.9 | 0.7% |
| capture | interrupts | 9.7 | 0.7% |
| reactor | interrupts | 5.2 | 0.4% |
| capture | other | 5.0 | 0.3% |

Their leaves, the most cycles first:

- 9.6% `other: entry_SYSRETQ_unsafe_stack`
- 5.6% `syscall entry and exit: entry_SYSCALL_64`
- 5.6% `clock syscall: _copy_to_user`
- 4.9% `clock syscall: task_sched_runtime`
- 4.6% `clock syscall: update_curr`
- 4.2% `syscall entry and exit: entry_SYSCALL_64_after_hwframe`
- 3.6% `interrupts: _raw_spin_unlock_irqrestore`
- 3.2% `clock syscall: _task_rq_lock`
- 2.8% `syscall entry and exit: do_syscall_64`
- 1.8% `syscall entry and exit: arch_exit_to_user_mode_prepare.isra.0`
- 1.8% `clock syscall: update_rq_clock`
- 1.7% `clock syscall: _raw_spin_lock`
- 1.4% `clock syscall: cpuacct_charge`
- 1.4% `clock syscall: update_se`
- 1.4% `syscall entry and exit: _copy_from_iter`

## archived, items of 1000 B, 50,000 rows: the shard's cycles by part, 20.61 G

| Part | User, M | Kernel, M | Share |
| --- | ---: | ---: | ---: |
| reactor | 2697.6 | 9474.7 | 59.1% |
| reader | 2000.5 | 819.1 | 13.7% |
| merge | 2361.9 | 14.3 | 11.5% |
| other | 1094.4 | 1198.2 | 11.1% |
| task | 616.6 | 4.5 | 3.0% |
| writer | 11.5 | 154.1 | 0.8% |
| capture | 137.2 | 23.3 | 0.8% |

Other threads on the shard's cpu: swapper 2442.9 M, HeapHelper 54.2 M, sleep 20.6 M, kworker/8:2-eve 11.8 M, zsh 6.4 M.

### The merge's user cycles, 2361.9 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| the merge's own | 908.2 | 38.5% |
| allocator | 599.9 | 25.4% |
| map cursor | 409.7 | 17.3% |
| waves | 208.9 | 8.8% |
| copy | 124.3 | 5.3% |
| fold | 36.9 | 1.6% |
| hand-out | 25.8 | 1.1% |
| validation | 20.0 | 0.8% |
| drop | 12.6 | 0.5% |
| encode round trip | 9.7 | 0.4% |
| pace | 5.2 | 0.2% |
| clock | 0.8 | 0.0% |

Their leaves, the most cycles first:

- 27.3% `the merge's own: ?`
- 9.0% `the merge's own: {async_fn#0}`
- 8.3% `allocator: libc:malloc`
- 5.2% `map cursor: {async_fn#0}<shoal_core::server::tables::walk::PageMapReads>`
- 3.7% `copy: libc:memmove`
- 2.6% `map cursor: <shoal_core::server::tables::storage::fs::index::page::PageView>::change`
- 2.3% `waves: <shoal_core::server::tables::walk::reads::PageReads>::take`
- 2.3% `allocator: non_null<alloc::alloc::Global, shoal_core::server::tables::partitions::RecordBytes>`
- 1.7% `waves: pop<shoal_core::server::tables::walk::reads::Answer>`
- 1.5% `allocator: libc:realloc`
- 1.2% `map cursor: <shoal_core::server::tables::storage::fs::index::Scan>::next_with::<shoal_core::server::tables::walk`
- 1.2% `map cursor: <shoal_core::server::tables::storage::fs::index::Source>::next_with::<shoal_core::server::tables::wa`
- 1.2% `allocator: remove<shoal_core::server::tables::partitions::RecordBytes, alloc::alloc::Global>`
- 1.1% `allocator: libc:cfree`
- 1.0% `allocator: push_mut<shoal_core::server::tables::partitions::RecordBytes, alloc::alloc::Global>`

### The readers' user cycles, 2000.5 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| the reader's own | 542.8 | 27.1% |
| pace and places | 511.1 | 25.6% |
| allocator | 336.2 | 16.8% |
| clock | 223.9 | 11.2% |
| io | 181.5 | 9.1% |
| channel | 79.8 | 4.0% |
| copy | 69.9 | 3.5% |
| checksum | 41.7 | 2.1% |
| drop | 13.6 | 0.7% |

Their leaves, the most cycles first:

- 10.8% `pace and places: <shoal_core::server::tables::partitions::RecordBytes>::read`
- 8.9% `the reader's own: ?`
- 6.6% `allocator: libc:malloc`
- 5.3% `clock: [vdso] [unknown]`
- 4.0% `the reader's own: {async_fn#0}`
- 3.6% `the reader's own: write<core::result::Result<shoal_core::server::tables::partitions::RecordBytes, shoal_core::server::`
- 3.4% `copy: libc:memmove`
- 2.8% `clock: libc:clock_gettime`
- 2.0% `pace and places: {async_block#0}`
- 1.9% `pace and places: replace<shoal_proto::shared::protocol::stats::PollHolds>`
- 1.8% `the reader's own: bytes::bytes::owned_clone`
- 1.6% `io: shoal_core::server::tables::storage::fs::map::read_heap::{closure#0}`
- 1.5% `the reader's own: swap`
- 1.4% `io: <shoal_core::server::tables::storage::fs::map::ArchiveMap>::get_archive::{closure#0}`
- 1.4% `the reader's own: atomic_add<i32, i32>`

### The shard thread's kernel cycles, 11688.2 M

| Part | What the kernel was doing | Cycles, M | Share |
| --- | --- | ---: | ---: |
| reactor | io_uring submit | 3644.8 | 31.2% |
| reactor | io_uring reap and wake | 1864.7 | 16.0% |
| reactor | io_uring enter | 1206.8 | 10.3% |
| reactor | interrupts | 764.4 | 6.5% |
| reactor | syscall entry and exit | 541.2 | 4.6% |
| reactor | sleep and wake | 531.8 | 4.5% |
| reader | clock syscall | 510.8 | 4.4% |
| other | syscall entry and exit | 474.8 | 4.1% |
| reactor | timers | 441.9 | 3.8% |
| other | clock syscall | 427.6 | 3.7% |
| reactor | other | 323.0 | 2.8% |
| reader | syscall entry and exit | 142.6 | 1.2% |
| writer | syscall entry and exit | 113.7 | 1.0% |
| other | interrupts | 107.1 | 0.9% |
| reactor | page faults | 100.1 | 0.9% |
| other | io_uring reap and wake | 81.7 | 0.7% |
| other | other | 74.5 | 0.6% |
| reader | other | 67.0 | 0.6% |
| reactor | clock syscall | 56.0 | 0.5% |
| reader | interrupts | 52.0 | 0.4% |
| writer | interrupts | 25.6 | 0.2% |
| reader | io_uring reap and wake | 21.6 | 0.2% |
| reader | timers | 18.5 | 0.2% |
| other | io_uring submit | 18.3 | 0.2% |
| other | timers | 11.4 | 0.1% |

Their leaves, the most cycles first:

- 3.6% `other: entry_SYSRETQ_unsafe_stack`
- 2.3% `syscall entry and exit: entry_SYSCALL_64`
- 2.2% `io_uring enter: __do_sys_io_uring_enter`
- 1.9% `syscall entry and exit: entry_SYSCALL_64_after_hwframe`
- 1.7% `io_uring enter: xas_load`
- 1.7% `io_uring enter: fget`
- 1.7% `io_uring reap and wake: __unmap_range`
- 1.6% `interrupts: __raw_spin_lock_irqsave`
- 1.5% `io_uring submit: io_submit_sqes`
- 1.2% `io_uring reap and wake: __io_submit_flush_completions`
- 1.2% `io_uring enter: mutex_lock`
- 1.1% `clock syscall: update_curr`
- 1.1% `syscall entry and exit: membarrier_private_expedited`
- 1.1% `io_uring submit: _raw_spin_lock`
- 1.1% `clock syscall: _copy_to_user`

## resident, items of 1000 B, 50,000 rows: the shard's cycles by part, 5.22 G

| Part | User, M | Kernel, M | Share |
| --- | ---: | ---: | ---: |
| other | 888.4 | 620.7 | 28.9% |
| merge | 1425.6 | 25.5 | 27.8% |
| encode | 645.1 | 277.8 | 17.7% |
| capture | 602.6 | 15.4 | 11.8% |
| task | 411.5 | 0.0 | 7.9% |
| reactor | 29.9 | 131.3 | 3.1% |
| writer | 20.5 | 128.5 | 2.9% |

Other threads on the shard's cpu: swapper 20.7 M.

### The merge's user cycles, 1425.6 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| the merge's own | 649.9 | 45.6% |
| map cursor | 410.9 | 28.8% |
| allocator | 188.2 | 13.2% |
| copy | 85.7 | 6.0% |
| hand-out | 75.7 | 5.3% |
| waves | 15.1 | 1.1% |

Their leaves, the most cycles first:

- 43.1% `the merge's own: ?`
- 7.4% `map cursor: <shoal_core::server::tables::walk::reads::PageReads>::head::<shoal_core::server::tables::walk::PageM`
- 6.4% `map cursor: {async_fn#0}<shoal_core::server::tables::walk::PageMapReads>`
- 6.4% `map cursor: <shoal_core::server::tables::storage::fs::index::page::PageView>::change`
- 5.7% `copy: libc:memmove`
- 2.9% `allocator: libc:malloc`
- 2.5% `hand-out: shoal_core::server::tables::walk::whole`
- 2.2% `map cursor: <shoal_core::server::tables::storage::fs::index::Source>::next_with::<shoal_core::server::tables::wa`
- 1.8% `allocator: drop<shoal_core::server::scans::TablePace, alloc::alloc::Global>`
- 1.4% `allocator: new<futures_channel::oneshot::Inner<alloc::vec::Vec<core::option::Option<shoal_core::server::tables:`
- 1.4% `map cursor: <shoal_core::server::tables::storage::fs::index::Scan>::next_with::<shoal_core::server::tables::walk`
- 1.4% `hand-out: {closure#3}`
- 1.1% `allocator: libc:realloc`
- 1.1% `the merge's own: default`
- 0.7% `allocator: remove<shoal_core::server::tables::partitions::RecordBytes, alloc::alloc::Global>`

### The shard thread's kernel cycles, 1199.1 M

| Part | What the kernel was doing | Cycles, M | Share |
| --- | --- | ---: | ---: |
| other | clock syscall | 372.1 | 31.0% |
| encode | clock syscall | 138.4 | 11.5% |
| other | syscall entry and exit | 137.1 | 11.4% |
| encode | syscall entry and exit | 73.5 | 6.1% |
| writer | syscall entry and exit | 68.9 | 5.7% |
| other | interrupts | 55.5 | 4.6% |
| reactor | io_uring submit | 54.9 | 4.6% |
| other | other | 45.9 | 3.8% |
| writer | interrupts | 45.1 | 3.8% |
| encode | other | 40.7 | 3.4% |
| reactor | io_uring enter | 30.9 | 2.6% |
| merge | timers | 25.5 | 2.1% |
| reactor | timers | 15.3 | 1.3% |
| encode | interrupts | 15.2 | 1.3% |
| reactor | io_uring reap and wake | 14.8 | 1.2% |
| reactor | sleep and wake | 10.3 | 0.9% |
| capture | syscall entry and exit | 10.3 | 0.9% |
| other | timers | 10.0 | 0.8% |
| writer | sleep and wake | 9.6 | 0.8% |
| encode | sleep and wake | 5.1 | 0.4% |
| reactor | interrupts | 5.1 | 0.4% |
| capture | clock syscall | 5.0 | 0.4% |
| encode | timers | 4.8 | 0.4% |
| writer | page faults | 4.8 | 0.4% |

Their leaves, the most cycles first:

- 7.2% `other: entry_SYSRETQ_unsafe_stack`
- 5.5% `clock syscall: update_curr`
- 5.1% `clock syscall: _raw_spin_lock`
- 4.1% `clock syscall: _copy_to_user`
- 3.8% `syscall entry and exit: entry_SYSCALL_64`
- 3.4% `interrupts: _raw_spin_unlock_irqrestore`
- 3.0% `clock syscall: task_sched_runtime`
- 3.0% `clock syscall: update_rq_clock`
- 3.0% `clock syscall: _task_rq_lock`
- 2.9% `syscall entry and exit: do_syscall_64`
- 2.6% `syscall entry and exit: entry_SYSCALL_64_after_hwframe`
- 2.5% `io_uring submit: io_wq_worker_cancel`
- 2.5% `clock syscall: cpuacct_charge`
- 2.5% `syscall entry and exit: thread_cpu_clock_get`
- 2.4% `clock syscall: update_se`

## archived, items of 1000 B, 200,000 rows: the shard's cycles by part, 55.92 G

| Part | User, M | Kernel, M | Share |
| --- | ---: | ---: | ---: |
| reactor | 5703.0 | 23876.2 | 52.9% |
| reader | 6818.3 | 3749.4 | 18.9% |
| merge | 8504.1 | 457.7 | 16.0% |
| other | 1847.5 | 2506.8 | 7.8% |
| task | 1621.5 | 14.1 | 2.9% |
| writer | 42.2 | 560.1 | 1.1% |
| capture | 172.3 | 43.4 | 0.4% |

Other threads on the shard's cpu: swapper 6179.2 M, claude 44.2 M, sleep 17.5 M, kworker/8:2-eve 15.7 M, zsh 12.4 M.

### The merge's user cycles, 8504.1 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| the merge's own | 3454.7 | 40.6% |
| allocator | 1997.7 | 23.5% |
| map cursor | 1406.5 | 16.5% |
| waves | 778.3 | 9.2% |
| copy | 506.0 | 5.9% |
| validation | 131.9 | 1.6% |
| hand-out | 93.8 | 1.1% |
| fold | 87.6 | 1.0% |
| encode round trip | 23.6 | 0.3% |
| drop | 13.9 | 0.2% |
| pace | 10.1 | 0.1% |

Their leaves, the most cycles first:

- 27.9% `the merge's own: ?`
- 10.6% `the merge's own: {async_fn#0}`
- 7.4% `allocator: libc:malloc`
- 5.3% `map cursor: {async_fn#0}<shoal_core::server::tables::walk::PageMapReads>`
- 4.4% `copy: libc:memmove`
- 3.0% `map cursor: <shoal_core::server::tables::storage::fs::index::page::PageView>::change`
- 2.8% `waves: <shoal_core::server::tables::walk::reads::PageReads>::take`
- 2.3% `allocator: non_null<alloc::alloc::Global, shoal_core::server::tables::partitions::RecordBytes>`
- 1.7% `map cursor: <shoal_core::server::tables::storage::fs::index::Scan>::next_with::<shoal_core::server::tables::walk`
- 1.5% `allocator: remove<shoal_core::server::tables::partitions::RecordBytes, alloc::alloc::Global>`
- 1.2% `allocator: next<alloc::vec::into_iter::IntoIter<core::result::Result<shoal_core::server::tables::partitions::Re`
- 1.1% `allocator: libc:cfree`
- 1.1% `allocator: libc:realloc`
- 1.1% `waves: pop<shoal_core::server::tables::walk::reads::Answer>`
- 1.0% `allocator: push_mut<shoal_core::server::tables::partitions::RecordBytes, alloc::alloc::Global>`

### The readers' user cycles, 6818.3 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| the reader's own | 1644.4 | 24.1% |
| pace and places | 1624.3 | 23.8% |
| allocator | 1353.1 | 19.8% |
| clock | 706.6 | 10.4% |
| io | 697.3 | 10.2% |
| copy | 274.7 | 4.0% |
| checksum | 261.1 | 3.8% |
| channel | 229.5 | 3.4% |
| drop | 27.3 | 0.4% |

Their leaves, the most cycles first:

- 10.6% `pace and places: <shoal_core::server::tables::partitions::RecordBytes>::read`
- 9.1% `allocator: libc:malloc`
- 7.4% `the reader's own: ?`
- 4.3% `the reader's own: write<core::result::Result<shoal_core::server::tables::partitions::RecordBytes, shoal_core::server::`
- 4.0% `copy: libc:memmove`
- 3.7% `clock: [vdso] [unknown]`
- 2.5% `the reader's own: {async_fn#0}`
- 2.1% `pace and places: {async_block#0}`
- 1.9% `the reader's own: swap`
- 1.8% `checksum: <shoal_core::server::tables::storage::fs::map::ArchiveMap>::verified_range`
- 1.7% `the reader's own: bytes::bytes::owned_clone`
- 1.6% `io: shoal_core::server::tables::storage::fs::map::read_heap::{closure#0}`
- 1.5% `checksum: _mm_aesenc_si128`
- 1.3% `channel: <futures_core::task::__internal::atomic_waker::AtomicWaker>::register`
- 1.3% `clock: libc:clock_gettime`

### The shard thread's kernel cycles, 31207.7 M

| Part | What the kernel was doing | Cycles, M | Share |
| --- | --- | ---: | ---: |
| reactor | io_uring submit | 10551.4 | 33.8% |
| reactor | io_uring reap and wake | 4582.3 | 14.7% |
| reactor | io_uring enter | 2509.1 | 8.0% |
| reactor | interrupts | 1973.2 | 6.3% |
| reader | io_uring reap and wake | 1200.7 | 3.8% |
| reactor | syscall entry and exit | 1196.2 | 3.8% |
| reader | clock syscall | 1066.0 | 3.4% |
| other | syscall entry and exit | 1019.1 | 3.3% |
| reactor | timers | 973.9 | 3.1% |
| reactor | sleep and wake | 900.8 | 2.9% |
| reader | interrupts | 750.3 | 2.4% |
| reactor | other | 720.5 | 2.3% |
| other | clock syscall | 691.3 | 2.2% |
| writer | syscall entry and exit | 375.1 | 1.2% |
| reactor | page faults | 354.4 | 1.1% |
| reader | syscall entry and exit | 330.5 | 1.1% |
| other | io_uring reap and wake | 325.4 | 1.0% |
| other | interrupts | 281.3 | 0.9% |
| merge | io_uring reap and wake | 268.5 | 0.9% |
| reader | other | 172.3 | 0.6% |
| reader | io_uring submit | 165.2 | 0.5% |
| merge | interrupts | 122.1 | 0.4% |
| writer | interrupts | 120.1 | 0.4% |
| other | other | 119.1 | 0.4% |
| reactor | clock syscall | 114.3 | 0.4% |

Their leaves, the most cycles first:

- 2.9% `other: entry_SYSRETQ_unsafe_stack`
- 2.7% `io_uring reap and wake: __unmap_range`
- 1.9% `syscall entry and exit: entry_SYSCALL_64`
- 1.7% `io_uring enter: __do_sys_io_uring_enter`
- 1.6% `interrupts: __irqentry_text_start`
- 1.5% `syscall entry and exit: entry_SYSCALL_64_after_hwframe`
- 1.5% `io_uring enter: xas_load`
- 1.5% `interrupts: __raw_spin_lock_irqsave`
- 1.3% `io_uring submit: io_submit_sqes`
- 1.3% `io_uring enter: fget`
- 1.1% `io_uring submit: __iomap_dio_rw`
- 1.1% `io_uring submit: blk_mq_submit_bio`
- 1.1% `io_uring reap and wake: task_work_run`
- 1.0% `io_uring reap and wake: blk_mq_end_request_batch`
- 1.0% `io_uring reap and wake: __io_submit_flush_completions`

## resident, items of 1000 B, 200,000 rows: the shard's cycles by part, 14.26 G

| Part | User, M | Kernel, M | Share |
| --- | ---: | ---: | ---: |
| merge | 5092.6 | 86.1 | 36.3% |
| encode | 2264.1 | 312.5 | 18.1% |
| capture | 2077.4 | 95.6 | 15.2% |
| other | 1187.1 | 634.3 | 12.8% |
| task | 1312.4 | 10.2 | 9.3% |
| writer | 24.9 | 627.0 | 4.6% |
| reactor | 120.2 | 414.3 | 3.7% |

Other threads on the shard's cpu: swapper 95.8 M.

### The merge's user cycles, 5092.6 M

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| the merge's own | 2576.9 | 50.6% |
| map cursor | 1216.5 | 23.9% |
| allocator | 679.6 | 13.3% |
| hand-out | 273.1 | 5.4% |
| copy | 217.5 | 4.3% |
| waves | 70.6 | 1.4% |
| pace | 27.8 | 0.5% |
| drop | 10.3 | 0.2% |
| fold | 10.1 | 0.2% |
| encode round trip | 10.1 | 0.2% |

Their leaves, the most cycles first:

- 48.9% `the merge's own: ?`
- 6.5% `map cursor: {async_fn#0}<shoal_core::server::tables::walk::PageMapReads>`
- 5.7% `map cursor: <shoal_core::server::tables::walk::reads::PageReads>::head::<shoal_core::server::tables::walk::PageM`
- 4.3% `copy: libc:memmove`
- 4.0% `map cursor: <shoal_core::server::tables::storage::fs::index::page::PageView>::change`
- 3.5% `allocator: libc:malloc`
- 2.4% `hand-out: {closure#3}`
- 2.2% `map cursor: <shoal_core::server::tables::storage::fs::index::Scan>::next_with::<shoal_core::server::tables::walk`
- 1.9% `allocator: remove<shoal_core::server::tables::partitions::RecordBytes, alloc::alloc::Global>`
- 1.6% `allocator: wrap_index`
- 1.2% `hand-out: shoal_core::server::tables::walk::whole`
- 1.2% `map cursor: <shoal_core::server::tables::storage::fs::index::Source>::next_with::<shoal_core::server::tables::wa`
- 1.1% `waves: core::ptr::drop_glue::<shoal_core::server::tables::walk::reads::ReadState>`
- 0.6% `map cursor: drop_glue<core::option::Option<shoal_core::server::tables::storage::fs::map::ChainEntry>>`
- 0.6% `map cursor: write<shoal_core::server::tables::walk::reads::Ahead>`

### The shard thread's kernel cycles, 2179.9 M

| Part | What the kernel was doing | Cycles, M | Share |
| --- | --- | ---: | ---: |
| writer | syscall entry and exit | 418.1 | 19.2% |
| other | clock syscall | 373.0 | 17.1% |
| reactor | io_uring submit | 202.2 | 9.3% |
| writer | interrupts | 153.8 | 7.1% |
| encode | clock syscall | 131.4 | 6.0% |
| encode | syscall entry and exit | 114.6 | 5.3% |
| other | syscall entry and exit | 99.9 | 4.6% |
| other | other | 80.9 | 3.7% |
| reactor | io_uring enter | 70.3 | 3.2% |
| merge | timers | 50.3 | 2.3% |
| other | interrupts | 45.5 | 2.1% |
| capture | timers | 40.8 | 1.9% |
| reactor | io_uring reap and wake | 40.5 | 1.9% |
| encode | other | 36.1 | 1.7% |
| other | timers | 35.0 | 1.6% |
| writer | sleep and wake | 34.8 | 1.6% |
| reactor | syscall entry and exit | 30.6 | 1.4% |
| reactor | timers | 30.3 | 1.4% |
| reactor | other | 30.2 | 1.4% |
| merge | interrupts | 25.5 | 1.2% |
| capture | clock syscall | 25.5 | 1.2% |
| encode | interrupts | 20.2 | 0.9% |
| writer | timers | 15.4 | 0.7% |
| capture | syscall entry and exit | 15.1 | 0.7% |
| encode | timers | 10.2 | 0.5% |

Their leaves, the most cycles first:

- 6.7% `other: entry_SYSRETQ_unsafe_stack`
- 4.1% `syscall entry and exit: kernel_init_pages`
- 3.9% `clock syscall: update_curr`
- 3.7% `clock syscall: task_sched_runtime`
- 3.4% `syscall entry and exit: _copy_from_iter`
- 3.0% `io_uring submit: io_wq_worker_cancel`
- 2.5% `interrupts: _raw_spin_unlock_irqrestore`
- 2.5% `syscall entry and exit: entry_SYSCALL_64_after_hwframe`
- 2.3% `clock syscall: _copy_to_user`
- 2.1% `syscall entry and exit: entry_SYSCALL_64`
- 1.8% `clock syscall: update_rq_clock`
- 1.6% `clock syscall: _task_rq_lock`
- 1.5% `clock syscall: _raw_spin_lock`
- 1.4% `clock syscall: cpuacct_charge`
- 1.4% `syscall entry and exit: arch_exit_to_user_mode_prepare.isra.0`
