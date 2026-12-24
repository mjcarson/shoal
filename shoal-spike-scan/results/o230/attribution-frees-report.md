# O230: what empties the pages beside a scan, 2 traced arms

Every figure is MiB a second beside the scan, the median of its rounds [least, greatest].

| Arm | Rounds | Seconds a round | Retired by their own thread's free | Freed across threads | Emptied back to their segment |
| --- | ---: | ---: | ---: | ---: | ---: |
| nonef | 1 | 5 | 149.82 [149.82, 149.82] | 90.33 [90.33, 90.33] | 82.66 [82.66, 82.66] |
| p25f | 2 | 30 | 37.28 [35.49, 39.06] | 24.41 [22.14, 26.68] | 23.15 [22.29, 24.02] |

## Retired by their own thread's free, by block size, bytes

Side (one build):

| Block size, bytes | p25f | nonef | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| 65536 | 25.34 [24.88, 25.80] | 101.60 [101.60, 101.60] | -76.26 |
| 3072 | 2.70 [2.56, 2.84] | 11.24 [11.24, 11.24] | -8.54 |
| 1024 | 2.48 [1.82, 3.13] | 8.19 [8.19, 8.19] | -5.71 |
| 12288 | 2.31 [2.28, 2.33] | 3.60 [3.60, 3.60] | -1.29 |
| 14336 | 1.67 [1.62, 1.72] | 6.60 [6.60, 6.60] | -4.93 |
| 4096 | 0.67 [0.63, 0.70] | 1.85 [1.85, 1.85] | -1.18 |
| 32768 | 0.38 [0.20, 0.55] | 7.50 [7.50, 7.50] | -7.12 |
| 2048 | 0.36 [0.35, 0.36] | 0.80 [0.80, 0.80] | -0.44 |


## Retired by their own thread's free, by family

Side (one build):

| Family | p25f | nonef | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| a scan answer's range | 8.21 [6.14, 10.28] | 20.61 [20.61, 20.61] | -12.40 |
| the walk | 7.57 [7.29, 7.84] | 16.25 [16.25, 16.25] | -8.68 |
| a rows page's chunk root | 4.22 [3.89, 4.55] | 10.89 [10.89, 10.89] | -6.67 |
| a scan page's own | 3.48 [3.35, 3.61] | 8.59 [8.59, 8.59] | -5.11 |
| the apply path | 3.20 [1.16, 5.25] | 22.64 [22.64, 22.64] | -19.43 |
| other: <glommio::executor::LocalExecutor>::run_task_queues | 2.26 [2.21, 2.31] | 3.74 [3.74, 3.74] | -1.47 |
| a connection's writer or reader | 1.44 [1.20, 1.69] | 20.60 [20.60, 20.60] | -19.16 |
| other: <glommio::executor::multitask::LocalExecutor>::spawn_and_run::<(), <shoal_core::server::sh | 1.33 [1.20, 1.45] | 5.05 [5.05, 5.05] | -3.72 |


## Freed across threads, by block size, bytes

Side (one build):

| Block size, bytes | p25f | nonef | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| 65536 | 21.55 [19.41, 23.69] | 83.10 [83.10, 83.10] | -61.55 |
| 2048 | 1.06 [1.05, 1.06] | 2.06 [2.06, 2.06] | -1.00 |
| 1280 | 0.68 [0.67, 0.70] | 1.36 [1.36, 1.36] | -0.68 |
| 32768 | 0.58 [0.53, 0.64] | 2.27 [2.27, 2.27] | -1.69 |
| 16384 | 0.18 [0.17, 0.19] | 0.69 [0.69, 0.69] | -0.51 |
| 128 | 0.07 [0.07, 0.07] | 0.13 [0.13, 0.13] | -0.06 |
| 768 | 0.07 [0.06, 0.07] | 0.15 [0.15, 0.15] | -0.09 |
| 8192 | 0.06 [0.05, 0.07] | 0.20 [0.20, 0.20] | -0.14 |


## Freed across threads, by family

Side (one build):

| Family | p25f | nonef | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| a scan answer's range | 22.40 [20.19, 24.62] | 86.18 [86.18, 86.18] | -63.78 |
| a connection's writer or reader | 1.08 [1.08, 1.09] | 2.10 [2.10, 2.10] | -1.01 |
| other: bytes::bytes::shared_drop | 0.72 [0.71, 0.73] | 1.38 [1.38, 1.38] | -0.66 |
| other: <shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start::{closure#0} | 0.06 [0.06, 0.06] | 0.16 [0.16, 0.16] | -0.10 |
| other: <crossbeam_channel::flavors::list::Channel<core::task::wake::Waker>>::try_recv | 0.05 [0.05, 0.05] | 0.09 [0.09, 0.09] | -0.04 |
| a rows page's chunk root | 0.04 [0.03, 0.04] | 0.14 [0.14, 0.14] | -0.10 |
| other: <alloc::collections::btree::map::IntoIter<alloc::vec::Vec<u8>, (u64, alloc::vec::Vec<u8>)> | 0.02 [0.00, 0.05] | 0.00 [0.00, 0.00] | +0.02 |
| other: <shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<shoal_spike_sca | 0.01 [0.01, 0.01] | 0.02 [0.02, 0.02] | -0.01 |


## Emptied back to their segment, by block size, bytes

Side (one build):

| Block size, bytes | p25f | nonef | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| 65536 | 19.18 [18.18, 20.17] | 63.30 [63.30, 63.30] | -44.12 |
| 14336 | 1.34 [1.27, 1.42] | 4.80 [4.80, 4.80] | -3.46 |
| 1024 | 0.96 [0.43, 1.50] | 4.65 [4.65, 4.65] | -3.69 |
| 160 | 0.25 [0.00, 0.51] | 1.84 [1.84, 1.84] | -1.58 |
| 448 | 0.25 [0.00, 0.49] | 1.77 [1.77, 1.77] | -1.53 |
| 6144 | 0.22 [0.20, 0.24] | 0.50 [0.50, 0.50] | -0.28 |
| 655360 | 0.17 [0.00, 0.33] | 1.20 [1.20, 1.20] | -1.03 |
| 2048 | 0.14 [0.13, 0.15] | 0.40 [0.40, 0.40] | -0.26 |


## Emptied back to their segment, by family

Side (one build):

| Family | p25f | nonef | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| a scan answer's range | 8.34 [6.20, 10.48] | 21.20 [21.20, 21.20] | -12.86 |
| the walk | 3.89 [3.64, 4.14] | 4.81 [4.81, 4.81] | -0.92 |
| a rows page's chunk root | 3.60 [3.27, 3.92] | 6.26 [6.26, 6.26] | -2.67 |
| the apply path | 2.36 [0.47, 4.26] | 17.66 [17.66, 17.66] | -15.30 |
| a scan page's own | 1.39 [1.38, 1.40] | 1.56 [1.56, 1.56] | -0.17 |
| other: <glommio::task::raw::RawTask<<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>> | 0.74 [0.63, 0.84] | 1.00 [1.00, 1.00] | -0.26 |
| a connection's writer or reader | 0.73 [0.59, 0.88] | 10.82 [10.82, 10.82] | -10.09 |
| other: <alloc::collections::btree::node::NodeRef<alloc::collections::btree::node::marker::Owned,  | 0.34 [0.30, 0.37] | 3.31 [3.31, 3.31] | -2.98 |


## The heaviest stacks retired by their own thread's free, beside the paced scan (p25f)

- side -, 5.14 MiB a second, a scan answer's range:
  - `core::ptr::drop_glue::<shoal_core::server::objects::range::RangeParts>`
  - `<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>> as core::future::future::Future>::poll`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>>, (), <glommio`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
  - `<std::sys::thread::unix::Thread>::new::thread_start`
- side -, 3.07 MiB a second, a scan answer's range:
  - `core::ptr::drop_glue::<shoal_core::server::objects::range::RangeParts>`
  - `<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>> as core::future::future::Future>::poll`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>>, (), <glommio`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
  - `<std::sys::thread::unix::Thread>::new::thread_start`
- side -, 1.55 MiB a second, a rows page's chunk root:
  - `<rkyv::util::alloc::aligned_vec::AlignedVec>::do_reserve`
  - `<rkyv::util::ser_vec::SerVec<shoal_proto::shared::row_ref::RowRefResolver<shoal_spike_scan::Tagged>>>::with_capacity::<rancor::Strategy<rkyv::ser::Serializer<rk`
  - `<shoal_core::server::tables::walk::rows::RowsRef<shoal_spike_scan::Tagged> as rkyv::traits::SerializeUnsized<rancor::Strategy<rkyv::ser::Serializer<rkyv::util::`
  - `rkyv::api::high::to_bytes_in_with_alloc::<rkyv::util::alloc::aligned_vec::AlignedVec, rkyv::ser::allocator::alloc::ArenaHandle, rancor::Error, shoal_core::serve`
  - `<std::thread::local::LocalKey<core::cell::Cell<core::option::Option<rkyv::ser::allocator::alloc::Arena>>>>::with::<rkyv::util::alloc::arena::detail::with_arena<`
  - `shoal_core::server::tables::walk::rows::write_chunk::<shoal_spike_scan::Tagged>::{closure#0}`
  - `<shoal_spike_scan::ScanLab as shoal_core::server::database::ShoalDatabase>::scan_rows::{closure#3}`
  - `<shoal_core::server::shard::scan::PageTask<shoal_spike_scan::ScanLab>>::walk_span::{closure#0}`
- side -, 1.27 MiB a second, a rows page's chunk root:
  - `<rkyv::util::alloc::aligned_vec::AlignedVec>::do_reserve`
  - `<rkyv::util::ser_vec::SerVec<shoal_proto::shared::row_ref::RowRefResolver<shoal_spike_scan::Tagged>>>::with_capacity::<rancor::Strategy<rkyv::ser::Serializer<rk`
  - `<shoal_core::server::tables::walk::rows::RowsRef<shoal_spike_scan::Tagged> as rkyv::traits::SerializeUnsized<rancor::Strategy<rkyv::ser::Serializer<rkyv::util::`
  - `rkyv::api::high::to_bytes_in_with_alloc::<rkyv::util::alloc::aligned_vec::AlignedVec, rkyv::ser::allocator::alloc::ArenaHandle, rancor::Error, shoal_core::serve`
  - `<std::thread::local::LocalKey<core::cell::Cell<core::option::Option<rkyv::ser::allocator::alloc::Arena>>>>::with::<rkyv::util::alloc::arena::detail::with_arena<`
  - `shoal_core::server::tables::walk::rows::write_chunk::<shoal_spike_scan::Tagged>::{closure#0}`
  - `<shoal_spike_scan::ScanLab as shoal_core::server::database::ShoalDatabase>::scan_rows::{closure#3}`
  - `<shoal_core::server::shard::scan::PageTask<shoal_spike_scan::ScanLab>>::walk_span::{closure#0}`
- side -, 1.16 MiB a second, other: <glommio::executor::LocalExecutor>::run_task_queues:
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
  - `<std::sys::thread::unix::Thread>::new::thread_start`
  - `0x79fd394a3eda`
  - `0x79fd3953770c`
- side -, 1.11 MiB a second, the walk:
  - `<alloc::raw_vec::RawVecInner>::finish_grow`
  - `<alloc::raw_vec::RawVec<openraft::engine::respond_command::PendingRespond<shoal_core::server::control::types::ControlConfig, openraft::raft_state::io_state::io_`
  - `<alloc::collections::vec_deque::VecDeque<openraft::engine::respond_command::PendingRespond<shoal_core::server::control::types::ControlConfig, openraft::raft_sta`
  - `<shoal_core::server::tables::storage::fs::index::run::RunCursor>::take_cached`
  - `<shoal_core::server::tables::storage::fs::index::Source>::next_with::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
  - `<shoal_core::server::tables::storage::fs::index::Scan>::next_with::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
  - `<shoal_core::server::tables::walk::ArchivedWalk>::next_with::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
  - `<shoal_core::server::tables::walk::reads::PageReads>::head::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
- side -, 1.11 MiB a second, other: <glommio::executor::LocalExecutor>::run_task_queues:
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
  - `<std::sys::thread::unix::Thread>::new::thread_start`
  - `0x7e8d07aa3eda`
  - `0x7e8d07b3770c`
- side -, 1.05 MiB a second, the walk:
  - `<shoal_core::server::tables::walk::PendingWalk>::encode_in_steps::{closure#0}`
  - `<shoal_core::server::tables::walk::PendingWalk>::finish::{closure#0}::{closure#0}::{closure#0}`
  - `<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::walk::PendingWalk>::finish::{closure#0}>> as core::future::future::Future>::poll`
  - `<shoal_core::server::step_clock::PolledCpu<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::walk::PendingWalk>::finish::{closure#0}>>> as core::fut`
  - `<glommio::task::raw::RawTask<<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start_reads::{closure#3}, (), <glommio::executor::multitask::LocalEx`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`


## The heaviest stacks freed across threads, beside the paced scan (p25f)

- side -, 12.30 MiB a second, a scan answer's range:
  - `<alloc::vec::Vec<shoal_core::server::objects::range::RangePart> as core::ops::drop::Drop>::drop`
  - `core::ptr::drop_glue::<shoal_core::server::objects::range::RangeParts>`
  - `<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>> as core::future::future::Future>::poll`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>>, (), <glommio`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
- side -, 10.09 MiB a second, a scan answer's range:
  - `<alloc::vec::Vec<shoal_core::server::objects::range::RangePart> as core::ops::drop::Drop>::drop`
  - `core::ptr::drop_glue::<shoal_core::server::objects::range::RangeParts>`
  - `<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>> as core::future::future::Future>::poll`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>>, (), <glommio`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
- side -, 0.54 MiB a second, a connection's writer or reader:
  - `shoal_core::server::shard::answered::<shoal_spike_scan::ScanLab>`
  - `shoal_core::server::shard::write_whole::<shoal_spike_scan::ScanLab>::{closure#0}`
  - `<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>> as core::future::future::Future>::poll`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>>, (), <glommio`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
- side -, 0.54 MiB a second, a connection's writer or reader:
  - `shoal_core::server::shard::answered::<shoal_spike_scan::ScanLab>`
  - `shoal_core::server::shard::write_whole::<shoal_spike_scan::ScanLab>::{closure#0}`
  - `<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>> as core::future::future::Future>::poll`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>>, (), <glommio`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
- side -, 0.36 MiB a second, other: bytes::bytes::shared_drop:
  - `bytes::bytes::shared_drop`
  - `<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start::{closure#0}`
  - `<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>::{clos`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
- side -, 0.36 MiB a second, other: bytes::bytes::shared_drop:
  - `bytes::bytes::shared_drop`
  - `<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start::{closure#0}`
  - `<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>::{clos`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
- side -, 0.03 MiB a second, other: <shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start::{closure#0}:
  - `<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start::{closure#0}`
  - `<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>::{clos`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
  - `<std::sys::thread::unix::Thread>::new::thread_start`
- side -, 0.03 MiB a second, other: <shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start::{closure#0}:
  - `<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start::{closure#0}`
  - `<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>::{clos`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
  - `<std::sys::thread::unix::Thread>::new::thread_start`


## The heaviest stacks emptied back to their segment, beside the paced scan (p25f)

- side -, 5.24 MiB a second, a scan answer's range:
  - `core::ptr::drop_glue::<shoal_core::server::objects::range::RangeParts>`
  - `<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>> as core::future::future::Future>::poll`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>>, (), <glommio`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
  - `<std::sys::thread::unix::Thread>::new::thread_start`
- side -, 3.10 MiB a second, a scan answer's range:
  - `core::ptr::drop_glue::<shoal_core::server::objects::range::RangeParts>`
  - `<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>> as core::future::future::Future>::poll`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>>, (), <glommio`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
  - `<std::sys::thread::unix::Thread>::new::thread_start`
- side -, 1.19 MiB a second, a rows page's chunk root:
  - `<rkyv::util::alloc::aligned_vec::AlignedVec>::do_reserve`
  - `<rkyv::util::ser_vec::SerVec<shoal_proto::shared::row_ref::RowRefResolver<shoal_spike_scan::Tagged>>>::with_capacity::<rancor::Strategy<rkyv::ser::Serializer<rk`
  - `<shoal_core::server::tables::walk::rows::RowsRef<shoal_spike_scan::Tagged> as rkyv::traits::SerializeUnsized<rancor::Strategy<rkyv::ser::Serializer<rkyv::util::`
  - `rkyv::api::high::to_bytes_in_with_alloc::<rkyv::util::alloc::aligned_vec::AlignedVec, rkyv::ser::allocator::alloc::ArenaHandle, rancor::Error, shoal_core::serve`
  - `<std::thread::local::LocalKey<core::cell::Cell<core::option::Option<rkyv::ser::allocator::alloc::Arena>>>>::with::<rkyv::util::alloc::arena::detail::with_arena<`
  - `shoal_core::server::tables::walk::rows::write_chunk::<shoal_spike_scan::Tagged>::{closure#0}`
  - `<shoal_spike_scan::ScanLab as shoal_core::server::database::ShoalDatabase>::scan_rows::{closure#3}`
  - `<shoal_core::server::shard::scan::PageTask<shoal_spike_scan::ScanLab>>::walk_span::{closure#0}`
- side -, 1.00 MiB a second, a rows page's chunk root:
  - `<rkyv::util::alloc::aligned_vec::AlignedVec>::do_reserve`
  - `<rkyv::util::ser_vec::SerVec<shoal_proto::shared::row_ref::RowRefResolver<shoal_spike_scan::Tagged>>>::with_capacity::<rancor::Strategy<rkyv::ser::Serializer<rk`
  - `<shoal_core::server::tables::walk::rows::RowsRef<shoal_spike_scan::Tagged> as rkyv::traits::SerializeUnsized<rancor::Strategy<rkyv::ser::Serializer<rkyv::util::`
  - `rkyv::api::high::to_bytes_in_with_alloc::<rkyv::util::alloc::aligned_vec::AlignedVec, rkyv::ser::allocator::alloc::ArenaHandle, rancor::Error, shoal_core::serve`
  - `<std::thread::local::LocalKey<core::cell::Cell<core::option::Option<rkyv::ser::allocator::alloc::Arena>>>>::with::<rkyv::util::alloc::arena::detail::with_arena<`
  - `shoal_core::server::tables::walk::rows::write_chunk::<shoal_spike_scan::Tagged>::{closure#0}`
  - `<shoal_spike_scan::ScanLab as shoal_core::server::database::ShoalDatabase>::scan_rows::{closure#3}`
  - `<shoal_core::server::shard::scan::PageTask<shoal_spike_scan::ScanLab>>::walk_span::{closure#0}`
- side -, 0.72 MiB a second, the walk:
  - `<alloc::raw_vec::RawVecInner>::finish_grow`
  - `<alloc::raw_vec::RawVec<openraft::engine::respond_command::PendingRespond<shoal_core::server::control::types::ControlConfig, openraft::raft_state::io_state::io_`
  - `<alloc::collections::vec_deque::VecDeque<openraft::engine::respond_command::PendingRespond<shoal_core::server::control::types::ControlConfig, openraft::raft_sta`
  - `<shoal_core::server::tables::storage::fs::index::run::RunCursor>::take_cached`
  - `<shoal_core::server::tables::storage::fs::index::Source>::next_with::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
  - `<shoal_core::server::tables::storage::fs::index::Scan>::next_with::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
  - `<shoal_core::server::tables::walk::ArchivedWalk>::next_with::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
  - `<shoal_core::server::tables::walk::reads::PageReads>::head::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
- side -, 0.65 MiB a second, the walk:
  - `<shoal_core::server::tables::walk::PendingWalk>::ask_step::{closure#0}`
  - `<shoal_core::server::tables::walk::PendingWalk>::encode_in_steps::{closure#0}`
  - `<shoal_core::server::tables::walk::PendingWalk>::finish::{closure#0}::{closure#0}::{closure#0}`
  - `<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::walk::PendingWalk>::finish::{closure#0}>> as core::future::future::Future>::poll`
  - `<shoal_core::server::step_clock::PolledCpu<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::walk::PendingWalk>::finish::{closure#0}>>> as core::fut`
  - `<glommio::task::raw::RawTask<<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start_reads::{closure#3}, (), <glommio::executor::multitask::LocalEx`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
- side -, 0.61 MiB a second, the walk:
  - `<alloc::raw_vec::RawVecInner>::finish_grow`
  - `<alloc::raw_vec::RawVec<openraft::engine::respond_command::PendingRespond<shoal_core::server::control::types::ControlConfig, openraft::raft_state::io_state::io_`
  - `<alloc::collections::vec_deque::VecDeque<openraft::engine::respond_command::PendingRespond<shoal_core::server::control::types::ControlConfig, openraft::raft_sta`
  - `<shoal_core::server::tables::storage::fs::index::run::RunCursor>::take_cached`
  - `<shoal_core::server::tables::storage::fs::index::Source>::next_with::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
  - `<shoal_core::server::tables::storage::fs::index::Scan>::next_with::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
  - `<shoal_core::server::tables::walk::ArchivedWalk>::next_with::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
  - `<shoal_core::server::tables::walk::reads::PageReads>::head::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
- side -, 0.55 MiB a second, the apply path:
  - `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<shoal_spike_scan::Cell>, shoa`
  - `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<shoal_spike_scan::Cell>, shoa`
  - `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<shoal_spike_scan::Cell>, shoa`
  - `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<shoal_spike_scan::Cell>, shoa`
  - `<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_compactor<shoal_core::server::t`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`

