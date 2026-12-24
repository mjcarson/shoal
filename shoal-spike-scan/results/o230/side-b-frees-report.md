# O230: what empties the pages beside a scan, 1 traced arms

Every figure is MiB a second beside the scan, the median of its rounds [least, greatest].

| Arm | Rounds | Seconds a round | Retired by their own thread's free | Freed across threads | Emptied back to their segment |
| --- | ---: | ---: | ---: | ---: | ---: |
| p25f | 1 | 30 | 120.72 [120.72, 120.72] | 21.27 [21.27, 21.27] | 29.58 [29.58, 29.58] |

## Retired by their own thread's free, by block size, bytes

Side (one build):

| Block size, bytes | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| 32768 | 80.38 [80.38, 80.38] | - | +80.38 |
| 65536 | 26.50 [26.50, 26.50] | - | +26.50 |
| 1024 | 2.98 [2.98, 2.98] | - | +2.98 |
| 3072 | 2.52 [2.52, 2.52] | - | +2.52 |
| 12288 | 1.85 [1.85, 1.85] | - | +1.85 |
| 14336 | 1.73 [1.73, 1.73] | - | +1.73 |
| 4096 | 1.72 [1.72, 1.72] | - | +1.72 |
| 160 | 0.50 [0.50, 0.50] | - | +0.50 |


## Retired by their own thread's free, by family

Side (one build):

| Family | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| a rows page's chunk root | 79.17 [79.17, 79.17] | - | +79.17 |
| a scan answer's range | 11.75 [11.75, 11.75] | - | +11.75 |
| the walk | 7.44 [7.44, 7.44] | - | +7.44 |
| the apply path | 5.61 [5.61, 5.61] | - | +5.61 |
| a scan page's own | 4.78 [4.78, 4.78] | - | +4.78 |
| other: <glommio::executor::LocalExecutor>::run_task_queues | 1.77 [1.77, 1.77] | - | +1.77 |
| a connection's writer or reader | 1.57 [1.57, 1.57] | - | +1.57 |
| other: <glommio::task::raw::RawTask<<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>> | 1.23 [1.23, 1.23] | - | +1.23 |


## Freed across threads, by block size, bytes

Side (one build):

| Block size, bytes | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| 65536 | 18.57 [18.57, 18.57] | - | +18.57 |
| 2048 | 1.04 [1.04, 1.04] | - | +1.04 |
| 1280 | 0.67 [0.67, 0.67] | - | +0.67 |
| 32768 | 0.51 [0.51, 0.51] | - | +0.51 |
| 16384 | 0.17 [0.17, 0.17] | - | +0.17 |
| 128 | 0.06 [0.06, 0.06] | - | +0.06 |
| 8192 | 0.05 [0.05, 0.05] | - | +0.05 |
| 768 | 0.05 [0.05, 0.05] | - | +0.05 |


## Freed across threads, by family

Side (one build):

| Family | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| a scan answer's range | 19.32 [19.32, 19.32] | - | +19.32 |
| a connection's writer or reader | 1.07 [1.07, 1.07] | - | +1.07 |
| other: bytes::bytes::shared_drop | 0.71 [0.71, 0.71] | - | +0.71 |
| other: <shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start::{closure#0} | 0.06 [0.06, 0.06] | - | +0.06 |
| other: <crossbeam_channel::flavors::list::Channel<core::task::wake::Waker>>::try_recv | 0.05 [0.05, 0.05] | - | +0.05 |
| a rows page's chunk root | 0.04 [0.04, 0.04] | - | +0.04 |
| other: <shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<shoal_spike_sca | 0.01 [0.01, 0.01] | - | +0.01 |
| other: <shoal_core::server::tables::storage::PendingResponse<shoal_spike_scan::Cell>>::get | 0.01 [0.01, 0.01] | - | +0.01 |


## Emptied back to their segment, by block size, bytes

Side (one build):

| Block size, bytes | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| 65536 | 21.92 [21.92, 21.92] | - | +21.92 |
| 32768 | 2.02 [2.02, 2.02] | - | +2.02 |
| 14336 | 1.50 [1.50, 1.50] | - | +1.50 |
| 1024 | 1.41 [1.41, 1.41] | - | +1.41 |
| 160 | 0.50 [0.50, 0.50] | - | +0.50 |
| 448 | 0.49 [0.49, 0.49] | - | +0.49 |
| 655360 | 0.33 [0.33, 0.33] | - | +0.33 |
| 1310720 | 0.25 [0.25, 0.25] | - | +0.25 |


## Emptied back to their segment, by family

Side (one build):

| Family | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| a scan answer's range | 11.87 [11.87, 11.87] | - | +11.87 |
| a rows page's chunk root | 5.06 [5.06, 5.06] | - | +5.06 |
| the apply path | 4.08 [4.08, 4.08] | - | +4.08 |
| the walk | 3.40 [3.40, 3.40] | - | +3.40 |
| a scan page's own | 1.26 [1.26, 1.26] | - | +1.26 |
| a connection's writer or reader | 0.77 [0.77, 0.77] | - | +0.77 |
| other: <glommio::task::raw::RawTask<<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>> | 0.70 [0.70, 0.70] | - | +0.70 |
| other: <alloc::collections::btree::node::NodeRef<alloc::collections::btree::node::marker::Owned,  | 0.57 [0.57, 0.57] | - | +0.57 |


## The heaviest stacks retired by their own thread's free, beside the paced scan (p25f)

- side -, 74.59 MiB a second, a rows page's chunk root:
  - `<rkyv::util::alloc::aligned_vec::AlignedVec>::do_reserve`
  - `<rkyv::util::ser_vec::SerVec<shoal_proto::shared::row_ref::RowRefResolver<shoal_spike_scan::Tagged>>>::with_capacity::<rancor::Strategy<rkyv::ser::Serializer<rk`
  - `<shoal_core::server::tables::walk::rows::RowsRef<shoal_spike_scan::Tagged> as rkyv::traits::SerializeUnsized<rancor::Strategy<rkyv::ser::Serializer<rkyv::util::`
  - `rkyv::api::high::to_bytes_in_with_alloc::<rkyv::util::alloc::aligned_vec::AlignedVec, rkyv::ser::allocator::alloc::ArenaHandle, rancor::Error, shoal_core::serve`
  - `<std::thread::local::LocalKey<core::cell::Cell<core::option::Option<rkyv::ser::allocator::alloc::Arena>>>>::with::<rkyv::util::alloc::arena::detail::with_arena<`
  - `<shoal_core::server::tables::walk::kept_roots::KeptRoot>::write::<rancor::Error, <shoal_core::server::tables::walk::rows::Gathering<shoal_spike_scan::Tagged>>::`
  - `shoal_core::server::tables::walk::rows::write_chunk::<shoal_spike_scan::Tagged>::{closure#0}`
  - `<shoal_spike_scan::ScanLab as shoal_core::server::database::ShoalDatabase>::scan_rows::{closure#3}`
- side -, 11.75 MiB a second, a scan answer's range:
  - `core::ptr::drop_glue::<bytes::bytes::Owned<shoal_core::server::tables::walk::kept_roots::KeptRoot>>`
  - `bytes::bytes::owned_box_and_drop::<shoal_core::server::tables::walk::kept_roots::KeptRoot>`
  - `<alloc::vec::Vec<shoal_core::server::objects::range::RangePart> as core::ops::drop::Drop>::drop`
  - `core::ptr::drop_glue::<shoal_core::server::objects::range::RangeParts>`
  - `<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>> as core::future::future::Future>::poll`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>>, (), <glommio`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
- side -, 3.73 MiB a second, a rows page's chunk root:
  - `<rkyv::util::alloc::aligned_vec::AlignedVec>::do_reserve`
  - `<rkyv::util::ser_vec::SerVec<shoal_proto::shared::row_ref::RowRefResolver<shoal_spike_scan::Tagged>>>::with_capacity::<rancor::Strategy<rkyv::ser::Serializer<rk`
  - `<shoal_core::server::tables::walk::rows::RowsRef<shoal_spike_scan::Tagged> as rkyv::traits::SerializeUnsized<rancor::Strategy<rkyv::ser::Serializer<rkyv::util::`
  - `rkyv::api::high::to_bytes_in_with_alloc::<rkyv::util::alloc::aligned_vec::AlignedVec, rkyv::ser::allocator::alloc::ArenaHandle, rancor::Error, shoal_core::serve`
  - `<std::thread::local::LocalKey<core::cell::Cell<core::option::Option<rkyv::ser::allocator::alloc::Arena>>>>::with::<rkyv::util::alloc::arena::detail::with_arena<`
  - `<shoal_core::server::tables::walk::kept_roots::KeptRoot>::write::<rancor::Error, <shoal_core::server::tables::walk::rows::Gathering<shoal_spike_scan::Tagged>>::`
  - `shoal_core::server::tables::walk::rows::write_chunk::<shoal_spike_scan::Tagged>::{closure#0}`
  - `<shoal_spike_scan::ScanLab as shoal_core::server::database::ShoalDatabase>::scan_rows::{closure#3}`
- side -, 3.45 MiB a second, a scan page's own:
  - `<shoal_core::server::shard::scan::PageTask<shoal_spike_scan::ScanLab>>::walk_span::{closure#0}`
  - `<shoal_core::server::shard::scan::PageTask<shoal_spike_scan::ScanLab>>::run::{closure#0}::{closure#0}`
  - `<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::shard::scan::PageTask<shoal_spike_scan::ScanLab>>::run::{closure#0}>> as core::future::future::Future>::p`
  - `<shoal_core::server::step_clock::PolledCpu<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::shard::scan::PageTask<shoal_spike_scan::ScanLab>>::run::{closur`
  - `<glommio::task::raw::RawTask<<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start_scan::{closure#10}, (), <glommio::executor::multitask::LocalEx`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
- side -, 2.03 MiB a second, the walk:
  - `<shoal_core::server::tables::walk::PendingWalk>::encode_in_steps::{closure#0}`
  - `<shoal_core::server::tables::walk::PendingWalk>::finish::{closure#0}::{closure#0}::{closure#0}`
  - `<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::walk::PendingWalk>::finish::{closure#0}>> as core::future::future::Future>::poll`
  - `<shoal_core::server::step_clock::PolledCpu<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::walk::PendingWalk>::finish::{closure#0}>>> as core::fut`
  - `<glommio::task::raw::RawTask<<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start_reads::{closure#3}, (), <glommio::executor::multitask::LocalEx`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
- side -, 1.77 MiB a second, other: <glommio::executor::LocalExecutor>::run_task_queues:
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
  - `<std::sys::thread::unix::Thread>::new::thread_start`
  - `0x771c6cca3eda`
  - `0x771c6cd3770c`
- side -, 1.62 MiB a second, the walk:
  - `<alloc::raw_vec::RawVecInner>::finish_grow`
  - `<alloc::raw_vec::RawVec<((u64, shoal_proto::shared::poolmap::PlacementGroup), shoal_proto::shared::placement_state::PgState)>>::grow_one`
  - `<alloc::collections::vec_deque::VecDeque<core::result::Result<shoal_core::server::control::types::ControlResponse, alloc::string::String>>>::grow`
  - `<shoal_core::server::tables::storage::fs::index::run::RunCursor>::take_cached`
  - `<shoal_core::server::tables::storage::fs::index::Source>::next_with::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
  - `<shoal_core::server::tables::storage::fs::index::Scan>::next_with::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
  - `<shoal_core::server::tables::walk::ArchivedWalk>::next_with::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
  - `<shoal_core::server::tables::walk::reads::PageReads>::head::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
- side -, 1.15 MiB a second, other: <glommio::executor::multitask::LocalExecutor>::spawn_and_run::<(), <shoal_core::server::sh:
  - `<glommio::executor::multitask::LocalExecutor>::spawn_and_run::<(), <shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::route_scan::{closure#0}>`
  - `<glommio::executor::LocalExecutor>::spawn::<(), <shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::route_scan::{closure#0}>`
  - `<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::route_scan`
  - `<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::handle_scan`
  - `<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start::{closure#0}`
  - `<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>::{clos`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal`
  - `<glommio::executor::LocalExecutor>::run_task_queues`


## The heaviest stacks freed across threads, beside the paced scan (p25f)

- side -, 19.32 MiB a second, a scan answer's range:
  - `<shoal_core::server::tables::walk::kept_roots::KeptRoot as core::ops::drop::Drop>::drop`
  - `core::ptr::drop_glue::<bytes::bytes::Owned<shoal_core::server::tables::walk::kept_roots::KeptRoot>>`
  - `bytes::bytes::owned_box_and_drop::<shoal_core::server::tables::walk::kept_roots::KeptRoot>`
  - `<alloc::vec::Vec<shoal_core::server::objects::range::RangePart> as core::ops::drop::Drop>::drop`
  - `core::ptr::drop_glue::<shoal_core::server::objects::range::RangeParts>`
  - `<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>> as core::future::future::Future>::poll`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>>, (), <glommio`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
- side -, 1.07 MiB a second, a connection's writer or reader:
  - `shoal_core::server::shard::answered::<shoal_spike_scan::ScanLab>`
  - `shoal_core::server::shard::write_whole::<shoal_spike_scan::ScanLab>::{closure#0}`
  - `<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>> as core::future::future::Future>::poll`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>>, (), <glommio`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
- side -, 0.71 MiB a second, other: bytes::bytes::shared_drop:
  - `bytes::bytes::shared_drop`
  - `<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start::{closure#0}`
  - `<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>::{clos`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
- side -, 0.06 MiB a second, other: <shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start::{closure#0}:
  - `<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start::{closure#0}`
  - `<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>::{clos`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
  - `<std::sys::thread::unix::Thread>::new::thread_start`
- side -, 0.04 MiB a second, other: <crossbeam_channel::flavors::list::Channel<core::task::wake::Waker>>::try_recv:
  - `<crossbeam_channel::flavors::list::Channel<core::task::wake::Waker>>::try_recv`
  - `<crossbeam_channel::channel::Receiver<core::task::wake::Waker>>::try_recv`
  - `<glommio::sys::SleepNotifier>::process_foreign_wakes`
  - `<glommio::reactor::Reactor>::process_shared_channels`
  - `<glommio::parking::Parker>::park`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
- side -, 0.04 MiB a second, a rows page's chunk root:
  - `<shoal_core::server::tables::walk::rows::RowsBody>::into_range`
  - `shoal_core::server::shard::scan::scan_reply`
  - `<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::handle_scan_frame::{closure#0}::{closure#0}::{closure#0}>> as c`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::handle_scan_frame::{closure#0}::{cl`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
  - `<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>`
- side -, 0.01 MiB a second, a scan answer's range:
  - `core::ptr::drop_glue::<shoal_core::server::tables::walk::body::AnswerHolds>`
  - `<alloc::sync::Arc<dyn core::any::Any + core::marker::Sync + core::marker::Send>>::drop_slow`
  - `core::ptr::drop_glue::<shoal_core::server::objects::range::RangeParts>`
  - `<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>> as core::future::future::Future>::poll`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>>, (), <glommio`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`
- side -, 0.01 MiB a second, other: <shoal_core::server::tables::storage::PendingResponse<shoal_spike_scan::Cell>>::get:
  - `<shoal_core::server::tables::storage::PendingResponse<shoal_spike_scan::Cell>>::get`
  - `<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::handle_flushed::{closure#0}`
  - `<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start::{closure#0}`
  - `<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_scan::ScanLab>::{clos`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
  - `std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<shoal_spike_sca`


## The heaviest stacks emptied back to their segment, beside the paced scan (p25f)

- side -, 11.87 MiB a second, a scan answer's range:
  - `core::ptr::drop_glue::<bytes::bytes::Owned<shoal_core::server::tables::walk::kept_roots::KeptRoot>>`
  - `bytes::bytes::owned_box_and_drop::<shoal_core::server::tables::walk::kept_roots::KeptRoot>`
  - `<alloc::vec::Vec<shoal_core::server::objects::range::RangePart> as core::ops::drop::Drop>::drop`
  - `core::ptr::drop_glue::<shoal_core::server::objects::range::RangeParts>`
  - `<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>> as core::future::future::Future>::poll`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<shoal_core::server::shard::client_tx_relay<shoal_spike_scan::ScanLab>::{closure#0}>>, (), <glommio`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
- side -, 2.47 MiB a second, a rows page's chunk root:
  - `<rkyv::util::alloc::aligned_vec::AlignedVec>::do_reserve`
  - `<rkyv::util::ser_vec::SerVec<shoal_proto::shared::row_ref::RowRefResolver<shoal_spike_scan::Tagged>>>::with_capacity::<rancor::Strategy<rkyv::ser::Serializer<rk`
  - `<shoal_core::server::tables::walk::rows::RowsRef<shoal_spike_scan::Tagged> as rkyv::traits::SerializeUnsized<rancor::Strategy<rkyv::ser::Serializer<rkyv::util::`
  - `rkyv::api::high::to_bytes_in_with_alloc::<rkyv::util::alloc::aligned_vec::AlignedVec, rkyv::ser::allocator::alloc::ArenaHandle, rancor::Error, shoal_core::serve`
  - `<std::thread::local::LocalKey<core::cell::Cell<core::option::Option<rkyv::ser::allocator::alloc::Arena>>>>::with::<rkyv::util::alloc::arena::detail::with_arena<`
  - `<shoal_core::server::tables::walk::kept_roots::KeptRoot>::write::<rancor::Error, <shoal_core::server::tables::walk::rows::Gathering<shoal_spike_scan::Tagged>>::`
  - `shoal_core::server::tables::walk::rows::write_chunk::<shoal_spike_scan::Tagged>::{closure#0}`
  - `<shoal_spike_scan::ScanLab as shoal_core::server::database::ShoalDatabase>::scan_rows::{closure#3}`
- side -, 1.11 MiB a second, the apply path:
  - `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<shoal_spike_scan::Cell>, shoa`
  - `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<shoal_spike_scan::Cell>, shoa`
  - `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<shoal_spike_scan::Cell>, shoa`
  - `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<shoal_spike_scan::Cell>, shoa`
  - `<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_compactor<shoal_core::server::t`
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
- side -, 1.08 MiB a second, a rows page's chunk root:
  - `<rkyv::util::alloc::aligned_vec::AlignedVec>::do_reserve`
  - `<rkyv::util::ser_vec::SerVec<shoal_proto::shared::row_ref::RowRefResolver<shoal_spike_scan::Tagged>>>::with_capacity::<rancor::Strategy<rkyv::ser::Serializer<rk`
  - `<shoal_core::server::tables::walk::rows::RowsRef<shoal_spike_scan::Tagged> as rkyv::traits::SerializeUnsized<rancor::Strategy<rkyv::ser::Serializer<rkyv::util::`
  - `rkyv::api::high::to_bytes_in_with_alloc::<rkyv::util::alloc::aligned_vec::AlignedVec, rkyv::ser::allocator::alloc::ArenaHandle, rancor::Error, shoal_core::serve`
  - `<std::thread::local::LocalKey<core::cell::Cell<core::option::Option<rkyv::ser::allocator::alloc::Arena>>>>::with::<rkyv::util::alloc::arena::detail::with_arena<`
  - `<shoal_core::server::tables::walk::kept_roots::KeptRoot>::write::<rancor::Error, <shoal_core::server::tables::walk::rows::Gathering<shoal_spike_scan::Tagged>>::`
  - `shoal_core::server::tables::walk::rows::write_chunk::<shoal_spike_scan::Tagged>::{closure#0}`
  - `<shoal_spike_scan::ScanLab as shoal_core::server::database::ShoalDatabase>::scan_rows::{closure#3}`
- side -, 0.98 MiB a second, a rows page's chunk root:
  - `<rkyv::util::alloc::aligned_vec::AlignedVec>::do_reserve`
  - `<rkyv::util::ser_vec::SerVec<shoal_proto::shared::row_ref::RowRefResolver<shoal_spike_scan::Tagged>>>::with_capacity::<rancor::Strategy<rkyv::ser::Serializer<rk`
  - `<shoal_core::server::tables::walk::rows::RowsRef<shoal_spike_scan::Tagged> as rkyv::traits::SerializeUnsized<rancor::Strategy<rkyv::ser::Serializer<rkyv::util::`
  - `rkyv::api::high::to_bytes_in_with_alloc::<rkyv::util::alloc::aligned_vec::AlignedVec, rkyv::ser::allocator::alloc::ArenaHandle, rancor::Error, shoal_core::serve`
  - `<std::thread::local::LocalKey<core::cell::Cell<core::option::Option<rkyv::ser::allocator::alloc::Arena>>>>::with::<rkyv::util::alloc::arena::detail::with_arena<`
  - `<shoal_core::server::tables::walk::kept_roots::KeptRoot>::write::<rancor::Error, <shoal_core::server::tables::walk::rows::Gathering<shoal_spike_scan::Tagged>>::`
  - `shoal_core::server::tables::walk::rows::write_chunk::<shoal_spike_scan::Tagged>::{closure#0}`
  - `<shoal_spike_scan::ScanLab as shoal_core::server::database::ShoalDatabase>::scan_rows::{closure#3}`
- side -, 0.95 MiB a second, the walk:
  - `<alloc::raw_vec::RawVecInner>::finish_grow`
  - `<alloc::raw_vec::RawVec<((u64, shoal_proto::shared::poolmap::PlacementGroup), shoal_proto::shared::placement_state::PgState)>>::grow_one`
  - `<alloc::collections::vec_deque::VecDeque<core::result::Result<shoal_core::server::control::types::ControlResponse, alloc::string::String>>>::grow`
  - `<shoal_core::server::tables::storage::fs::index::run::RunCursor>::take_cached`
  - `<shoal_core::server::tables::storage::fs::index::Source>::next_with::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
  - `<shoal_core::server::tables::storage::fs::index::Scan>::next_with::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
  - `<shoal_core::server::tables::walk::ArchivedWalk>::next_with::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
  - `<shoal_core::server::tables::walk::reads::PageReads>::head::<shoal_core::server::tables::walk::PageMapReads>::{closure#0}`
- side -, 0.77 MiB a second, the walk:
  - `<shoal_core::server::tables::walk::PendingWalk>::ask_step::{closure#0}`
  - `<shoal_core::server::tables::walk::PendingWalk>::encode_in_steps::{closure#0}`
  - `<shoal_core::server::tables::walk::PendingWalk>::finish::{closure#0}::{closure#0}::{closure#0}`
  - `<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::walk::PendingWalk>::finish::{closure#0}>> as core::future::future::Future>::poll`
  - `<shoal_core::server::step_clock::PolledCpu<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::walk::PendingWalk>::finish::{closure#0}>>> as core::fut`
  - `<glommio::task::raw::RawTask<<shoal_core::server::shard::Shard<shoal_spike_scan::ScanLab>>::start_reads::{closure#3}, (), <glommio::executor::multitask::LocalEx`
  - `<glommio::executor::LocalExecutor>::run_task_queues`
  - `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_cor`
- side -, 0.57 MiB a second, the apply path:
  - `<shoal_core::server::tables::storage::fs::index::PagedIndex>::commit::{closure#0}::{closure#0}::{closure#0}`
  - `<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::index::PagedIndex>::commit::{closure#0}>> as core::future::future::Future>::poll`
  - `<shoal_core::server::tables::storage::fs::map::ArchiveMap>::commit::{closure#0}`
  - `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::SortedPartition<shoal_spike_scan::Keyword>, sho`
  - `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<shoal_spike_scan::Cell>, shoa`
  - `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<shoal_spike_scan::Cell>, shoa`
  - `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<shoal_spike_scan::Cell>, shoa`
  - `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<shoal_spike_scan::Cell>, shoa`

