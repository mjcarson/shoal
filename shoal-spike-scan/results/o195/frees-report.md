# O195's stacks: frees

Runs: d100-r1 (5 blocks of 5 s), d100-r2 (5 blocks of 5 s). `@freed_bytes` 35,535.2 MiB; `@freed_pages` 281,948.

## `@freed_bytes` by the first shoal frame

| First shoal frame | `@freed_bytes` | Share | `@freed_pages` |
| --- | ---: | ---: | ---: |
| `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl` | 4,571.1 MiB | 12.9% | 69,978 |
| `<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::start::{closure#0}` | 4,311.1 MiB | 12.1% | 69,408 |
| `<shoal_core::server::tables::persistent::unsorted::ArchivedNamedUnsortedIntent<merge_holds::Reading> as rkyv::traits::Deserialize<shoal_core::server::tables::persistent::unsorted::NamedUnsortedIntent<merge_holds::Reading` | 3,896.9 MiB | 11.0% | 7,828 |
| `<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::mark_evictable_step` | 3,434.7 MiB | 9.7% | 17,250 |
| `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::apply_intents::{clos` | 2,440.7 MiB | 6.9% | 39,051 |
| `shoal_core::server::wal::writer::{closure#0}` | 2,032.7 MiB | 5.7% | 13,090 |
| `<shoal_core::server::tables::persistent::unsorted::NamedUnsortedIntent<merge_holds::Reading> as rkyv::traits::SerializeUnsized<rancor::Strategy<rkyv::ser::Serializer<rkyv::util::alloc::aligned_vec::AlignedVec, rkyv::ser:` | 2,029.1 MiB | 5.7% | 4,122 |
| `<shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<merge_holds::Reading, shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>, merge_holds::MergeDbTableNames>>::build_intent` | 1,765.0 MiB | 5.0% | 3,578 |
| `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::load_partitions_for_` | 1,691.2 MiB | 4.8% | 328 |
| `<shoal_core::server::tables::storage::fs::index::PagedIndex>::commit::{closure#0}::{closure#0}::{closure#0}` | 1,272.8 MiB | 3.6% | 14,745 |
| `<hashbrown::map::HashMap<u64, shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>>, std::hash::random::RandomState>>::insert` | 1,242.6 MiB | 3.5% | 8,615 |
| `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::load_partitions_for_` | 1,045.0 MiB | 2.9% | 644 |
| `<alloc::collections::btree::node::Handle<alloc::collections::btree::node::NodeRef<alloc::collections::btree::node::marker::Mut, u64, shoal_core::server::wal::Slot, alloc::collections::btree::node::marker::Leaf>, alloc::c` | 664.4 MiB | 1.9% | 10,631 |
| `<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge` | 330.0 MiB | 0.9% | 165 |
| `core::ptr::drop_glue::<shoal_core::server::tables::storage::fs::index::MergeCursor>` | 320.0 MiB | 0.9% | 320 |

## `@freed_bytes`'s top stacks

### 2,352.6 MiB, 6.6%

```
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::start::{closure#0}
<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::MergeDb>::{
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::st
<glommio::executor::LocalExecutor>::run_task_queues
<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_core::server::errors::ServerError>, glommio::error::GlommioErro
std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_
<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::Merg
<std::sys::thread::unix::Thread>::new::thread_start
0x7100c14a3dba
0x7100c153758c
```

### 2,349.4 MiB, 6.6%

```
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::run_job::{closure#0}
<shoal_core::server::tables::storage::fs::compactor::TimedPolls<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPa
<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<
<glommio::executor::LocalExecutor>::run_task_queues
<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_core::server::errors::ServerError>, glommio::error::GlommioErro
std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_
<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::Merg
```

### 2,158.2 MiB, 6.1%

```
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::run_job::{closure#0}
<shoal_core::server::tables::storage::fs::compactor::TimedPolls<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPa
<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<
<glommio::executor::LocalExecutor>::run_task_queues
<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_core::server::errors::ServerError>, glommio::error::GlommioErro
std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_
<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::Merg
```

### 1,958.6 MiB, 5.5%

```
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::start::{closure#0}
<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::MergeDb>::{
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::st
<glommio::executor::LocalExecutor>::run_task_queues
<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_core::server::errors::ServerError>, glommio::error::GlommioErro
std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_
<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::Merg
<std::sys::thread::unix::Thread>::new::thread_start
0x732d9eaa3dba
0x732d9eb3758c
```

### 1,774.7 MiB, 5.0%

```
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::mark_evictable_step
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::start::{closure#0}
<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::MergeDb>::{
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::st
<glommio::executor::LocalExecutor>::run_task_queues
<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_core::server::errors::ServerError>, glommio::error::GlommioErro
std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_
<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::Merg
<std::sys::thread::unix::Thread>::new::thread_start
0x7100c14a3dba
```

### 1,660.0 MiB, 4.7%

```
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::mark_evictable_step
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::start::{closure#0}
<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::MergeDb>::{
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::st
<glommio::executor::LocalExecutor>::run_task_queues
<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_core::server::errors::ServerError>, glommio::error::GlommioErro
std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_
<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::Merg
<std::sys::thread::unix::Thread>::new::thread_start
0x732d9eaa3dba
```

## `@freed_pages` by the first shoal frame

| First shoal frame | `@freed_pages` | Share | `@freed_bytes` |
| --- | ---: | ---: | ---: |
| `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl` | 69,978 | 24.8% | 4,571.1 MiB |
| `<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::start::{closure#0}` | 69,408 | 24.6% | 4,311.1 MiB |
| `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::apply_intents::{clos` | 39,051 | 13.9% | 2,440.7 MiB |
| `<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::mark_evictable_step` | 17,250 | 6.1% | 3,434.7 MiB |
| `<shoal_core::server::tables::storage::fs::index::PagedIndex>::commit::{closure#0}::{closure#0}::{closure#0}` | 14,745 | 5.2% | 1,272.8 MiB |
| `shoal_core::server::wal::writer::{closure#0}` | 13,090 | 4.6% | 2,032.7 MiB |
| `<alloc::collections::btree::node::Handle<alloc::collections::btree::node::NodeRef<alloc::collections::btree::node::marker::Mut, u64, shoal_core::server::wal::Slot, alloc::collections::btree::node::marker::Leaf>, alloc::c` | 10,631 | 3.8% | 664.4 MiB |
| `<hashbrown::map::HashMap<u64, shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>>, std::hash::random::RandomState>>::insert` | 8,615 | 3.1% | 1,242.6 MiB |
| `<shoal_core::server::tables::persistent::unsorted::ArchivedNamedUnsortedIntent<merge_holds::Reading> as rkyv::traits::Deserialize<shoal_core::server::tables::persistent::unsorted::NamedUnsortedIntent<merge_holds::Reading` | 7,828 | 2.8% | 3,896.9 MiB |
| `<shoal_core::server::tables::persistent::unsorted::NamedUnsortedIntent<merge_holds::Reading> as rkyv::traits::SerializeUnsized<rancor::Strategy<rkyv::ser::Serializer<rkyv::util::alloc::aligned_vec::AlignedVec, rkyv::ser:` | 4,122 | 1.5% | 2,029.1 MiB |
| `<shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<merge_holds::Reading, shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>, merge_holds::MergeDbTableNames>>::build_intent` | 3,578 | 1.3% | 1,765.0 MiB |
| `<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_core::server::errors::ServerError>, glommio::error::GlommioErro` | 2,299 | 0.8% | 143.6 MiB |
| `shoal_core::server::shard::groups::propose_through::<merge_holds::MergeDb>::{closure#0}` | 2,122 | 0.8% | 133.0 MiB |
| `<alloc::collections::btree::node::Handle<alloc::collections::btree::node::NodeRef<alloc::collections::btree::node::marker::Mut, u64, alloc::rc::Rc<shoal_core::server::tables::storage::fs::index::page::Change>, alloc::col` | 1,921 | 0.7% | 120.1 MiB |
| `<openraft::core::raft_core::RaftCore<shoal_core::server::replication::types::DataConfig, shoal_core::server::replication::network::GroupNetwork, shoal_core::server::wal::GroupStore, shoal_core::server::replication::machi` | 1,844 | 0.7% | 114.6 MiB |

## `@freed_pages`'s top stacks

### 37,868, 13.4%

```
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::start::{closure#0}
<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::MergeDb>::{
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::st
<glommio::executor::LocalExecutor>::run_task_queues
<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_core::server::errors::ServerError>, glommio::error::GlommioErro
std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_
<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::Merg
<std::sys::thread::unix::Thread>::new::thread_start
0x7100c14a3dba
0x7100c153758c
```

### 36,315, 12.9%

```
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::run_job::{closure#0}
<shoal_core::server::tables::storage::fs::compactor::TimedPolls<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPa
<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<
<glommio::executor::LocalExecutor>::run_task_queues
<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_core::server::errors::ServerError>, glommio::error::GlommioErro
std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_
<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::Merg
```

### 33,331, 11.8%

```
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::run_job::{closure#0}
<shoal_core::server::tables::storage::fs::compactor::TimedPolls<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPa
<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<
<glommio::executor::LocalExecutor>::run_task_queues
<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_core::server::errors::ServerError>, glommio::error::GlommioErro
std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_
<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::Merg
```

### 31,540, 11.2%

```
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::start::{closure#0}
<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::MergeDb>::{
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::st
<glommio::executor::LocalExecutor>::run_task_queues
<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_core::server::errors::ServerError>, glommio::error::GlommioErro
std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_
<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::Merg
<std::sys::thread::unix::Thread>::new::thread_start
0x732d9eaa3dba
0x732d9eb3758c
```

### 20,003, 7.1%

```
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::apply_intents::{clos
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::run_job::{closure#0}
<shoal_core::server::tables::storage::fs::compactor::TimedPolls<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPa
<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<
<glommio::executor::LocalExecutor>::run_task_queues
<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_core::server::errors::ServerError>, glommio::error::GlommioErro
std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_
<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::Merg
<std::sys::thread::unix::Thread>::new::thread_start
```

### 19,048, 6.8%

```
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::apply_intents::{clos
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::run_job::{closure#0}
<shoal_core::server::tables::storage::fs::compactor::TimedPolls<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPa
<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<
<glommio::executor::LocalExecutor>::run_task_queues
<scoped_tls::ScopedKey<glommio::executor::LocalExecutor>>::set::<<glommio::executor::LocalExecutor>::run<core::result::Result<core::result::Result<(), shoal_core::server::errors::ServerError>, glommio::error::GlommioErro
std::sys::backtrace::__rust_begin_short_backtrace::<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_
<std::thread::lifecycle::spawn_unchecked<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::Merg
<std::sys::thread::unix::Thread>::new::thread_start
```

