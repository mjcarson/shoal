# O195's stacks: callers

Runs: d100-r1 (5 blocks of 5 s), d100-r2 (5 blocks of 5 s). `@inlong` 60.8 ms; `@all` 150.9 ms.

## `@inlong` by the first shoal frame

| First shoal frame | `@inlong` | Share | `@all` |
| --- | ---: | ---: | ---: |
| `<shoal_core::server::tables::persistent::unsorted::ArchivedNamedUnsortedIntent<merge_holds::Reading> as rkyv::traits::Deserialize<shoal_core::server::tables::persistent::unsorted::NamedUnsortedIntent<merge_holds::Reading` | 13.8 ms | 22.7% | 17.1 ms |
| `<hashbrown::raw::RawTable<(u64, shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>>)>>::reserve_rehash::<hashbrown::map::make_hasher<u64, s` | 10.0 ms | 16.4% | 43.2 ms |
| `<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading> as shoal_core::server::tables::storage::IntentReadSupport<merge_holds::Reading>>::into_records` | 5.0 ms | 8.2% | 22.7 ms |
| `<openraft::metrics::wait::Wait<shoal_core::server::replication::types::DataConfig>>::applied_index_at_least::<&str>::{closure#0}` | 4.1 ms | 6.8% | 4.5 ms |
| `<alloc::raw_vec::RawVec<(uuid::Uuid, alloc::string::String, alloc::string::String, shoal_core::server::control::backup::ArchiveRestore)>>::grow_one` | 3.2 ms | 5.2% | 4.1 ms |
| `<shoal_core::server::tables::persistent::unsorted::NamedUnsortedIntent<merge_holds::Reading> as rkyv::traits::SerializeUnsized<rancor::Strategy<rkyv::ser::Serializer<rkyv::util::alloc::aligned_vec::AlignedVec, rkyv::ser:` | 3.0 ms | 4.9% | 4.1 ms |
| `<shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<merge_holds::Reading, shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>, merge_holds::MergeDbTableNames>>::build_intent` | 2.7 ms | 4.5% | 3.6 ms |
| `core::ptr::drop_glue::<shoal_core::server::tables::storage::CompactionJob>` | 1.8 ms | 3.0% | 2.8 ms |
| `<alloc::collections::btree::node::Handle<alloc::collections::btree::node::NodeRef<alloc::collections::btree::node::marker::Mut, u64, shoal_core::server::wal::Slot, alloc::collections::btree::node::marker::Leaf>, alloc::c` | 1.5 ms | 2.5% | 2.3 ms |
| `<smallvec::SmallVec<[openraft::entry::entry::Entry<openraft::vote::leader_id::leader_id_adv::LeaderId<u64, shoal_proto::shared::identity::ShardAddr>, shoal_proto::shared::protocol::peer::replicate::Command, shoal_proto::` | 1.4 ms | 2.3% | 1.5 ms |
| `<alloc::collections::btree::map::BTreeMap<shoal_proto::shared::identity::ShardAddr, core::option::Option<openraft::log_id::LogId<openraft::vote::leader_id::leader_id_adv::LeaderId<u64, shoal_proto::shared::identity::Shar` | 1.3 ms | 2.2% | 1.6 ms |
| `<alloc::rc::Rc<shoal_core::server::tables::storage::fs::index::page::Page>>::drop_slow` | 1.3 ms | 2.1% | 2.9 ms |
| `shoal_core::server::wal::writer::{closure#0}` | 1.2 ms | 2.0% | 2.3 ms |
| `<openraft::entry::entry::Entry<openraft::vote::leader_id::leader_id_adv::LeaderId<u64, shoal_proto::shared::identity::ShardAddr>, shoal_proto::shared::protocol::peer::replicate::Command, shoal_proto::shared::identity::Sh` | 1.1 ms | 1.7% | 1.6 ms |
| `glommio::task::task_impl::spawn_local::<<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::propose_write::{closure#0}::{closure#2}, (), <glommio::executor::multitask::LocalExecutor>::spawn<(), <shoal_core::server:` | 0.8 ms | 1.3% | 1.5 ms |

## `@inlong`'s top stacks

### 7.8 ms, 12.9%

```
<rkyv::string::ArchivedString as rkyv::traits::Deserialize<alloc::string::String, rancor::Strategy<rkyv::de::pooling::alloc::Pool, rancor::Error>>>::deserialize
<shoal_core::server::tables::persistent::unsorted::ArchivedNamedUnsortedIntent<merge_holds::Reading> as rkyv::traits::Deserialize<shoal_core::server::tables::persistent::unsorted::NamedUnsortedIntent<merge_holds::Reading
<shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<merge_holds::Reading, shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>, merge_holds::MergeDbTableNames>>::apply
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::run_apply::{closure#0}
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::start::{closure#0}
<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::MergeDb>::{
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::st
<glommio::executor::LocalExecutor>::run_task_queues
```

### 4.7 ms, 7.7%

```
<hashbrown::raw::RawTable<(u64, shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>>)>>::reserve_rehash::<hashbrown::map::make_hasher<u64, s
<hashbrown::map::HashMap<u64, shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>>, std::hash::random::RandomState>>::insert
<shoal_core::server::tables::resident::ResidentPartitions<shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>>>>::insert
<shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<merge_holds::Reading, shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>, merge_holds::MergeDbTableNames>>::apply_insert
<shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<merge_holds::Reading, shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>, merge_holds::MergeDbTableNames>>::apply
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::run_apply::{closure#0}
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::start::{closure#0}
<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::MergeDb>::{
```

### 3.8 ms, 6.3%

```
<rkyv::string::ArchivedString as rkyv::traits::Deserialize<alloc::string::String, rancor::Strategy<rkyv::de::pooling::alloc::Pool, rancor::Error>>>::deserialize
<shoal_core::server::tables::persistent::unsorted::ArchivedNamedUnsortedIntent<merge_holds::Reading> as rkyv::traits::Deserialize<shoal_core::server::tables::persistent::unsorted::NamedUnsortedIntent<merge_holds::Reading
<shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<merge_holds::Reading, shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>, merge_holds::MergeDbTableNames>>::apply
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::run_apply::{closure#0}
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::start::{closure#0}
<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::MergeDb>::{
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::st
<glommio::executor::LocalExecutor>::run_task_queues
```

### 3.2 ms, 5.2%

```
<hashbrown::raw::RawTable<(u64, shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>>)>>::reserve_rehash::<hashbrown::map::make_hasher<u64, s
<hashbrown::map::HashMap<u64, shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>>, std::hash::random::RandomState>>::insert
<shoal_core::server::tables::resident::ResidentPartitions<shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>>>>::insert
<shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<merge_holds::Reading, shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>, merge_holds::MergeDbTableNames>>::apply_insert
<shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<merge_holds::Reading, shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>, merge_holds::MergeDbTableNames>>::apply
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::run_apply::{closure#0}
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::start::{closure#0}
<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::MergeDb>::{
```

### 2.5 ms, 4.2%

```
<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading> as shoal_core::server::tables::storage::IntentReadSupport<merge_holds::Reading>>::into_records
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::run_job::{closure#0}
<shoal_core::server::tables::storage::fs::compactor::TimedPolls<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPa
<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<
<glommio::executor::LocalExecutor>::run_task_queues
```

### 2.5 ms, 4.1%

```
<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading> as shoal_core::server::tables::storage::IntentReadSupport<merge_holds::Reading>>::into_records
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::run_job::{closure#0}
<shoal_core::server::tables::storage::fs::compactor::TimedPolls<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPa
<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<
<glommio::executor::LocalExecutor>::run_task_queues
```

## `@all` by the first shoal frame

| First shoal frame | `@all` | Share | `@inlong` |
| --- | ---: | ---: | ---: |
| `<hashbrown::raw::RawTable<(u64, shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>>)>>::reserve_rehash::<hashbrown::map::make_hasher<u64, s` | 43.2 ms | 28.7% | 10.0 ms |
| `<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading> as shoal_core::server::tables::storage::IntentReadSupport<merge_holds::Reading>>::into_records` | 22.7 ms | 15.0% | 5.0 ms |
| `<shoal_core::server::tables::persistent::unsorted::ArchivedNamedUnsortedIntent<merge_holds::Reading> as rkyv::traits::Deserialize<shoal_core::server::tables::persistent::unsorted::NamedUnsortedIntent<merge_holds::Reading` | 17.1 ms | 11.3% | 13.8 ms |
| `<alloc::collections::btree::node::BalancingContext<u64, shoal_core::server::wal::Slot>>::merge_tracking_child_edge::<alloc::alloc::Global>` | 14.2 ms | 9.4% | 0.8 ms |
| `<openraft::metrics::wait::Wait<shoal_core::server::replication::types::DataConfig>>::applied_index_at_least::<&str>::{closure#0}` | 4.5 ms | 3.0% | 4.1 ms |
| `<alloc::raw_vec::RawVec<(uuid::Uuid, alloc::string::String, alloc::string::String, shoal_core::server::control::backup::ArchiveRestore)>>::grow_one` | 4.1 ms | 2.7% | 3.2 ms |
| `<shoal_core::server::tables::persistent::unsorted::NamedUnsortedIntent<merge_holds::Reading> as rkyv::traits::SerializeUnsized<rancor::Strategy<rkyv::ser::Serializer<rkyv::util::alloc::aligned_vec::AlignedVec, rkyv::ser:` | 4.1 ms | 2.7% | 3.0 ms |
| `<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::run_job::{closure#0}` | 3.9 ms | 2.6% | 0.7 ms |
| `<shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<merge_holds::Reading, shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>, merge_holds::MergeDbTableNames>>::build_intent` | 3.6 ms | 2.4% | 2.7 ms |
| `<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading> as shoal_core::server::tables::storage::IntentReadSupport<merge_holds::Reading>>::apply_intents` | 3.4 ms | 2.3% | 0.7 ms |
| `<alloc::rc::Rc<shoal_core::server::tables::storage::fs::index::page::Page>>::drop_slow` | 2.9 ms | 1.9% | 1.3 ms |
| `core::ptr::drop_glue::<shoal_core::server::tables::storage::CompactionJob>` | 2.8 ms | 1.8% | 1.8 ms |
| `<alloc::collections::btree::node::Handle<alloc::collections::btree::node::NodeRef<alloc::collections::btree::node::marker::Mut, u64, shoal_core::server::wal::Slot, alloc::collections::btree::node::marker::Leaf>, alloc::c` | 2.3 ms | 1.5% | 1.5 ms |
| `shoal_core::server::wal::writer::{closure#0}` | 2.3 ms | 1.5% | 1.2 ms |
| `<alloc::collections::btree::map::BTreeMap<shoal_proto::shared::identity::ShardAddr, core::option::Option<openraft::log_id::LogId<openraft::vote::leader_id::leader_id_adv::LeaderId<u64, shoal_proto::shared::identity::Shar` | 1.6 ms | 1.0% | 1.3 ms |

## `@all`'s top stacks

### 19.3 ms, 12.8%

```
<hashbrown::raw::RawTable<(u64, shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>>)>>::reserve_rehash::<hashbrown::map::make_hasher<u64, s
<hashbrown::map::HashMap<u64, shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>>, std::hash::random::RandomState>>::insert
<shoal_core::server::tables::resident::ResidentPartitions<shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>>>>::insert
<shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<merge_holds::Reading, shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>, merge_holds::MergeDbTableNames>>::apply_insert
<shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<merge_holds::Reading, shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>, merge_holds::MergeDbTableNames>>::apply
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::run_apply::{closure#0}
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::start::{closure#0}
<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::MergeDb>::{
```

### 14.5 ms, 9.6%

```
<hashbrown::raw::RawTable<(u64, shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>>)>>::reserve_rehash::<hashbrown::map::make_hasher<u64, s
<hashbrown::map::HashMap<u64, shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>>, std::hash::random::RandomState>>::insert
<shoal_core::server::tables::resident::ResidentPartitions<shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>>>>::insert
<shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<merge_holds::Reading, shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>, merge_holds::MergeDbTableNames>>::apply_insert
<shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<merge_holds::Reading, shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>, merge_holds::MergeDbTableNames>>::apply
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::run_apply::{closure#0}
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::start::{closure#0}
<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::MergeDb>::{
```

### 11.4 ms, 7.6%

```
<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading> as shoal_core::server::tables::storage::IntentReadSupport<merge_holds::Reading>>::into_records
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::run_job::{closure#0}
<shoal_core::server::tables::storage::fs::compactor::TimedPolls<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPa
<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<
<glommio::executor::LocalExecutor>::run_task_queues
```

### 11.2 ms, 7.4%

```
<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading> as shoal_core::server::tables::storage::IntentReadSupport<merge_holds::Reading>>::into_records
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::write_partition::{cl
<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge_holds::Reading, merge_holds::MergeDb>>::run_job::{closure#0}
<shoal_core::server::tables::storage::fs::compactor::TimedPolls<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::compactor::FileSystemCompactor<shoal_core::server::tables::partitions::UnsortedPa
<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<merge_holds::Reading>, merge
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>>::spawn_intent_compactor<shoal_core::server::tables::partitions::UnsortedPartition<
<glommio::executor::LocalExecutor>::run_task_queues
```

### 9.4 ms, 6.2%

```
<rkyv::string::ArchivedString as rkyv::traits::Deserialize<alloc::string::String, rancor::Strategy<rkyv::de::pooling::alloc::Pool, rancor::Error>>>::deserialize
<shoal_core::server::tables::persistent::unsorted::ArchivedNamedUnsortedIntent<merge_holds::Reading> as rkyv::traits::Deserialize<shoal_core::server::tables::persistent::unsorted::NamedUnsortedIntent<merge_holds::Reading
<shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<merge_holds::Reading, shoal_core::server::tables::storage::fs::FileSystem<merge_holds::MergeDb>, merge_holds::MergeDbTableNames>>::apply
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::run_apply::{closure#0}
<shoal_core::server::shard::Shard<merge_holds::MergeDb>>::start::{closure#0}
<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::start<merge_holds::MergeDb>::{
<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<glommio::executor::LocalExecutorPoolBuilder>::spawn_thread<shoal_core::server::shard::start<merge_holds::MergeDb>::{closure#1}, shoal_core::server::shard::st
<glommio::executor::LocalExecutor>::run_task_queues
```

### 7.5 ms, 5.0%

```
<alloc::collections::btree::node::BalancingContext<u64, shoal_core::server::wal::Slot>>::merge_tracking_child_edge::<alloc::alloc::Global>
<alloc::collections::btree::node::Handle<alloc::collections::btree::node::NodeRef<alloc::collections::btree::node::marker::Mut, u64, shoal_core::server::wal::Slot, alloc::collections::btree::node::marker::Leaf>, alloc::c
<alloc::collections::btree::node::Handle<alloc::collections::btree::node::NodeRef<alloc::collections::btree::node::marker::Mut, u64, shoal_core::server::wal::Slot, alloc::collections::btree::node::marker::LeafOrInternal>
<alloc::collections::btree::map::BTreeMap<u64, shoal_core::server::wal::Slot>>::remove::<u64>
<shoal_core::server::wal::WalInner>::purge_index
<shoal_core::server::wal::ShardWal>::stage_purge
<openraft::core::raft_core::RaftCore<shoal_core::server::replication::types::DataConfig, shoal_core::server::replication::network::GroupNetwork, shoal_core::server::wal::GroupStore, shoal_core::server::replication::machi
<openraft::core::raft_core::RaftCore<shoal_core::server::replication::types::DataConfig, shoal_core::server::replication::network::GroupNetwork, shoal_core::server::wal::GroupStore, shoal_core::server::replication::machi
```

