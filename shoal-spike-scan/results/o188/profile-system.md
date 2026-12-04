
## The 64 B items' node (`unnamed-1`): its shard's cycles by part, 16.30 G

| Part | Cycles, M | Share |
| --- | ---: | ---: |
| other | 5421.4 | 33.3% |
| merge | 4879.7 | 29.9% |
| encode | 2686.5 | 16.5% |
| capture | 2248.8 | 13.8% |
| task | 1061.7 | 6.5% |

### The items' encode steps on the 64 B items' node, 2686.5 M cycles

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| allocator | 1765.8 | 65.7% |
| arena | 399.8 | 14.9% |
| step's own | 224.2 | 8.3% |
| copy | 168.5 | 6.3% |
| clock | 66.7 | 2.5% |
| serialize | 39.9 | 1.5% |
| lookup | 17.2 | 0.6% |
| hash | 4.3 | 0.2% |

Their leaves, the most cycles first:

- 56.0% `allocator: libc:realloc`
- 10.9% `arena: new<rkyv::util::alloc::aligned_vec::AlignedVec<16>, rkyv::ser::allocator::alloc::ArenaHandle, rkyv::ser::shari`
- 6.6% `allocator: libc:malloc`
- 4.1% `copy: copy_nonoverlapping<u8>`
- 3.0% `arena: wrapping_sub`
- 2.5% `step's own: encode_batch<shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::Unsor`
- 2.2% `copy: libc:memmove`
- 2.0% `step's own: {closure#2}<scan_cpu::Item, shoal_core::server::tables::storage::fs::FileSystem<scan_cpu::ExecDb>, scan_cpu::E`
- 1.9% `step's own: branch<shoal_core::server::tables::walk::Captured, shoal_core::server::errors::ServerError>`
- 1.7% `allocator: <rkyv::util::alloc::aligned_vec::AlignedVec>::do_reserve`
- 1.2% `clock: [unknown]`
- 1.0% `clock: [vdso] [unknown]`
- 1.0% `serialize: eq<rkyv::ser::allocator::alloc::Block>`
- 0.6% `allocator: checked_next_power_of_two`
- 0.5% `step's own: <shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<scan_cpu::Item, shoal_core::server:`
- 0.3% `arena: reserve<16>`
- 0.3% `lookup: _mm_cmpeq_epi8`
- 0.3% `step's own: saturating_add`
- 0.3% `arena: get<std::sys::thread_local::native::eager::State>`
- 0.2% `step's own: <shoal_core::server::shard::walk::EncodeCosts>::rows_of`

## The kibibyte node (`unnamed-2`): its shard's cycles by part, 29.96 G

| Part | Cycles, M | Share |
| --- | ---: | ---: |
| other | 11789.3 | 39.4% |
| merge | 6934.9 | 23.2% |
| encode | 6667.4 | 22.3% |
| capture | 2629.5 | 8.8% |
| task | 1934.0 | 6.5% |

### The items' encode steps on the kibibyte node, 4923.8 M cycles

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| allocator | 3629.1 | 73.7% |
| copy | 484.6 | 9.8% |
| arena | 416.3 | 8.5% |
| step's own | 229.1 | 4.7% |
| clock | 62.1 | 1.3% |
| serialize | 53.3 | 1.1% |
| lookup | 35.5 | 0.7% |
| hash | 13.7 | 0.3% |

Their leaves, the most cycles first:

- 59.5% `allocator: libc:realloc`
- 10.2% `allocator: libc:malloc`
- 6.4% `copy: libc:memmove`
- 5.7% `arena: new<rkyv::util::alloc::aligned_vec::AlignedVec<16>, rkyv::ser::allocator::alloc::ArenaHandle, rkyv::ser::shari`
- 3.4% `copy: copy_nonoverlapping<u8>`
- 2.8% `step's own: {closure#2}<scan_cpu::Item, shoal_core::server::tables::storage::fs::FileSystem<scan_cpu::ExecDb>, scan_cpu::E`
- 1.9% `arena: wrapping_sub`
- 1.1% `allocator: <rkyv::util::alloc::aligned_vec::AlignedVec>::do_reserve`
- 0.7% `step's own: encode_batch<shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::Unsor`
- 0.7% `allocator: <rkyv::util::alloc::aligned_vec::AlignedVec>::change_capacity`
- 0.7% `clock: [unknown]`
- 0.5% `lookup: likely`
- 0.5% `allocator: checked_next_power_of_two`
- 0.4% `allocator: libc:timer_settime@GLIBC_2.2.5`
- 0.4% `serialize: eq<rkyv::ser::allocator::alloc::Block>`
- 0.4% `arena: <std::thread::local::LocalKey<core::cell::Cell<core::option::Option<rkyv::ser::allocator::alloc::Arena>>>>::wi`
- 0.3% `serialize: as_ref<rkyv::ser::allocator::alloc::Block>`
- 0.3% `clock: [vdso] [unknown]`
- 0.3% `step's own: branch<shoal_core::server::tables::walk::Captured, shoal_core::server::errors::ServerError>`
- 0.3% `serialize: branch<rkyv::util::alloc::aligned_vec::AlignedVec<16>, rancor::Error>`

### The events' encode steps on the kibibyte node, 1743.7 M cycles

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| step's own | 820.0 | 47.0% |
| copy | 472.4 | 27.1% |
| allocator | 387.9 | 22.2% |
| arena | 33.6 | 1.9% |
| serialize | 16.3 | 0.9% |
| clock | 8.3 | 0.5% |
| drop | 3.9 | 0.2% |
| hash | 0.7 | 0.0% |
| lookup | 0.6 | 0.0% |

Their leaves, the most cycles first:

- 42.3% `step's own: piece<scan_cpu::Event>`
- 26.2% `copy: libc:memmove`
- 16.6% `allocator: libc:malloc`
- 1.1% `step's own: clone`
- 1.0% `step's own: wrapping_add`
- 0.9% `allocator: force<alloc::collections::btree::node::marker::Immut, u64, shoal_proto::shared::partitions::MaybeRow<scan_cpu:`
- 0.8% `allocator: libc:realloc`
- 0.6% `copy: copy_nonoverlapping<u8>`
- 0.6% `allocator: libc:timer_settime@GLIBC_2.2.5`
- 0.5% `step's own: <deepsize2::Context>::new`
- 0.5% `step's own: len<alloc::collections::btree::node::marker::Immut, u64, shoal_proto::shared::partitions::MaybeRow<scan_cpu::E`
- 0.4% `arena: push<((), shoal_proto::shared::partitions::MaybeRowResolver<scan_cpu::Event>), 5>`
- 0.4% `clock: [vdso] [unknown]`
- 0.4% `allocator: is_empty_singleton`
- 0.3% `allocator: libc:cfree`
- 0.3% `step's own: <alloc::collections::btree::map::BTreeMap<u64, shoal_proto::shared::partitions::MaybeRow<scan_cpu::Event>>>::i`
- 0.3% `arena: eq<(&u64, &shoal_proto::shared::partitions::MaybeRow<scan_cpu::Event>)>`
- 0.3% `serialize: resolve_from_str`
- 0.3% `allocator: eq<u64>`
- 0.2% `arena: new<rkyv::util::alloc::aligned_vec::AlignedVec<16>, rkyv::ser::allocator::alloc::ArenaHandle, rkyv::ser::shari`
