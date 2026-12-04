
## The 64 B items' node (`unnamed-1`): its shard's cycles by part, 14.28 G

| Part | Cycles, M | Share |
| --- | ---: | ---: |
| other | 4618.0 | 32.3% |
| merge | 4423.3 | 31.0% |
| encode | 2505.3 | 17.5% |
| capture | 1956.7 | 13.7% |
| task | 781.3 | 5.5% |

### The items' encode steps on the 64 B items' node, 2505.3 M cycles

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| allocator | 1080.0 | 43.1% |
| arena | 582.5 | 23.3% |
| copy | 536.8 | 21.4% |
| step's own | 134.0 | 5.3% |
| serialize | 61.8 | 2.5% |
| lookup | 43.7 | 1.7% |
| clock | 40.5 | 1.6% |
| hash | 26.1 | 1.0% |

Their leaves, the most cycles first:

- 19.5% `copy: libc:memmove`
- 15.8% `arena: new<rkyv::util::alloc::aligned_vec::AlignedVec<16>, rkyv::ser::allocator::alloc::ArenaHandle, rkyv::ser::shari`
- 14.4% `allocator: mi_free_block_local`
- 12.0% `allocator: mi_heap_realloc_zero_aligned_at.part.0`
- 6.7% `allocator: mi_slice_first`
- 4.2% `allocator: <rkyv::util::alloc::aligned_vec::AlignedVec>::change_capacity`
- 3.3% `arena: wrapping_sub`
- 1.8% `step's own: {closure#2}<scan_cpu::Item, shoal_core::server::tables::storage::fs::FileSystem<scan_cpu::ExecDb>, scan_cpu::E`
- 1.6% `copy: copy_nonoverlapping<u8>`
- 1.4% `step's own: encode_batch<shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::Unsor`
- 1.4% `allocator: <rkyv::util::alloc::aligned_vec::AlignedVec>::do_reserve`
- 1.4% `arena: extend_from_slice<16>`
- 1.2% `serialize: branch<rkyv::util::alloc::aligned_vec::AlignedVec<16>, rancor::Error>`
- 0.9% `clock: [unknown]`
- 0.9% `step's own: <shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<scan_cpu::Item, shoal_core::server:`
- 0.9% `allocator: _mi_ptr_segment`
- 0.7% `allocator: checked_next_power_of_two`
- 0.7% `step's own: branch<shoal_core::server::tables::walk::Captured, shoal_core::server::errors::ServerError>`
- 0.7% `arena: <rkyv::ser::allocator::alloc::Arena>::acquire`
- 0.7% `lookup: likely`

## The kibibyte node (`unnamed-2`): its shard's cycles by part, 26.85 G

| Part | Cycles, M | Share |
| --- | ---: | ---: |
| other | 10604.6 | 39.5% |
| merge | 6651.9 | 24.8% |
| encode | 5646.0 | 21.0% |
| capture | 2317.3 | 8.6% |
| task | 1626.7 | 6.1% |

### The items' encode steps on the kibibyte node, 3943.8 M cycles

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| allocator | 1897.0 | 48.1% |
| copy | 793.8 | 20.1% |
| arena | 612.6 | 15.5% |
| serialize | 286.1 | 7.3% |
| step's own | 208.4 | 5.3% |
| clock | 75.9 | 1.9% |
| lookup | 55.2 | 1.4% |
| hash | 14.7 | 0.4% |

Their leaves, the most cycles first:

- 35.4% `allocator: mi_heap_realloc_zero_aligned_at.part.0`
- 19.7% `copy: libc:memmove`
- 9.3% `arena: new<rkyv::util::alloc::aligned_vec::AlignedVec<16>, rkyv::ser::allocator::alloc::ArenaHandle, rkyv::ser::shari`
- 6.5% `serialize: branch<rkyv::util::alloc::aligned_vec::AlignedVec<16>, rancor::Error>`
- 3.3% `arena: wrapping_sub`
- 2.6% `step's own: {closure#2}<scan_cpu::Item, shoal_core::server::tables::storage::fs::FileSystem<scan_cpu::ExecDb>, scan_cpu::E`
- 1.9% `allocator: mi_heap_page_collect`
- 1.6% `allocator: <rkyv::util::alloc::aligned_vec::AlignedVec>::do_reserve`
- 1.2% `allocator: mi_find_free_page`
- 1.2% `allocator: _mi_page_free_collect`
- 1.0% `allocator: <rkyv::util::alloc::aligned_vec::AlignedVec>::change_capacity`
- 0.9% `step's own: encode_batch<shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::Unsor`
- 0.8% `clock: [unknown]`
- 0.8% `lookup: likely`
- 0.7% `allocator: mi_usable_size`
- 0.6% `serialize: eq<rkyv::ser::allocator::alloc::Block>`
- 0.6% `clock: [vdso] [unknown]`
- 0.5% `allocator: mi_heap_malloc_zero_aligned_at`
- 0.5% `arena: as_mut_ptr<16>`
- 0.5% `arena: <std::thread::local::LocalKey<core::cell::Cell<core::option::Option<rkyv::ser::allocator::alloc::Arena>>>>::wi`

### The events' encode steps on the kibibyte node, 1702.2 M cycles

| What it was doing | Cycles, M | Share |
| --- | ---: | ---: |
| step's own | 934.2 | 54.9% |
| copy | 520.4 | 30.6% |
| allocator | 169.8 | 10.0% |
| arena | 39.5 | 2.3% |
| serialize | 22.8 | 1.3% |
| clock | 9.7 | 0.6% |
| lookup | 4.5 | 0.3% |
| drop | 1.3 | 0.1% |

Their leaves, the most cycles first:

- 52.0% `step's own: piece<scan_cpu::Event>`
- 29.4% `copy: libc:memmove`
- 1.2% `allocator: force<alloc::collections::btree::node::marker::Immut, u64, shoal_proto::shared::partitions::MaybeRow<scan_cpu:`
- 1.1% `copy: copy_nonoverlapping<u8>`
- 1.1% `allocator: mi_heap_page_collect`
- 0.6% `arena: push<((), shoal_proto::shared::partitions::MaybeRowResolver<scan_cpu::Event>), 5>`
- 0.6% `step's own: clone`
- 0.5% `allocator: dealloc`
- 0.5% `allocator: _mi_page_free_collect`
- 0.5% `allocator: _mi_malloc_generic`
- 0.4% `step's own: len<alloc::collections::btree::node::marker::Immut, u64, shoal_proto::shared::partitions::MaybeRow<scan_cpu::E`
- 0.4% `clock: [vdso] [unknown]`
- 0.4% `step's own: encode_batch<shoal_core::server::tables::partitions::MaybeLoaded<shoal_core::server::tables::partitions::Sorte`
- 0.4% `allocator: _mi_page_malloc_zero`
- 0.4% `step's own: <alloc::collections::btree::map::BTreeMap<u64, shoal_proto::shared::partitions::MaybeRow<scan_cpu::Event>>>::i`
- 0.3% `allocator: read<core::ptr::non_null::NonNull<alloc::collections::btree::node::LeafNode<u64, shoal_proto::shared::partitio`
- 0.3% `allocator: mi_heap_malloc_zero_aligned_at`
- 0.3% `arena: new<rkyv::util::alloc::aligned_vec::AlignedVec<16>, rkyv::ser::allocator::alloc::ArenaHandle, rkyv::ser::shari`
- 0.3% `arena: {closure#0}<rend::u64_le, shoal_proto::shared::partitions::ArchivedMaybeRow<scan_cpu::Event>, 5, alloc::collec`
- 0.3% `arena: write<((), shoal_proto::shared::partitions::MaybeRowResolver<scan_cpu::Event>)>`
