# O230: what empties the pages beside a scan, 2 traced arms

Every figure is MiB a second beside the scan, the median of its rounds [least, greatest].

| Arm | Rounds | Seconds a round | Retired by their own thread's free | Freed across threads | Emptied back to their segment |
| --- | ---: | ---: | ---: | ---: | ---: |
| p25fA | 4 | 30 | 34.71 [33.33, 39.46] | 27.60 [26.97, 28.11] | 20.33 [20.16, 23.31] |
| p25fB | 4 | 28 | 9.99 [7.86, 11.77] | 2.05 [2.03, 2.08] | 2.81 [1.22, 4.86] |

## Retired by their own thread's free, by block size, bytes

Side A:

| Block size, bytes | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| 65536 | 24.75 [24.54, 25.25] | - | +24.75 |
| 3072 | 2.90 [2.82, 2.96] | - | +2.90 |
| 1024 | 2.11 [1.88, 2.95] | - | +2.11 |
| 12288 | 1.66 [0.48, 2.20] | - | +1.66 |
| 14336 | 1.63 [1.60, 1.70] | - | +1.63 |
| 4096 | 0.73 [0.48, 1.33] | - | +0.73 |
| 2048 | 0.30 [0.28, 0.37] | - | +0.30 |
| 32768 | 0.27 [0.20, 0.42] | - | +0.27 |
| 6144 | 0.25 [0.22, 0.26] | - | +0.25 |
| 160 | 0.06 [0.00, 0.51] | - | +0.06 |
| 655360 | 0.04 [0.00, 0.33] | - | +0.04 |
| 1280 | 0.03 [0.01, 0.04] | - | +0.03 |

Side B:

| Block size, bytes | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| 3072 | 2.91 [2.83, 2.99] | - | +2.91 |
| 1024 | 2.27 [1.67, 2.75] | - | +2.27 |
| 12288 | 1.76 [1.54, 2.70] | - | +1.76 |
| 14336 | 1.26 [1.14, 1.30] | - | +1.26 |
| 2048 | 0.25 [0.14, 0.31] | - | +0.25 |
| 6144 | 0.24 [0.16, 0.26] | - | +0.24 |
| 160 | 0.20 [0.00, 0.51] | - | +0.20 |
| 448 | 0.20 [0.00, 0.49] | - | +0.20 |
| 655360 | 0.13 [0.00, 0.33] | - | +0.13 |
| 1310720 | 0.10 [0.00, 0.25] | - | +0.10 |
| 4096 | 0.07 [0.01, 0.13] | - | +0.07 |
| 1048576 | 0.07 [0.00, 0.17] | - | +0.07 |


## Retired by their own thread's free, by family

Side A:

| Family | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| other: unresolved | 34.62 [33.27, 37.87] | - | +34.62 |
| other: 0 | 0.05 [0.02, 0.88] | - | +0.05 |
| the apply path | 0.05 [0.00, 0.65] | - | +0.05 |
| other: <glommio::reactor::Reactor>::new_source | 0.00 [0.00, 0.00] | - | +0.00 |

Side B:

| Family | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| other: unresolved | 9.40 [7.86, 10.30] | - | +9.40 |
| other: 0 | 0.33 [0.00, 0.82] | - | +0.33 |
| the apply path | 0.26 [0.00, 0.65] | - | +0.26 |


## Freed across threads, by block size, bytes

Side A:

| Block size, bytes | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| 65536 | 24.58 [23.59, 25.00] | - | +24.58 |
| 2048 | 1.12 [1.06, 1.31] | - | +1.12 |
| 1280 | 0.72 [0.68, 0.83] | - | +0.72 |
| 32768 | 0.67 [0.66, 0.69] | - | +0.67 |
| 16384 | 0.21 [0.19, 0.22] | - | +0.21 |
| 128 | 0.07 [0.07, 0.08] | - | +0.07 |
| 768 | 0.07 [0.07, 0.08] | - | +0.07 |
| 8192 | 0.07 [0.07, 0.07] | - | +0.07 |
| 32 | 0.04 [0.03, 0.04] | - | +0.04 |
| 64 | 0.03 [0.03, 0.04] | - | +0.03 |
| 1024 | 0.02 [0.02, 0.02] | - | +0.02 |
| 4096 | 0.02 [0.02, 0.02] | - | +0.02 |

Side B:

| Block size, bytes | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| 2048 | 1.08 [1.06, 1.09] | - | +1.08 |
| 1280 | 0.70 [0.69, 0.70] | - | +0.70 |
| 128 | 0.07 [0.07, 0.07] | - | +0.07 |
| 768 | 0.05 [0.05, 0.05] | - | +0.05 |
| 1024 | 0.05 [0.05, 0.05] | - | +0.05 |
| 32 | 0.04 [0.03, 0.04] | - | +0.04 |
| 64 | 0.03 [0.03, 0.03] | - | +0.03 |
| 16 | 0.02 [0.02, 0.02] | - | +0.02 |
| 512 | 0.01 [0.01, 0.01] | - | +0.01 |
| 8 | 0.00 [0.00, 0.01] | - | +0.00 |
| 80 | 0.00 [0.00, 0.00] | - | +0.00 |
| 640 | 0.00 [0.00, 0.02] | - | +0.00 |


## Freed across threads, by family

Side A:

| Family | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| other: unresolved | 27.49 [26.89, 28.04] | - | +27.49 |
| other: 0 | 0.07 [0.06, 0.07] | - | +0.07 |
| other: m24_node::figures | 0.00 [0.00, 0.00] | - | +0.00 |
| other: <shoal_core::server::tables::persistent::unsorted::PersistentUnsortedTable<shoal_spike_sca | 0.00 [0.00, 0.00] | - | +0.00 |

Side B:

| Family | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| other: unresolved | 1.99 [1.96, 2.01] | - | +1.99 |
| other: 0 | 0.06 [0.06, 0.06] | - | +0.06 |
| other: m24_node::figures | 0.00 [0.00, 0.00] | - | +0.00 |


## Emptied back to their segment, by block size, bytes

Side A:

| Block size, bytes | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| 65536 | 17.74 [17.44, 18.27] | - | +17.74 |
| 14336 | 1.33 [1.32, 1.38] | - | +1.33 |
| 1024 | 0.52 [0.35, 1.44] | - | +0.52 |
| 6144 | 0.25 [0.22, 0.26] | - | +0.25 |
| 2048 | 0.14 [0.12, 0.15] | - | +0.14 |
| 32768 | 0.08 [0.05, 0.13] | - | +0.08 |
| 160 | 0.06 [0.00, 0.51] | - | +0.06 |
| 655360 | 0.04 [0.00, 0.33] | - | +0.04 |
| 4096 | 0.03 [0.02, 0.09] | - | +0.03 |
| 12288 | 0.03 [0.00, 0.04] | - | +0.03 |
| 311296 | 0.01 [0.00, 0.10] | - | +0.01 |
| 192 | 0.01 [0.00, 0.07] | - | +0.01 |

Side B:

| Block size, bytes | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| 1024 | 0.81 [0.35, 1.46] | - | +0.81 |
| 14336 | 0.72 [0.58, 0.77] | - | +0.72 |
| 6144 | 0.24 [0.16, 0.26] | - | +0.24 |
| 160 | 0.20 [0.00, 0.51] | - | +0.20 |
| 448 | 0.20 [0.00, 0.49] | - | +0.20 |
| 655360 | 0.13 [0.00, 0.33] | - | +0.13 |
| 1310720 | 0.10 [0.00, 0.25] | - | +0.10 |
| 2048 | 0.09 [0.06, 0.11] | - | +0.09 |
| 1048576 | 0.07 [0.00, 0.17] | - | +0.07 |
| 311296 | 0.04 [0.00, 0.10] | - | +0.04 |
| 12288 | 0.03 [0.00, 0.06] | - | +0.03 |
| 4096 | 0.03 [0.00, 0.08] | - | +0.03 |


## Emptied back to their segment, by family

Side A:

| Family | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| other: unresolved | 18.94 [18.70, 20.40] | - | +18.94 |
| other: 0 | 1.38 [1.33, 2.26] | - | +1.38 |
| the apply path | 0.05 [0.00, 0.65] | - | +0.05 |
| other: <glommio::reactor::Reactor>::new_source | 0.00 [0.00, 0.00] | - | +0.00 |

Side B:

| Family | p25f | none | Paced less unpaced, medians |
| --- | ---: | ---: | ---: |
| other: unresolved | 1.49 [0.64, 2.68] | - | +1.49 |
| other: 0 | 1.07 [0.58, 1.53] | - | +1.07 |
| the apply path | 0.26 [0.00, 0.65] | - | +0.26 |


## The heaviest stacks retired by their own thread's free, beside the paced scan (p25f)

- side A, 13.27 MiB a second, other: unresolved:
- side A, 0.22 MiB a second, other: unresolved:
- side A, 0.21 MiB a second, other: 0:
  - `0`
- side A, 0.12 MiB a second, other: unresolved:
- side A, 0.04 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side A, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side A, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side A, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side A, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side A, 0.02 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side A, 0.02 MiB a second, other: unresolved:
- side A, 0.02 MiB a second, other: unresolved:

- side B, 7.02 MiB a second, other: unresolved:
- side B, 0.38 MiB a second, other: unresolved:
- side B, 0.33 MiB a second, other: 0:
  - `0`
- side B, 0.13 MiB a second, other: unresolved:
- side B, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side B, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side B, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side B, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side B, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side B, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side B, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side B, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`


## The heaviest stacks freed across threads, beside the paced scan (p25f)

- side A, 27.40 MiB a second, other: unresolved:
- side A, 0.01 MiB a second, other: 0:
  - `0`
  - `0`
- side A, 0.01 MiB a second, other: unresolved:
- side A, 0.01 MiB a second, other: 0:
  - `0`
- side A, 0.01 MiB a second, other: 0:
  - `0`
- side A, 0.01 MiB a second, other: 0:
  - `0`
- side A, 0.01 MiB a second, other: 0:
  - `0`
- side A, 0.01 MiB a second, other: 0:
  - `0`
- side A, 0.01 MiB a second, other: unresolved:
- side A, 0.01 MiB a second, other: 0:
  - `0`
- side A, 0.01 MiB a second, other: 0:
  - `0`
- side A, 0.01 MiB a second, other: 0:
  - `0`

- side B, 1.95 MiB a second, other: unresolved:
- side B, 0.01 MiB a second, other: unresolved:
- side B, 0.01 MiB a second, other: 0:
  - `0`
  - `0`
- side B, 0.01 MiB a second, other: 0:
  - `0`
- side B, 0.01 MiB a second, other: 0:
  - `0`
- side B, 0.01 MiB a second, other: 0:
  - `0`
- side B, 0.01 MiB a second, other: 0:
  - `0`
- side B, 0.01 MiB a second, other: 0:
  - `0`
- side B, 0.01 MiB a second, other: 0:
  - `0`
- side B, 0.01 MiB a second, other: 0:
  - `0`
- side B, 0.01 MiB a second, other: 0:
  - `0`
- side B, 0.01 MiB a second, other: unresolved:


## The heaviest stacks emptied back to their segment, beside the paced scan (p25f)

- side A, 6.39 MiB a second, other: unresolved:
- side A, 1.56 MiB a second, other: 0:
  - `0`
- side A, 0.22 MiB a second, other: unresolved:
- side A, 0.12 MiB a second, other: unresolved:
- side A, 0.04 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side A, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side A, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side A, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side A, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side A, 0.02 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side A, 0.02 MiB a second, other: unresolved:
- side A, 0.02 MiB a second, other: unresolved:

- side B, 1.02 MiB a second, other: 0:
  - `0`
- side B, 0.75 MiB a second, other: unresolved:
- side B, 0.38 MiB a second, other: unresolved:
- side B, 0.11 MiB a second, other: unresolved:
- side B, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side B, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side B, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side B, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side B, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side B, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side B, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`
- side B, 0.03 MiB a second, the apply path:
  - `<glommio::task::raw::RawTask<core::pin::Pin<alloc::boxed::Box<<shoal_core::server::tables::storage::fs::FileSystem<shoal_spike_scan::ScanLab>>::spawn_intent_com`
  - `0xff000000001b810`