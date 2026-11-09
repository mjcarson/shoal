# F138. WAL segments written ahead, and one flush a device, as an opt-in

**The scans plan's *After M23, optional* box,
[O151](../appendix/optimizations.md#o151-a-zen1-nodes-wal-syncs-are-bound-by-its-970-evos-flushes-once-the-drive-is-loaded).**
[F60](shared-wal-flush.md)'s two modes brought back onto today's WAL, off unless a node names them:
`cluster.replication.wal_mode: direct` writes each batch with `O_DIRECT` into a segment zero filled
ahead, so its sync is the device's flush and nothing else, and `shared` has every shard of a node on a
device share one flush. `buffered` stays the default.

## Context

F60 built these modes in round 14 and withdrew them: under the mixed bench then, the lab's devices
were busy with the compactor's archive writes, ext4 already batched the syncs, and a direct write
rewrote the block a batch ended in, so the WAL wrote more for nothing it could measure.

[Item 351](../appendix/resolved/the-cells-fall-is-the-drives.md) then found a load the WAL does bind.
Under M23's cell alone, each Zen1 node's five shards synced about 592 times a second, one device flush
each. About 75 s into the cell's synced writes the 970 EVO's flush rose from 0.82 to 2.83 ms, and the
cell's inserts fell from 2,471 to 1,454 a second. Five flushes were being made where one would cover the
same writes. That is O151.

The user decided (2026-11-08) to probe first, on titan in the drive's loaded state, and to build the
modes only if one flush shared beat each writer's own sync with disjoint intervals; the default stays
buffered unless the cell and the mixed bench both win. The probe, five writers of 8 KiB each warmed
100 s and measured 60 s, four rounds (`shoal-spike/results/o151/`):

| Way | Commits a second | Flushes a second | p99 ms |
| --- | --- | --- | --- |
| Buffered appends, own sync | 374 [371, 386] | 374 | 20.1 |
| Direct overwrites, own sync | 819 [805, 851] | 819 | 14.4 |
| Direct overwrites, one flush shared | 850 [788, 905] | 342 | 11.0 |

Both direct ways beat buffered with disjoint intervals, so the rule was met and the modes were built.
Most of the gain is the overwrite: a direct write inside blocks the file already maps changes no
metadata, so its sync is a flush alone, where an append grows the file and XFS logs that. Sharing the
flush gave the same commits at 2.4 times fewer flushes and a lower tail.

## What it does

- **`buffered`**, as before: each batch written through the page cache at its offset and synced on its
  own file.
- **`direct`**: each segment is created empty, filled with zeros to `segment_bytes` plus 1 MiB
  (`SEGMENT_SLACK`) and synced with its directory before its first batch (`direct::prepare`). While a
  segment fills, the next generation is prepared by a task of the writer's own. Each batch is one
  `O_DIRECT` write of the whole blocks it touches, starting with the block the last batch ended in,
  written again whole with the bytes it already held, and synced on its own file. A sealed segment is cut
  to its last frame and synced (`DirectSegment::seal`).
- **`shared`**: `direct`, with one device flush for every shard of the node whose WAL is on the device
  (`flush::FlushGroup`, one a filesystem's device, shared across the node's executors). A writer waits for
  a flush that started after its write completed. When none is in flight, it issues one on its own file.
- **A recovered segment is never appended to directly.** A node starting in a direct mode with frames in
  its last segment rotates to a new generation before its first batch (`ShardWal::set_mode`), and the
  recovered segment is sealed as it stands when the writer reaches that batch.
- **A prepared segment's zeros are cut at the next open** at `DEBUG` ("cutting a prepared wal segment's
  unused blocks"), where a torn tail of anything else is still cut at `WARN`.
- **`shared` is refused off XFS and ext4** at the shard's start, by name, since a copy-on-write
  filesystem's overwrite is a new allocation that only its own file's sync commits.

The mode is a node's, in its `shoal.yml` (`cluster.replication.wal_mode`), or an inventory's
`replication.wal_mode`, which shoaladm checks by name and renders into every node's file.

## Design choices

- **F60's code, not a new design.** Its `direct.rs` and `flush.rs` come back from `14c12970` nearly as
  they were; what changed is around them. The writer keeps [F98](commit-delay-bounded-by-the-sync.md)'s
  commit delay, bounded by what the batch took, now its write and its shared flush's wait together, the
  test's sync hold and [item 187](../appendix/resolved/recovered-segment-never-sealed.md)'s seal of a
  segment the writer never held.
- **Every byte of a direct write counted.** F60 ignored the count `write_at` returned. A short write is
  now an error, never a batch made durable (`direct::whole`).
- **An empty batch writes nothing.** A batch carrying only a waiter (`ShardWal::flush`) is synced as any
  other, with no block written for it.
- **Zeros, not recycled segments.** A segment is created empty and filled whatever was at its path, as
  F60 did: a recycled segment holds an older incarnation's frames, and a frame carries no generation to
  tell them apart by. A seed in every frame, the slice journal's method, would have let a segment be
  reused, at the cost of a frame format change; not taken while the zeros' cost is the question.
- **One group a filesystem's device**, by the major and minor numbers of the file's `st_dev`. Two
  filesystems on one drive are two groups, each flushing the whole drive, which is correct and shares
  less.

## Alternatives rejected

- **`shared` on any filesystem.** On btrfs or ZFS another file's flush does not commit where an
  overwrite went, so a write it covered could be lost by a crash. Refused there; `direct` syncs its own
  file and is taken anywhere.
- **Making a direct mode the default.** The user's rule keeps buffered unless the cell and the mixed
  bench both win on the lab. F60's round 14 found the mixed bench no faster and its write tail worse.
- **One flusher task a node, apart from the writers.** The probe's flusher was a process of its own. In
  the engine the waiting writer that finds none in flight issues the flush on its own file, so no thread
  is added and no executor waits on another's.

## Limitations

- **A direct mode writes more.** Each batch writes its last partial block again, and every segment is
  written twice, once as zeros. F60 measured titan's WAL at 67 to 87 MB/s against 25 under a load.
- **A shared flush is as slow as the slowest batch beside it**, since every shard on the device waits for
  one flush.
- **The flush counts are not in a node's figures.** A flush shared or issued is counted in the group
  (`FlushGroup::counts`) and read by its tests alone; the lab reads the whole NVMe's flushes from
  `/proc/diskstats`.
- ~~**Not yet judged on the lab as a node.** The A/B, the cell alone and the mixed bench in each mode
  against buffered, is recorded below once run.~~ **Judged on the lab** (2026-11-09, Performance):
  shared wins the cell's writes and loses the mixed bench, so `buffered` stays the default.
- **Neither mode wins a deep write load.** Under round 14's mixed bench, a thousand writes in flight,
  shared ran 0.67 times buffered's operations a second at 2.15 times its write p99, and `direct` 0.86
  times at 2.26, each tail disjoint. Both reached the device as more flushes a second than buffered's
  syncs did. A node opts in only where its writes are few at a time, as the cell's are.
- **A shared node's reads run at twice the rate in the cell's closed loop**, at 1.65 times the read p99.
  That is not a read made slower at the same load, and no read was compared at the same rate.

## Invariants to uphold

- **A write is durable only through a flush that started after it completed** (`FlushGroup::sync`): the
  flush in flight when a writer asked started before its write and never counts.
- **One flush is in flight on a device at a time**, and **a failed flush poisons the device's group for
  good**: Linux reports a writeback error once, so every WAL on the device stops
  ([Resolved #156](../appendix/resolved/wal-failure-stops-the-node.md)).
- **A segment is zero filled and synced, with its directory, before its first direct batch, and never
  reused.** A batch that would write past the prepared blocks is synced on its own file.
- **A recovered segment with frames is never written directly**: a direct mode rotates off it.
- **A shared flush is taken only where an overwrite stays in place**: XFS and ext4.
- **No lock is held across an `.await`** in the flush group; its state is a `std` mutex every executor of
  the node takes only to read and change counters and wakers.

## Performance

The probe above, on titan's loaded 970 EVO, then the lab's A/Bs: the cell alone, shared against buffered,
and round 14's mixed bench, shared and then `direct` against buffered.

**The cell alone** (2026-11-09, `shoal-spike-scan/results/o151-ab/`): this build on both sides, buffered
against shared, four side-rounds each in the order A B B A A B B A. Each arm was warmed 100 s past the 970 EVO's
change of flush and measured 120 s, on a cell of 2,100,000 rows so shared's inserts never wrapped its feed.
[O151](../appendix/optimizations.md#o151-a-zen1-nodes-wal-syncs-are-bound-by-its-970-evos-flushes-once-the-drive-is-loaded)
carries the run and what each figure means. Medians and ranges:

| Figure | Buffered | Shared | Shared / buffered | Disjoint |
| --- | --- | --- | --- | --- |
| rw50, inserts a second | 3,523 [3,476, 3,547] | 6,837 [6,783, 6,915] | 1.94 | yes |
| rw50, insert p99 ms | 17.2 [17.1, 17.3] | 10.2 [10.1, 10.6] | 0.59 | yes |
| rw50, reads a second | 3,522 [3,475, 3,546] | 6,842 [6,787, 6,917] | 1.94 | yes |
| rw50, read p50 ms | 0.215 [0.214, 0.216] | 0.223 [0.221, 0.229] | 1.04 | yes |
| rw50, read p99 ms | 0.956 [0.921, 0.983] | 1.58 [1.47, 1.63] | 1.65 | yes |
| insert100, inserts a second | 3,567 [3,532, 3,589] | 6,873 [6,061, 6,959] | 1.93 | yes |
| insert100, insert p99 ms | 17.6 [17.5, 17.7] | 11.1 [10.8, 14.2] | 0.63 | yes |
| titan's MiB written a second, rw50 | 13.8 [13.7, 14.0] | 32.1 [32.0, 32.2] | 2.32 | yes |

**The mixed bench** (2026-11-09, `shoal-spike-scan/results/o151-mixed/` and `o151-mixed-direct/`): this build
on both sides, eight side-rounds ABBA each, every round a TMDB side cluster in its mode, the whole csv
loaded and 120 s of the loader's `drive`, eight workers of 128 queries in flight. Shared against buffered:

| Figure | Buffered | Shared | Shared / buffered | Disjoint |
| --- | --- | --- | --- | --- |
| the bench's operations a second | 66,930 [59,893, 73,046] | 44,522 [42,439, 57,941] | 0.67 | yes |
| gets a second | 46,853 [41,928, 51,130] | 31,161 [29,703, 40,565] | 0.67 | yes |
| get p99 ms | 47.7 [44.3, 54.0] | 40.6 [38.0, 49.0] | 0.85 | no |
| keyword p99 ms | 59.1 [57.4, 65.6] | 53.5 [51.0, 62.5] | 0.91 | no |
| update p99 ms | 1,270 [1,176, 1,378] | 2,738 [1,879, 2,933] | 2.16 | yes |
| insert p99 ms | 1,270 [1,180, 1,377] | 2,733 [1,882, 2,949] | 2.15 | yes |
| the load's seconds | 53.5 [50, 54] | 55.5 [53, 60] | 1.04 | no |
| hyperion's flushes a second, the bench | 526 [519, 532] | 790 [697, 825] | 1.50 | yes |
| titan's flushes a second, the bench | 429 [342, 533] | 523 [355, 708] | 1.22 | no |

`direct` against buffered, another run:

| Figure | Buffered | Direct | Direct / buffered | Disjoint |
| --- | --- | --- | --- | --- |
| the bench's operations a second | 76,770 [67,731, 84,250] | 66,102 [56,548, 71,356] | 0.86 | no |
| get p99 ms | 48.0 [46.6, 51.0] | 39.2 [37.6, 41.7] | 0.82 | yes |
| keyword p99 ms | 55.4 [52.0, 59.6] | 51.2 [46.6, 52.9] | 0.92 | no |
| update p99 ms | 823 [671, 1,106] | 1,846 [1,652, 3,070] | 2.24 | yes |
| insert p99 ms | 818 [666, 1,107] | 1,847 [1,645, 3,023] | 2.26 | yes |
| the load's seconds | 55 [54, 58] | 56.5 [51, 61] | 1.03 | no |
| titan's flushes a second, the bench | 292 [284, 316] | 513 [466, 559] | 1.75 | yes |
| hyperion's flushes a second, the bench | 292 [287, 492] | 503 [472, 807] | 1.73 | no |

Neither mode wins it, so `buffered` stays the default.

## Tests

| Test | Proves |
| --- | --- |
| `a_directly_written_wal_passes_the_openraft_storage_suite` (`shoal-core/src/server/wal/tests.rs`) | openraft's whole storage suite over a WAL in `direct` and in `shared` mode |
| `direct_segments_share_flushes_and_recover_whole` (same) | F60's row: two WALs on one device share flushes across rotations, every completion fires, sealed segments are cut to their frames, a reopen replays every entry, and a buffered WAL reopened in a direct mode rotates off its last segment and seals it |
| `a_direct_wal_left_unclosed_recovers_every_durable_entry` (same) | A direct WAL dropped without its close reopens with its segments cut to their frames, its prepared next generation empty and appended to, and every entry read back |
| `a_shared_wal_is_refused_where_blocks_are_not_overwritten_in_place` (same) | On tmpfs `shared` is refused by name and the mode left as it was, `direct` and `buffered` taken; the test switch takes it |
| `waiters_share_the_next_flush_and_never_the_one_in_flight`, `a_failed_flush_poisons_the_group`, `executors_on_other_threads_share_flushes` (`shoal-core/src/server/wal/flush.rs`) | F60's flush group: six callers take two flushes, never counting the one in flight; a failed flush refuses every caller after it; four executors on their own threads share flushes |
| `every_acknowledged_write_survives_a_kill_on_directly_written_wals` (`shoal/tests/cluster_fixture.rs`) | Three nodes in each direct mode, their WALs rotating every 64 KiB, killed and started again: every acknowledged note reads back at `Quorum` through every node |
| `the_replication_block_parses_with_its_defaults` (`shoal-core/src/server/conf/cluster.rs`) | `wal_mode` is `buffered` unless named, each mode read by its name, and another refused |
| `an_inventory_that_cannot_be_a_cluster_is_refused`, `a_node_file_says_how_it_enters_and_holds_no_password` (`shoaladm/src/deploy/`) | An inventory's `replication.wal_mode` is taken in each mode and refused by name otherwise, and rendered into a node's file only when named |
| `a_group_split_renders_the_roots_the_engine_claims` (`shoal-bench/tests/deploy_render.rs`) | The rendered `wal_mode: shared` is read by the engine's own loader as its mode |

## Related

- [F60](shared-wal-flush.md), the modes as first built and why they were withdrawn.
- [O151](../appendix/optimizations.md#o151-a-zen1-nodes-wal-syncs-are-bound-by-its-970-evos-flushes-once-the-drive-is-loaded)
  and [item 351](../appendix/resolved/the-cells-fall-is-the-drives.md), the load they are for.
- [F98](commit-delay-bounded-by-the-sync.md), the commit delay the writer keeps.
