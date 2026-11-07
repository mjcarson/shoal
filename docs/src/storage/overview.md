# Storage Overview

Persistence in Shoal is built from three on-disk structures per table, per shard. Everything
in this section describes `FileSystem<D>`
(`shoal-core/src/server/tables/storage/fs.rs`), which is the only implementation of the
`StorageSupport` trait that persists anything. The other, `NoStorage`, is the absence of every
structure described here and is what makes a table ephemeral
([F9](../features/ephemeral-tables.md)).

## The three structures

```
                  writes
                     │
                     ▼
        ┌────────────────────────┐
        │      INTENT LOG        │   append-only WAL, one per shard per table
        │   Shard-0-active       │   [size][checksum][rkyv intent] …
        └───────────┬────────────┘
                    │ rotate when > intent_log_size
                    ▼
        ┌────────────────────────┐
        │  Shard-0-inactive-<g>  │   sealed, awaiting compaction
        └───────────┬────────────┘
                    │ FileSystemCompactor
                    │  group intents by partition,
                    │  merge with current archive copy
                    ▼
        ┌────────────────────────┐         ┌──────────────────────────┐
        │       ARCHIVES         │◀────────│       ARCHIVE MAP        │
        │  archives/<uuid>       │  offset │  partition key →         │
        │  [size][rkyv partition]│  size   │   {archive, offset, size}│
        └────────────────────────┘         └──────────────────────────┘
                                             maps/Shard-0  (snapshot)
                                             archives/intents/Shard-0 (its own WAL)
```

| Structure | Contains | Written by | Read by |
| --- | --- | --- | --- |
| **Intent log** | Individual mutations, in arrival order | The shard, synchronously on every write | Startup recovery; the compactor |
| **Archives** | Whole serialized partitions | The compactor | The loader, on partition faults |
| **Archive map** | Where each partition lives | The compactor | Every read that misses memory |

## Why this shape

**A write must be cheap.** Appending one serialized intent to a log is a sequential write of
tens to hundreds of bytes. Rewriting the partition it belongs to would mean a read, a merge,
and a much larger write. So writes go to the log and the merge is deferred.

**A read must not scan a log.** ~~A partition's current state lives in exactly one archive
extent, found by one map lookup and read with one `read_at`.~~ A partition's current state lives
in one archive extent, or, for a large sorted partition, in a base extent and up to
`fragment_max_chain` fragments merged over it since, found by one map lookup and folded as they
are read ([F61](../features/fragmented-partitions.md)); since [F133](../features/bounded-records.md)
a sorted partition past `max_record_bytes` has its base continue in pieces, extents of at most that
size, which a get reads in place and a scan's page a record at a time. The log is never consulted at read time
— only at startup.

**Compaction is where the two meet.** It converts a log of mutations into whole partitions,
which is also when deletes actually free space and tombstones actually disappear
([Compaction](compaction.md)).

This is recognisably an LSM shape, with two deliberate differences: there is exactly one
"level" (an archive extent is either current or garbage, never merged across levels), and
the map from key to extent is an explicit index rather than an implicit consequence of sorted
files.

## On a cluster node, the Raft log is the WAL

Everything above the archives is the standalone shape. A node with a `cluster:` block
([F40](../features/replication.md)) writes no intent log: every mutation is a command
proposed through the tablet group that owns its tablet, and the group's log - one shared
format 2 WAL per shard under `<latency_sensitive.path>/wal/Shard-N/`, every group's entries
multiplexed into it, one `fdatasync` per batch across groups - is what makes it durable. The
table applies a command when the group commits it, with no storage commit of its own, and the
compactor is handed a sealed WAL segment (`CompactionJob::Segment`) once every group in it
applied past its frames; the archives and the archive map are the same structures, written the
same way, and a `checkpoint.json` beside the segments records, per group, the log id they are
complete to. A directory is claimed at layout 1 for the intent-log shape and layout 2 for the
WAL shape, and a start the other way is refused by name. [Recovery](recovery.md) on such a node
is openraft's: the checkpoint, then the WAL, then the leader.

## Intent logs

One per shard per table, at
`<latency_sensitive.path>/<table>/intents/Shard-N-active`.

Each record is framed:

```
┌──────────────┬───────────────────┬──────────────────────┐
│ size (8 B)   │ gxhash checksum   │ rkyv-archived intent │
│              │ (8 B)             │ (size bytes)         │
└──────────────┴───────────────────┴──────────────────────┘
```

`shoal-core/src/server/tables/storage/fs.rs:322-348`

The intent types are per table kind:

```rust
pub enum SortedIntents<T> {
    Insert(T),
    Delete { partition_key: u64, sort_key: T::Sort },
    Update(SortedUpdate<T>),
}

pub enum UnsortedIntents<T> {
    Insert(T),
    Delete { partition_key: u64 },
    Update(UnsortedUpdate<T>),
    Conditional(UnsortedConditional<T>),
}
```

Each also has a `Conditional` variant since [F68](../features/conditional-writes.md), which only
a tablet group's WAL holds (`SortedConditional<T>` for the sorted one).

`.../persistent/sorted.rs:42-51`, `.../persistent/unsorted.rs:42-48`

Details in [The Intent Log](intent-log.md).

## Archives

Uuid-named files under `<throughput_sensitive.path>/<table>/archives/`, each holding many
partitions written back to back. The drawing below is **format
1**, every archive written before [F44](../features/repair.md); since F44 an archive is format 2, a
sixteen byte header and each record's size, a checksum over its bytes and its payload, every record
at a sixteen byte boundary since [item 228](../appendix/resolved/aligned-records.md)
([Archives and the Archive Map](archives-and-map.md#archives) draws it):

```
┌───────────┬──────────────────────┬───────────┬──────────────────────┬───
│ size(8 B) │ rkyv partition       │ size(8 B) │ rkyv partition       │ …
└───────────┴──────────────────────┴───────────┴──────────────────────┴───
             ▲
             └── ArchiveEntry.offset points here (after the size field)
```

`.../fs/compactor.rs:216-237`

The inline size prefix is not used for normal reads — the map already knows the size. Its
comment says it exists "only … in recovery operations of archive files"
(`.../fs/compactor.rs:220-221`), i.e. to rebuild a lost map by scanning. No such rebuild path
exists yet.

One archive is *active* at a time (`ArchiveMap::active`, `.../fs/map.rs:317`), receiving all
newly compacted partitions, in the order a merge wrote them, a hash map's, not in key order
([O142](../appendix/optimizations.md#o142-a-merge-writes-its-partitions-in-a-hash-maps-order)). Archives become garbage gradually as their partitions are rewritten
elsewhere, and are reclaimed by archive compaction ([Compaction](compaction.md)).

## The archive map

The index from partition key to extent:

```rust
pub struct ArchiveEntry {
    pub key: u64,
    pub archive: Uuid,
    pub offset: u64,
    pub size: usize,
}
```

`.../fs/map.rs:27-37`

~~Held in memory as `RefCell<HashMap<u64, ArchiveEntry>>` and persisted two ways at once — a
checksummed full snapshot at `maps/Shard-N`, plus an intent log of incremental changes at
`archives/intents/Shard-N`.~~ Paged since [F76](../features/paged-archive-map.md): a delta of the
changes since the last flush in memory, backed by an intent log at `archives/intents/Shard-N`;
immutable runs of 4 KiB index pages at `maps/Shard-N.run-<id>`, each with its directory and a
Bloom filter in memory; a cache of pages; and a checksummed manifest at `maps/Shard-N` naming the
runs, which is the map's commit point. Details in
[Archives and the Archive Map](archives-and-map.md).

The map is also the authority on **whether a partition exists on disk at all**. This is what
makes a miss cheap:

```rust
match self.map.probe(partition_id) {
    Probe::Found(_) | Probe::Unknown => { loader_tx.send(LoaderMsg::Request { .. }).await?; Ok(true) }
    Probe::Absent => Ok(false),
}
```

`FileSystem::load_partition`

A get for a partition that has never been written costs ~~one hash lookup and no IO~~ a probe of
the delta and each run's filter and no IO, unless a filter lets it through (about one key in a
hundred a run), when the loader reads the index page that says it is not there. For a sorted
partition this shard is already holding it costs that once rather than once per query, because
the sorted table records the absence, whether the probe or the loader found it
([Resolved #80](../appendix/resolved/never-flushed-partitions.md)). A partition nothing is holding
is still looked up on every get.

The check is deliberately made against the map rather than against the archive the read will
open, which allows a race: the compactor can prune the entry between this `Found` and the read
running. That race is the reason a read reports its own outcome rather than only its data — a
pruned partition is reported as absent, and the queries parked on it are released and answer
correctly by finding nothing
([Resolved #16, 51](../appendix/resolved/partition-load-failure.md)).

## Durability model

1. A write serializes its intent and appends it to the log. `commit` returns the log offset
   one past the record it just wrote (`.../fs.rs:351`).
2. The response is parked in `PendingResponse` against that position
   (`.../storage.rs:66-69`).
3. The `StreamWriter` writes buffers out asynchronously. Completions land in `FlushState`,
   shared between the writer and its detached IO tasks, which advances a *contiguous*
   watermark and then group commits an `fdatasync` behind it.
4. The completion also posts a `ServerMsg::DataFlushed` to the shard, which is what tells it to
   go and look. `PendingResponse::get` then releases every response at or below the durable
   watermark (`.../storage.rs`).

The client therefore hears "inserted" only after the intent is fdatasynced.

**Step 4's wakeup is a requirement, not a nicety.** The shard used to sweep its tables after every
message it handled, so the message was one of several things that could trigger a release; since
[F5](../features/flushed-sweep-gate.md) it is the only one. A watermark that advances without one
behind it is a write that is durable and never acknowledged.

Two properties make step 3 sound, and both matter:

- **The watermark is a low-water mark, not a maximum.** With `write_behind` defaulting to 128,
  io_uring completions routinely arrive out of order. Taking the highest completed offset
  would advance the watermark past data still in flight, so `FlushState` only advances over
  writes that have completed contiguously from the front of its queue.
- **The gate is `synced_pos`, not `written_pos`.** O_DIRECT skips the page cache but not the
  drive's own volatile write cache. Only an `fdatasync` makes a write survive power loss.

Set `durability: Async` (see [Configuration](../getting-started/configuration.md)) to gate on
`written_pos` instead and skip the fsync. That is faster and honest about what it gives up: a
write can be acknowledged and then lost to power loss.

If you want to know what the fsync actually costs on your hardware, measure it rather than
guessing — [Benchmarking](../performance/benchmarking.md) covers how, and why btrfs is a poor
host for this write path. **Measure it on your own hardware, not from the numbers here**: the
development machine writes to an Intel Optane SSD, whose fsync latency is roughly an order of
magnitude below a consumer NVMe, so it is close to the best case this decision has
([Performance Baseline](../performance/baseline.md#hardware)). An `Async` versus
`Fsync` comparison has not been captured yet.

Also solid: the archive map's manifest uses a proper write-temp → sync → rename → fsync parent
sequence (`fs/index/manifest.rs`), every run it names synced first, and intent log rotation fsyncs
before and after the rename.

## Crash consistency

The intent log is the recovery source. At startup a shard replays any sealed
`-inactive-<gen>` logs oldest-first, then the active log
(`.../fs/fs.rs:443-458`). A partially written record at the tail — a short header, a short
body, or a checksum mismatch — is treated as end of log and discarded
(`.../fs/reader.rs:41-100`), which is exactly right for a torn final write.

The gap: because rotation deletes a sealed log only *after* compaction has written and synced
the new partitions, a crash mid-compaction leaves the sealed log in place and it is replayed
next boot. Compaction is therefore idempotent by construction. But because "flushed" does not
currently imply "durable", acknowledged writes may not be in the log at all. See
[Recovery](recovery.md).

## Design notes

**Two writer profiles, one engine.** Intent logs and archives have opposite IO
characteristics, so the config splits them — small buffers and deep write-behind for the log,
large buffers and shallow depth for archives
([Configuration](../getting-started/configuration.md#two-writer-profiles)). They can also sit
on different devices.

**Direct IO throughout.** Everything opens with `dma_open` and writes through `DmaBuffer`,
bypassing the page cache. The database manages its own memory
([Memory and Eviction](../tables/memory-and-eviction.md)) rather than competing with the
kernel's, and write latency is not distorted by cache flushes. The cost is that all IO is
alignment-constrained, which is why `StreamWriter` exists at all.

**Per-shard files, no coordination.** Nothing is shared, so no locking, and no shard can
block another on IO. ~~The cost is that shard count is baked into the layout~~ The cost is that
the executor is baked into every filename, so a changed core count is a rehome of files before
a shard starts rather than a free restart ([F47](../features/local-rehome.md),
[Partitioning](../architecture/partitioning.md#limitations)).

## Limitations

- Acknowledgement latency now includes an `fdatasync`. Group commit amortises this under
  load, but a single isolated write pays a full write plus fsync round trip. This is measured:
  `stream::write_helper`, the DMA write and the sync behind it, averages **32.6 ms per call**
  against 344 ns for the partition insert it is persisting
  ([Performance Baseline](../performance/baseline.md#profile--where-the-time-goes)).
  The write path waits on storage, not on CPU.
- The filesystem matters more than it looks. **Shoal's storage is now on XFS**; it was on
  btrfs, which is copy-on-write and commits a log tree on every `fdatasync`, making it a poor
  choice for a write-ahead log. There is no before-and-after measurement of that change — no
  baseline existed when it happened. btrfs also silently falls back to buffered IO for a
  misaligned O_DIRECT write where ext4 and XFS return `EINVAL`, so a bug in the write path's
  alignment could hide there and **cannot hide on XFS** — the same misalignment now fails the
  write outright.
- One *persisting* storage engine. `NoStorage` is the second implementor and answers "nothing"
  to most of the trait, so the parts of `StorageSupport` that describe how bytes reach a device
  still have exactly one user ([F9](../features/ephemeral-tables.md)).
- ~~No checksums on archive data — only on intent log records and the map snapshot. A corrupt
  archive extent is detected only if rkyv validation happens to fail.~~ Every record of a
  format 2 archive carries a checksum verified on every read, and so do the checkpoint file
  and the retry sidecar ([F44](../features/repair.md)); an archive from before it is read
  unverified and counted until archive compaction rewrites it.
- No way to rebuild a lost archive map by scanning archives, despite the size prefixes being
  written for that purpose.
- No compression and no block-level encoding; partitions are stored as raw rkyv archives.
