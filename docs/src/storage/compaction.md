# Compaction

Compaction converts intent logs into archives, and reclaims space from archives that have
gone mostly stale. Both jobs run on one background task per shard per table:
`FileSystemCompactor` (`shoal-core/src/server/tables/storage/fs/compactor.rs`), spawned
~~onto the medium-priority task queue~~ onto the shard's **merge queue** since
[O192](../appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll)
(`FileSystem::spawn_intent_compactor`, `.../fs.rs`), where every loop of a merge takes a step that
gives the core up ([below](#a-merge-gives-its-shard-up-between-items)).

## Jobs

```rust
pub enum CompactionJob {
    IntentLog { path: PathBuf, generation: u64 },
    Segment { path: PathBuf, generation: u64, frames: Vec<(u64, u32)>, positions: Vec<(GroupId, WalLogId)> },
    Snapshot { group: GroupId, schema_id: u64, tablets: Vec<u16>, at_least: Option<WalLogId>, membership, retries, dir: PathBuf },
    Install { group: GroupId, tablets: Vec<u16>, path: PathBuf },
    Archives,
    Shutdown,
}
```

`shoal-core/src/server/tables/storage.rs`

The compactor loop is a `match` on these (`.../fs/compactor.rs`). `IntentLog` jobs arrive on
an unbounded channel from the table's own `compact_if_needed` on a standalone node. `Segment`
is the cluster node's ([F40](../features/replication.md)): the shard loop hands the compactor
one sealed WAL segment and the offsets of this table's command frames in it, in log order per
group, once every group with frames in the segment has applied past them - so nothing
uncommitted is ever merged - and the compactor reads those frames, applies them exactly as it
applies intents, and reports `SegmentCompacted` so the groups' checkpoints can move and the
segment can go once every group has purged past it. Since [F43](../features/node-recovery.md)
the segment job also carries `positions`, the highest log id it holds per group, which the
compactor keeps as its merged boundary, and only frames above each group's checkpoint are
handed to it after a restart ([item 104](../appendix/resolved/segments-recompacted-after-restart.md)).
`Snapshot` and `Install` are the cluster node's too ([F43](../features/node-recovery.md)):
`Snapshot` cuts one group's tablets out of the archives as they stand between two jobs - the
compactor is the only writer and runs one job at a time, so the map between two segment jobs
is exactly the state after every frame merged so far - into one file under `dir` at the
merged boundary or the loop's checkpoint, whichever is higher, with the group's remembered
requests filtered to the boundary in its trailer, and reports `SnapshotBuilt`; `Install`
writes every record of a verified file into the active archive as it is, removes every
partition of the covered tablets the map names and the file does not, syncs the data and the
map intent log, repoints the map and reports `SnapshotInstalled` with the trailer. Both are
redoable: a record written twice is a new archive copy and a repoint, and removing an absent
key is nothing, which is what lets the install be started over from its marker after a crash.
`compact_if_needed` never fires on a cluster node; the sweep that resolves segments runs on
the loop's tick.

## Triggering

Checked on every call to `get_flushed`, i.e. once per shard loop iteration
(`.../persistent/sorted.rs:1126`):

```rust
let max_size = self.table_conf.latency_sensitive.intent_log_size;
if force || self.intent_log2.get_unflushed_pos() > max_size {
    let mut new_path = self.table_conf.get_intent_path(R::name());
    new_path.push(format!("{}-inactive-{}", self.shard_name, self.generation));
    let flushed_pos = self.intent_log2.refresh(&new_path).await?;
    self.intent_tx.send(CompactionJob::IntentLog { path: new_path, generation: self.generation }).await?;
    self.generation += 1;
    self.intent_tx.send(CompactionJob::Archives).await?;
    Ok(FlushProgress { durable_pos: flushed_pos, generation: self.generation, rotated: true })
} else {
    Ok(FlushProgress {
        durable_pos: self.intent_log2.get_flushed_pos(),
        generation: self.generation,
        rotated: false,
    })
}
```

Since [Resolved #122](../appendix/resolved/intent-log-failure.md), neither a writer error nor a
`refresh` that fails is returned with `?` any more. Either one fails the log and returns
`FlushProgress { failed: true, .. }` at the watermark where it stopped, and a failed log is
never rotated again.

`.../fs.rs:365-409`

`rotated` is what tells the caller it cannot compare positions across the boundary: the new
file's offsets restart at 0, so `get_flushed` drains its pending responses wholesale instead
of testing them. They are all durable — `refresh` fdatasynced the old file before renaming it.

Three things happen atomically from the table's point of view: the active log is renamed and
fsynced (`refresh`, see [The Intent Log](intent-log.md#rotation)), an intent compaction job is
queued for it, and an archive compaction job is queued behind it.

The threshold compares `get_unflushed_pos()` — bytes *accepted*, not bytes durable — so
rotation bounds log size and replay time regardless of IO progress.

`force = true` is passed once, at table construction (`.../persistent/sorted.rs:218`), so
every table compacts whatever it just replayed immediately on startup.

## Generations

`generation` is a per-table counter incremented on each rotation. It names "the epoch whose
writes are now sealed", and it is what makes eviction safe.

Every in-memory partition records the generation it was last modified in. Every write path
stamps the generation it commits in; the unsorted update of a loaded partition did not until
[Resolved #124](../appendix/resolved/unsorted-update-generation.md), and the older log's
compaction could evict its update:

```rust
pub enum MaybeLoaded<P: PartitionSupport> {
    Loaded { partition: P, generation: u64 },
    Accessible(ReadResult),
}

pub fn is_evictable(&self, flushed_generation: u64) -> bool {
    match self {
        Self::Loaded { generation, .. } => *generation <= flushed_generation,
        Self::Accessible(_) => true,
    }
}
```

`.../tables/partitions.rs:29-52`

A `Loaded` partition may only be evicted once its generation has been compacted — otherwise
its changes exist only in an uncompacted log and dropping it would lose them until recovery.
An `Accessible` partition is always evictable: it is a read-only view of bytes already on
disk.

Two rules make that check mean what it says, and both were broken until recently
([Resolved Issues #5](../appendix/resolved/resurrected-deletes.md)):

- **Every mutation stamps the partition with the open generation.** Unsorted tables replace the
  whole `MaybeLoaded` and get this for free; sorted partitions are mutated in place, so each
  path assigns it explicitly (`.../persistent/sorted.rs:371`, `:742`, `:914`).
- **Only a compacted generation may be compared against.** `MarkEvictable` from the compactor
  carries the generation of the log it just sealed and compacted; every other sender passes the
  table's `flushed_generation`, which is advanced only from those messages. Generations start
  at 1 (`.../fs.rs:294-295`) so 0 can mean "nothing compacted yet".

This is the correct invariant, and it has a consequence:
[under sustained writes, partitions are never evictable](../tables/memory-and-eviction.md#the-generation-trap).

## Intent log compaction

```rust
async fn compact_intent(&mut self, path: PathBuf, generation: u64) -> Result<(), ServerError> {
    let truncated = self.sort_intent_log(&path).await?;
    // work out what deleting this log is about to cost us before we touch it
    let loss = classify_tail(truncated, !self.changes.is_empty());
    let partitions = if self.changes.is_empty() {
        // this log had nothing to compact so there is nothing to write
        Vec::default()
    } else {
        self.load_partitions_for_intents().await?;
        self.apply_intents(loss).await?;
        self.write_partition().await?
    };
    // say what this log cost us, on both paths
    match loss {
        TailLoss::None => (),
        TailLoss::Whole => event!(Level::WARN, msg = "Discarding an intent log we could read no entries from", ..),
        TailLoss::Tail  => event!(Level::WARN, msg = "Discarding the unreadable tail of an intent log we compacted", ..),
    }
    // delete our no longer needed inactive intent log, which is safe for both arms
    glommio::io::remove(path).await?;
    // tell our shard this generation is now durable even if it was empty, since
    // that is what tells our table how far its data has been compacted
    self.send_mark_evictables(generation, partitions).await?;
    Ok(())
}
```

`.../fs/compactor.rs`

**The report sits below the branch because the delete does.** `self.changes.is_empty()` asks
whether there is work to do, not whether anything was lost, and a log is removed on both of its
arms. Reporting from inside one arm meant a compaction that read half a damaged log and merged
that half said nothing at all, while one that read none of it warned — the more data dropped, the
quieter the compaction ([item 44](../appendix/resolved/compaction-tail-loss.md)). `classify_tail`
is called *before* the branch because `apply_intents` drains `self.changes`, so asking afterwards
would call every damaged log `Whole`.

The `MarkEvictable` is sent unconditionally, even for a log that compacted to nothing. It is
not only a list of partitions — it is also how a table learns how far its data has been
compacted, so skipping it for an empty generation would pin every partition tagged with that
generation until some later compaction happened to lift the watermark past it.

```
  Shard-0-inactive-7
        │
        │ 1. sort_intent_log: read every record, group by partition key
        ▼
  changes: HashMap<u64, Vec<Intent>>
        │
        │ 2. load_partitions_for_intents: read current archive copy of each
        ▼
  loaded: HashMap<u64, Partition>
        │
        │ 3. apply_intents: replay in order; empty partitions are pruned
        ▼
  loaded (merged)
        │
        │ 4. write_partition: serialize each into the active archive,
        │    log a MapIntent::Entry, sync, publish to the shared map
        ▼
  archives/<active-uuid>  +  archives/intents/Shard-0
        │
        │ 5. remove the inactive log
        │ 6. MarkEvictable ──▶ shard
        ▼
```

### 1. Sort by partition

```rust
while let Some(read) = reader.next_buff().await? {
    let (partition_key, intent) = T::partition_key_and_intent(&read)?;
    self.changes.entry(partition_key).or_default().push(intent);
}
```

`.../fs/compactor.rs:153-160`

Grouping by partition turns scattered log records into one merge per partition, and preserves
per-partition ordering because the log is read in order.

Note `changes` is a field, not a local. It is drained by `apply_intents`
(`.../fs/compactor.rs:201`) and reused across jobs — deliberate allocation reuse, but it means
an error partway through leaves stale state for the next job.

### 2. Load current copies

```rust
for partition in self.changes.keys() {
    if let Some(entry) = self.map.to_archive.borrow().get(partition) {
        let handle = self.map.get_archive(&entry.archive).await?;
        let read = handle.read_at(entry.offset, entry.size).await?;
        let archived = <T as RkyvSupport>::access(&read)?;
        handle.close().await?;
        let deserialized = <T as RkyvSupport>::deserialize(archived)?;
        self.loaded.insert(*partition, deserialized);
    }
}
```

`.../fs/compactor.rs:184-203`

Read-modify-write per partition. This is the expensive part of compaction and the reason it
runs on the medium-priority queue: a rotation touching a thousand partitions performs a
thousand random reads.

Since [F76](../features/paged-archive-map.md) the map is paged, so the sketch above is the shape
and not the code: every partition with intents is looked up at once first
(`self.map.chains_of`), each index page read once and a run's filter ruling out the partitions it
does not hold, and the chains found are kept (`olds`) until the job repoints them, since every
repoint names what it replaces.

**Since [F61](../features/fragmented-partitions.md) a large sorted partition skips this step.**
`split_fragments` runs first. A sorted partition whose base record is at least
`fragment_min_bytes`, whose chain has room, and whose batch holds only inserts and deletes is
written as a fragment built from its intents alone. It is never read. Every other partition is
loaded as its base with its chain folded over it, and is written whole in step 4, which ends
the chain. Since [F133](../features/bounded-records.md) a base is judged by its base and its pieces,
no fragment counting past `max_record_bytes` is written, and none is that a page could not hold
beside its chain.

### 3. Apply

`apply_intents` (`.../fs/compactor.rs:204-216`) dispatches to the table type. For sorted
tables:

```rust
for intent in intents {
    match intent {
        SortedIntents::Insert(row) => { entry.insert(row); }
        SortedIntents::Delete { sort_key, .. } => { entry.rows.remove(&sort_key); }
        SortedIntents::Update(update) => { entry.update(&update); }
    }
}
if entry.is_empty() { ShouldPrune::Yes } else { ShouldPrune::No }
```

`.../persistent/sorted.rs:1370-1401`

**This is where tombstones actually die.** At runtime a delete inserts `MaybeRow::Tombstone`
so it can shadow data still on disk; at compaction the row is genuinely removed, because the
rewritten archive simply will not contain it ([Partitions](../tables/partitions.md)). A
fragment is the one place a tombstone reaches disk ([F61](../features/fragmented-partitions.md)).
It removes the base's row when the chain is folded, and no fold leaves one, so every whole
partition a reader is handed still holds none.

The unsorted version does the same job with one row instead of a map, and seeds from the
partition's current archive copy so an update whose insert lives in an earlier, already
compacted log still has something to apply itself to:

```rust
// start from this partitions current archive copy if it has one, since an
// update can target a row whose insert was compacted generations ago
let mut maybe_partition = loaded.remove(&key);
```

`.../persistent/unsorted.rs`

`ShouldPrune::Yes` drops the partition from `loaded`, so it is not rewritten — and the key is
recorded so its archive entry can be dropped too:

```rust
if let ShouldPrune::Yes = T::apply_intents(&mut self.loaded, partition, intents) {
    // this partition should be pruned as it is empty
    self.loaded.remove(&partition);
    // this partition is not going to be rewritten, so its old archive entry
    // has to go too or the map keeps pointing at its pre-delete copy
    self.removals.push(partition);
}
```

`.../fs/compactor.rs`

Those removals are written to the map intent log as `MapIntent::Remove(key)` in step 4 and
applied to the map only after the sync, like every other map change (since F76, a removal in the
map's delta that shadows whatever a run still holds). They also join the
`to_mark` list, so the tombstone shadowing a pruned partition becomes evictable in the same
generation its archive entry disappears — the tombstone is needed exactly until then, and no
longer.

This used to be a `// TODO: does anything else need to be done to remove this partition from
archive maps?`, and the answer was yes: the entry stayed in `to_archive`, a subsequent read
found it, loaded the stale partition, and resurrected deleted rows. See
[Resolved Issues #5](../appendix/resolved/resurrected-deletes.md).

### 4. Write out

`write_partition` (`.../fs/compactor.rs:216-276`) serializes each partition into the active
archive, logs a `MapIntent::Entry`, syncs both writers, and only *then* publishes entries to
the shared map. ~~It takes the partitions in `loaded`'s iteration order, a `HashMap`'s, which std seeds
at random, so a merge block holds every tablet of its segment in no order: a scan's page then reads
a tablet's records at random~~ Since [F121](../features/merges-in-key-order.md) it takes them in key
order, its whole records and its fragments sorted together, so a merge block holds each tablet's
records of its segment in one stretch, which a scan's page reads forward; before, it took `loaded`'s
iteration order, a `HashMap`'s, which std seeds at random ([O142](../appendix/optimizations.md#o142-a-merge-writes-its-partitions-in-a-hash-maps-order),
[W42](../future-work/scans/scan-speed.md#how-a-tablets-records-lie-on-disk)). A fragment is written the same way. Its intent is `MapIntent::Chain`, naming the
base and every fragment, oldest first, and it is published with `set_chain`
([F61](../features/fragmented-partitions.md)). Since [F133](../features/bounded-records.md) a sorted
partition whose archive passes `max_record_bytes` is written as a base and its pieces, records of at
most the bound back to back (`into_records`, `write_records`), under one `MapIntent::Pieces` and
published with `set_chain` too:

```rust
self.writer.sync().await?;
self.map_writer.sync().await?;
for (id, entry) in self.entries.drain(..) {
    self.map.set_partition(id, entry);
}
```

`.../fs/compactor.rs:255-262`

`loaded` is cleared once its partitions have been written (`.../fs/compactor.rs:254`). It used
not to be, and because this loop iterates the whole map rather than the current job's changes,
**every partition the compactor had ever read was re-serialized and re-mapped on every
compaction** — unbounded write amplification, and a `to_mark` list that grew with the table
rather than the job.

Ordering matters: the in-memory map is not repointed until the data and the map intent are
both on disk. ~~A crash before the sync leaves the map pointing at the old copy, which is still
intact — the compaction is simply lost and will be redone from the sealed log.~~ That was true
of the in-memory map and false of the one on disk. The map intents went into the intent log's
writer as each partition was written, and that writer flushes every buffer as it fills. So a
crash before the sync could leave intents on disk naming records the archive never got, and on
restart the map pointed past the end of its archive
([Resolved #159](../appendix/resolved/map-ahead-of-archive.md)). **A job's intents are now staged
in memory and written only after the archive is synced** (`sync_job`, or `bound_staged` every
4 MiB for a long job). The order on disk is records, then intents, then the map repointed. A
crash before the sync leaves the old entries on disk, and the job is redone from the sealed log.
A map written by an older build can still hold such intents, and loading the intent log skips an
entry whose record lies past its archive's end, keeping the entry before it.

Note `sync()` here is `DmaStreamWriter::sync`, glommio's, which does flush and fsync — unlike
`StreamWriter::sync`, which only issues a background write
([The Intent Log](intent-log.md#group-commit)). Same name, different guarantee.

### 5. Delete the log

`glommio::io::remove(path)` (`.../fs/compactor.rs:370`), on every path out of the compaction.
It sits after the write and before the `MarkEvictable`, which is the ordering that matters: the
log is removed only once `write_partition` has synced both the archive and the map intent, and
the generation is announced durable only once the log holding it is gone.

~~Only reached when `changes` was non-empty. An intent log that produced no changes is never
deleted, so it stays on disk and is replayed on every subsequent startup.~~ **No longer true.**
The removal used to be the last statement of the branch that had partitions to write, so a
rotation that compacted nothing — which is what every restart of a quiet table produces — left
its log behind until the next startup swept it. Fixed by
[item 14](../appendix/resolved/empty-rotated-logs.md), which also made a log the reader could
read no entries from delete with a warning rather than silently.

The log still gets created, though: a forced rotation happens whether or not the active log holds
anything ([O21](../appendix/optimizations.md#o21-a-forced-rotation-of-an-empty-intent-log-does-the-whole-rotation-anyway)).

### 6. Mark evictable

`MarkEvictable { generation, table, partitions }` goes back to the shard
(`.../fs/compactor.rs:306-320`), which routes it to the table's `mark_evictable`. Partitions
whose generation is now covered are added to the shard LRU as eviction candidates, sorted
partitions have their now-redundant tombstones swept, ~~and~~ a partition a read is in flight for is
left as it is for that read's landing, since the read may hold the archive from before this merge
([Resolved #506](../appendix/resolved/tombstones-swept-under-a-read.md)), and the table advances its record of how
far its data has been compacted
([Memory and Eviction](../tables/memory-and-eviction.md#becoming-evictable)).

This is last, not fifth as this page used to number it. The removal has always come first on the
path that had partitions to write; [item 14](../appendix/resolved/empty-rotated-logs.md) made that
true of the other path too, and the order is now an invariant rather than an accident of which
branch the code took. What that unification cost is worth reading alongside it: it left the
report of *what the removal discarded* behind in one branch, which is
[item 44](../appendix/resolved/compaction-tail-loss.md).

## Archive compaction

`compact_archives` (`.../fs/compactor.rs`) reclaims space from archives whose live fraction has
dropped. Since [O74](../appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench)
a pass reads the records it copies 16 at a time, stops once it has copied
`throughput_sensitive.archive_pass_bytes` (16 MiB) - inside an archive if it has to, leaving the
rest of that archive for the next pass - and is queued again behind the jobs waiting; and a new
pass waits out `archive_pass_interval` (a minute) since the last one began. The sketch below is the
shape of one pass before those changes.

```rust
let mut sorted = self.map.sort_by_load();          // least utilised first
for (used, archive_ids) in &sorted.sorted {
    for old_id in archive_ids {
        if let Some(entries) = sorted.entries.remove(&old_id) {
            let archive = DmaFile::open(&path).await?;
            let size = archive.file_size().await?;
            if *used as f64 > size as f64 * 0.50 { continue; }        // >50% live: skip
            if *old_id == *self.map.active.borrow() {
                if size < MIN_ARCHIVE_COMPACTABLE { continue; }       // small active: skip
                *self.map.active.borrow_mut() = Uuid::new_v4();       // rotate instead
                ...
                continue;
            }
            for mut entry in entries { /* copy live data into the active archive */ }
            /* log DeleteArchive, queue the file for removal */
        } else {
            /* empty archive: log DeleteArchive, queue for removal (unless active) */
        }
    }
}
```

The rules:

- **Skip archives more than 50% live.** Rewriting them costs more than it reclaims. *Except an
  archive from before checksums* ([F44](../features/repair.md)): a format 1 archive is
  rewritten whatever its utilization, since rewriting it into the format 2 active archive is how
  its records come to carry a checksum; every record read for the rewrite is verified first, so
  a corrupt one fails the compaction rather than being laundered under a fresh checksum.
- **Never compact the active archive in place.** If it qualifies, mint a new active uuid and
  swap the writer instead. The comment explains why: compacting it "can lead to dangling
  partitions if we have already compacted data to the prior active archive in this
  compaction" (`.../fs/compactor.rs:488-491`). Entries written to it earlier *in this same
  pass* would be invalidated.
- **`MIN_ARCHIVE_COMPACTABLE` guards the active archive** from rotating while it is still
  small — otherwise a lightly used table would churn through uuids.

  ```rust
  /// This is 10 Mebibytes
  const MIN_ARCHIVE_COMPACTABLE: u64 = 10 << 20;
  ```

  ~~`.../fs/compactor.rs:31-33` — the comment says 100 MiB; the value is 10 MiB.~~ The comment
  said 100 MiB, and was corrected with O74.

- **Empty archives are deleted outright**, unless active — an empty active archive might just
  not have been written to yet (`.../fs/compactor.rs:541-546`).
- **A partition in pieces moves as its records, and a whole record past the bound moves in pieces.**
  Since [F133](../features/bounded-records.md) a pass copies a partition in pieces with no fragment
  record for record, folds a chain with fragments and writes it in the records a merge would, and
  cuts a whole sorted record past `max_record_bytes`, which only a build before F133 wrote, into
  pieces as it moves it. An archive's pieces count toward its live bytes, so one holding pieces
  alone is never taken for empty.

Live entries are copied into the active archive with the same size-prefix framing, their
`ArchiveEntry` is updated to the new location, and a `MapIntent::Entry` is logged
(`.../fs/compactor.rs:497-535`). Only after both writers sync (`:576-577`) are entries published
and old archives removed from the map, and only then are the files unlinked.

That ordering is the crash-safe one: new copy on disk → map repointed → old file deleted. ~~A
crash anywhere leaves the map pointing at data that still exists.~~ It was not quite that
order: the new entries and the `DeleteArchive` intents reached the intent log as they were
made, ahead of the copy they named. Staged since [#159](../appendix/resolved/map-ahead-of-archive.md),
they are written after the new archive is synced, so a crash anywhere leaves the map on disk
pointing at data that exists.

**A crash after the map settles and before the unlink left the file for good**
([Resolved #340](../appendix/resolved/orphan-archives-swept.md)). The next start replays the
`DeleteArchive`, and its compactor commits the map and begins the log again, so no manifest or log
names the archive and no pass weighs it again. A start now sweeps every table's archive directory
before any shard opens it, and removes a file only once no map on disk names it, replayed and its
index read ([Recovery](recovery.md#before-any-table-opens-the-archive-sweep)). The pass tries every
unlink: one already gone is no failure, and one that cannot be removed is warned of and left to that
sweep rather than failing a pass whose map is already settled.

### ~~None of the above has ever run in a test~~

**It does now.** `an_archive_pass_stopped_inside_an_archive_loses_nothing`
(`shoal/tests/persistent_unsorted_table.rs`, O74) writes twelve megabytes of rows, rewrites seven in
ten, and has passes with a 64 KiB budget copy the rest out of the largest archive a piece at a time
until it is deleted, then reads every row back. The fixture's
`an_archive_compaction_leaves_a_corrupt_record_and_quarantines_it` runs a pass too, and the lab
runs thousands. What follows is the section as it stood.

This section describes the only component in Shoal that **rewrites committed data**, and the whole
of it is unexercised. `MIN_ARCHIVE_COMPACTABLE` is 10 MiB and no test writes near that, so
`compact_archives` returns without doing work in every run of the suite
([Test Coverage](../appendix/test-coverage.md#compaction-and-archive-rotation)). Specifically
untested:

| What | Why it matters |
| --- | --- |
| The 50% utilisation decision | The one branch that decides whether committed bytes get rewritten at all |
| Copying live entries into the active archive | The rewrite itself, including the size-prefix framing it re-emits |
| Active-archive rotation | Mints a new uuid and swaps the writer mid-pass, which is the trickiest ordering here |
| Archive deletion | The step that makes a crash-safety mistake permanent |
| `sort_by_load` | Decides what is even considered; ~~[O9](../appendix/optimizations.md#o9-every-intent-log-rotation-walks-the-entire-on-disk-partition-set)'s full walk~~ read from the live bytes per archive the map keeps since [F76](../features/paged-archive-map.md), and the chosen archives' records gathered in one scan of the index (`gather`) |

`build_pressured_config` (`shoal/tests/utils.rs`) shrinks the *intent log* to 4 KiB so generations
advance quickly, which is what the eviction tests need. Archives are a separate threshold and
nothing shrinks it — making `MIN_ARCHIVE_COMPACTABLE` configurable is an open
[TODO](../appendix/todos.md#storage) and is the cheapest way in.

**Read this against the failure that did surface.** A read whose archive was not on disk used to
create an empty one and fail much later as corruption
([Resolved #57](../appendix/resolved/missing-archive.md)). The way an entry comes to point at an
archive that is gone is *this* code — the compactor deletes an archive once it has rewritten what
was live in it — so the one defect that has been observed in this area was observed from the read
side, by a test that never ran a compaction. That is the shape of the gap: the consequences are
reachable from tests, the cause is not.

## Shutdown

`shutdown` (`.../fs/compactor.rs:616-665`) flushes and closes the archive writer, then checks
whether the active archive ended up empty — by asking the filesystem for its size rather than
trusting the writer position, "to ensure we don't delete any archives with data"
(`.../fs/compactor.rs:497-499`). If empty, it is logged as deleted and unlinked. Then the map
writer is flushed and closed.

## Design notes

**One background task, two job kinds, one channel.** Intent and archive compaction never run
concurrently for a table, so they cannot race over the active archive or the map. Rotation
queues them in order — intent first, then archives — so archive compaction always sees the
freshly written partitions.

**Compaction is idempotent.** A sealed log is deleted only after its results are durable, so
a crash mid-compaction just means it runs again from the same input.

**Publish-after-sync, everywhere.** In both paths, the in-memory map is updated only after
the data and the map intent have been synced. The shared map never points at bytes that are
not on disk.

**50% is the space/write-amplification knob.** Compacting at higher utilisation reclaims less
per byte rewritten. ~~It is hardcoded~~ It is `throughput_sensitive.archive_pass_live_percent`
since O74's remainder, 50 by default and held to 1–99. `MIN_ARCHIVE_COMPACTABLE` is still
hardcoded (marked `// TODO make size configurable` in `.../fs/compactor.rs`). **So is how often it is asked**, which matters as much: a pass
is queued behind every compaction, and on a cluster node the lab measured that one run after
every merge copies each archive as soon as it crosses half live - 2,139 MiB in five minutes on one
Zen1 node - where a later pass finds it deader and copies less for the same space. That interval is
`archive_pass_interval` since O74.

### A merge gives its shard up between items

A shard's writes, its merges and its reads share one thread, so a merge holds every write behind
it for as long as one poll of it runs. Before
[O192](../appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll)
nothing in a merge yielded. Between its segment's read and the first write that waited for its
device, one poll decoded every frame, applied every intent, sorted every partition and began
writing, and another repointed the map and committed its delta. X21 measured polls of 16 to 33 ms in
process and 42 to 138 ms on the lab's Zen1 hosts.

Since O192:

- **The compactor runs in a queue of its own**, `MergePriority`, with medium's 500 shares and a
  500 µs goal (`steps::MERGE_GOAL`), the write queue's own. The goal is what makes a step real. glommio's
  `yield_if_needed` gives the core up only on a latency-ring event: a ~~socket's receive~~ receive submitted
  to the ring (`SockRecv`), since [F181](../features/latency-levels-latency-ring.md) a file read from a Critical queue,
  another thread's wake, or the preempt timer, which is armed at the shortest goal
  among the active queues. A Shoal connection's read waits on a `PollAdd` on the main ring and preempts
  nothing
  ([item 471](../appendix/known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page)).
  Medium's goal is 100 ms, so a WAL sync's completion a write waited on was seen only when the merge
  suspended. `yield_task_queue_now` keeps its queue active and runs the next one without polling
  the reactor, so it is no substitute
  ([the loader found the same](../appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call)).
  The scan queue's 100 µs was tried first. It cut a write's tail as much, but fired the timer five
  times as often while a merge ran, preempting the write queue's polls sooner than its own goal:
  a saturated shard lost 5.6% of its inserts and 15% on their p50, where 500 µs lost none and 5%.
- **Every loop of a merge takes a step** (`steps::merge_step`) between items. It steps after:
  - each frame decoded;
  - each partition looked up, judged for a fragment, read, applied and written;
  - each fields record flushed;
  - each entry repointed;
  - every 64 keys or entries of the map's `lookup_many`, its stage and its merges of runs.

  A step costs a comparison of the latency ring's head and tail when nothing is due.
- **A segment's frames are read in spans of at most 512 KiB** (`SEGMENT_SPAN`), not in one read of
  the whole segment. A buffered read is submitted as it is asked, so its kernel copy runs inside
  the poll that asks it.
- **The sort takes keys, not partitions** (`KeyOrder`): runs of 2,048 keys are sorted with a step
  between, then merged by a heap as the write loop takes them. Each partition is taken out of its
  map only as it is written. The order is the one F121 writes in.
- **A merge's repoint is stepped, a pass's and an install's are not.** A reader between two
  steps of a merge's repoint sees each partition at its old chain or its new one. It reads neither,
  since every partition a merge writes stays resident until the merge marks it evictable after
  the job, and a resident copy wins. A pass's and an install's partitions need not be resident.
- **The map's stage takes the delta a batch at a time.** A change made between batches behind the
  ones taken stays for the next stage, as one made while the run is written always did.
- **The map's commit steps too**, since
  [O214](../appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll). A stage
  installs its run first and takes what it wrote out of the delta 64 entries a step, each only while the delta still
  holds that change, where the 16,384 entries of a flush were taken out in one loop. A paged run's directory and
  filter are written a 64 KiB block a step, and the run is built from its writer, never read back. A merge's filter,
  sized for both runs' keys, is zeroed 64 KiB a step as its writer is made (`Bloom::new_in_steps`), where zeroed whole
  it faulted back in, in one poll, what the allocator's purge had returned. A run is still whole, and written in one
  poll, on a cluster before wire 28 and for a rehome. `faults::hold_map_commit_steps` runs the commit as before O214,
  the rest of the merge stepped.
- **A timed poll names its longest item** (O214): each step keeps its call site (`#[track_caller]`), and a poll a
  measurement times says the longest wall between two of its steps, less its time off its cpu, and the two steps it
  ran between (`faults::merge_long_items`). It was meant to tell an unstepped item from a step that ran on past a
  late timer. It found no poll of the second kind: every poll past 1 ms of every phase was one item past the goal on
  its thread's own clock, at the sites of ordinary per-item work, a frame's decode, a partition's write, a page's
  encode, normally microseconds
  ([O215](../appendix/optimizations.md#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard)).
  Most were mimalloc walking the shard's heap inside them, at the default no deployed node runs
  ([O194](../appendix/optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations)): at
  the node's setting a phase's polls past 1 ms fell by nine in ten and more. A measurement of a merge's polls names
  `MIMALLOC_GENERIC_COLLECT=1000000`, as every unit `shoaladm` renders does. Every await of a map's commit is marked
  as a step is (`steps::mark_step`), and each long poll's tally keeps its thread's user and system time and minor
  faults: what settle kept at the node's setting was the allocator's returns
  ([O195](../appendix/optimizations.md#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds))
  and first touches
  ([O218](../appendix/optimizations.md#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds)), wherever
  they landed, and none was left of the commit's own work. At the node's setting what a merge leaves past 1 ms is
  each one item made long by what ran inside it
  ([O215](../appendix/optimizations.md#o215-a-merges-step-sees-its-goals-timer-up-to-a-millisecond-late-on-a-saturated-shard)):
  a huge-page fault's direct compaction on a host whose page cache has taken its free huge pages
  ([O218](../appendix/optimizations.md#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds)), up to
  137 ms, which the host's THP `defrag` at `defer` ends in process; mimalloc's collection at its ceiling, about a millisecond; and the compactor's map of a job's partitions
  doubling as a job outgrows it, once a shard after a start
  ([O238](../appendix/optimizations.md#o238-a-merges-map-of-a-jobs-partitions-grows-by-doubling-inside-one-item)). No step
  between items splits any of them.

What it costs is a merge's wall: it now takes its share of a busy shard in steps, where it once
held the shard until it suspended. `faults::hold_merge_yields` runs a node as before O192, in
the same binary (`shoal/tests/merge_holds.rs`).

## Limitations

- ~~Empty rotated logs are never deleted and are replayed forever.~~ Deleted like any other
  rotated log since [item 14](../appendix/resolved/empty-rotated-logs.md). They are still
  *created* on every forced rotation
  ([O21](../appendix/optimizations.md#o21-a-forced-rotation-of-an-empty-intent-log-does-the-whole-rotation-anyway)).
- ~~Compaction thresholds are hardcoded.~~ `MIN_ARCHIVE_COMPACTABLE` is; an archive pass's
  budget, interval and live threshold are settings since O74.
- ~~`load_partitions_for_intents` issues one random read per changed partition with no
  batching, sorting by offset, or readahead.~~ It keeps 32 reads in flight since
  [O74](../appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench),
  where one at a time was five of a merge's seven seconds on a Zen1 node. Still no sorting by
  offset or readahead: sorting was tried on the lab and measured no gain on NVMe with reads in
  flight ([O74](../appendix/optimizations.md#o74-a-zen1-nodes-compactor-falls-hundreds-of-jobs-behind-under-the-bench)).
  That sorted a merge's *reads* of old copies by offset, 32 in flight; it says nothing of the order a
  merge *writes* in, which decides whether a later scan can read a tablet in runs (O142).
- No throttling: a large rotation floods ~~the medium-priority queue~~ the merge queue with reads and writes.
  Since O192 they are at least cut into steps that give the shard's writes their turn.
- A partition large enough that serializing it takes past the goal is serialized in one step
  (`into_records`)~~, and the map's commit writes and opens a run's footer, its filter and its page
  keys in one poll each~~. Since
  [O214](../appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll) the map's
  commit takes its steps, except a whole footer's, which a cluster before wire 28 and a rehome still write in one
  poll.
- `changes`, `entries`, and `removals` are drained per job and `loaded` is cleared after each
  write, but an error mid-job leaves all four dirty for the next one.
- An intent whose base row is gone is dropped with a `warn!` and nothing counts it.
