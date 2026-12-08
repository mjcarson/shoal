# The Intent Log

The intent log is ~~Shoal's write-ahead log~~ a standalone node's write-ahead log. Every mutation
is appended to it before it is acknowledged. There is one per shard per table:

```
<latency_sensitive.path>/<table>/intents/Shard-N-active
```

A cluster node writes none of these: since [F40](../features/replication.md) its write-ahead
log is the tablet groups' shared Raft log, one format 2 WAL per shard at
`<latency_sensitive.path>/wal/Shard-N/`, whose frame is described in
`shoal-core/src/server/wal/frame.rs` and whose group commit is described on the
[storage overview](overview.md#on-a-cluster-node-the-raft-log-is-the-wal). The record below
is format 1, which the compactor reads on a standalone node and a cluster node's compactor
never sees.

## Record format

```
┌────────────────┬────────────────────┬──────────────────────────┐
│ size (8 B LE)  │ gxhash64 (8 B LE)  │ rkyv-archived intent     │
│  = payload len │  over the payload  │  (size bytes)            │
└────────────────┴────────────────────┴──────────────────────────┘
```

Written by `commit`:

```rust
let archived = RkyvSupport::serialize(data)?;
let size = archived.len();
let mut hasher = GxHasher::default();
hasher.write(archived.as_slice());
let checksum = hasher.finish();

let total_size = 16 + archived_slice.len();
let mut buff = self.intent_log2.prep(total_size).await;
buff.write_all(&size.to_le_bytes())?;
buff.write_all(&checksum.to_le_bytes())?;
buff.write_all(archived.as_slice())?;
self.intent_log2.consume(total_size).await;
// return the offset one past this record
Ok(self.intent_log2.get_unflushed_pos())
```

`shoal-core/src/server/tables/storage/fs.rs:322-352`

The checksum is not a durability mechanism — it is a *torn-write detector*. Because records
are packed into DMA buffers and buffers are written whole, a crash can leave a buffer
partially on disk. The reader treats a checksum mismatch as end of log
([Recovery](recovery.md)).

`gxhash` is not cryptographic. ~~It is not stable across builds with different target features.
It only has to be stable within one binary's lifetime plus the restart that reads the log
back, which in practice means: **do not rebuild with different `target-cpu` flags and expect
to read an existing intent log.** Nothing enforces this.~~ It is stable: gxhash documents every
hash of a given version as the same across every platform it supports, with one exception behind
its `avx2` cargo feature, which this workspace does not enable and which `-Ctarget-cpu=native`
does not turn on - a cargo feature is not a target feature. The version is pinned once, at
`2.3`, and the checksum here is the same `gxhash64` that hashes every partition key
([Resolved #65](../appendix/resolved/gxhash-pin.md)), so a build that could not read this
checksum could not find the partition either.

Note the field name `intent_log2` and the block of commented-out `new_writer` code above it
(`.../fs.rs:54-98`) — the vestige of the writer migration this branch is in the middle of.

## Intent types

```rust
pub enum SortedIntents<T: ShoalSortedTable + RkyvSupport> {
    Insert(T),
    Delete { partition_key: u64, sort_key: T::Sort },
    Update(SortedUpdateIntent<T>),           // its fields an update query's before item 453
    Conditional(SortedConditionalIntent<T>), // since F68, a tablet group's log only
    Bounded { bounded: BoundedSortedUpdate<T> },                // since item 378, boxed
    BoundedConditional { bounded: BoundedSortedConditional<T> }, // since item 378, boxed
    Named { named: NamedSortedIntent<T> },   // since item 453, past wire 26, boxed
}
```

`.../persistent/sorted.rs:41-51`

```rust
pub enum UnsortedIntents<T: ShoalUnsortedTable + RkyvSupport> {
    Insert(T),
    Delete { partition_key: u64, names: T::KeyNames }, // names since item 441
    Update(UnsortedUpdateIntent<T>),           // its fields an update query's before item 453
    Conditional(UnsortedConditionalIntent<T>), // since F68, a tablet group's log only
    Bounded { bounded: BoundedUnsortedUpdate<T> },                // since item 378, boxed
    BoundedConditional { bounded: BoundedUnsortedConditional<T> }, // since item 378, boxed
    Named { named: NamedUnsortedIntent<T> },   // since item 453, past wire 26, boxed
}
```

`.../persistent/unsorted.rs:41-48`

Both are `#[repr(u8)]`, so the discriminant is one byte. `Conditional` is appended by
[F68](../features/conditional-writes.md). A delete and an update name their key beside its identity since
[Resolved #441](../appendix/resolved/key-named-beside-its-identity.md), `()` for a table that declares no
order, which archives to no bytes, so such a table's intents are what they were; a declared table's every
copy holds the row it deletes or updates to the name at apply.

**Every intent a build logged before [Resolved #453](../appendix/resolved/key-named-for-every-table.md) keeps its
bytes**, so every log written before it reads the same, reef's standalone store and the tmdb cluster's WALs among
them (`queries_and_intents_archive_to_frozen_bytes`). Every table's queries name their keys since, but a plain
intent's payloads are intent-only structs with the query structs' old fields (`UnsortedUpdateIntent`,
`SortedConditionalIntent`, ...), and a key's name rides only `Named`, appended and boxed: a cluster proposes one for
a write of a table that declares no order once wire 26 is activated, its every copy judging the write by the name,
and folds and replays it as its plain twin. A standalone table judges every write before it commits and logs the
plain intent it decided on. A table whose intent does not validate refuses to open, which `scan_keys` reaches
first, rather than reading it as torn. A standalone table judges a conditional write before it
commits and logs the plain write it decided on, so its intent log never holds one. A tablet
group's WAL does hold one, since the write is judged at apply, so the compactor and the replay
judge it again against the partition they fold and fold it only if it held.

`Insert` carries the whole row — the log is not a diff log for inserts, and re-inserting a
large row writes it in full every time. `Update` carries only the changed fields
(`T::UpdateData`, generated by the derive macro), which is why replaying an update requires
the base partition to be loaded first ([Recovery](recovery.md)).

## StreamWriter

`StreamWriter<D>` (`.../fs/stream.rs`) is the DMA-aware append writer. Direct IO means writes
must be aligned and sized in multiples of the device block, so the writer cannot simply
`write()` a record — it stages records in a `DmaBuffer` and writes whole buffers.

### The prep/consume protocol

Callers do not hand the writer bytes; they ask for space and fill it:

```rust
pub async fn prep(&mut self, size: usize) -> &mut [u8] {
    if self.usable() < size + self.buff_pos {
        // sized to hold several records of this width, not just this one
        let new_usable = self.staging_target(size);
        self.write(new_usable).await.unwrap();
    }
    self.widest_staged = std::cmp::max(self.widest_staged, size);
    &mut self.buffer.as_bytes_mut()[self.buff_pos..self.buff_pos + size]
}

pub async fn consume(&mut self, size: usize) {
    self.buff_pos += size;
    if self.usable() <= self.buff_pos {
        self.write(self.staging_target(0)).await.unwrap();
    }
}
```

`.../fs/stream.rs`

This avoids one copy: the record is serialized by rkyv into an `AlignedVec`, then written
once into the DMA buffer, rather than into an intermediate frame. If a record does not fit in
the remaining space, the current buffer is flushed and a new one allocated. **Records are never
split across buffers**, so whatever else sizing does, a buffer is never smaller than the record
about to go in it.

### How wide the buffer is

`latency_sensitive.buffer_size` is a **floor** and `latency_sensitive.max_buffer_size` a **ceiling**.
Between them, `staging_target` sizes each buffer to hold about eight of the widest record the
previous one held ([F23](../features/self-sizing-staging-buffer.md)):

```rust
pub fn staging_target(widest: usize, floor: usize, ceiling: usize) -> usize {
    let batched = widest.saturating_mul(TARGET_RECORDS_PER_BUFFER);
    let bounded = batched.clamp(floor, ceiling.max(floor));
    bounded.max(widest)
}
```

~~**That last sentence is a performance cliff as well as a correctness property.** A record that
fits shares an aligned write with the records around it; a record that does not gets one DMA
write and one `alloc_dma_buffer` to itself, and the group commit below has nothing left to
group. The transition is a step at the configured buffer size, not a slope.~~

**Two things in that paragraph were wrong and one is now fixed.** It was not a step — the capture
that settled [O34](../appendix/optimizations.md) found a buffer holding *two* 8 KiB records worth
nothing over one holding none, and the gain arriving where eight of them share a write. And the
buffer no longer waits to be told: a table whose rows exceed the configured floor gets a buffer
sized to batch them anyway. A bundle of 128 rows of 8 KiB took 128 DMA writes before that change
and takes 16 after it.

**What survives of it** is everything above the ceiling. A row wider than `max_buffer_size` — 256
KiB by default — still gets one DMA write and one `alloc_dma_buffer` to itself, and the group commit
below still has nothing to group, which is why a table with very wide rows behaves differently from
one with narrow rows under the same settings. See
[Row size and what it costs](../tables/row-size.md#the-intent-log-batches-fewer-records-as-rows-widen).

**The re-capture is `f23-staging-buffer`**, and it says the fix is worth **+22.0%** at 64 KiB rows
for the shipped `buffer_size: 4096`, on disjoint run intervals, and +5.6% at 8 KiB. The five
`latency_buffer` rungs at each width converged as predicted — the spread across them went 1.225× to
**1.010×** at 64 KiB rows — because they now all resolve to the same ceiling. Nothing changed at the
1 KiB reference cell, which is the width the capture behind
[O34](../appendix/optimizations.md) already said was flat.

`prep` returns a `&mut [u8]` of exactly the requested size; a caller that writes less than it
asked for leaves uninitialised bytes in the log. `commit` is the only caller and it is
consistent.

### Write-behind

```rust
async fn write(&mut self, new_size: usize) -> Result<(), ServerError> {
    self.flush_oldest_write().await;            // back-pressure at max_write_behind
    let mut buff = self.file.alloc_dma_buffer(new_size);
    std::mem::swap(&mut self.buffer, &mut buff);
    buff.trim_to_size(self.buff_pos);
    ...
    let handle = glommio::spawn_local(async move {
        write_helper(table, file, buff, pos, shard_local_tx).await
    }).detach();
    self.pending_writes.push_back(handle);
    self.file_pos += self.buff_pos as u64;
    self.buff_pos = 0;
    Ok(())
}
```

`.../fs/stream.rs:174-200`

The full buffer is swapped out, trimmed to the bytes actually used, and handed to a detached
task. The writer immediately continues filling a fresh buffer. Up to `max_write_behind`
writes may be in flight; beyond that, `flush_oldest_write` awaits the oldest handle, which is
the *only* backpressure anywhere in Shoal.

Every write is block aligned in both offset and length, and no two writes overlap. That is
what the pad region below buys, and it is required: O_DIRECT rejects a misaligned write, and
overlapping rewrites of a partly filled tail block would let an out-of-order completion leave
an older, shorter version of that block on disk.

### Pad regions

A record is whatever size rkyv made it, but a write has to be block aligned. So when a partial
buffer is flushed, `pad_region` rounds the staged data up to the next boundary and writes a
sentinel at the start of the gap:

```
[8B size][8B checksum][payload] [8B PAD_SENTINEL][zeros...] | next block
```

The sentinel is `u64::MAX`, written where a size header would go. It cannot collide with a
real record: no log can hold a record claiming to be `u64::MAX` bytes long.

It exists because the reader already treats a **zero** size header as the end of the log —
that is what unwritten space in a partly filled log looks like. Without a sentinel, padding
zeros would be indistinguishable from unwritten space and replay would stop at the first flush
boundary, silently discarding every record after it. On reading the sentinel the reader skips
to the next block boundary and keeps going (`.../fs/reader.rs`).

If the natural gap is smaller than the 8 bytes a sentinel needs, the pad is extended by a
whole extra block. Buffers are therefore allocated one block larger than their usable size, so
there is always room.

**Cost:** one partial block per partial flush. This scales *inversely* with load — the shard
flushes a partial buffer when its queue drains, or on a busy queue once `storage.flush_interval`
(1 ms) has passed since it last did ([Resolved #36](../appendix/resolved/staged-tail-deadline.md)),
so under load buffers fill and pad regions are rare, while at idle every insert rounds up to a
block.

### Completion notification

Writes run as detached tasks, which cannot reach `&mut StreamWriter`, and glommio's
`JoinHandle` has no non-blocking poll. So completions are reconciled through `FlushState`,
shared between the writer and its tasks via `Rc<RefCell<_>>`:

```rust
pub fn on_complete(&mut self, end: u64) {
    if let Some(slot) = self.inflight.iter_mut().find(|(pos, _)| *pos == end) {
        slot.1 = true;
    }
    while matches!(self.inflight.front(), Some((_, true))) {
        if let Some((pos, _)) = self.inflight.pop_front() {
            self.written_pos = pos;
        }
    }
}
```

`inflight` holds submitted writes in submission order. A completion marks its slot, then the
watermark advances over however many entries are now complete *contiguously from the front*.

**This must not be a maximum.** `write_behind` defaults to 128 (`.../fs/conf.rs`), and
io_uring completions are not ordered, so a later buffer landing before an earlier one is the
normal case rather than a race. Taking the highest completed offset would advance the
watermark past data still in flight and acknowledge writes that are not on disk.

`ServerMsg::DataFlushed` **carries no position** — it is purely a wakeup, and the watermark it
wakes the shard to read comes from `FlushState` instead. Keeping the position out of it is
deliberate: a message observed after a log rotation would otherwise apply a stale offset to a
fresh file.

**Its arrival is load-bearing.** It was once merely convenient — the shard swept its tables after
every message it handled, so a lost `DataFlushed` would have been covered by the next message of
any kind. Since [F5](../features/flushed-sweep-gate.md) the shard *only* sweeps on this message (or
when a log is due to rotate), so the pairing is now a contract: **every advance of `written_pos` or
`synced_pos` must be followed by a `DataFlushed`.** `write_helper` and `start_sync`'s spawned task
both send one unconditionally, including on their error paths, and `start_sync`'s recursion is what
covers the writes that retired while a group commit was already running. The one path that advances
a watermark without sending — `sync_blocking`'s `mark_synced` — is only safe because both of its
callers already run inside a sweep that drains. F5's *Invariants to uphold* is the full statement.

IO errors from a background task are recorded in `FlushState` and surfaced by `check_error`
~~on the next `flush` or `compact_if_needed`~~ on the next `compact_if_needed`, rather than
`unwrap()`ing inside a detached task.
`compact_if_needed` now runs behind the gate above, which is safe for the same reason: a failed
write and a failed fdatasync both still send their `DataFlushed`, so the error is never sitting
behind a gate that nothing will open. A failed write sends its own, since the sync that would
have sent it is never issued.

**A recorded error fails the log for good**
([Resolved #122](../appendix/resolved/intent-log-failure.md)). It used to be returned from the
sweep, which ended the shard. Now:

- `FlushState.failed` is sticky
- no fdatasync is issued on a failed log, because one that succeeds after one that failed proves nothing
- a failed write never retires, so the watermark stops below it
- `compact_if_needed` reports `FlushProgress { failed: true }`. The table releases what is below
  the watermark and answers every write past it `OutcomeUnknown`.
- `commit` refuses every later write with `StorageWrite` before staging a byte
- the log is never rotated, `flush` is a no-op, and `shutdown` closes the log without syncing it
- the next start replays the durable prefix, and stops at the hole as if it were the end of the log

### Position tracking

| Field | Meaning |
| --- | --- |
| `file_pos` | Bytes handed to background writes so far, always block aligned |
| `buff_pos` | Bytes staged in the current buffer |
| `written_pos` | Contiguous watermark of `write_at`-completed data (in `FlushState`) |
| `synced_pos` | Contiguous watermark of `fdatasync`-completed data (in `FlushState`) |

`get_unflushed_pos()` returns `file_pos + buff_pos` — everything written or staged. This is
also what `commit` returns: the offset one past the record it just wrote, including any
padding already emitted before it.

Compaction thresholds compare against `get_unflushed_pos()` too, so rotation is driven by
bytes *accepted*, not bytes durable. That is the right choice: it bounds memory and replay
time regardless of IO progress.

### Group commit

Every completed write kicks `start_sync`, which fdatasyncs everything below `written_pos`:

```rust
let target = {
    let mut flush_state = state.borrow_mut();
    if flush_state.syncing_to.is_some() || flush_state.written_pos <= flush_state.synced_pos {
        return;
    }
    flush_state.syncing_to = Some(flush_state.written_pos);
    flush_state.written_pos
};
```

At most one fdatasync is in flight. Writes that retire while one is running are covered by the
next, so the cost per write is `fsync latency / batch size` and batch size grows on its own
with load. When the running sync finishes and finds more data has landed, it starts another.

Capturing the target as `written_pos` is what makes this sound while other writes are still in
flight on the same ring: an fdatasync only has to cover writes that completed before it was
issued, and every byte below `written_pos` did.

`sync` still just issues the partial buffer as a background write and returns — it is the
shard's idle flush, and its flush on a busy queue once `storage.flush_interval` has passed, and
is not a durability barrier. `sync_blocking` is the waiting version:
it writes the tail, drains every in-flight write, waits out any group commit, fdatasyncs, and
records the result. It is reached from `refresh` during rotation, from `close`, and from
`FileSystem::shutdown`, so a clean shutdown now fsyncs on the way out.

### Rotation

```rust
pub async fn refresh(&mut self, rename_to: &PathBuf) -> Result<u64, ServerError> {
    self.sync_blocking().await?;                       // real fsync
    let flushed_pos = self.get_flushed_pos();
    glommio::io::rename(&self.path, &rename_to).await?;
    if let Some(parent) = rename_to.parent() {
        let dir = glommio::io::Directory::open(parent).await?;
        dir.sync().await?;                             // make the rename durable
        dir.close().await?;
    }
    let file = OpenOptions::new().create(true).read(true).write(true)
        .dma_open(&self.path).await?;
    self.buffer = self.alloc_buffer(self.staging_target(0));  // keeps the width it learned
    let old_file = std::mem::replace(&mut self.file, Rc::new(file));
    old_file.close_rc().await?;
    self.file_pos = 0;
    self.buff_pos = 0;
    self.flushed_pos = 0;
    Ok(flushed_pos)
}
```

`.../fs/stream.rs:284-319`

This sequence is correct: flush and fsync the data, rename, then fsync the *directory* so the
rename itself survives a crash. Directory fsync is the step most implementations forget.

Positions are per-file and restart at 0, so an entry parked against an old-file position can
never be compared against the new file's watermark. Rotation handles this by construction:

- `refresh` returns the pre-reset `get_unflushed_pos()` — everything ever written to the old
  file, all of which `sync_blocking` just made durable. Reading the *flushed* watermark here
  would report a stale value, since the completions that advance it may not have been observed
  yet.
- It installs a brand new `FlushState`, so a completion still holding the old one mutates an
  object nothing reads.
- `compact_if_needed` reports `rotated: true`, and `get_flushed` responds by calling
  `PendingResponse::drain_all` rather than comparing positions. Every parked response is
  durable, so all of them are released at once.

## Design notes

**Records are self-delimiting and self-checking.** Size plus checksum means the log can be
read without an index and truncated safely at any point.

**The buffer is the batch.** There is no separate batching layer, no group-commit timer, and
~~no explicit flush policy beyond "flush when the shard has nothing else to do"~~ one flush policy:
"flush when the shard has nothing else to do, or when it has been busy for
`storage.flush_interval`" (`Shard::start`). Under load, batching happens because the buffer
fills; under light load, latency stays low because the queue drains; and under a load that never
lets the queue drain, the interval bounds the wait, which used to be unbounded
([Resolved #36](../appendix/resolved/staged-tail-deadline.md)).

**Write-behind converts latency into throughput.** Up to `max_write_behind` buffers (default
128 for latency-sensitive writers) can be in flight, keeping the device queue deep.

## Limitations

- The checksum is a non-portable hash; logs are not readable across builds with different
  CPU feature flags.
- A partial flush costs a partial block of write amplification. Worst at idle, negligible
  under load.
- ~~`write_at` and the wakeup send still `unwrap()` inside the detached task on some paths;
  `FlushState` records the write error, but a failed *send* aborts the shard.~~ Neither does:
  a failed write is recorded, and a failed send is discarded, since a closed channel means the
  shard is exiting ([Resolved #16](../appendix/resolved/hot-path-panics.md)).
- A log that fails a write or an fdatasync takes no more writes until the server is restarted,
  and every partition written in its generation stays in memory until then
  ([Resolved #122](../appendix/resolved/intent-log-failure.md)).
- Rotation releases every pending response at once. That is correct — they are all durable —
  ~~but it means a rotation can emit an unbounded burst of responses.~~ and the burst is bounded
  by `networking.max_pending_writes`, since that is all the queue can hold.
- ~~Nothing bounds `PendingResponse`. Under a slow device it grows with arrival rate times fsync
  latency.~~ `PendingResponse` is bounded by `networking.max_pending_writes` per table per shard:
  a write arriving at a full queue is answered `Shedding` before it is committed
  ([the remainder of item 15](../appendix/resolved/backlog-bounds.md)).
