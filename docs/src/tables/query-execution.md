# Query Execution

A query reaching its owning shard has three possible outcomes: answer now, wait for
durability, or wait for a disk read. All three are expressed as one return type:

```rust
async fn handle(&mut self, meta: QueryMetadata, query: SortedQuery<R>)
    -> Option<(Uuid, Uuid, Response<R>)>
```

`shoal-core/src/server/tables/persistent/sorted.rs:302-320`

`Some` answers immediately. `None` means "later", and the two kinds of "later" are tracked in
different places.

```
                        table.handle(meta, query)
                                  │
             ┌────────────────────┼────────────────────┐
             ▼                    ▼                    ▼
     Some(response)      None + pending.add()   None + blocked.entry()
       read hit           write, awaiting        needs a disk read
             │            durability                   │
             │                    │                    │
             ▼                    ▼                    ▼
        reply now       ServerMsg::DataFlushed   ServerMsg::Partition
                          → handle_flushed         → load_partition
                          → get_flushed            → replay query
                          → reply                  → (may now answer)
```

## Reads

`PersistentSortedTable::get` (`.../persistent/sorted.rs`) walks the requested partition keys,
filling a slot per partition:

```rust
let mut pending = match self
    .pending_data
    .resume::<P>(&(meta.id, meta.index), &get.partition_keys, get.limit)
{
    Ok(pending) => pending,
    Err(error) => return open(refuse(meta, error)),
};
for partition_key in &get.partition_keys {
    let Some(rank) = pending.rank(*partition_key) else { continue };
    if pending.filled_before(rank) { pending.fill(rank, Vec::new()); continue }
    /* maybe read from disk - a read that cannot be asked for is `pending.fail(rank, error)` -
       otherwise scan and fill this slot */
}
if pending.is_pending() {
    self.pending_data.park((meta.id, meta.index), pending);
    None
} else if let Some(error) = pending.take_failure() {
    /* a partition could not be read: answer with why, once, now nothing is parked */
} else {
    /* flatten the slots in order, truncate, and answer */
}
```

The first line is the key to the whole design: **a get can execute several times.** Each run
picks up whatever the previous run accumulated, resolves what it can, and re-parks if partitions
are still missing. It terminates when every slot is filled.

`pending_data` is keyed by `(query id, index)` — the pair that uniquely identifies one query
within one bundle. What it holds is type-erased, because a parked get can be waiting for whole rows
or for any of its table's projections. ~~`resume::<P>`~~ `resume::<P, S>` downcasts back to the type the query named, and
~~panics~~ refuses the get rather than silently starting fresh, which would discard the rows already
found ([F2](../features/projections.md#invariants-to-uphold)). A failed downcast is two gets
sharing a client-chosen id and index, and the one that parked is put back to finish
([Resolved #16](../appendix/resolved/hot-path-panics.md)). The box is only ever allocated on this
path: a get whose partitions are all resident finishes in one execution and never parks.

### Slots, not an accumulator

Rows are not appended to one shared vec. `PendingGet` (`.../tables/persistent.rs`) gives each
partition the get named its own slot, in the order the query named them:

```rust
struct PendingGet<P, S> {
    keys: Vec<u64>,
    slots: Vec<Option<Vec<P>>>,
    limit: Option<usize>,
    set: Option<S>,
}
```

`P` is what this get asked to be answered with, which is the row type unless it named a projection.
`S` is the table's filter set: the lookup of the get's filter its first execution built, which a parked get keeps,
so every replay reads it rather than building its own or searching the filter in a line
([O233](../appendix/optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition)).

That is what makes the answer's order a function of the query. A partition read back from disk is
replayed long after the ones already resident, and with a shared accumulator its rows landed
wherever the read happened to finish. With slots the replay fills the place the query asked for.
`None` doubles as "not read yet", which is what `is_pending` gates the response on — so the
blocked list the old code kept alongside the rows is no longer a separate thing to keep in sync.

Partition keys are deduplicated by `group_by_shard` before a get reaches a table
(`shared/queries.rs`), so a key names at most one slot and `rank` is an unambiguous lookup.

An unsorted get uses the same structure. It used to name one partition and so had nothing partial
to accumulate; it now names as many as a sorted one
([26, 39](../appendix/resolved/partition-order.md)).

### What a get actually filters on

```rust
partition.get(get, &mut data);
```

The scan itself lives on the partition, in `MaybeLoaded<SortedPartition<R>>::get`
(`.../tables/partitions.rs`), which covers both a resident partition and an archive being read
in place. A get selects its rows one of three ways, and `SortedGet::sort_select` says which:

| `SortSelect` | How the rows are visited |
| --- | --- |
| `All` | walk every live row of the partition |
| `Keys([..])` | seek each named key in the tree |
| `Range(..)` | seek the lower bound, walk in sort order until the upper one |

All three then run the same loop — `collect_rows`, which every arm shares so that the filtering,
the limit check, and the push exist once rather than once per arm:

```rust
for row in rows {
    if params.limit_reached(found.len()) { break; }
    if let Some(filter) = &params.filters {
        if !T::is_filtered_by(filter, set, row) { continue; }
    }
    match identity {
        Some(identity) => found.push_resident(identity(row)),
        None => found.push_built(P::from_row(row)),
    }
}
```

`set` is the get's filter with its long fields held for lookup, built once on the shard before
its first partition (`filter_set_for`) and kept with the get while it is parked
([O233](../appendix/optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition)), so a filter of thousands of titles costs a row a hash and
a probe rather than a compare with each
([O207](../appendix/optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row)).
A get that reads one row at most holds nothing in it and searches in a line.

`P` is what this get asked to be answered with. A get that named no projection asks for the whole
row, whose `from_row` is a clone — ~~so this is exactly what the loop did before
[F2](../features/projections.md)~~ **and since [F27](../features/grouped-responses.md) it does not
clone it at all**: a row *is* its own identity projection, so a resident one is pointed at rather
than copied, and the reply is serialized from those pointers. A projection is a strict subset of
its row and is still built. The `identity` above is `P::IDENTITY`, read once before the loop rather
than per row, and it is `Some` only on the impl the table derive writes for the row itself — which
is the one place `Self::Row` and `Self` are the same type, so no projection can claim it.

`found` is a `RowSink`, which records each row as resident, still in an archive, or built, and can
hold all three at once — that is what lets a get naming one resident partition and one archived one
point at the rows of both ([F28](../features/rearchived-rows.md)) while building any projection
beside them.

`found` here is this partition's own slot, so `limit_reached` caps each partition at `limit` rows
of its own. A partition can never contribute more than that to the first `limit` rows of the
whole answer, so nothing correct is lost and the scan still stops early. Checking before the push
rather than after is what makes `LIMIT 0` read nothing at all.

The limit spanning the whole get is applied when the slots are flattened, and deciding whether a
partition is worth reading at all is `PendingGet::filled_before`:

```rust
if pending.filled_before(rank) {
    pending.fill(rank, Vec::new());
    continue;
}
```

It is true only when every partition named *before* this one has been read and they already hold
the whole limit. The "before" is the part that matters. The old code compared the limit against
whatever rows it happened to hold, so a get whose *first* partition was on disk filled up from
its second and then dropped the first — answering out of the partition that was quicker rather
than the one it was asked for. An unread partition earlier in the query can still supply rows
that come first, so nothing may be skipped past it.

**`get.sort_select` narrows which rows are read, and nothing else.** A named key is sought in the
`BTreeMap` — or, for a partition being read in place, in the archived one — so a partition of *n*
rows asked for *k* of them costs `k log n` comparisons rather than *n* visits. A range seeks to its
lower bound and stops past its upper one, in both forms, so reading a page costs `log n` plus the
page. What neither may do is change which *partitions* are read: a key or a bound that matches
nothing in the copy in memory says nothing about the copy in an archive, so a partition marked
`check_disk` is read before it is answered about however narrow the get is.

Keys arrive sorted and deduplicated, which `SortSelect::normalized` does inside
`ArchivedShardRouting::narrow_to` — on the shard that executes the query, ~~once as the query
enters the server~~ ([F26](../features/archive-routed-requests.md)) — so seeking them in order
produces sort order. A range needs no normalizing — it is already an ordered pair — but it *is*
checked for emptiness before either scan seeks with it, because `BTreeMap::range` panics on a range
whose start is past its end.

`SortSelect::All` is the only arm that means every row. An empty `Keys` list selects nothing, which
is a change from the bare `sort_keys: Vec<Sort>` this replaced. See
[item 8](../appendix/resolved/sort-keys.md) and [F1](../features/sort-key-ranges.md).

~~Rows are `clone()`d into the response. For an `Accessible` partition they are deserialized
instead, but only after passing the filter~~ **Neither, for a get that named no projection**: a
resident row is pointed at where the partition holds it ([F27](../features/grouped-responses.md))
and an archived one is written straight out of the archive it was read from
([F28](../features/rearchived-rows.md)), in both cases only after passing the filter
([Partitions](partitions.md#maybeloaded)). Both of those are the *identity* projection; a get that
named a projection copies only the fields that projection declared, which for an archived partition
means the rest of each row is never deserialized at all
([F2](../features/projections.md#performance)).

### A limit across shards

A get naming partitions on several shards is split across them, and each shard applies the limit
to its own share as it scans. Their union can still be over the limit, so the shard that split
the query merges the shares, puts their rows back into the order the query named its partitions
in, and trims the union before replying — see
[Request Lifecycle](../architecture/request-lifecycle.md). The limit a client sees is therefore
global, not per shard.

Keeping each shard's own first `limit` rows is enough to be sure the globally first `limit` are
among them: a row in the global first `limit` has at most `limit - 1` rows before it anywhere,
and so at most `limit - 1` on its own shard.

### The order rows come back in

A get answers with its partitions in the order the query named them, and with each partition's
rows in sort-key order. Nothing is interleaved across partitions — this is a defined order, not
an `ORDER BY`. Both halves are needed for it to hold: the slots above give the shard-local order,
and the coordinator's reorder gives the cross-shard one. See
[26, 39](../appendix/resolved/partition-order.md).

## Blocking on a disk read

```rust
// build a query for just this blocked partition
let blocked_get = SortedQuery::Get(get.to_blocked(*partition_key));
// park this get if this partition has to be read from disk first
if self.block_on_load(*partition_key, &meta, blocked_get).await {
    // leave this slot empty for the replay to fill
    continue;
}
```

`.../persistent/sorted.rs`, the get path

`block_on_load` answers whether this query was parked. It returns `false` — meaning the caller
should answer now — in two cases, and they are different in kind:

- the archive map has no entry for the key, so the partition does not exist and there is no IO
  to do ([Storage Overview](../storage/overview.md#the-archive-map)). Since the map was paged
  ([F76](../features/paged-archive-map.md)) that is a key its delta or every run's filter rules
  out; one it cannot rule out is parked like a read, the loader reads the index page, and a
  partition found in no run releases its queries as a pruned one does. **The sorted table records
  that answer** either way, clearing `check_disk` on the partition if it is holding one, so the question is
  asked once per partition rather than once per query
  ([Resolved #80](../appendix/resolved/never-flushed-partitions.md));
- this query is a replay released by a read that *failed*, and is carrying `meta.skip_disk` for
  this partition. Asking for that read again would park it on the same failure without end
  ([Resolved #16, 51](../appendix/resolved/partition-load-failure.md)). **This case records
  nothing** — it returns before storage is asked at all, because a partition whose archive could
  not be read is still on disk.

`to_blocked` narrows the query to the single partition being waited on
(~~`shared/queries/sorted.rs:91-98`~~ `SortedGet::to_blocked`, `shared/queries/sorted.rs`), so when it resumes it does not redo work already
accumulated in `pending_data`. It shares the get's filter rather than copying it: the filter is an `Arc`, archived
inline by rkyv's `Unshare` so the wire form is unchanged, and a get parked on a thousand partitions under 3,000 titles
holds one filter, not a thousand ([O233](../appendix/optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition)). Its names are narrowed with it, to the partition's own identity,
found by a search of the query's names, which are in order of their identities: a get that parks
each of a thousand partitions reads each one's names alone. Until
[O226](../appendix/optimizations.md#o226-a-get-of-archived-partitions-loads-22-times-slower-in-a-debug-build-than-at-resolved-338-about-15-in-release)
every narrowing read every name of its query, so parking a get of n keys' partitions read n² names.

Note the query is parked under `blocked[partition_key]`, keyed by partition rather than by
query. Several queries waiting on the same partition share one entry and are all released by
one read — and, because a non-empty entry means a read is already in flight, they no longer
each ask the loader for it. On a cluster node a replicated apply asks for reads too, through
`request_load`, and records them in `loading` rather than `blocked`, because it parks no query.
`block_on_load` checks that set as well, so a get that arrives while an apply's read is in flight
parks behind that read instead of asking for a second one
([Resolved #121](../appendix/resolved/resident-copy-collision.md)).

**Both table kinds express this as one `block_on_load`.** The sorted table used to inline it at
each of its blocking sites, on the reasoning that the surrounding match already held a borrow of
`self.partitions`; six copies of a rule is how half of it gets updated, which is what a single
`skip_disk` check spread over six sites would have been.

### Resumption

When the loader finishes, `ServerMsg::Partition` reaches the shard and the generated dispatch
calls `load_partition` on the table (`shoal-derive/src/traits/db.rs:144-176`):

```rust
if let Some((unblocked, generation)) = self.#field_ident.load_partition(loaded_kinds.loaded).await {
    let mark_evict_msg = ServerMsg::MarkEvictable { generation, table, partitions: vec![id] };
    for (meta, unwrapped) in unblocked {
        let query = #query_ident::#variant_ident(unwrapped);
        shard_local_tx.send(ServerMsg::Released { meta, query }).await.unwrap();
    }
    shard_local_tx.send(mark_evict_msg).await.unwrap();
}
```

Unblocked queries are re-injected as `ServerMsg::Released` messages — they take the normal path
again, and this time the partition is resident.

~~as ordinary `ServerMsg::Query` messages~~ — they were, until
[F26](../features/archive-routed-requests.md) made `ServerMsg::Query` carry the *bundle* a query
arrived in rather than the query itself. A released query has no bundle to be read out of: it was
deserialized and narrowed when it first arrived and has been sitting in the table's `blocked` map
ever since. So the two ways into `handle_query` became two messages, and what separates them is
which costs have already been paid — a released query is never decoded or narrowed a second time.

The `MarkEvictable` is deliberately sent *after* the replayed queries:

> build a mark evictable message for this partition so we don't mark this as evictable until
> we have completed all blocked queries to prevent load/reloading the same partition over and
> over again

`shoal-derive/src/traits/db.rs:158-160`

Since the shard processes its queue in order, the partition cannot be evicted out from under
the very queries that faulted it in. The table's `load_partition` also pops it from the LRU
on arrival (`.../persistent/sorted.rs:279-281`) for the same reason.

The `generation` in that message is the table's newest **compacted** generation, not the one it
is currently writing in. Passing the open generation instead lets a query that has just been
released mark its own uncompacted write as evictable
([Resolved Issues #5](../appendix/resolved/resurrected-deletes.md)).

### Merging the loaded partition

```rust
hash_map::Entry::Occupied(mut entry) => match entry.get_mut() {
    MaybeLoaded::Accessible(resident) => {
        settle_resident_read(self.table_name, partition_id, resident, &loaded.data);
    }
    MaybeLoaded::Loaded { partition, .. } => {
        let old_size = partition.size();
        let accessed = SortedPartition::<R>::access(&loaded.data)?;
        let new = SortedPartition::<R>::deserialize(&accessed)?;
        partition.merge_from_disk(new);
        ...
    }
},
hash_map::Entry::Vacant(entry) => {
    entry.insert(MaybeLoaded::Accessible(ValidatedArchive::new(loaded.data)?));
    ...
}
```

`.../persistent/sorted.rs`

**The `Vacant` arm is where an archive is validated**, once, and it is the only place it happens
now ([F4](../features/validated-archives.md)). That is also why `load_partition` returns a
`Result`: a corrupt archive fails the read that produced it rather than the first query to touch
it. The `Occupied` arm above still uses the checked `access`, because those bytes are never
wrapped — that call is the only validation they get.

If nothing is in memory, the raw bytes are installed as `Accessible` — no deserialization. If
something *is* in memory, the disk copy becomes the base and the in-memory rows (including
tombstones) are extended over it, so memory wins on conflict
([Partitions](partitions.md#tombstones)).

**A partition in pieces merged under resident rows is decoded off the loop**
([O201](../appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call)).
A read is asked for as a merge (`LoaderMsg::Request`'s `merge`) when the partition is held `Loaded` with
`check_disk`, and the loader then deserializes each piece in its own task, a step after its check, joining
them as they come, and hands the loop one decoded partition (`PartitionRead::Decoded`) with its size counted.
The `Loaded` arm replays the resident rows over it with `merge_counted`, the same outcome as
`merge_from_disk` without its recount. A decoded read that lands on a `Vacant` entry, its rows evicted since
the read was asked, is held loaded as a folded chain is; one that lands on an `Accessible` entry is dropped,
with no bytes to compare. A read asked before any rows were written over the archive still lands as pieces,
and a `Loaded` arm merges those whole on the loop, as before.

**A partition in pieces with a fragment over it is decoded and folded off the loop**
([O228](../appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each)).
Its read (`ArchiveMap::read_loadable`) once folded the whole chain in one poll of the loader's task, and the loop
validated and deserialized the fold whole. Now the read hands its records on (`Loadable::Chain`) and the loader decodes
each piece as it decodes a merge's, whatever the read, then checks each fragment and folds it over the decoded copy, a
step each, the copy's size counted from each fragment's rows (`SortedPartition::fold_counted`). The loop gets one
decoded partition: a `Vacant` arm holds it loaded at generation zero as it held the fold, and a `Loaded` arm replays
its resident rows over it with `merge_counted`. A base of one record under fragments is still folded whole by the read.

**A write's partition in pieces is decoded off the loop too**
([O227](../appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call)). A write's read is asked as a decode. A write that meets a copy
held `Accessible` in more than one piece parks (`park_on_decode`) while the held pieces go to the loader by
handle (`ValidatedArchive::checked_again`, `LoaderMsg::Decode`), and the table marks the partition `decoding`
and takes it off the eviction list. The decoded read lands on that very copy in the `Accessible` arm and replaces
it, `Loaded` with `check_disk` cleared, and the parked writes replay over it in order. A get or an exists that
meets a copy marked `decoding` parks behind the writes rather than reading it in place. An apply returns
`NeedsLoad` for such a copy and its group parks the batch, as for an evicted partition.

~~Note the `if let` covers only the `Loaded` case. An `Occupied` entry holding `Accessible` is
left untouched and the freshly read data is dropped — correct, since both are copies of the
same archive extent.~~ That was right about the outcome and silent about it, and the unsorted
table did the opposite — it replaced the resident archive and charged for both
([Resolved #30, 120, 121](../appendix/resolved/resident-copy-collision.md)). Both tables now
name the `Accessible` arm and send it through `settle_resident_read`: the resident copy is
kept, nothing is charged, and the two copies are compared, with an `ERROR` event if they
disagree. A read reaches that arm only when two reads of one partition were in flight, which
`block_on_load` now prevents by parking behind a replicated apply's read (`loading`) as well as
behind a parked query's (`blocked`).

The merge recomputes the partition's size from the rows it ended up holding, and shard memory
usage is moved by that signed difference:

```rust
let diff = partition.size().cast_signed() - old_size.cast_signed();
adjust_memory_usage(&self.memory_usage, diff);
```

`.../persistent/sorted.rs:269-273`

The diff cannot be negative — in-memory rows win every collision in the `extend`, so the merged
partition is a superset of what was resident. It is applied signed anyway because the sizes
being subtracted are maintained by delta elsewhere and can drift. Both of those used to be
wrong, and between them they floored shard memory usage at 0
([Resolved #6](../appendix/resolved/memory-accounting.md)).

The unsorted variant does not merge at all — it overwrites `Accessible` with `Accessible` and
leaves `Loaded` alone (`.../persistent/unsorted.rs:229-262`), which is right for a
one-row-per-partition table where memory is always complete. Leaving `Loaded` alone is also
what keeps a tombstone from being clobbered by a read that was already in flight when the
delete landed.

## Writes

**This is the standalone write path.** On a cluster node ([F40](../features/replication.md))
the shard builds the same intent once with `build_intent`, wraps it as a `Command` and proposes
it through the tablet's group; the table's `apply` - the replicated twin of the three methods
below, mutating the same partition the same way with no storage commit - runs when the group
commits it, in log order, on every replica, and the result is derived there rather than parked.

```rust
let intent = SortedIntents::Insert(row);
let pos = match self.storage.commit(&intent).await {
    Ok(pos) => pos,
    // refused with the table exactly as it was: nothing below has run
    Err(error) => return storage_write(meta, self.table_name, key, &error),
};
let row = match intent {
    SortedIntents::Insert(row) => row,
    _ => unsafe { std::hint::unreachable_unchecked() },
};
/* apply to the in-memory partition */
self.pending.add(meta, pos, action);
self.lru.borrow_mut().pop(&(self.table_name, key));
None
```

`.../persistent/sorted.rs:329-378`

Order: log first, then memory, then park the response. Popping from the LRU marks the
partition non-evictable — it now holds changes not yet compacted.

**The order holds for every write, including the ones that have to look first.** An update finds
its row with `live_row_mut` and changes it only after the commit returns; an accessible
partition is deserialized before the commit that will replace it; a sorted delete removes its
row to learn it was there and, if the commit fails, puts it back with `SortedPartition::restore`.
So a commit that fails is answered `StorageWrite` with nothing in memory or in the log
([Resolved #16](../appendix/resolved/hot-path-panics.md)).

Before any of that, a write arriving at a table whose `PendingResponse` already holds
`networking.max_pending_writes` responses is answered `Shedding` and nothing is logged
([the remainder of item 15](../appendix/resolved/backlog-bounds.md)).

`PendingResponse` is a FIFO of `(pos, meta, action)`:

```rust
pub fn get(&mut self, flushed_pos: u64, flushed: &mut Vec<(Uuid, Uuid, Span, Response<T>)>) {
    while !self.pending.is_empty() {
        let is_flushed = match self.pending.front() {
            Some((pending_pos, _, _)) => flushed_pos >= *pending_pos,
            None => break,
        };
        if is_flushed { /* pop and emit */ } else { break; }
    }
}
```

`.../server/tables/storage.rs:72-100`

A `VecDeque` popped from the front works because positions are monotonically increasing, so
the first unflushed entry ends the scan.

The watermark it is compared against is `synced_pos` — the offset below which everything has
been fdatasynced — so popping an entry means the record really is on disk. At an intent log
rotation the queue is drained wholesale instead, since positions restart at 0 in the new file
and the old ones are all durable by then. See
[Durability model](../storage/overview.md#durability-model).

### Updates and deletes

Sorted updates and deletes follow the same pattern with a twist: they must first establish
that the row exists. All three states are handled — resident and found, resident but
`check_disk` set, and not resident — and the middle case parks the query for a disk read
(`.../persistent/sorted.rs:667-813` for delete, `:826-963` for update).

Unsorted updates and deletes do the same through `block_on_load`, with only two states to
handle rather than three: an unsorted partition is either resident in full or not resident at
all ([Table Types](table-types.md#both-types-consult-disk-on-every-operation)).

An unsorted delete does not remove the key. It replaces the partition with
`UnsortedPartition::tombstone(key)`, because the pre-delete copy may still be sitting in an
archive and dropping the key outright would let the next read fault it back in. The tombstone
costs 17 bytes, answers `Get(None)` / `Exists(false)` / `Delete(false)` / `Update(false)`
without touching disk, and is evicted once compaction has pruned the archive entry it shadows
([Partitions](partitions.md#tombstones)).

### Conditional writes

Since [F68](../features/conditional-writes.md), an insert, a delete or an update can carry a
`WriteCondition`: `Absent`, or `Matches` the table's own filter. A standalone table's
`conditional` finds the row the way a delete does: a partition that is not resident parks on a
read, and a sorted partition that lacks the row with `check_disk` set reads first. It then
judges the condition with `WriteCondition::judge` or `judge_archived`, where the row lies. A
refusal is answered at once, `Refused(RowExists | RowMissing | RowMismatch)`, and commits
nothing. A condition that holds hands the plain write to `insert`, `delete` or `update`, so the
intent log holds the write decided on, never the condition. A cluster node judges the same
condition at apply instead, in committed order, and the compactor judges it again when it folds
the command's frame. A sorted batch holding one is never written as a fragment.

## exists

`exists` short-circuits on the first matching row rather than collecting
(`.../persistent/sorted.rs:534-653`). It reuses `pending_data` for its blocked set but stores
an empty `Vec` in the data slot, since there is nothing to accumulate.

This function still contains six debug `println!`s
(`.../persistent/sorted.rs:546`, `:553`, `:593`, `:594`, `:613`, `:639`), one of which
pretty-prints the entire partition on every hit. On a hot path, in a database. See
[Known Issues](../appendix/resolved/leftover-printlns.md).

## A scan's null tests

Since [F196](../features/null-tests.md) a scan's `WHERE` may ask whether a field has a value. A walk's `HeldSpec` holds those tests beside the filter and keeps a
row only by both, resident or archived. A scan with one is not plain, so a count under it reads its rows and never a partition's row count alone.

## Totals

Since [F195](../features/partition-totals.md) a get may ask for totals of its rows instead of the rows. `aggregate` walks the partitions as `get`
does, parking on each that may have rows on disk, and folds what `fold_by` selects into a `PendingTotal`. It answers once no partition is
waited for: with one total, or with why a read failed. Shards' shares are folded by `ResponseAction::merge`.

## Design notes

**Re-execution instead of continuations.** A blocked query is stored as a *query*, not as a
suspended future. Resuming means running `handle` again with accumulated state from
`pending_data`. This keeps the table free of self-referential async state, keeps everything on
one `ServerMsg` queue, and makes the blocked path debuggable — you can print a blocked query.
The cost is that partial results must be threaded through an explicit map, and that a
multi-partition get faulting in five partitions runs `get` six times.

**Blocking keyed by partition, not by query.** Many queries waiting on one partition share one
read.

**Ordering the resumption.** Replayed queries are queued before the `MarkEvictable` that would
make the partition a candidate again, using the shard queue's FIFO ordering as the
synchronisation mechanism. Simple, and dependent on nothing reordering that queue.

## Limitations

- A range bounds which rows are returned but not what is read: a cold partition is read whole
  either way, since there is no index within a partition on disk. The win is CPU and rows on the
  wire ([F1](../features/sort-key-ranges.md#limitations)).
- A range applies to the whole `Sort` value. A range over a *prefix* of a composite sort key is
  not expressible.
- A get selecting every row scans every live row in a partition — there is no index within a
  partition on anything but the sort key, so a filter on any other field is a scan. A `limit`
  bounds how much of that scan runs, but only because it stops early.
- Rows are grouped by partition rather than merged by sort key, so a get spanning partitions is
  not globally sorted. Interleaving them would mean reading every named partition even under a
  small limit.
- ~~A gather entry for a query split across shards is only released when every shard has reported.
  A shard that dies mid-query leaks it and the client waits forever, since there are no timeouts.~~
  Since [F41](../features/read-consistency.md) it is released at the bundle's deadline too, and
  the query answered `Timeout` ([Resolved #33](../appendix/resolved/gather-expiry.md)).
- Rows are cloned into responses; no zero-copy read path server-side. A projection narrows what is
  cloned or deserialized to the fields it names, but it is still a copy
  ([F2](../features/projections.md#performance)).
- A projection changes what is deserialized, not what is read: a cold partition is read whole
  either way, the same caveat a range carries
  ([F2](../features/projections.md#limitations)).
- No timeout on blocked queries - a gather's deadline ([F41](../features/read-consistency.md))
  answers a *split* query whose share never comes, and does not reach a query parked on a
  partition load on one shard. A read that *fails* releases the queries parked on it
  ([Resolved #16, 51](../appendix/resolved/partition-load-failure.md)), and since
  [F11](../features/error-channel.md) it releases them carrying the failure — including the failures
  *inside* `load_partition`, which used to return an error that ended the shard and left them parked
  forever. A read that neither completes nor fails still parks them forever, with no way for the
  client to learn that.
- ~~A read that failed is answered exactly as an empty partition is.~~ Since
  [F11](../features/error-channel.md) it is answered `ResponseAction::Error` with a code saying which
  class of failure it was, and only a partition the compactor *pruned* still answers as empty —
  which is correct, because a query replayed against one has found everything there is to find.
- ~~`pending_data` and `blocked` are unbounded; what feeds them is bounded at admission by
  `networking.max_queued_queries` and by nothing else.~~ `blocked` holds at most
  `networking.max_parked_queries` queries per table per shard: a query that would park past it
  is answered `Shedding` before it parks, one already parked in part is never shed, and a
  resident read never parks ([the remainder of item 15](../appendix/resolved/backlog-bounds.md)).
  A fresh query for a partition with nothing on disk can still be shed while the table is at its
  bound, since the bound is judged before storage is asked.
- Memory accounting corrupts on the partition-shrinks path.
