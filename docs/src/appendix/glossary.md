# Glossary

Terms as Shoal uses them. Several differ from their usual meaning in other databases; those
are called out.

---

**Accessible** — A partition state: raw bytes read from an archive, not yet deserialized.
Reads and filters run directly against the archived form. See
[Partitions](../tables/partitions.md#maybeloaded).

**Archive** — A uuid-named file holding many serialized partitions packed back to back.
Immutable once written; updated partitions are rewritten into the active archive and the old
copy becomes garbage. `<throughput_sensitive.path>/<table>/archives/<uuid>`.

**Archive map** — The per-shard, per-table index from partition key to `ArchiveEntry`
(`{archive uuid, offset, size}`). Also the authority on whether a partition exists on disk at
all. ~~Persisted as a checksummed snapshot plus its own intent log.~~ Paged since
[F76](../features/paged-archive-map.md): a *delta* in memory backed by its own intent log, *runs*
of index pages on disk, a page cache, and a *manifest* that names the runs. Since F61 an entry can
be the base of a *chain*, with fragments kept beside it. See
[Archives and the Archive Map](../storage/archives-and-map.md).

**Delta** (archive map) — The changes to an archive map since its last flush, in memory, newest
per key: a partition's chain or its removal. It is what the map's intent log holds, and is
flushed into a run at `delta_entries` partitions ([F76](../features/paged-archive-map.md)).

**Chain** (archive) — A large sorted partition as the archive map names it since
[F61](../features/fragmented-partitions.md): a base record, a whole partition, and the
*fragments* merged over it since it was last written whole, oldest first. Since
[F133](../features/bounded-records.md) the base may continue in *pieces*, before the fragments. Every reader is handed
the chain folded into one partition. A whole record ends it: a merge that has to read the
partition, an update, a chain at `fragment_max_chain`, or the archive pass.

**Fragment** — A record holding only the rows one merge wrote into a large sorted partition and a
tombstone for each row it deleted, appended to the partition's chain instead of rewriting the
partition ([F61](../features/fragmented-partitions.md)). The one place a tombstone is on disk.

**Piece** (archive) — One of the records a sorted partition past `max_record_bytes` is written in
after its base, since [F133](../features/bounded-records.md): a whole partition of the rows after the
record before it, in sort order, at most the bound, with no tombstone. A chain is a base, its pieces
and its fragments; a get reads the pieces in place and a scan's page folds them a record at a time.
Since [O167](optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole) a merge
rewrites only the pieces its writes land in, each write in the last piece whose first key is at or before its own.
Not a walk's *piece*, the stretch of rows an encode step or a fold hands out
([F127](../features/folds-in-steps.md)), though a page hands each record out as one.

**Bounded record** — A record of at most `max_record_bytes` (1 MiB), which every sorted partition's
records are since [F133](../features/bounded-records.md), unless the record holds one row or the
partition passes ~~128~~ 945 records, as many as an index page names with its pieces packed
([O164](optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones); 128 on a
cluster before wire 23 is activated).

**Lone row** (walk) — A sorted row past a step's bytes (64 KiB), which an encode step takes as a piece of its
own and a merge, past the record bound, as a record of its own. A scan page's fold hands it out where it lies, its
step's bytes or its read's, never deserialized nor written again, so its page holds it once
([Resolved #377](resolved/resident-row-held-once.md)). ~~A lone row in a fragment is still folded (item 481).~~ So is a
fragment of one lone row, the newest holding its key, once its fold is done with every fragment
([Resolved #481](resolved/fragment-row-held-once.md)).

**Filter set** (`{Row}FilterSet`) — A filter with its long fields' values held for lookup: for each
filter field of a type the derive knows by name (`String`, the integer primitives) that names more
values than its type's cut-over (`LookedUp::LISTED_MOST`), a **lookup**, an open addressed table of
those values' positions, so a row's value is hashed and probed rather than compared with every value;
a string's lookup passes over a row of a length none of its values has before hashing it
([O234](optimizations.md#o234-a-string-filters-lookup-costs-a-resident-row-about-four-times-what-it-costs-in-isolation)).
A scan builds it once a page, a get once on each shard, which a parked get keeps for its replays
([O233](optimizations.md#o233-a-get-parked-on-a-partition-it-must-read-copies-its-whole-filter-for-that-partition)); a get of one row, an unsorted exists and a
conditional write hold nothing in it and search in a line
([O207](optimizations.md#o207-a-filter-of-many-values-is-matched-by-a-search-of-every-value-for-every-row)).

**Floor** (a node's) — What a node holds resident that eviction cannot free: its executors and their
rings, its groups, its indexes, the allocator's pages, and rows past their last archive. A node is
**past its floor** when it is past `node_memory` by more than its evictable rows hold, so no eviction
could bring it under; its shards then hold their evictable rows to a **reserve** of an eighth of
their budgets, and a node whose floor at ready leaves its rows nothing is refused
([Resolved #338](resolved/resident-floor-reserve.md)).

**Floor** (a Bulk piece's) — What an object store's Bulk piece takes while its slice's gate is shut: the slice's one
floor permit, so one piece a slice at a time, and its device's last floor piece's time from F128's share
(`levels.bulk.device_time`), settled by what it took, an overrun owed. A rebuild's, a move's, a scrub's and a client's
Bulk piece take it; a scrub only once no rebuild or move piece is in flight or waiting. Not a node's floor, above. See
[F179](../features/latency-levels-in-the-object-store.md).

**Active archive** — The one archive currently receiving newly compacted partitions. Rotated
rather than compacted in place, to avoid invalidating entries written earlier in the same
compaction pass.

**Archive sweep** — A start's removal of the archive files no map names, from every persistent
table's `archives/` directory, after the rehome and before any shard opens a table. It reads every
shard's map on disk, since the directory is shared, and removes a file only once no map, its log
replayed and its index read, names it ([Resolved #340](resolved/orphan-archives-swept.md)). What a
start's sweep found is `ShoalPool::swept()`.

**Authentication mechanism** — How a peer proves who it is: `AuthMechanism::ScramSha256`, or
`MutualTls`, which is defined and refused until there is TLS. A client offers a *set* of them in
its `Hello` and the server names exactly one in its `HelloAck`, walking its own preference order —
so the server chooses and the client cannot negotiate itself down to the weaker of two. Zero means
"none", which is what a server requiring nothing writes and what every peer wrote before
[F12](../features/authentication.md).

**Batch timing** (`per_batch`) — A benchmark sample taken once per batch of queries and charged
to every query in it, so each is charged for the ones ahead of it. What a saturating workload
produces, and what **every** macro percentile recorded before
[F8](../features/purpose-built-workloads.md) is. Never comparable with a *service time*; the
artifact records which one a number is. Contrast **Service time**.

**Arm** (`shoaladm bench`) — One workload of reads and inserts (~~a mix~~ until
[F67](../features/bench-run-wizard.md)) at one bundle size, under one set of inventory overrides
and one event, run `--runs` times. Named `{workload}/b{bundle}[/{override}]/{event}`, which is
what two captures are compared on ([F66](../features/dataset-benchmarks.md)).
`shoal-bench` uses the word for one workload in a sweep.

**Capture** (`shoaladm bench`) — One benchmark run whole: `bench.json` with the run's provenance,
spec and dataset digests and every run of every arm, under the project's
`target/shoaladm-bench/<label>/` ([F66](../features/dataset-benchmarks.md)). `shoal-bench`'s
captures are its own and live under `docs/perf/runs/`.

**Cancel** — A client's frame of type 12 naming a bundle it stopped reading, sent only on a
connection granted `CLIENT_CAP_CANCEL` and answered with one `Error` frame of code `Cancelled`. It
covers the arrivals of the bundle on its connection before it, bounded by the coordinating shard's
attempt counter, and its record on the node's *cancel board* is what every shard reads before it
runs a query of the bundle ([F75](../features/client-cancel.md)).

**Data frame** — A frame of type `Data` carrying bytes of a stream: a sixteen byte id, the offset
of its bytes in the stream, and the bytes, never an archive. The final one carries `LAST`. A
receiver judges every one against its stream - in order, within the declared length, `LAST` exactly
at the end - and one that breaks those rules ends its connection. See
[F73](../features/bodies-across-frames.md).

**Dataset** (`shoaladm bench`) — A folder of one `<Table>.csv`, `.json` or `.jsonl` per table,
named by the table's exact name. Each file splits into a **preload**, loaded before anything is
measured and the only keys a read asks for, and an **insert pool**, streamed again for each arm
that inserts ([F66](../features/dataset-benchmarks.md)).

**Device counters** (`shoaladm bench`) — What a host's block device did over one run: the
difference between two reads of `/proc/diskstats`, before the arm's clock started and after its
last answer, for each device a node's storage root or pool device is on. The device's, not the cluster's: the
operating system's writes are in it too ([F71](../features/bench-device-memory.md)).

**Paced stream** (`shoaladm bench`) — One table driven at an offered rate beside a run's main
load, which leaves that table alone: each operation has a slot fixed from the arm's start, and
its latency counts from the slot, not from its send. Its windows are kept apart in every run
([F72](../features/bench-paced-stream.md)). The spikes page calls it a *neighbour stream*; it is
not what `--allow-neighbours` means, which is other shoal units on the hosts.

**Bucket** — Where a schema keeps objects: a field `posters: Bucket<Posters>` of the
`#[shoal::db]` struct, named by its **marker**, which generates the bucket's two **generated
tables**, a variant of the schema's bucket enum and an identity, `BucketId`, the hash of the
marker's name under a seed of its own. Its storage pool and redundancy are the deployment's, never
the schema's. ~~Nothing can be put in one until M13.~~ Since M13 a client puts, reads, states and
deletes its objects through `client.bucket::<Posters>()`, each held in its path's entry ~~while no
pool has a device~~ until M15 writes a pool's chunks: since M14 a pool has devices and placement,
and no client's byte reaches them yet. See [S2](../object-storage/buckets.md), [F79](../features/bucket-schema.md),
[F80](../features/object-wire.md), [F85](../features/devices-and-pools.md).

**Inline object** — An object held in its path's entry of its bucket's `ObjectMeta` row, at or
under its pool's inline threshold (16 KiB by default, at most 16 MiB). ~~Every object is one until
~~M14 gives a pool a device~~ M15 writes a pool's chunks, and one past the threshold is refused
`TooLarge`.~~ Since [F86](../features/replicated-pools.md) one past the threshold is written as
stripes on its pool's devices, and an inline object a write grows past it moves to stripes once.
See [F80](../features/object-wire.md).

**Object lane** — ~~A shard's virtual client, registered with every shard at start, through which an
object operation's task sends the ordinary queries of its bucket's generated table and receives
their answers (`ServerMsg::Internal`). It enters routing past the front door's refusal of a
generated table and nothing else. See [F80](../features/object-wire.md).~~ The fifth peer lane,
`Lane::Object`, that stripe chunks travel between nodes on: a connection a remote slice, its hello
naming the slice, handed by the shard that accepts it to the object executor that owns that slice.
Behind `CAP_OBJECT_LANE_V1` and wire 9 ([S13](../object-storage/isolation.md#a-lane-for-object-bytes),
[F86](../features/replicated-pools.md)). What F80 called the object lane is the **metadata client**.
Since [F112](../features/object-congestion.md) both its ends ~~run under BBR~~ may run under a named
congestion control (`cluster.transport.object_congestion`), the host's unless named since
[F113](../features/slow-start-after-idle.md), which keeps a window through the idles between chunks
with the host's own setting.

**Metadata client** — `MetaClient`, a shard's virtual client, registered with every shard at start,
through which an object operation's task sends the ordinary queries of its bucket's generated
tables and receives their answers (`ServerMsg::Internal`). It enters routing past the front door's
refusal of a generated table and nothing else. Called the object lane until
[F86](../features/replicated-pools.md) gave that name to the peer lane. See
[F80](../features/object-wire.md).

**Marker** (bucket) — The unit struct a bucket is declared with, whose name is the bucket's and
names its generated tables, `Posters` in `Bucket<Posters>`. The macro implements `BucketRows` for
it. See [F79](../features/bucket-schema.md).

**Device** (object store) — A disk with a filesystem mounted at a path on one node, named under
`storage.devices` with a class, where a pool's stripe chunks are kept. The unit of failure: its
slices fail with it. Claimed at start by the three outcomes a root is, with a marker
`shoal-device.json`; its path is never created. See [S4](../object-storage/pools-and-devices.md),
[F85](../features/devices-and-pools.md).

**Slice** — The part of a **device** one object executor owns, a directory `slice-N` under it with
its own marker, lock, journal, **free pool** and chunks. The unit of work, never a failure domain of
its own. See [F85](../features/devices-and-pools.md). A rotational device's slice keeps its journal on
a **journal device** instead ([F91](../features/rotational-devices.md)).

**Journal device** (object store) — A directory on an SSD of a node that a rotational device's
slices journal in, named by the device's `journal` and marked `shoal-journal.json`. It holds a
directory for each device and one for each slice beneath that, and is never created. Devices that
share one fail together, so they are one `device` failure domain, `journal:<id>`; a node keeps one
journal directory a filesystem. See [F91](../features/rotational-devices.md),
[S6](../object-storage/device-store.md#what-a-rotational-device-changes).

**Rotational** (device, pool) — A device is rotational when the kernel's `queue/rotational` for its
disk says so, whatever its class; it then keeps a disk's rules: XFS, one slice, a **journal device**,
its write cache off, its applies issued an **apply batch** at a time. A pool is rotational when it
says `media: rotational`: its chunks are 4 MiB or more and it survives a second loss. See
[F91](../features/rotational-devices.md).

**Apply batch** — A rotational slice's committed applies, issued together once its foreground is done
or one bound has passed, as many as its `apply_batch` bound holds, 100 ms unless set. A read waits
for at most one. See [F91](../features/rotational-devices.md#applies-a-batch-at-a-time).

**Write policy** (pool) — A pool's `writes`: which protocol its stripes are written by, committed
with the pool and never changed. A **committed pool**, the default and every pool before F198, takes
every write as a stripe's conditional commit, as a bucket's objects are written; an **attached
pool**, `writes: attached`, is written by one attached writer's lane, as a volume set's and a file
tree's will be, and keeps copies on solid state devices. See [F198](../features/pool-write-policy.md),
[W16](../future-work/volumes/volumes-and-rows.md#attached-pools).

**Consumer kind** — What a binding makes a consumer of: a bucket (`storage.buckets`), a volume set
(`storage.volumes`) or a file tree (`storage.trees`). It decides the write policy of the pool it
binds - a bucket a committed pool, the other two an attached one - and is kept on the binding, a
bucket's left unwritten. Every kind's names are one namespace and its consumer ids one space. See
[F198](../features/pool-write-policy.md).

**Pool map** — Every device a pool can place on, committed by the control group and derived on
every node: each device's **seat**, its **eras**, and the pool's fitted weights and exceptions, at
a generation that moves only when where a placement group belongs could change. A standalone node
keeps its own in `shoal-poolmap.json`. See [S5](../object-storage/placement.md#the-pool-map),
[F85](../features/devices-and-pools.md).

**Seat** (pool map) — The key a device draws placement with, minted from its id when the pool map
first commits it and kept nowhere else. It passes to a device named as its replacement, which then
draws exactly its predecessor's placement groups. See [F85](../features/devices-and-pools.md).

**Era** (pool map) — What placement reads of a device - its class, domains, slices and weight - for a
span of generations, so the map at any kept generation can be computed again rather than stored.
See [F85](../features/devices-and-pools.md).

**Placement group** — A sub-range of one tablet's stripe keys, the tablet's twelve bits and the next
log2 of the pool's `placement_groups`, whose chunks go to one set of slices chosen by weighted
rendezvous. Ordered by its tablet's group. See [S5](../object-storage/placement.md),
[F85](../features/devices-and-pools.md).

**Shared flush** — `apply_sync: shared`, the default on XFS and ext4: an apply is made durable by a
sync of the slice's small `flush` file begun after its writes completed, which flushes the device's
cache, rather than by a sync of its own chunk; one flush covers every apply that completed before
it. See [F85](../features/devices-and-pools.md#the-shared-flush).

**Free pool** (slice) — ~~Files a slice keeps zero-written to a chunk's length, which a whole chunk is
written into and renamed from, so a stage takes no new space and an apply none at all.~~ The files
removed chunks gave back, at most `free_files` of each length, which a whole chunk of that class is
written into before a fresh file is made for it, and the directory fresh files are made in under a
temporary name. An apply takes no new space. See [F85](../features/devices-and-pools.md) and
[F96](../features/chunk-file-classes.md).

**Class** (a chunk's file) — The units a stripe chunk's file holds: the fewest, a power of two, that
hold its bytes, never fewer than one nor more than its chunk's (`class_units`). A chunk's file is a
header block and its class; a write that takes a chunk past its class stages it whole into a file of
the new class. See [F96](../features/chunk-file-classes.md).

**Object executor** — A glommio executor of its own on a cpu named in `resources.object_cpus`,
owning some of a node's slices and doing all of their I/O, with a memory budget carved from
`node_memory`. Never a table shard. See [S13](../object-storage/isolation.md),
[F85](../features/devices-and-pools.md).

**Pin** (pool) — The generation of the pool map a pool places its stripes at, committed by the
control leader's `PinPool` the first time the pool is ready and moved by nothing~~ until M16 moves
placement groups~~. Since [F88](../features/recovery-and-moves.md) it is the pool's **base**, where a
placement group that never moved sits, and its groups move to its target. ~~A pinned pool is never
fitted again~~~~, and a device that joined after its pin is not placed on by it~~. Since
[F92](../features/reclamation-and-device-lifecycle.md#a-devices-life) a pinned pool is fitted again at
every generation the map moves to, the fit before kept for the generations it held for. See
[F86](../features/replicated-pools.md#the-pin).

**Target** (pool) — The newest generation of the pool map a pool is fitted and ready at, committed by
the control leader's `TargetPool`, forward only; a placement group whose holders there differ from
its own is moved there. See [F88](../features/recovery-and-moves.md#moves).

**Placement epoch** — A counter in a placement group's state, moved by every command that changes
where its chunks are staged or read: a move's begin, switch and abort. Every stripe commit that makes
a label current claims the epoch it was staged under, `placement_epoch`, and is refused `Placement`
at any other. Not a leadership term, and not the pool map's generation. See
[F88](../features/recovery-and-moves.md#every-stripe-commit-claims-an-epoch).

**Missed mark** — A stripe row's record that a position did not hold a write that committed: the
write's label with the top bit of its tag set. A reader never asks a marked position, and no lane
frame carries a marked label. ~~M16 replaces it with group state.~~ Since
[F88](../features/recovery-and-moves.md) every copy of the row's tablet group derives the missed
record from it. See [F86](../features/replicated-pools.md).

**Missed record** — A placement group's state of what each position is stale on: the stripes, each
with the label its row named when its entry began and the label and units of every write it missed
since, up to sixteen and then the whole chunk; past `missed_record_stripes`, 4,096 stripes, the
position is overflowed and backfilled by a walk. Derived at apply from committed rows alone. See
[F88](../features/recovery-and-moves.md#a-placement-groups-state-in-its-tablet-group).

**Light scrub, deep scrub** — An object scrub, driven by a stripe group's leader over its placement
groups, one at a time. A light pass reads no data: each holder lists what it holds and the listings
are compared with the rows, which finds a chunk stale, set aside or unexplained. A deep pass also
reads every unit of every chunk where it lies and verifies it, and compares the copies' checksum
tables. Neither mends anything: what they find is marked missed for a rebuild. Not F44's *scrub* of a
table, below. See [F89](../features/scrub-and-repair.md#the-scrubs).

**Scrub cursor** — Where one kind of object scrub is in a tablet group's passes: the pass, the last
placement group it finished and how many, kept in the group's placement state and moved only by a
committed step from where it was read, so a new leader resumes the pass. Since
[F172](../features/scrub-shortfall.md) each kind holds a **scrub shortfall** too: the placement groups its last finished
pass judged without a holder that was down or did not list them, or none if a step of that pass could not say. See
[F89](../features/scrub-and-repair.md#the-scrubs).

**Owner** (chunk) — The key a chunk's consumer records its owner under, `path_key(path)` for a
bucket and zero for none recorded, carried in the chunk's header, its pieces, a listing and the stripe
row, so a slice or a scrub can ask the consumer whether anything still names the chunk's object. See
[F92](../features/reclamation-and-device-lifecycle.md#what-a-chunk-names).

**Retired** (object) — An object id an entry names in `retired`, with its extent: replaced, deleted,
or a put given up after a chunk may have been written. Never registered again, and reclaimed past the
grace. See [F92](../features/reclamation-and-device-lifecycle.md#a-retired-object).

**Seal** (slice) — A reclaimer's hold on an object's chunks in a placement group, or a whole group, on
one slice, set before it reads the fact that frees them: every request for what is sealed waits until
the seal ends, and a removal is taken only under the seal it names while it is live. It lapses after
30 s, which only ever ends a refusal. See [F92](../features/reclamation-and-device-lifecycle.md#seals).

**Left** (slice) — A slice a placement group's move left holding what the group placed there: a
switched move's old slice, an aborted move's arrival. Named in the group's state until its leader
releases it under a seal. See [F92](../features/reclamation-and-device-lifecycle.md#what-a-move-leaves).

**Stray** (placement group, on a slice) — A group a slice has a directory of whose committed state
neither places on the slice nor names it left, and is not moving: what a late copy, rebuild or put
leaves after the group's release there. Swept by the slice's own node, under a seal set before the
read that found it so. See [F92](../features/reclamation-and-device-lifecycle.md#a-group-found-where-it-does-not-place).

**Drain** (device) — Ending a device's era while it keeps serving, so its placement groups are copied
off it and what they leave on it released; by an operator's `drain-device`, or on its own past
`checksum_drain` failures in a day. A drained device is never placed again and leaves the map by a
removal. Not a member's decommission. See [F92](../features/reclamation-and-device-lifecycle.md#a-devices-life).

**Set aside (a chunk)** — Moved into its slice's `quarantine/` for failing its own checksum: missing to
every read, confirmation and rebuild from then on, counted against its device, and removed only once
a chunk placed at its id verifies. Not a tablet group copy's *quarantine*, below. See
[F89](../features/scrub-and-repair.md#damage-found-on-a-slice).

**Background request** (object lane) — A chunk request a rebuild or a move makes, flagged so its slice
serves it ~~only while no foreground request is in flight there~~ unpaced while no foreground request is in flight there
and its device is open to Bulk, and at its floor otherwise (see **Floor**), its bytes drawn from its device's
`recovery_ceiling`; a confirmation and a listing move no bytes and do not wait. Bulk on its device's pace. See
[F88](../features/recovery-and-moves.md#budgets) and [F179](../features/latency-levels-in-the-object-store.md).

**Previous state** (chunk) — What a slice keeps of a chunk before its last apply, until its next:
a whole chunk's file hard linked aside, or the units a partial apply overwrote, held in memory. A
reader one write behind is served the label it names from it. Never staged over, never persisted.
See [F86](../features/replicated-pools.md#a-chunks-previous-state).

**Decide** (stage) — Settling a stage its stager left, by its row: applied if the row names it,
kept if the row's pending bytes fold from it, discarded on a committed fact that excludes it, or
excluded by a no-op committed through the row's leader first. Shard zero of the holder's node asks,
once a stage is `decide_after` old or found by a start. A record another record of its chunk
stands on is decided with that one, never alone ([Resolved #283](resolved/chained-records-decided-together.md)). See
[F86](../features/replicated-pools.md#deciding-what-a-stager-left).

**Blocked query** — A query parked in `blocked: HashMap<u64, Vec<...>>` waiting for a
partition to be read from disk. Re-injected as a `ServerMsg::Released` when the read
completes, rather than being resumed as a suspended future. It carries the query itself, unlike
`ServerMsg::Query` which carries the bundle a query arrived in — a blocked query was decoded and
narrowed when it first arrived and is never decoded again
([F26](../features/archive-routed-requests.md)). See
[Query Execution](../tables/query-execution.md).

**check_disk** — A flag on `SortedPartition` meaning "there may be more of this partition in
an archive". ~~Set on creation;~~ Set on creation where an archive of the key cannot be ruled
out, and left clear on creation where the archive map rules the key out and nothing of it is
resident ([O210](optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive));
cleared once the full archive copy has been merged in, when a
partition is built out of an archive that was already read, or when storage answers that there is
no archive at all ([Resolved #80](resolved/never-flushed-partitions.md)). It decides two things:
whether a query is parked on a disk read, and whether a get may be answered out of the rows the
shard is already holding ([F27](../features/grouped-responses.md)).

**Conditional write** — An insert, a delete or an update applied only if the row under its key is
as its writer expects: `Absent`, `Matches` the table's own filter, or `Holds` a value in any of its fields
([F190](../features/conditions-on-any-field.md)), or `HoldsSame` where that value has a `NaN` in it
([F185](../features/conditions-on-a-nan.md)) (`WriteCondition`). Judged
where the write is applied: at apply in committed order on a cluster, and as the table handles
it on a standalone node. A write whose condition does not hold is a *refusal*
([F68](../features/conditional-writes.md)).

**Compaction** — Two distinct operations sharing one background task. *Intent compaction*
folds a sealed intent log into archives. *Archive compaction* reclaims space from archives
whose live fraction has dropped below 50%. See [Compaction](../storage/compaction.md).

**Connection-level error** — An error frame whose query id is nil. It is about the connection
rather than about any one query, and it ends the read loop that receives it. Every other error frame
names the bundle it belongs to.

**Control and null** — A pair of benchmarks differing in exactly one axis, one of which the
change under test cannot reach. The shape [F4](../features/validated-archives.md) settled on and
that caught [O24](optimizations.md). `macro/get_resident` and `macro/get_archived` are one; the two
arms of the fanout curve are another.

**Coordinator** — A *role*, not a component. The shard whose TCP listener accepted a client's
connection routes that client's queries to their owning shards. Any shard can be a
coordinator; there is no coordinator process, despite CPU 0 being reserved and called "the
coordinator cpu".

**Critical connection** — A connection a client sets apart for its Critical bundles and flags on its hello
(`CRITICAL_CONNECTION`), whose relays a node runs in its shard's Critical task queue for a principal that may name
Critical ([F174](../features/latency-levels-in-the-shard.md)). It carries Critical bundles, their data and cancels
alone, and is closed at its next frame once its principal holds `critical` nowhere
([Resolved #538](resolved/critical-judged-by-table.md)).

**Ephemeral table** — A table that keeps everything in memory and writes nothing to disk.
`EphemeralSortedTable` and `EphemeralUnsortedTable` are aliases for the persistent tables with a
`NoStorage` engine underneath, so they are the same tables rather than a separate implementation.
Nothing they hold is ever evicted, and nothing survives a restart. See
[F9](../features/ephemeral-tables.md).

**`NoStorage`** — The storage engine that stores nothing. The second implementation of
`StorageSupport` beside `FileSystem`, and what makes a table ephemeral.

**Decoy credential** — What `CredentialStore::lookup` hands back for a user that does not exist: a
salt derived from the username and a per-process key, the default iteration count, and two keys no
password derives to. It exists so that an unknown user and a wrong password fail at the same step,
in the same words, after the same work — a store that answered "no such user" early would make a
login a way to enumerate accounts. See [F12](../features/authentication.md).

**Error code** — The class of a failure, as a `u16` with pinned discriminants
(`protocol::error::ErrorCode`). It rides in both halves of the error channel: in an `Error` frame's
body, and inside `ResponseAction::Error` as a raw number, because the protocol module holds no rkyv
and the payload is archived. A code this build does not recognize reads back as `Unknown` rather
than failing to decode. See [F11](../features/error-channel.md).

**Error frame** — A frame a server sends when a query failed and no response can carry it — in
practice, when the response itself was too large to frame. Its body is a query id, a code, two
reserved bytes and a message. The query id sits at exactly the offset a response frame's does, so a
client reads one preamble for both and dispatches afterwards. Not to be confused with
`ResponseAction::Error`, which is the same failure attached to a query rather than to a frame.

**Evictable** — A partition eligible for eviction. `Accessible` partitions always are;
`Loaded` partitions only once their generation has been compacted. See
[Memory and Eviction](../tables/memory-and-eviction.md).

**Grant** — A principal's **privileges** on a table, named as the schema spells it or `*` for
every table, in the catalog a coordinating shard holds every query to. A principal the catalog
does not name holds nothing, and `cluster.admins` hold every table. A standalone server reads them
from `auth.grants`; a cluster commits them, seeded from the bootstrapper's file and changed by the
`grant` and `revoke` admin operations. See [F77](../features/authorization.md). Since
[F79](../features/bucket-schema.md) a grant is on a table or on a **bucket** (`GrantOn`), each kind a
map of its own in a principal's grants, and no table grant reaches a bucket's **generated tables**.

**Generated table** — One of the two persistent unsorted tables a **bucket** brings,
`{Marker}ObjectMeta` and `{Marker}StripeMeta`, whose rows nobody declares: an object's entry, and a
stripe written in place. A table to the placement, which gives it groups like any other, and to
`stats`, backup and repair; never to a client, whose query of one is refused `GeneratedTable` at
the front door whoever sends it. See [F79](../features/bucket-schema.md).

**Generation** — A per-table counter incremented on each intent log rotation. Names the epoch
whose writes are now sealed. A `Loaded` partition records the generation it was last modified
in - every write stamps the generation it committed in, which the unsorted update did not until
[Resolved #124](resolved/unsorted-update-generation.md); comparing against the flushed generation
is what makes eviction safe.

**Intent** — One logged mutation: `Insert`, `Delete`, or `Update`, and in a tablet group's WAL
`Conditional` since [F68](../features/conditional-writes.md). The unit of the write-ahead
log. `Insert` carries the whole row; `Update` carries only changed fields, which is why
replaying one requires the base partition.

**Intent log** — Shoal's write-ahead log, one per shard per table. Records are framed
`[size][gxhash checksum][rkyv payload]`. The *active* log receives writes; on rotation it
becomes `-inactive-<generation>` and awaits compaction. Confusingly, the archive map has its
own separate intent log. See [The Intent Log](../storage/intent-log.md).

**Listing** (of a bucket) — A scan of a bucket's `ObjectMeta` table whose pages name the bucket's id, never its
generated table, and answer each live object's fields as a `ListedObject` (path, id, content version, size, times,
content type) and none of its bytes, in chunks of their own kind; every live object once, in hash order, under the
bucket's `scan` grant, at `Quorum` unless asked ([F158](../features/bucket-listing-on-the-shard.md),
[F159](../features/client-listing.md)). Asked by `client.bucket::<M>().list()` or SHQL's `LIST`, behind wire 21.

**Latency level** — How urgent a request says it is: `Critical`, `Standard` or `Bulk` (`LatencyLevel`), in two of its
frame header's flags, `00` for its kind's default: Standard for a bundle, an object operation and an ordered scan, Bulk
for a whole scan, a listing and an aggregate. Critical needs the `critical` **privilege**, and Standard where it is
above its kind's default `standard` or `critical`. Named by
`SendOptions::latency`, `client.at(..)`, a builder's `.latency(..)` or SHQL's `AT <level>`; a scan page or an object
operation carries one only to a node whose hello ack set `READS_LATENCY_LEVELS`
([F173](../features/latency-levels-on-the-wire.md)). Distinct from a read's **level** (`ReadLevel`), which says what state
a read is served from. Carried and judged since F173; ~~honoured by M40's later steps~~ honoured on a shard's loop and
its task queues since [F174](../features/latency-levels-in-the-shard.md), and on devices, links and admission by M40's later steps
([W43](../future-work/scans/latency-levels.md)). A node counts each level's requests and waits apart in its figures
(`NodeStats::levels`), and the bench runs an arm at one (`--levels`, an arm id's `at-<level>`) since
[F180](../features/bench-latency-levels.md).

**I/O priority** — What a read or a write asks of its device's scheduler, the kernel's `ioprio` in its SQE: a class
and a level within it. Each **latency level**'s is a level of best effort, Critical's 0 (the highest), Standard's none of
its own and Bulk's 7 (the lowest), carried by a task queue (glommio's `IoPriority`, `set_io_priority`) and by a scan's
page and walks at their page's level (`level_queues::at_level`); only reads and writes carry one
([F176](../features/latency-levels-io-priority.md)). mq-deadline reads its class alone and `none` reads nothing, so
on the lab's devices the levels order nothing.

**Leveled inbox** — A shard's messages drained from its channel at each turn into a queue a level, System, Critical,
Standard and Bulk, the highest level's head taken first and a lower level's within its bound, 10 ms and fifty holds
(`LeveledInbox`, [F174](../features/latency-levels-in-the-shard.md)). ~~A client's cancel and its~~ A connection's end ~~are~~ is a
**fence** in it, behind every message the connection sent before it, and so is a landed read's marking behind the
queries it released; a client's cancel takes its bound as it is drained and waits at System
([Resolved #511](resolved/cancel-bounded-at-arrival.md)). A partition read's answer waits at the highest level parked on
it ([Resolved #514](resolved/waits-raised-to-their-waiters.md)).

**Loaded** — A partition state: fully deserialized in memory, tagged with the generation it
was last modified in.

**Loader** — `FsLoader`, the per-shard background task that reads partitions from archives and
posts them back as `ServerMsg::Partition`. Since [F174](../features/latency-levels-in-the-shard.md) it runs in the
shard's Critical queue and spawns each read in its request's level's queue (`level_queues::queue_for`): Critical's,
the medium queue for Standard, and the scan queue for Bulk. Must only ever hold its own shard's channel — see
*unsafe Send invariant*.

**MaybeLoaded** — The enum wrapping every resident partition: either `Loaded` or `Accessible`.
The seam where lazy deserialization lives. Its buffer is a defaulted type parameter, which is what
makes the `Accessible` arm reachable from a test — see *ValidatedArchive*.

**MaybeRow** — Either a `Row` or a `Tombstone`. Sorted partitions store these rather than rows
directly. `shoal-proto`'s since [F132](../features/whole-partitions-in-answers.md)
(`shared/partitions.rs`), which the engine re-exports, so a client reads a partition's rows as the engine
wrote them.

**ValidatedArchive** — What `MaybeLoaded::Accessible` holds: a partition's archived bytes plus the
fact that they were validated when the read that produced them landed. Its constructors validate, or
take a `CheckedRecord` the loader validated as the same type
([O165](optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call)),
and its accessor does not, so a query seeks an evicted partition rather than re-running
rkyv's validator over the whole buffer first ([F4](../features/validated-archives.md)).

**CheckedRecord** — A record's bytes and what validating them as a partition type found: the type, its
length and its root, or why it did not validate. Made only by `CheckedRecord::check::<P>`, which the loader
runs on each piece of a get's partition through the check its table gave the archive map, a sleep between
pieces, so the loop only makes each a `ValidatedArchive` by `from_checked`, which refuses one checked as
another type ([O165](optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call)).

**Kept look** — What the first look a walk's page took at a record found, kept with its bytes
(`RecordBytes`): the archived type it validated as and its root's position. Set only by `RecordBytes::check`,
which validates first, ~~and~~ unless the record is verified (since
[O225](optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step): its read checked its checksum, so it is
kept as its type with no validation), and kept by no copy, so every later look at it as that type, its table's span and fold, a
fold over pieces and the page's encoder, reads it where it lies. A resident record shared with a page keeps its
load's validation the same way (`SharedRecord`). A `Look` is a table's view of a record through what was kept
([O173](optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it)).

**Kept root** (scan page) — A chunk's root a page in rows writes into room its shard's thread keeps (`KeptRoot`,
[O230](optimizations.md#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps)): the smallest emptied buffer of its class or above that the thread
kept, reserved at what its rows hold where they lie up to a step's bytes (`Gathering::root_room`), and given back to
that thread's room, emptied, by whichever thread drops it, most often its connection's shard once its page is written.
A thread keeps at most 4 MiB of roots and none past a step's 64 KiB, as it keeps for its encode steps' copies
(`StepCopy`, [O202](optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps)), whose room
only its own thread gives back to.

**Kept records** (scan page) — The verified records a scan page's walks read on past their own tablets, each in a
buffer of its own with the permits that cover exactly its bytes, kept by the page between its walks
(`KeptRecords`). A walk is handed only its own tablet's, and takes one only where its own view names that very place,
with no read; the page lets them go as it passes their tablets, before it waits for room and with itself. Not
an answer's draws. See *Read on*
([O191](optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)).

**Opener** — A `Queries` or `Response` frame with `STREAMED` set: it carries what it always carried
ahead of its payload, then the stream's declared length, and its payload follows in data frames
under its id. Sent only between peers that granted `CLIENT_CAP_STREAMS` at the hello. See
[F73](../features/bodies-across-frames.md).

**Principal** — Who a connection belongs to: a name and the mechanism that proved it, produced by
a completed authentication exchange. Logged by the connection task and consulted by ~~**nothing**
— it is what per-table authorization was filed as blocked on, and authorization is still
unbuilt~~ the cluster's admin operations ([F39](../features/membership.md)) and, since
[F77](../features/authorization.md), the coordinating shard, which holds every query the
connection sends to the principal's **grants**. See [F12](../features/authentication.md).

**Privileges** — What a **grant** allows on a table: `read` (a get, an exists, a filter), `write`
(an insert, an update, a delete, conditional or not), or both; neither implies the other. Two bits
in memory, a list of names in a file and on the control lane. See
[F77](../features/authorization.md). Since [F140](../features/scan-frames.md) a third,
`scan`, a table read whole a page at a time, which `read` never implies and `all` includes. Since
[F173](../features/latency-levels-on-the-wire.md) a fourth, `critical`, a request at the Critical **latency level**,
granted by name alone and never part of `all`. Since [Resolved #537](resolved/standard-scans-granted.md) a fifth,
`standard`, a whole scan, a listing or an aggregate at Standard, above its default of Bulk, granted by name alone and
never part of `all`, which `critical` admits too.

**Partition** — The unit of storage, caching, eviction, and IO, addressed by a `u64` partition
key. A sorted partition holds a `BTreeMap` of rows; an unsorted partition holds exactly one
row.

**Partition key** — A `u64` produced by `gxhash`ing the `#[shoal(partition)]` fields. Because
it is a hash, **partition keys collide**, and nothing detects it.

**Partition layout** (`PARTITION_LAYOUT`) — What a partition archives as: `shoal-proto`'s
`UnsortedPartitionLayout` and `SortedPartitionLayout`, which the engine's partitions archive *as* through
rkyv's `as`, one archived definition for the archive on disk and a client's reader alike. Named by a
version moved by hand beside a golden test, never mixed into a fingerprint, and carried by a scan's
answer in partitions, a body of **chunks**, each a 32 byte head and a partition or a piece of one padded to
sixteen ([F132](../features/whole-partitions-in-answers.md)).

**Projection** — A struct naming a subset of a table's fields, which a get or a scan can ask to be answered
with instead of whole rows, in SHQL as `SELECT <projection> FROM` or `SCAN <projection> FROM`
([F197](../features/shql-scan-projection.md)). Declared with `#[derive(ShoalProjection)]` and listed on the database
field holding its table. A projection reads only the fields it names out of an archived row, and
answers in a response variant of its own so the client can name its type. ~~It must carry its
table's partition key.~~ It may leave its table's partition key out
([Resolved #365](resolved/projection-without-its-partition-key.md)), and one that names the key names
all of it. See [F2](../features/projections.md).

**Identity projection** — The projection of a row into itself. It is what a get that named no
projection is answered with, which is what makes a projected get and an unprojected one the same
code path — and it is the only projection that copies **nothing**: `IDENTITY` lets a resident row be
pointed at where its partition holds it ([F27](../features/grouped-responses.md)) and
`ARCHIVED_IDENTITY` lets an archived one be written straight out of its archive
([F28](../features/rearchived-rows.md)). Neither constant can be set by a projection that is not
its own row.

**Mirror** — The serializer `shoal-derive` emits to write an archived value back into its own
layout, which rkyv has no way to do: `Rearchive`, one impl per row and per projection, resolved
field by field against rkyv's own archived struct. A field whose type the derive cannot see inside
falls back to being materialized on its own, and `#[shoal(rearchive)]` opts a nested type that
implements the trait back in. See [F28](../features/rearchived-rows.md).

**Pending response** — A response held in `PendingResponse` against the intent log offset one
past its record, released once the durability watermark passes it. See
[Durability model](../storage/overview.md#durability-model).

**Refusal** (conditional write) — The answer to a conditional write whose condition did not
hold: `ResponseAction::Refused` with `RowExists`, `RowMissing` or `RowMismatch`, raised as
`Errors::Refused`. A definite answer, not a failure, and remembered with the request's identity
so a retry is refused again ([F68](../features/conditional-writes.md)). Not the same thing as an
`ApplyOutcome::Refused`, which is a command that could not be applied at all. An update that would grow its row past
its node's row bound is refused the same way, `RowTooLarge` ([Resolved #378](resolved/update-row-bound.md)).

**Row bound** — `Conf::row_bound`, the largest row an update may leave: a standalone node's request body bound, a
cluster node's `max_frame_bytes`, which every member names alike. An update whose row would measure past it, and more
than before, is refused `RowTooLarge`: a standalone node's before it is logged, a cluster's at apply against the bound
its intent carries, once wire 25 is activated. The scan budget's floor is never under it, so every row a node holds
fits a page alone ([Resolved #378](resolved/update-row-bound.md)).

**Recovery stats** — `RecoveryStats`, the counts of everything replaying a table's intent logs
had to discard. Three of its four counters mean data was lost; `updates_after_delete` does not,
and exists so the other three can be trusted. Summed across a shard's tables and reported once
when the shard finishes starting. See
[Recovery](../storage/recovery.md#what-recovery-discards).

**SCRAM-SHA-256** — The password mechanism, RFC 5802 with RFC 7677's hash. The server stores a
salt, an iteration count and two derived keys rather than a password; the client proves it knows
the password without sending it; and the exchange authenticates the *server* to the client as well,
through a final signature the client checks. Three round trips on top of the handshake.

**kTLS** — Kernel TLS. The handshake happens in userspace with rustls; the negotiated keys are then
handed to the kernel with two `setsockopt` calls per direction, and from that moment the kernel does
the record layer. `read()` returns plaintext into whatever buffer the caller names, which is why
encryption cost Shoal's response path no copy and no code — see
[F14](../features/encryption-in-transit.md). Needs the `tls` kernel module, which `setsockopt` does
not autoload.

**Upper layer protocol (ULP)** — The kernel's hook for stacking something on top of a TCP socket.
`setsockopt(TCP_ULP, "tls")` is what attaches its TLS module, and reading the option back is the
only way to tell a kTLS socket from a plaintext one from outside the kernel.

**Stored credential** — The four fields a server keeps per user: `salt`, `iterations`,
`stored_key`, `server_key`. None of them is a password and none can be turned back into one.
`stored_key` **is** still a secret: anything that can read it can replay it as a login.

**Read barrier** — What a `Quorum` read obtains before it reads anything: a read index from the
tablet's group leader, whose term a heartbeat round a majority answered has just confirmed, and
which the reading replica then applies through. The proof that the value returned is at least
as new as every write acknowledged before the read began. openraft's `ReadIndex`; on the
executing shard's own handle when it leads, asked of the leader over the replication lane
otherwise. See [F41](../features/read-consistency.md).

**Session token** — Forty-eight bytes a committed write hands back naming the cluster, table,
tablet, group and log index it committed at. A read carrying one is served by any replica of
that lineage only once it has applied at least that index, which is read-your-writes without a
barrier; a replica of another lineage or another cluster refuses it by name. An index and never
a term, and it does not expire. See [F41](../features/read-consistency.md).

**Slot** — One shard's place in a split query's gather. A share arrives naming its slot and the
attempt at the bundle it was sent under; a slot is covered by a share with rows or without, so
an empty partition and a missing share are told apart by the slot and never by the rows, and a
share for a covered slot is a duplicate. See [F41](../features/read-consistency.md).

**Read on** (scan page) — What a walk's last wave does with a run it makes already: reads it on through its page's
later tablets' records lying right after it, within the run gap and span and short of its next run, so no read is
added, and hands those records to its page to keep for their walks (*Kept records*). Drawn apart and never waited
for; held by `faults::hold_read_on` ([F125](../features/page-reads-in-runs.md#reading-on-into-the-pages-next-tablets-o191),
[O191](optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)).

**Run** (archive map) — An immutable file of an archive map's index pages in key order,
`maps/Shard-N.run-<id>`, written by a flush of the delta or a merge of two runs and never changed.
Its directory and Bloom filter are kept in memory and its pages read as lookups need them
([F76](../features/paged-archive-map.md)).

**Ring** — The tablet map, still named `Ring` in the source. Maps a partition key to the tablet
holding it, and that tablet to the shard that owns it. Built whole from the shard count before
any shard starts. See [Partitioning](../architecture/partitioning.md).

**Tablet** — A slice of the partition key space named by the top 12 bits of the key, and the unit
ownership is recorded for. 4096 of them, assigned to shards round robin. Ownership is *stored*
per tablet rather than derived from a hash, which is what would let a tablet be moved between
shards. See [Partitioning](../architecture/partitioning.md#the-tablet-map).

**Tablet walk** — A tablet's rows, or a key range of them, handed to a driver a page at a time
in ascending key order ([F87](../features/tablet-walk.md)). Each page is read from its copy's
state when it begins and reports that applied index, its *boundary*; the first page's is the
walk's *floor*, which no later page goes below. The cursor is the last key a page ~~handed out~~
covered, handed out or read and found to hold no live row
([Resolved #371](resolved/scan-page-over-dead-partitions.md)).
What M16's backfill reads a placement group's stripe rows by, and what the `walk` admin read and
`tmdb-dataset-loader walk` ask a node's copy for. Not a scan a client can send. A client's scan is
`client.scan`, pages asked by [F145](../features/scan-driver.md)'s driver, on a standalone node since M24's steps.

**Scan's aggregate** (a *partial*) — A scan whose pages answer a count of the rows their filter kept and up to
sixteen *terms*, each a sum, a least or a greatest of one field marked `#[shoal(aggregate)]`, in their answer's own
frame, no row handed out ([F156](../features/shard-aggregates.md)). A page's part is its *partial*; the client folds
the partials of the pages it accepts into a *total*, an average being a sum over the rows that had a value. Asked
by `client.aggregate` or SHQL's `SCAN COUNT(*), SUM(f) ... FROM`, behind wire 20. A count alone reads no row: a
resident partition is counted at its capture
([O184](optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy)), and an
unsorted table's archived one from its index entry, its record never read
([O185](optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows)), and a sorted table's from
the live rows its index slot keeps
([O203](optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)), each folded into its walk's
running count with no partition made for it
([O231](optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow)).

**Total** (of a partition) — What the rows a get names come to: how many, and up to sixteen sums, leasts and greatests, folded on the shards that
hold them and answered with no row ([F195](../features/partition-totals.md)). Asked by `client.total` or SHQL's `SELECT COUNT(*) ... WHERE <key>`,
behind wire 37.

**Null test** — Whether a row has a value for an optional field, asked by a scan's `f IS NULL` or `f IS NOT NULL`, or by `is_null` and `is_not_null`
([F196](../features/null-tests.md)). It is of any optional field, where a filter is of marked ones, and is carried after the scan's spec, behind wire 38.

**Group** (of an aggregate) — The rows of a scan that have one value for each field its `GROUP BY` names, or none, with
their count, their terms and their counted columns ([F191](../features/grouped-aggregates.md)). A page answers the groups
it met, and the client folds those of one *key*, the value or run of values, into one. A **sketch** is the fixed 16 KiB a distinct count is
estimated from, whose registers fold by their greatest.

**Scan class** — A table shard's third task queue, `ScanPriority:{shard}`, 100 shares at a 100 µs
goal, below its high and medium queues, where a scan's page reads in *steps* of 64 KiB of work that
offer the core up between them ([F117](../features/scan-class.md)); with it, the loop's *second inbox*,
steps a background read takes on the loop, run only while no message waits, and since O159, O199 and
[O200](optimizations.md#o200-a-segments-hand-off-finds-and-sorts-every-frame-on-the-loop-in-one-step) the
steps of a compacted segment's evictable marking, a tick's replication report and a sealed segment's
hand-off to its compactors. A driver's walk page runs
in the medium queue as before. See also [F116](../features/scan-admission.md)'s admission class, a
scan's own count of pages.

**Place queue** — A table shard's clients' scan pages that found ~~its scan class full~~ their latency level's places
full, each level a queue of its own since [F178](../features/latency-levels-places-and-budget.md), ~~four a place~~ as many as
it drains in a client's least shed wait, four to 32 a place ([O220](optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait)), each
waiting with its first draw given back; a freed place goes to the queued page whose principal, then
scan, holds the fewest places, the one waiting longest first, and a page finding the queue full is
judged at its door
([O198](optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard)). Not the scan
class's task queue, which runs pages that hold a place.

**Merge queue** — A table shard's fourth task queue, `MergePriority:{shard}`, which every one of its
tables' compactors runs in: medium's 500 shares at a 500 µs goal, the write queue's own (`steps::MERGE_GOAL`)
([O192](optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll)). Every loop
of a merge takes a *step* between items (`steps::merge_step`), which gives the core up once the goal's timer
has fired, so a merge holds a write behind it for a goal and an item, never for its whole decode or repoint.
Medium's 100 ms goal made no such step real ([Compaction](../storage/compaction.md#a-merge-gives-its-shard-up-between-items)).

**Scan pace** — One device's pace for the scans of the tables whose archives are on it, shared by
every shard on it ([F119](../features/scan-pacing.md)), a device being the drive under the volumes its paths are on
since [Resolved #549](resolved/device-gate-by-drive.md). ~~A *ceiling*, `scans.ceiling` where named and
otherwise the one the kind of disk the kernel says it is on takes, 256 MiB a solid state one and 100 MiB a
rotational one (O208), every byte a scan's page reads of an archive is drawn from, and a *trickle*,
`scans.trickle`, it is drawn from too while any shard has a foreground read in flight on the device.~~
Since [F175](../features/latency-levels-at-a-device.md) it is a *gate by level*: every I/O on the device is counted
at its level, and only Bulk gives way. A solid state device's gate is open to Bulk once no Standard or Critical I/O,
a WAL's syncs among it, was in flight within its hold (`levels.bulk.hold`, 5 ms), when Bulk reads up to its depth
paced by nothing, and shut otherwise, when Bulk is held to its floor, F128's share. A rotational device keeps its
*ceiling* and *trickle* (`levels.bulk.disk`) whatever else uses it. A driver's walk page is not paced.

**Scan's link share** — The share of a link's speed every ~~client scan's answer~~ Bulk scan's answer (since
[F177](../features/latency-levels-at-a-link.md), a Standard or Critical scan's never paced) leaving a node by
that link takes together, ~~`scans.link_share`~~ `levels.bulk.link_share` since F175, 25% unless set ([F147](../features/scan-link-pace.md)):
the device's pace bounds what a scan reads, and this what it sends. A node reads each interface's
speed at its start; each connection writing a ~~scan's~~ Bulk scan's answer is paced by the kernel to its part, the
link's rate shared out among those streaming one there. Loopback is never paced, nor a connection whose peer is
on the node's own host ([Resolved #423](resolved/own-host-scans-unpaced.md)). A link's speed is its interface's,
capped by `networking.link_speed` (F177), and a paced connection's packets carry `TC_PRIO_BULK`.

**Step (on a loop)** — What a walk page holds its shard's loop for in one go: its *capture*, its
tablet's resident keys looked at and its own planned (a count's counted where they fit its allowance, since
[O184](optimizations.md#o184-a-counts-resident-partitions-counted-on-the-loop-without-their-copy)), or an *encode step*, one planned partition
looked up again and a piece of it taken, and since [O188](optimizations.md#o188-a-resident-partitions-encode-step-costs-its-loop-about-half-a-microsecond)
every partition it copies written through one serializer for the step, a loaded unsorted row of a filtered or projected
page held to its spec there and dropped or built as its projection. W7 fails a scan with a step past 100 µs. Since
[F130](../features/loop-steps-by-kind.md) a node counts each kind apart, with the thread's *own cpu*
beside the wall: a step past 100 µs *by the wall alone* had its thread off its cpu for part of it,
preempted ([O147](optimizations.md#o147-each-shards-io_uring-workers-run-on-the-shards-own-cpu)), most often by
its shard's io_uring workers, which `resources.io_worker_cpus` can move off its cpu
([F139](../features/io-workers-off-the-shards.md)).
Not the scan queue's steps of 64 KiB, which yield between them (see **Scan class**).

**Capture ahead** (a scan page's tablets) — Since
[O174](optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything),
a capture step of a scan page's tablet also captures up to sixteen of the page's next small tablets
(`AHEAD_TABLETS`), within an encode step's 50 µs, each kept on its shard (`Walks::ahead`) until the walk that
asks for it starts its reads on its own message, with no step of the second inbox. It is read only while it
is what that walk would capture (`ahead_holds`), its bounds lowered to the walk's, and let go otherwise, or
when its page ends. A node counts them as `ahead`, `ahead_read` and `ahead_dropped`. Since
[O205](optimizations.md#o205-a-capture-step-encodes-its-small-tablets-planned-partitions) the same step encodes
the planned partitions of its own small tablet and of those it took ahead, within one encode step's bound
summed over the step, and holds the answers for their walks' merges, so a tablet of a resident row or two
takes no encode step; a node counts them as `capture_encoded`.

**Service time** (`per_query`) — A benchmark sample covering one query and nothing else, taken by
running at a bounded concurrency with one query outstanding per slot. What the `per_query`
workloads [F8](../features/purpose-built-workloads.md) added produce, and the first such numbers
this repository has recorded. Costs throughput to measure, so a `per_query` workload's wall clock
is *not* a throughput figure. Contrast **Batch timing**.

**Shard** — One glommio executor pinned to one core, owning a slice of every table, its own
intent logs, archives, and background tasks. Named `Shard-N`, where N comes from a startup
counter, not the core id. Shard names become filenames, ~~which is why shard count is part of
the on-disk format~~ which is why the *executor* is part of the on-disk format and why changing
the core count is a rehome rather than a restart ([F47](../features/local-rehome.md)). Since
F47 the word covers two things a cluster node tells apart: the **executor**, one per core, that
owns the files, and the **slot**, the shard a peer names, which the executor hosts. On a
standalone node they are the same thing.

**Slot** — The shard a cluster node's peers know it by: the `shards` in its member record, the
shard in every `ShardAddr` the placement rule mints for it, and the rule's modulus
`(t / N) % slots`. Claimed once at the first claim of the directory (`cluster.slots`, one per
core by default), written into the marker's `shards`, and never moved, since every group
identity on every peer is hashed from it. Which executor hosts a slot is the **hosting**'s to
say ([F47](../features/local-rehome.md)).

**Executor** — One glommio thread on one core, `resources.cores` of them; what the files are
named by and what a slot is hosted on. `physical` in the marker and the member record is how
many a node runs. Before [F47](../features/local-rehome.md) the word was interchangeable with
**shard**; it is not now.

**Hosting** — `shoal-hosting.json`, the node-local table saying which executor hosts each slot
and owns each tablet. Absent it is the identity - slot `n` and tablet `t % n` on executor `n`,
the ring of old - and a rehome deals it deterministically to the least loaded executor on a
shrink and from the most loaded on a growth. Read by the rings, the groups and the listener's
dispatch, and by no peer ([F47](../features/local-rehome.md)).

**Rehome** — Moving a node's files between executor counts: the startup executor that runs when
`resources.cores` differs from the count the files are laid out on, before any shard starts,
folding a standalone source's intent logs into its archives, copying the moving archived
records into a fresh archive on each destination, moving the moving tablet groups' log entries,
votes, commits, purge points, checkpoints, sidecars and markers, reclaiming the source and
finalizing the hosting and the marker. Not a migration between nodes, which is a **move**
([F45](../features/replica-migration.md)); not a change of slots, which is a `Replace`
([F47](../features/local-rehome.md)).

**Node group** — A named set of `resources` and `storage` in a deployment's inventory that a
node takes by naming it (`group: small`), so hosts sharing hardware do not repeat their
settings. Storage is resolved one directory at a time (the node, then its group, then the
deployment), and resources are taken whole from the first level that sets any. A deployment's
term only: the engine never sees a group, only the two directories rendered into each node's
`shoal.yml` ([F53](../features/inventory-wizard.md)). Not a **tablet group**, which is an
`openraft` group replicating a tablet.

**Wire version** — The version byte every frame carries. Since
[F48](../features/rolling-compatibility.md) three constants: `PROTOCOL_VERSION`, the newest this
build speaks (~~5~~ 26 since [Resolved #453](resolved/key-named-for-every-table.md)); `MIN_PEER_VERSION`, the oldest it reads (4), which the peer hello is written
at; and `CLIENT_WIRE_VERSION`, what the client lane is exact at (~~4~~ ~~5 since F93~~ 6 since Resolved #453), which the schema
fingerprint folds. Two peers **negotiate** the highest version both read, every frame after
the hello names the version its body is encoded at, and a receiver decodes by the header. A
node can be **pinned** below the build's newest by `cluster.transport.wire_version`.

**Activation** (wire) — The cluster's committed decision that every member speaks a wire
version from here on and none rolls back past it: `Activate { wire }`, judged by what the
members' running builds report rather than by their committed records, applied by moving
`ControlState::activated` and healing the records, and read at every door - the hello, observe
and admit, a node's own start. A storage format past the activated version is never written
before it ([F48](../features/rolling-compatibility.md)).

**Backup** — The admin operation `Backup { table, path }`: a control record naming every
group of the tables, each driven by its leader to cut the group's own snapshot file at a
committed boundary of its own and copy it under `<path>/<op>/<table>/` with a JSON manifest
beside it, verified against that manifest; refused until wire version 5 is activated, since
the version 2 file header is what names the file's cluster; ephemeral groups skipped. Not one
cross-tablet snapshot: the record says each group's boundary
([F49](../features/backup-and-recovery.md)). Since [F93](../features/operations-and-the-real-cluster.md)
a bucket is backed up as its objects, an *object archive* for each `ObjectMeta` group, and its
`StripeMeta` groups are skipped. Since [Resolved #322](resolved/backup-outcome-record.md) every node
writes the *backup record* beside the files once every group is done.

**Backup record** — `<path>/<op>/backup.json`: every group a backup was asked for, its table and
tablets, the bucket it archives, the node that drove it and what it came to, written by every node
from its committed state once the backup ends, the same bytes on each. A restore reads it before any
file and refuses a backup without one, a group that failed, a written file not under the directory
and a file it does not name, so a table or a bucket every group of which failed is never restored
empty ([Resolved #322](resolved/backup-outcome-record.md)).

**Restore** — The admin operation `Restore { path }` on a fresh, initialized, empty cluster:
the files' coverage, ~~schema~~ each table by its own *table fingerprint* since
[F93](../features/operations-and-the-real-cluster.md), and source judged first, then every group's leader builds a file
for its tablets from them and installs it on every member through the repair install path
under a quarantine a scrub lifts; once per cluster, never into the cluster that cut the
backup, and `restored_from` is committed so the old cluster's nodes are refused as removed
([F49](../features/backup-and-recovery.md)). Since F93 a bucket's archives are put again
into the destination's pool once the tables are done.

**Lineage** (schema) — The schema id after each field of a `#[shoal::db]` struct, in declaration
order, which `SCHEMA_LINEAGE` holds and whose last element is `SCHEMA_ID`; `FINGERPRINT_LINEAGE`
is the same with the client wire version mixed in. An append keeps every element and adds more;
any other change changes it from the field it touches. Two builds are compatible when one's
lineage is a prefix of the other's, and a build *holds* a schema when its lineage names the
schema's id ([F93](../features/operations-and-the-real-cluster.md#a-schemas-lineage)).

**Committed schema** — The schema the control state names (`ControlState.schema`: its id, lineage
and every table's fingerprint), set at `Initialize` and moved only by `ExtendSchema`, which is
refused until every member not removed runs a build that holds the target. A node serves only the
tables it names, and a build that does not hold it stops at its start
([F93](../features/operations-and-the-real-cluster.md#the-committed-schema-and-extendschema)).

**Table fingerprint** — One table's identity across builds: a hash of its name, its type's
spelling, its row's fingerprint and its projections, with the object rows' layout for a bucket's
generated tables. It stands wherever a schema id stood for one table: a snapshot, a digest, a
backup, an export, and the restore's judgment of each file
([F93](../features/operations-and-the-real-cluster.md#a-schemas-lineage)), and since
[Resolved #503](resolved/standalone-table-fingerprints.md) a standalone node's marker records it for each
persistent table and refuses a start or an export that serves one at another.

**Object archive** — `<path>/<op>/<Bucket>/<group>.objects`: every live object an `ObjectMeta`
group's leader leads, its entry and its bytes at one state with their CRC-64/NVME, beside a JSON
manifest of kind `objects` that names the tablets the group served, by which a restore judges a
bucket whole ([Resolved #315](resolved/archive-coverage.md)); nothing a cluster minted is in it but
the object's source id, which a restore does not keep ([F93](../features/operations-and-the-real-cluster.md#a-bucket-backed-up-as-its-objects)).

**Behind** (a stripe) — A stripe whose holders applied a label its row does not name and that is
not older, after a second `Quorum` read of the row: a commit the row lost, which only a
`force_recover` leaves. A read and a write of it are refused `Behind` by name and its chunks are
kept until `ResolveStripe` accepts what `k + f` holders hold or declares it `Lost`
([F93](../features/operations-and-the-real-cluster.md#a-stripe-ahead-of-its-row)).

**Export** — `export_standalone`: a stopped standalone node's persistent tables written as
one backup-shaped file each, after a fold of its intent logs, under an identity no cluster
has; what a fresh cluster restores to bring single-node data in, the source being the
rollback. The one supported path from a standalone directory to a cluster: a directory never
changes mode ([F49](../features/backup-and-recovery.md)).

**Recovery** (forced) — `force_recover`: an operator's offline rewrite of one stopped
survivor's membership after a permanent majority loss - the control log and every durable
tablet group to that node alone at a new term, the lost members tombstoned with a `Remove`
plan each, a `RecoveryRecord` with the data-loss boundary - after which the survivor leads as
a cluster of one and fresh identities rebuild the sets. Never automatic: the cluster refuses
writes, strong reads and mutations naming the way out until it is run
([F49](../features/backup-and-recovery.md)).

**Certificate binding** — Under `cluster.tls`, the rule that a peer's leaf names the node its
hello claims through a `shoal-node://<id>` URI SAN, read off the DER at the end of every
handshake and judged on both ends of every lane: another node is `IdentityMismatch`, none is
`Unauthorized`, and `bind_identity: false` trusts the chain alone. A leaf or an authority is
rotated on a live node by `ReloadTls`, which swaps both configs or neither
([F50](../features/cluster-operations.md)).

**Cluster tab** — `shoalctl`'s view of the cluster the connection reached (`Space c`): one model
built from six admin reads a second, its headline the copies against the factor and who is
missing, and a command line that previews an operation's identity, movement and boundary,
sends it on the second `Enter` and follows its record ([F50](../features/cluster-operations.md)).
Since [F52](../features/cluster-stats.md) a seventh read, `Stats`, draws every member's
figures and the open plans' pace under the model.

**Cluster stats** — What the `Stats` admin read answers: every member's standing, tablet
groups, tablets, archived partitions and bytes, each over every copy it hosts and over the
copies it leads, its trailing insert, update and delete rates in rows and bytes over ten
seconds, a minute and five minutes, and every plan's progress and estimate. Counted per shard,
combined per node and held by the control leader ([F52](../features/cluster-stats.md)). Since
[F64](../features/stats-tui.md) a member's figures carry its machine's hostname, which the admin
tools name it by, and `shoaladm stats` charts them full screen on a terminal, as `shoalctl` does in
[a tab](../operations/shoalctl.md#the-stats-tab). Since
[F65](../features/query-figures-home-tab.md) they carry the member's query figures too.

**Query figures** — What a node's clients were answered, counted where they connected: answers
a second by kind (`get`, `exists`, `insert`, `update`, `delete`, and `error` for a failure),
their bytes, the bytes the clients sent, and p50 and p99 of the time from a bundle arriving to
its answer going to the socket, over about ten seconds. `NodeStats::queries`, charted on the
home tab `shoaladm stats` opens on ([F65](../features/query-figures-home-tab.md)).

**Environment** (node) — What the process that became a node read of its own machine at its
ready line - host, CPU, governor, kernel, memory, SMT, NUMA, the filesystem under its storage,
a digest of its binary - carried on a capture as `cluster.environments`, one per node, from
which `emulated` is derived ([F50](../features/cluster-operations.md)). Not the capture's
`env`, which is the driver's machine and toolchain.

**Manifest** (archive map) — `maps/Shard-N`: the runs an archive map is made of, newest first,
and what it counts, saved by temp file, rename and directory sync. A run is part of the map only
once a durable manifest names it ([F76](../features/paged-archive-map.md)).

**Manifest** (rehome) — `shoal-rehome.json`: the plan a rehome runs under - the hosting before
and after, every step in order, the report so far - written whole before the first file moves
and rewritten whole after every step is durable, so a crash at any point is resumed at exactly
one step by the next start at the same count and refused by name by any other. Not the
snapshot manifest [F43](../features/node-recovery.md) sends with a stream, which names a file's
boundary and checksum.

**SHQL** — Shoal Query Language. A small ~~`SELECT`-only~~ parser, of writes of one row too since
[F188](../features/shql-writes.md) (`INSERT`, `UPDATE`, `DELETE`, each with an `IF` since [F189](../features/shql-conditions.md)): `SELECT <*|projection> FROM t
WHERE f = v [AND ...] [LIMIT n]`. Equality and `IN` on any field, plus `<`, `<=`, `>`, `>=` on a sort key;
`WHERE` mandatory, no `ORDER BY`. A value may be a list or a map since [F186](../features/typed-grid-values.md). Rows come back partition by partition in the order the query
named them, and in sort-key order within each, so a `LIMIT` takes the first of those. See
[SHQL](../api/shql.md).

**Sort key** — The `#[shoal(sort)]` fields, ordering rows within a sorted partition. It addresses
a row for a delete or an update, decides the order a read returns a partition's rows in, and
**selects** them: a get or an exists naming sort keys seeks those rows and answers about them
alone, and one bounding them by a range seeks the span between the bounds. A query narrowing
itself neither way asks for the whole partition. See **Sort select** below. Its type is any
`SortKey`: an integer, a `String`, a `Uuid`, an `Option` or a tuple of keys, a time of
`shoal::time`, or a schema's own type opted in. Several sort fields are one key, their tuple, in
declaration order. A `SortKey`'s archived form orders exactly as it does, which every seek of an
archived partition depends on ([Resolved #42, #207](resolved/sort-keys-of-any-type.md),
[F131](../features/time-types.md)).

**Sort select** — `SortSelect`, the three ways a sorted get or exists can choose rows: `All`,
`Keys([..])`, or `Range(..)`. It is an enum rather than a set of fields so that "these keys *and*
this range" is not a state a query off the wire can arrive in. `All` is the only arm that means
every row; an empty `Keys` list means none. See [F1](../features/sort-key-ranges.md).

**Sort range** — `SortRange`, a pair of `Bound<Sort>`. An exclusive lower bound is a **cursor**:
handed the sort key of the last row of a page it names the next page, which is how a large
partition is paged through without reading all of it.

**Sorted table** — `PersistentSortedTable`. Many rows per partition, ordered by sort key.

**Stream (on the client wire)** — A body longer than one frame, carried as an opener and data
frames: a bundle past the server's frame, or an answer past one data frame. Not a result stream,
which is the client's sequence of answers to one bundle, nor the bench's paced stream. See
[F73](../features/bodies-across-frames.md).

**Staging buffer** — The one `DmaBuffer` a `StreamWriter` fills before writing it out. How many
records share it is what the group commit below has to amortize an `fdatasync` across, which is why
it sizes itself rather than being a constant. See
[The Intent Log](../storage/intent-log.md#how-wide-the-buffer-is).

**StreamWriter** — The DMA-aware append writer behind the intent log. Hands out buffer slices
via `prep`/`consume` and writes full buffers through detached background tasks. Sizes each staging
buffer to hold about eight of the widest record the last one held, between the `buffer_size` floor
and the `max_buffer_size` ceiling ([F23](../features/self-sizing-staging-buffer.md)).

**Tombstone** — A `MaybeRow::Tombstone` marking a deleted row. Necessary because a delete may
target a row still sitting in an unread archive, so the deletion must be recorded in a form
that survives a later merge. Both table types use it: a sorted partition tombstones one entry
in its `BTreeMap`, an unsorted partition — which has only one row — becomes a tombstone whole.
Removed for real at compaction, which also drops the partition's `ArchiveEntry` when nothing
is left of it. A sorted partition's tombstones leave memory at the marking of that compaction,
unless a read of the partition is in flight, which may hold the archive from before it
([Resolved #506](resolved/tombstones-swept-under-a-read.md)).

**Unsorted table** — `PersistentUnsortedTable`. Exactly one row per partition, so a partition
is either fully resident or not resident at all.

**unsafe Send invariant** — `ServerMsg` asserts `Send` by hand even though its `Partition`
variant carries a non-`Send` glommio `ReadResult`. The rule that makes this sound — a
`Partition` message may only be sent on its own shard's channel — is enforced only by
convention. The most dangerous thing in the codebase to change unknowingly. See
[Known Issues](known-issues.md#unsafe-send-invariant).

**Watermark** — An intent log offset below which everything satisfies some property. The
writer tracks two in `FlushState`: `written_pos` (every byte below it has been `write_at`
completed) and `synced_pos` (every byte below it has been `fdatasync`ed). Both are *contiguous
low-water marks*, not maxima — io_uring completions arrive out of order, so a maximum would
cover data still in flight. Pending responses are released against `synced_pos` by default.
See [Intent Log](../storage/intent-log.md#completion-notification).

**Pad region** — Filler written after a partial flush to round it up to a block boundary so it
can be written with O_DIRECT. Starts with `PAD_SENTINEL` (`u64::MAX`) so replay skips it rather
than mistaking it for the end of the log. See
[Intent Log](../storage/intent-log.md#pad-regions).

---

**Object endpoint** — What an object arm of `shoaladm bench` drives: a Shoal member's client, or
an S3 endpoint of another store (`ObjectEndpoint`, [F94](../features/bench-object-endpoints.md)).
The driver ties its streams to its endpoints in turn and times every operation the same way
through either.

**Redundancy group** (store comparison) — The stores measured at one redundancy and compared only
with each other: three copies by host (Shoal, Ceph, SeaweedFS), or erasure 2+1 by host (Shoal,
Ceph, MinIO, RustFS), since no store keeps both ways but Shoal and Ceph
([Shoal beside other object stores](../object-storage/store-comparison.md)).

**Drift control** (store comparison) — Shoal measured again at the end of each redundancy group,
so a change in the lab over the hours between the first capture and the last shows as two Shoal
captures that disagree; Shoal's interval is the union of both. Measured again alone a week later,
Shoal ran its two captures of a group back to back.

**Shoal, first run** (store comparison) — Shoal's captures from the comparison's first legs, kept
as the record once Shoal was measured again alone after the optimizations they pointed to: drawn
and tabled beside today's Shoal, set against it on each ratio chart, and judged against nothing
([Shoal measured again](../object-storage/store-comparison.md#shoal-measured-again)).

**Declared order** — A persistent unsorted table's naming of *placement fields*, `#[shoal(partition, place)]`,
which choose a partition's tablet, and *order fields*, `#[shoal(partition, order)]`, which order one
placement value's partitions in that tablet's *order index*, with its *spread*
([F163](../features/declared-order.md), [W8](../future-work/scans/declared-order.md)). A declared
partition's identity is its placement's tablet over its whole key's hash.

**Order encoding** — The bytes an order index keeps a partition by: its tablet's two bytes, then its
placement fields' and its order fields' `OrderedKey` encodings, which compare byte by byte as the values
do, at most 1,024 bytes ([F163](../features/declared-order.md)). An *entry* is an encoding, the
partition's identity and its *cover*, the bytes of the fields `#[shoal(cover)]` names.

**Key names** — What a query ~~of a declared table~~ of every table names each key it reads or writes by beside its
identity: a declared table's key's order encoding, and every other table's partition fields' `OrderedKey` encodings,
kept by identity in `KeyEncodings` and written by `KeyNaming`, so a partition whose identity two keys share is
answered or changed only as the key named, and a sorted partition is its first key's. ~~A table that declares no
order names nothing, `()`~~ A table that declares no order logs no names in its plain intents, whose bytes are what
they were, and a cluster logs them in its *named intents* past wire 26
([Resolved #441](resolved/key-named-beside-its-identity.md), [Resolved #453](resolved/key-named-for-every-table.md)).

**Named intent** — The appended intent a cluster that has activated wire 26 proposes a write of a table that
declares no order as: the write with its key's name and its update's row bound, which every copy judges at apply,
refusing alike a write of another key's partition. A standalone node judges before it logs and logs the plain
intent ([Resolved #453](resolved/key-named-for-every-table.md)).

**Spread** — The tablets a declared order scatters one placement value's partitions over,
`#[shoal_table(.., spread = N)]`, a power of two a declaration must name; each partition's *bucket* is its
order encoding's hash below N, and an ordered scan of the value merges its buckets' tablets
([F163](../features/declared-order.md)).

**Ordered scan** — A client's read of one placement value of a declared table in its declared order,
`client.ordered(..)` for entries or `client.ordered_rows(..)` for whole rows: a scan of each tablet the value spreads
over, merged by encoding, its checkpoint the last encoding handed out ([F167](../features/client-ordered-scan.md)).

**Ordered page** — A scan page of target kind 3: one tablet's range of a declared table's order index, from a lower
encoding to an upper, answered in its entries (an `OrderedEntry` each, chunk kind 5) or its whole rows, in the index's
order, its position the last encoding it covered ([F166](../features/ordered-pages.md)).

**Order index reconcile** — A tablet's order index entries made again from what its archives hold: every map of the
index's delta committed, the tablet's entries held to its partitions', and the difference put and removed at generation
zero, below every later write, then committed. An install, a drop, a start that finds the tablet *marked* (a durable
page of a bit a tablet, saved before its archives change) or its index lost, and a rehome's next start run one; a
scrub that finds a mismatch marks the tablet for the next start ([F165](../features/order-index-carried.md)).

## Terms that mean something unusual here

| Term | Elsewhere | In Shoal |
| --- | --- | --- |
| Coordinator | A distinct node or process | A role any shard plays per connection |
| Intent log | — | ~~The write-ahead log~~ A standalone node's write-ahead log; a cluster node's is the shared WAL below ([F40](../features/replication.md)) |
| Flushed | Durable on stable storage | Handed to the kernel; no `fdatasync` on the normal path |
| Sorted | Supports ordered scans and range queries | Rows are stored ordered, but no read predicate uses the order |
| Distributed | Multiple nodes | Multiple shards in one process on a standalone node; multiple nodes in a cluster, described by [Distributed Shoal](../distributed/overview.md), whose [vocabulary](../distributed/overview.md#vocabulary) fixes the words below for that part |
| Slot | A shard number | The shard number a peer names in an address, claimed once into the marker's `shards` and never moved; every group identity is hashed from a node's slots, and `shoal-hosting.json` says which executor hosts each ([C1](../distributed/node-identity.md#the-address-of-a-shard), [F47](../features/local-rehome.md)) |
| Running operation | Any query being served | What [F192](../features/running-operations.md) lists: a scan of any kind from its first page to its last, or a read split over several shards still owed a share. A query one shard serves is not one, and nor is a write |
| Stop | A client's cancel | Ending a running operation from another client. Its own client is told `Stopped`, where a cancel is acknowledged `Cancelled` to the client that sent it |
| Largest partition | The partition with the most rows | One of those whose copy takes the most bytes, as [F193](../features/hot-partitions.md)'s `SHOW LARGEST PARTITIONS OF` ranks them, in the archives and over them in memory |
| Busiest partition | A hot tablet, and one hot since the node started | One of those the most queries named while `SHOW BUSIEST PARTITIONS OF` counted them. Nothing is counted before it is asked |
| Executor | A thread | One shard thread pinned to one core, owning the `Shard-N` files; the count is `resources.cores`, and changing it is a rehome of the vanished executors' files onto the live ones before any shard starts ([C8](../distributed/rebalancing.md#slots-executors-and-the-rehome)) |
| Activated wire | A protocol version | The wire version the control group committed as the boundary past which no member rolls back: `Activate { wire }` is refused until every member's running build reports it, and a hello or a start below it is refused ([C9](../distributed/operations.md#rolling-upgrade), [F48](../features/rolling-compatibility.md)) |
| Node | A machine or process in a cluster | ~~Unbuilt.~~ One Shoal process with a `NodeId` and a storage directory ([C1](../distributed/node-identity.md)); since [F37](../features/node-identity-control-plane.md) every process has one, minted the first time its directory is claimed |
| Node id | A hostname or an index | A random uuid minted once per storage directory, kept in the marker, never derived from an address ([F37](../features/node-identity-control-plane.md)). The hostname a node reports is a display name only, and two nodes on one machine share it ([F64](../features/stats-tui.md)) |
| Cluster id | A cluster name | A random uuid minted once, at the one explicit bootstrap, and adopted by every joiner; a directory naming another one is refused ([F37](../features/node-identity-control-plane.md)) |
| Marker | A lock file | `shoal-meta.json`: format, shard count - a cluster node's slots since [F47](../features/local-rehome.md), beside an optional `physical` for the executors the files are on - node id, cluster id, shard layout, last observed topology version, and since [F39](../features/membership.md) a `mode` - `standalone`, `cluster` or `joining` - and an `incarnation`, at format 3; format 2 is read and rewritten. ~~Only the last field is ever rewritten~~ The topology, the incarnation and a joiner's one-time cluster are the fields that move ([Resolved #45](resolved/storage-marker-format.md), [F37](../features/node-identity-control-plane.md)); since [Resolved #503](resolved/standalone-table-fingerprints.md) a standalone node's `tables` records each persistent table's fingerprint, added to and never rewritten |
| Replica set | The copies of a piece of data | ~~Unbuilt.~~ The `min(RF, N)` shards on distinct nodes holding a tablet - `placement[(t + k) % N]`, each on shard `(t / N) % shards` - derived from the map by one rule rather than stored per tablet ([C4](../distributed/tablet-map.md), [F40](../features/replication.md)) |
| Tablet group | A Raft group | One `openraft` group per table and distinct replica set, identified by `GroupId::of(table, members)`, hosted by the shard each member names; every tablet whose replicas are that set is served by it, so a placement of `N` nodes of `S` shards has `N × S` groups a table ([F40](../features/replication.md)) |
| Shard address | A host and port | `ShardAddr { node, shard }`, eighteen bytes: what a group's members are and what its log ids and votes name ([F40](../features/replication.md)) |
| Shared WAL | A write-ahead log | A cluster node's log: one format 2 file per shard under `wal/Shard-N/`, every group's entries multiplexed into it as frames that name their group, written in batches with one `fdatasync` each, whose completion is what openraft counts as a durable vote ([F40](../features/replication.md)) |
| Command | A request | `Command { table, tablet, request: {bundle, index}, payload }`: a write's intent serialized once and proposed through its tablet group, applied by every replica in committed order with its result derived there ([F40](../features/replication.md)) |
| Checkpoint | A snapshot | Per group, the last log id whose effect the table's archives hold, recorded in `wal/Shard-N/checkpoint.json` and moved by the compactor; what openraft's snapshot is metadata of, and where a restart re-applies from ([F40](../features/replication.md), [Q3](../distributed/protocol.md#q2-q3-and-q4-at-m4)) |
| Primary | A leader node | ~~Unbuilt.~~ A *role*: the first member of a tablet's replica set, which initializes its group and is preferred as its leader; ~~the one replica that orders that tablet's writes~~ the group's leader orders the writes, and after a failover that may be another member ([C5](../distributed/replication.md), [F40](../features/replication.md)) |
| Epoch | A term or generation | ~~Unbuilt.~~ The per-group leadership term, persisted in the shared WAL as a vote frame and established by the group's own election ([C13](../distributed/protocol.md#identity-and-progress)); replication messages carry it and receivers reject an obsolete one ([C7](../distributed/failover.md#the-lease)). Not the compaction *generation* |
| Consistency level | How many replicas a read or write waits for | ~~Unbuilt.~~ `One`/`Quorum`/`All` for writes - `Quorum` a durable majority and this node's apply, `All` every voter, `One` refused ([F40](../features/replication.md)) - and `One`/`Primary`/`Quorum` for reads, of which `One` is built ([C6](../distributed/reads.md)) |
| Outcome unknown | A timeout | `OutcomeUnknown`: a write that was proposed and not answered within its deadline may commit later; `Shedding` and `NotLeader` mean nothing was proposed ([F40](../features/replication.md), [C5](../distributed/replication.md)). On a standalone table it is also the answer to a write committed to an intent log that failed before the write was durable: its bytes may or may not have landed ([Resolved #122](resolved/intent-log-failure.md)) |
| Admission bound | Backpressure | `networking.max_queued_queries`: the shard that accepts a bundle sheds a query bound for another shard whose mesh queue already holds that many messages, `Shedding` at once and nothing enqueued; the channel stays unbounded ([Resolved #15](resolved/shard-mesh-admission.md)). Behind it, `max_pending_writes` and `max_parked_queries` shed a write or a parked read per table per shard, and `max_queued_replies` stops reading a connection that owes that many answers ([the remainder](resolved/backlog-bounds.md)) |
| Write shed | A dropped write | A write refused `Shedding` before anything of it was applied, which its client may always send again: by a group's gate, its pending bytes, the volatile logs, an identity forgotten while it queued, a full queue to its node, a shard's assembly budget, or a standalone table's pending or parked bound. Each node counts its own by cause (`NodeStats::write_sheds`) and warns of the first of a cause in ten seconds, and the bench's preload sends one again for a minute ([Resolved #357](resolved/preload-sheds-waited-out.md)) |
| Fixture | A test's setup | The cluster fixture under `shoal/tests/cluster/` ([F36](../features/cluster-harness.md)): real servers and mock peers as child processes on port zero, with directed links, pause, kill and cleanup ~~— no peer protocol yet~~; since [F38](../features/inter-node-transport.md) it places a cluster - a marker, a data port and a control port per child ~~and one placement they all read~~ - proxies each node's lanes so a test can cut, delay or heal one, and drives a child over stdin; since [F39](../features/membership.md) node zero bootstraps and every other child joins through it, the proxies are per direction, and a cluster can be restarted, cloned, isolated, initialized and administered; since [F43](../features/node-recovery.md) a link can be throttled, a child can be armed to crash at a point of a snapshot install, and a node can be left behind the purge point on purpose |
| Snapshot | A backup | Per tablet group, one file cut by the table's compactor between two of its jobs: exactly the archives' state of the group's tablets at its checkpoint, records keyed by partition hash, a partition in pieces as its base and each piece in a row from format 4 ([O166](optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record)), with the retry table's remembered results in a trailer, described by a manifest carrying the boundary, the membership, the tablets and a chunk-invariant checksum; what a member behind the purge point is fed over the bulk lane and installs atomically under a marker ([F43](../features/node-recovery.md), [C7](../distributed/failover.md#snapshots-and-atomic-installation)). Not the checkpoint, which is the boundary it is cut at |
| Purge point | Where old history is dropped | Per group, the log id below which openraft has purged the shared WAL's frames - the checkpoint less `retained_entries`, or the forced purge behind the retention budget - so a member that needs anything below it is fed a snapshot rather than the log ([F40](../features/replication.md), [F43](../features/node-recovery.md)) |
| Scrub | A disk check | Of a table: a log entry (`Command::scrub`, a command whose tablet is the one no tablet can be) every replica of a tablet group applies in committed order and takes a canonical cut at: the resident partitions hashed on the loop, the archived ones read and verified on a task, folded into one digest at that index. Proposed by the group's leader for a `Repair`, or on `cluster.repair.scrub_interval`; the reports are polled over `ReplicateKind::Digest` ([F44](../features/repair.md)). Not the fixture's `DIGEST`, which is the independent fold. Of an object's chunks since [F89](../features/scrub-and-repair.md): a light or a deep scrub, which is no log entry, above |
| Canonical digest | A checksum of the data | Per partition `gxhash64(key ‖ row count ‖ rows re-serialized in canonical order)`, folded in key order under the schema fingerprint and the tablet list; never over archive bytes, so replicas holding the same rows agree however their archives lie and whether a partition is resident or on disk ([F44](../features/repair.md)). A copy with a record that failed its checksum reports `Invalid` beside it |
| Quarantine | Sick bay | A copy of a tablet group a shard refuses to serve reads from: decided locally by a record that failed its checksum on a read or by a repair's verdict - `Checksum`, `Divergent` from a verified majority, or the `Operator`'s word - or `Unreadable`, by a copy that could not read a partition it applies ([Resolved #160](resolved/unreadable-partition-stalls-one-copy.md)) or met an archive whose file is gone ([Resolved #363](resolved/lost-archive-repaired.md)), or whose merge could not read a record ([Resolved #166](resolved/segment-compaction-corrupt-loop.md)), which its leader repairs unasked, installing it whatever its digest says ([Resolved #496](resolved/unreadable-copy-installed-whatever-its-digest.md)) - persisted as `wal/Shard-N/quarantine/<group>`, and committed through the node's report so every node routes reads for its tablets to another holder; writes still propose. Lifted only by a repair that verified the copy or by `Repair { release: true }` ([F44](../features/repair.md)) |
| Configuration (data) | A cluster's settings | A replica set that no longer follows the placement rule: its tablets, its members with the primary first, and each of its groups' uniform membership index, committed by the last group of a move activated and carried on the map beside the rule, which stays the default for every set that never moved. Never rolled backward ([F45](../features/replica-migration.md)) |
| Transition | Any state change | One move or one repair of one replica set, recorded by operation and driven phase by phase by each group's leader; one at a time per set, the next queued behind it ([F45](../features/replica-migration.md)) |
| Learner (of a group) | A Raft non-voter | The destination of a move before the uniform membership commits: its shard builds the group from the map with a spec that never initializes and never elects, the leader feeds it by log or snapshot, and it counts toward nothing until the group's own transition makes it a voter ([F45](../features/replica-migration.md)) |
| Retired copy | — | A shard's copy of a group a published move took from it: handle shut down, partitions evicted, log forgotten, held with its files under `wal/Shard-N/retired/<group>` for `cluster.migration.retire_after`, every query of its tablets refused `StaleTopology`, and then dropped through the map intent log and reclaimed ([F45](../features/replica-migration.md)) |
| Phase (of a member) | — | The operator's and the policy's word on a member beside the detector's health: `member`, `leaving`, `removing` or `removed`; the one state C3 names is the phase past plain membership, else the health ([F46](../features/capacity-rebalancing.md)) |
| Grace | — | The time a `Down` member is kept before the policy removes it: `auto_remove_after`, counted by the control leader from its last commit and committed every eighth as `GraceElapsed`, suspended by `Maintenance`, reported as `grace_remaining_ms`, and expiring into a removal plan ([F46](../features/capacity-rebalancing.md)) |
| Plan | — | A control record - `Rebalance`, `Decommission`, `Remove` or `Expiry` - whose steps are ordinary moves the leader issues one per member at a time, blocked by name when a set has no feasible destination, finishing with a drained member's tombstone; readable through `PlanStatus` and `Plans` ([F46](../features/capacity-rebalancing.md)) |
| Tombstone | — | A removed member's identity in the control state, committed before the member leaves the control group and refused at every door - observe, admit, its report, the join - at any incarnation; the node stops with `ShoalError::Removed` when it learns of it ([F46](../features/capacity-rebalancing.md)) |
| Disk reserve | — | `cluster.migration.disk_reserve`: the bytes a node keeps free above what a snapshot stream would land, checked by the planner against the reported free bytes and by the receiver against its own before it accepts the begin ([F46](../features/capacity-rebalancing.md)); since [F82](../features/root-capacity.md) on every storage root a move writes, by `RootCapacity::need`: every root keeps the reserve, and a root the move's bytes land on keeps them too |
| Storage root | Root | A distinct directory a node's configuration writes under, as `Storage::roots` lists them, the primary first: each claimed, locked and marked ([Resolved #43](resolved/marker-every-root.md)), and each reported with its size, free bytes, device and uses (`primary`, `latency`, `throughput`) on every status report since [F82](../features/root-capacity.md). The **primary** is the default latency path, holding the marker, WAL and control log; a node's **tightest** root is the one with the least free |
| Stream budget | — | `cluster.migration.stream_bytes_per_sec`, one token bucket per sending node every stream draws on, and `concurrent_streams`, the most one shard assembles at once, the rest refused at their begin ([F46](../features/capacity-rebalancing.md)) |
| Weight | — | `cluster.weight`, a node's share of the cluster's bytes against the others', defaulting to its ~~shard count~~ executor count since [F47](../features/local-rehome.md); a rebalance's target is the weighted share water-filled to what a member can hold ([F46](../features/capacity-rebalancing.md)) |
| Move | Relocation | The admin operation `Move { tablet, from, to }`: the replica set holding the tablet - every table's group over it - with one member replaced by another in place, driven through learner, catch-up, the joint transition, activation, publication and retirement, every phase committed as `MoveProgress` and readable through `MoveStatus` ([F45](../features/replica-migration.md)). Not a placement group's move ([F88](../features/recovery-and-moves.md#moves)), which carries stripe chunks from one generation's slices to another's and changes no membership |
| Retry window | — | `cluster.replication.retry_window`: how long after a write's time-ordered identity was minted a retry of it is still answered its first result; older than that, or older than the newest identity the group has forgotten, is `IdentityExpired` before it is proposed ([F45](../features/replica-migration.md)) |
| Repair | A fix | The admin operation `Repair { table, tablet, mode, source, release }`: a record whose groups the placement derives, driven by each group's leader - scrub, judge, quarantine, and in repair mode install from the leader's cut past the target's held checkpoint by restarting the target's group, verify and lift - every phase committed as `RepairProgress` and readable through `RepairStatus`; `verify` stops at the judgement, `source` names the trusted copy, and a split no majority can judge stops `Unresolved` with the digests as evidence ([F44](../features/repair.md)) |
| Archive format 2 | A file version | An archive beginning with `SHOALARC` and a version, whose records are `[size][gxhash64][payload]` verified on every read; format 1 is the `[size][payload]` archive from before, read unverified and counted until archive compaction rewrites it ([F44](../features/repair.md)) |
| Retention budget | Disk quota | `replication.retained_bytes`: the most sealed WAL a shard keeps for its slow members before a sweep forces the groups pinning the oldest segments to snapshot and purge ([F43](../features/node-recovery.md), [Q9](../distributed/protocol.md#q3-and-q9-at-m7)). A group a member is taking a snapshot of is passed over for up to `hold_bytes` more ([#188](resolved/forced-purge-outruns-snapshot.md)) |
| Schedule | A timetable | An explicit list of events the protocol model in `shoal-model` applies in order: generated from a seed, written by a builder, saved as JSON, replayed and minimized. Every subsequence of one is one ([F36](../features/cluster-harness.md)) |
| Oracle | Prophecy | The sequential state machine `shoal-model` judges a history against, one tablet and one key at a time, with successful, rejected and unknown outcomes held to three different contracts ([C11](../distributed/testing.md#the-write-ledger-and-the-oracle)) |
| Byte ledger | An account book | `shoal_model::bytes::ByteLedger`, the oracle for ranges of bytes: a test records each write to an object as a CRC-64/NVME a granule with the outcome it was told, and each answered read, and the ledger looks for one order of the object's writes and reads that explains every read, an acknowledged write in it, a refused one never, an unknown one whole or not at all ([S16](../object-storage/testing.md#the-fixture), [F78](../features/object-harness.md)) |
| Control plane | A separate service | ~~Unbuilt.~~ A thread on the control core of every cluster node - cpu 0 by default, validated against the process's affinity - running an embedded `openraft` group on a glommio executor; the failure detector and the rebalancer will hang off it; never on a query path ([C1](../distributed/node-identity.md), [F37](../features/node-identity-control-plane.md)). At M1 the group has one member and a standalone node runs none of it; at M2 ([F38](../features/inter-node-transport.md)) its RPCs cross the control lane to a placed peer, over a listener and links the thread owns itself, ~~and every node is still a group of one~~; at M3 ([F39](../features/membership.md)) the group is the cluster's membership - joiners admitted as learners, voters promoted under the policy, the map built and pushed, admin operations proposed, and the leader's phi-accrual detector committing health - and the thread is one fan-in loop of events |
| Peer link | A TCP connection | One outbound lane to one peer, owned by one task on one executor - a shard's for the data and bulk lanes, the control thread's for the control lane, and since [F84](../features/replication-lane-handoff.md) a shard's for each member it replicates to, a slot on a peer, whose hello names that slot - dialled lazily on its first frame, bounded in bytes, shedding at the bound before anything is recorded, and backing off with jitter when it drops ([F38](../features/inter-node-transport.md), `shoal-core/src/server/peer/link.rs`) |
| Lane | A channel | Which of ~~three~~ four sockets a frame travels on: **data** for forwarded bundles and their answers, **bulk** for snapshot streams, **control** for the control group's RPCs and pings, and since [F40](../features/replication.md) **replication**, on the data port, for the tablet groups' appends, votes and proposals; since [F84](../features/replication-lane-handoff.md) a replication lane carries one slot's requests and is handed whole, by the shard that accepts it, to the executor hosting that slot. Separate sockets because bytes already written to one stream cannot be preempted by a more urgent frame behind them ([C2](../distributed/transport.md), [F38](../features/inter-node-transport.md)) |
| Placement | Where a thing is put | ~~The static map of a cluster's nodes - identity, data and control address, shard count - that every node reads and none elects~~ The ordered list of nodes the cluster's `Initialize` named, in the tablet map: tablet `t` belongs to `nodes[t % N]`, then to shard `(t / N) % shards`. ~~Test-shaped by design, written by the fixture or the benchmark harness, and replaced when M3's membership commits a real one ([F38](../features/inter-node-transport.md))~~ Committed by the control group and pushed whole to every shard since [F39](../features/membership.md); before `Initialize` the bootstrapper is placed on itself and a joiner is unplaced |
| Tablet map | A routing table | `TabletMap`: the version, the cluster, the leader, the members with their endpoints, roles, health and incarnations, the placement order, the tables with their ids, the desired factor, the two consistencies and the admins - built by the control thread from the applied state on every version and installed whole by every shard, which rebuilds its ring from it ([F39](../features/membership.md), [C4](../distributed/tablet-map.md)) |
| Topology frame | A cluster directory | What a subscribed client is pushed on every map version: the map's members with their client, data and control endpoints, the placement, the factors, the consistencies and the tables, as JSON under the nil query id; a run of them queued to one connection is folded to the newest ([F39](../features/membership.md)). Since [F74](../features/client-routing.md) it carries each member's lead weight and the cluster's tombstones too, so a client can name each group's preferred leader |
| Route table | A routing table | `RouteTable`, what a client builds from every topology frame it is pushed: each tablet's replicas, the preferred leader of each table's group over them, each member's client address and health, and its quarantined tablets, by the placement rule the server routes with ([F74](../features/client-routing.md)) |
| Preferred leader | The leader | The voter a group's lead belongs with: its placement primary at equal lead weights, else the up voter with the highest weighted rendezvous score. The server hands each lead back to it once settled, and a client routing by topology sends the group's writes there, so in a steady cluster it is the leader ([F58](../features/weighted-leadership.md), [F74](../features/client-routing.md)) |
| Run | A process | A stretch of adjacent queries of one bundle bound for one node, sent as a frame of its own under the bundle's id at its own base index, so its answers keep the bundle's indexes and its writes the bundle's identity ([F74](../features/client-routing.md)) |
| Leader hint | A tip | The node leading a group, written after a committed write's session token under `Flags::LEADER_HINT` when the write was proposed through it from the node the client reached; a client routing by topology sends the group's next writes and strong reads there for five seconds, after which the group is routed by its weights again ([F74](../features/client-routing.md), [Resolved #223](resolved/leader-hints-lapse.md)) |
| Suspect | Under suspicion | A node a client routes nothing to for two seconds, after a connection to it died owing answers or its pool gave no connection; its queries go to another holder or through the endpoints meanwhile ([F74](../features/client-routing.md)) |
| Joiner | A new node | A node with `seeds` and no `bootstrap`: its marker says `joining` with a node id and no cluster, it dials a seed's control lane with a hello that names no cluster, and the leader admits it as a learner and commits it; it adopts the cluster id once and never initializes anything ([F39](../features/membership.md)) |
| Learner | A non-voting member | A member of the control group that receives the log and votes in no election; every joiner starts as one and the leader promotes learners only up to `control_voters`, so a fourth node under a three-voter policy stays one ([F39](../features/membership.md), [C3](../distributed/membership.md)) |
| Table id | A table's name | `TableId`: the gxhash of the table's name under a frozen seed, emitted by the derive and never the enum's position, committed by `Initialize` and pinned by literal in a test; what a persisted stream is named by ([F39](../features/membership.md)) |
| Forward | To send on | One frame per node carrying the whole client bundle once, as the client's own bytes, and one entry per query the node owns; re-validated on arrival as if it had come from a client. A *forwarded* answer names the bundle and the query index and comes back sealed for a whole query or as a share for a gathered one ([F38](../features/inter-node-transport.md)) |
| Hello | A greeting | The 68 byte pre-schema handshake two peers exchange before any data frame - cluster, node, incarnation, lane, wire versions, capabilities, schema identity, shard count, largest frame - judged in one fixed order on both ends, with the refusal reason written into the ack ([F38](../features/inter-node-transport.md)) |
| Schema id | The schema fingerprint | The structural fingerprint *without* the protocol version folded in, so that schema identity, wire version and capabilities are three separately compared things in the hello; the fingerprint a client checks still folds the version ([F38](../features/inter-node-transport.md), Q10). Since [F93](../features/operations-and-the-real-cluster.md) a hello carries the schema's whole *lineage*, and two builds of an append are admitted to each other |
| Incarnation | A restart counter | ~~Nanoseconds since the epoch at process start~~ A counter in the storage marker, bumped by every claim of an established directory, carried in the committed member record, the hello, the pong, every status report and every proposal. The fencing rule is written against it: a lower run is refused, an equal one from another address is a duplicate, a higher one supersedes and the superseded run stops `Fenced` ([F39](../features/membership.md)); ~~Provisional: a persisted, monotonic one is part of Q11's cloned-directory fencing ([F38](../features/inter-node-transport.md))~~ |
| Hop | A network hop | Where a query ran relative to the shard that accepted its connection: `same` (that shard), `local` (another shard of the node, over the mesh) or `remote` (another node, over a peer link). A property of the query and its connection, since the kernel picks the accepting shard, which is why the hop arms state an expected mix and the stage report splits by it ([F38](../features/inter-node-transport.md)). A replication lane takes none since [F84](../features/replication-lane-handoff.md): its connection is handed to its slot's executor rather than its frames hopping |
| `sync` | Force to stable storage | On `StreamWriter`, issues a background write and returns. `sync_blocking` is the real one — but on glommio's `DmaStreamWriter`, `sync` *does* fsync |
| Bucket | A token bucket, or a container in S3 | ~~Unbuilt.~~ Built since [F79](../features/bucket-schema.md) and holding objects since [F80](../features/object-wire.md). A named container of objects, declared as a field of the `#[shoal::db]` struct, whose metadata is two generated unsorted tables ([S2](../object-storage/buckets.md)). Never a token bucket, which is what the stream budget above is |
| Storage pool | A connection pool | ~~Unbuilt.~~ Its policy is built since [F80](../features/object-wire.md) (`storage.pools`, committed at bootstrap); its devices are M14's. `ShoalStoragePool`: a named set of slices on devices of one class with one redundancy and one failure domain rule, committed as policy. It serves several consumers at once, of mixed kinds: buckets now, a file system or block volumes later ([S4](../object-storage/pools-and-devices.md)). Never `ShoalPool`, which is the server |
| Consumer | A reader of a queue | ~~Unbuilt.~~ Minted since [F80](../features/object-wire.md): a binding's consumer id, given once at bootstrap or in a standalone node's marker and never reused. Anything bound to a storage pool that stores stripes in it: a bucket today, a file system or a block volume later. Every stripe's key and every chunk's identity names its consumer, so that consumers of different kinds share one pool's slices ([S4](../object-storage/pools-and-devices.md#pools-and-bindings-are-policy)) |
| Failure domain | A zone or rack an operator configures | What fails together, by level. A member's is its host since [F81](../features/failure-domains.md): `cluster.failure_domains.host`, the name the machine gives itself unless the node names another, committed on its member record, which the rebalance planner and voter promotion prefer to spread over and never wait for. Since [F83](../features/rack-and-zone-domains.md) a `rack` and a `zone` stand above it, each named or absent; a level left out is the nearest one below it the member names, and the planner and promotion judge them widest first. A pool's `failure_domain` names the level no two chunks of a stripe share, ~~`host` or `device`~~ `device`, `host`, `rack` or `zone` ([S5](../object-storage/placement.md#failure-domains)); a device's domains are its own id and its member's host, rack and zone, and a slice is never one. [Failure domains and failover](../operations/failure-domains.md) draws the levels and what each layout survives |
| Device | A disk | ~~Unbuilt.~~ Built by [F85](../features/devices-and-pools.md). The physical thing a node stores object bytes on: a disk mounted at a path today, a raw block device perhaps later. It has an id, a class its operator wrote, a size and one or more slices, and it is the smallest failure domain: no two chunks of a stripe are on one device ([S4](../object-storage/pools-and-devices.md#a-device-has-slices)) |
| Slice | A part of an array | ~~Unbuilt.~~ Built by [F85](../features/devices-and-pools.md). `DeviceSlice`: the part of a device one executor owns. Today a directory on the device's filesystem with a marker and a lock of its own; with raw block management, a range of the device. What placement chooses, what a peer names and what holds a chunk. Two slices of one device share its failure ([S4](../object-storage/pools-and-devices.md#a-device-has-slices)) |
| Stripe | One row of blocks across the disks of an array | ~~Unbuilt.~~ Built for a replicated pool by [F86](../features/replicated-pools.md) and an erasure coded one by [F90](../features/erasure-coded-pools.md), 4 MiB in either. A fixed-size run of an object's bytes, cut into one chunk for each holder and combined by the pool's code, as md RAID's stripe is one chunk a disk. The bounded, mutable unit that is placed, written, recovered and scrubbed on its own, which is what RADOS calls an object ([S3](../object-storage/objects.md), [S8](../object-storage/erasure-coding.md#geometry)) |
| Stripe chunk | A chunk of anything | ~~Unbuilt.~~ Built for a replicated pool by [F86](../features/replicated-pools.md) and an erasure coded one by [F90](../features/erasure-coded-pools.md). `StripeChunk`: one holder's part of a stripe, a whole copy under replication or a data or parity chunk under an erasure code, data chunk `j` the stripe's bytes from `j` chunks in and a parity chunk as long as the first; a data chunk past a short stripe's end is not stored at all; together they make up the stripe. Always "stripe chunk" or a chunk of a stripe, since a bare chunk is a snapshot stream's ([Object Storage](../object-storage/overview.md#the-hierarchy)) |
| Chunk unit | A stripe unit | ~~Unbuilt.~~ Built by [F85](../features/devices-and-pools.md), each with its CRC-64/NVME bound to its place. The fixed granule inside a stripe chunk: what one checksum covers and what is encoded ([S8](../object-storage/erasure-coding.md#geometry)) |
| Unit row | A row of a table | ~~Unbuilt.~~ Built by [F90](../features/erasure-coded-pools.md), and only inside an erasure coded stripe: the same chunk unit of every chunk of a stripe, encoded together, of which a decode needs any `k`. Coding theory calls it a codeword; Ceph's erasure coding calls it a stripe ([S8](../object-storage/erasure-coding.md#geometry)). Always written in full, since a bare row is a table's |
| Placement group | A hash bucket of objects with its own log and primary | ~~Unbuilt.~~ Built by [F85](../features/devices-and-pools.md); ~~its generation is its pool's pin until M16~~ its generation was its pool's pin ([F86](../features/replicated-pools.md)) and since [F88](../features/recovery-and-moves.md) is its tablet group's state, moved by a switch. A sub-range of one tablet's stripes of one consumer, mapped to ~~an ordered list~~ a set of slices whose positions its tablet group records ([X2](../object-storage/placement-simulation.md#positions)), so that the tablet's group is its log. It shares a name and a purpose with Ceph's and almost none of the mechanism ([S5](../object-storage/placement.md#a-placement-group-is-a-sub-range-of-a-tablet)) |
| Seat | A place at a table | ~~Unbuilt.~~ Built by [F85](../features/devices-and-pools.md). The key placement draws a device and its slices by, minted with the device and committed in the pool map. A replacement the operator names takes over its predecessor's seat and is drawn for exactly its groups, while keeping an identity of its own ([S5](../object-storage/placement.md#seats-and-placement-weights)) |
| Placement weight | A weight in a weighted graph | ~~Unbuilt.~~ Built by [F85](../features/devices-and-pools.md). What placement draws a device by, beside its capacity weight: equal to it unless the planner fits another, for a pool whose devices differ in weight ([S5](../object-storage/placement.md#seats-and-placement-weights)) |
| Label | A tag on a metric | ~~Unbuilt.~~ Built by [F86](../features/replicated-pools.md), a missed position's with its tag's top bit set. What a stripe chunk is written under and a stripe's row names for it: the row's sequence and a tag derived from the write's request identity and its try. A holder applies a staged write only when the row names its label, and a reader combines only chunks whose labels one row state names ([S7](../object-storage/write-path.md#labels-not-numbers), [X1](../object-storage/stripe-model.md)) |
| Stamp, fence | A time stamp; a lease's fencing token | ~~Unbuilt.~~ Built by [F86](../features/replicated-pools.md). What a stripe's row holds of its object's truncate epoch: the stamp is the epoch the last write's writer read, and never moves backwards; the fence is the epoch a truncate about to cut inside the stripe set first. A stager does not commit on a row stamped or fenced past the epoch it read ([S3](../object-storage/objects.md#size-holes-and-truncate), [X1](../object-storage/stripe-model.md#truncate-q18)) |
| Pending bytes | Bytes queued to be written; a write-back cache | ~~Unbuilt.~~ Built by [F86](../features/replicated-pools.md), at most 64 KiB a row. What a stripe's row holds of a small write that rode inside its commit ([Q27](../object-storage/contract.md#q27-and-q14-in-part-one-small-write-three-ways-2026-10-08)): its new values, merged with any small write's since, over the labels they fold from. They are already the stripe's committed content; a reader lays them over a chunk at their base ([S7](../object-storage/write-path.md#small-writes), [X1](../object-storage/stripe-model.md#a-small-write-in-its-commit)) |
| Fold, clear | A fold of a hash; a cache flush | ~~Unbuilt.~~ Built by [F86](../features/replicated-pools.md); the writer clears, and a shard that met the bytes for `clear_wait` by its own clock does when the writer died. A holder *folds* a row's pending bytes by journalling them as the committed record they are, over a label they fold from, and applying them in place. The leader's *clear* takes them out of the row once `k + f` holders hold their label durably, marking every other position missed ([S6](../object-storage/device-store.md#folding-a-small-writes-bytes)) |
| Parity delta | A diff | Built by [F90](../features/erasure-coded-pools.md). How an erasure coded write touching `d` data chunks changes its parity when `d < k - d`: the coordinator reads the old bytes of the units it writes, sends each parity holder their change (old XOR new) by `StageParity`, and the holder reads its own parity at the label it expects, folds the change times its coefficient into it and stages the **new values**, never the change, so a restage is the same stage. Ceph calls it a parity delta write; RAID calls it read-modify-write ([S8](../object-storage/erasure-coding.md#a-partial-overwrite)) |
| Reconstruct-write | A rebuild | Built by [F90](../features/erasure-coded-pools.md). How an erasure coded write touching `d` data chunks changes its parity when `d` is not fewer than `k - d`, or a touched data chunk is not current: the coordinator reads the other data units of the unit rows it writes, decoding any it cannot, encodes the rows again and stages the new parity and data units. RAID calls it reconstruct-write ([S8](../object-storage/erasure-coding.md#a-partial-overwrite)) |
| Summary | A digest | Built by [F90](../features/erasure-coded-pools.md). 4,096 bytes a holder folds a chunk's verified units into, the XOR of their 4 KiB blocks, answered by `VerifySummary`. Since the code is linear, the summaries of a stripe's data chunks encode to its parity chunks' summaries when the parity is right, so a deep scrub checks parity against data by moving 4 KiB a chunk rather than the chunks ([S11](../object-storage/scrub.md)) |

**Workload** — One purpose-built benchmark in `shoal-bench`, isolating one path through the
engine: it generates its own rows from a seed, drives a server it owns, and writes one block of
the macro artifact. Its identifier — `macro/get_archived`, `macro/fanout/evicted/64` — is the key
every comparison joins on, so **renaming one orphans every capture taken before the rename**. Not
to be confused with the *macro layer*, which is the set of all of them. See
[F8](../features/purpose-built-workloads.md).

**Workload** (`shoaladm bench`) — The share of reads and inserts an arm sends: `read100`,
`insert100`, `rw50`, `read90` or `read:N,insert:M`, chosen with `--workloads` or in the run
wizard. Called a *mix* until [F67](../features/bench-run-wizard.md). Unlike `shoal-bench`'s
sense above, it names no path and owns no server: one workload runs at every bundle size and
event of a run.
