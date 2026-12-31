# Architecture in full

Moved verbatim from CLAUDE.md on 2026-11-30 (from 0b94f94d), which now keeps only what every session needs.
Paths are from the repository's root. Read the section for the code you are about to change: its invariants are here. Add a new invariant here, and its one line to CLAUDE.md's list only if breaking it breaks the system.

## Architecture Overview

Shoal is a high-performance, distributed database with persistence, built on three crates:

### Crate Structure

Seven implementation crates plus a facade, a spike and a deployable example. The split is
[F15](docs/src/features/client-server-split.md) and the rule it enforces is simple: **nothing
outside `shoal-proto`, `shoal-client`, `shoal-core` and `shoal-derive` names any of them — callers
go through `shoal`.**

- **shoal-proto** - The wire format and everything both peers agree about: `shared/protocol/`
  (framing, handshake, auth frames), `shared/queries/` (including the SHQL parser),
  `shared/responses.rs`, `shared/traits.rs`, `shared/auth/` (SCRAM), `shared/tls.rs` (rustls
  config, no I/O), `client/errors.rs`, `stamps.rs`, and since F74 `shared/placement.rs` (the
  tablet and placement rule, and the preferred leader) and `shared/routes.rs` (a client's route
  table), and since M25 `shared/scan_lanes.rs` (a scan's tablets dealt to a lane a member and taken from the
  others', X38's rule, pure and seeded by its caller), and since [Resolved #441](docs/src/appendix/resolved/key-named-beside-its-identity.md)
  `shared/key_names.rs` (what ~~a declared table's~~ every table's queries name their keys by beside their identities,
  since [Resolved #453](docs/src/appendix/resolved/key-named-for-every-table.md) every table's: **names kept by
  identity, never by a query's position; ~~`()` for an undeclared table so its queries' and intents' bytes never move~~
  every table's query carries `KeyEncodings`, written by `KeyNaming` (a declared table's order encoding, every other
  table's partition fields' `OrderedKey` encodings, every partition field an `OrderedKey`); `KeyNames` is what a
  plain intent carries, `()` for an undeclared table, so **every intent logged before item 453 keeps its bytes**
  (`queries_and_intents_archive_to_frozen_bytes`); a key's name rides a cluster's log only in the appended `Named`
  intent, proposed only once wire 26 is activated (`IntentForm::at`), and **apply judges by the form an entry was
  logged in**, never by what the cluster activated since; a standalone node judges before it logs and logs plain
  intents; every read and apply of a partition held to the names, a sorted partition its first key's; a mismatched
  write a refusal, never "not found"; no name of an undeclared table bounded by `MAX_ORDER_KEY`; and
  `DECLARED_LAYOUT_VERSION` moved with any change to what a declared table's queries or intents archive as**), and since F85 `shared/devices.rs` (a device's spec and report), `shared/poolmap.rs` (the
  pool map, its eras and seats), `shared/pool_placement.rs` (placement, readiness, fitted weights
  and exceptions) and `shared/rendezvous.rs` (the frozen log2 table every weighted choice reads,
  the lead score's too), and since F86 `shared/stripes.rs` (a stripe row's next states, labels and
  their marks, tags and commit identities, holes and floors), held to X1's model by
  `tests/stripe_model_conformance.rs` through a dev-dependency on `shoal-model`, and
  `shared/protocol/peer/chunk.rs` (the object lane's frames, a stage's bytes `bytes::Bytes` since F106). Since
  [F132](docs/src/features/whole-partitions-in-answers.md) `shared/partitions.rs` is what a table's partition archives
  as, which the engine's `SortedPartition` and `UnsortedPartition` archive *as* through rkyv's `as`: **never give the
  engine's partitions an `archived =`, `derive(..)` or `bytecheck(..)`, keep the layouts' fields theirs in their order,
  and move `PARTITION_LAYOUT_VERSION` with any change to those bytes**, which is an archive format change too; and
  `shared/protocol/scan.rs` is a scan answer's chunk head and the client's reader of a body in partitions, which hands
  out no row until every chunk of its page validated. Since [F140](docs/src/features/scan-frames.md)
  `shared/protocol/scan/frames.rs` is `ScanPage` (type 32) and `ScanAnswer` (33), fixed little-endian heads and never
  archives, and `token.rs` the resume token (`SHSC`, a CRC, unsigned: every page is authorized on its own): **every
  count is capped before anything is sized by it, sections fill their frame exactly, a new field takes reserved bytes**,
  and `shared/grants.rs` has `scan` as a privilege **`read` never implies**, `all` holding it. **Links no async runtime.** Do not add tokio,
  glommio or kanal here
- **shoal-channel** - `KeptReceiver`, a kanal receiver whose receive in progress survives the
  future that waited on it ([Resolved #152](docs/src/appendix/resolved/kanal-receive-races.md)).
  **Never race a bare kanal `recv()`** (`select!`, `timeout`, `race`): a dropped receive loses a
  value already handed to it. Race a kept receiver's `next`; `tests/no_raced_receives.rs` scans
  the workspace for the bare form. Depends on kanal alone
- **shoal-client** - The tokio client: `Shoal<S>`, the three streaming modes, the `bb8` pool.
  Links no storage engine
- **shoal-core** - The database engine:
  - `server/` - Shard management, query handling, TCP listener
  - `server/database.rs` - `ShoalDatabase`, the trait a schema implements to be served
  - `server/routing.rs` - `ShardRouting`, which splits a query across the shards owning its keys
  - `server/tables/storage/` - Filesystem storage with DMA (glommio-based). Since
    [F120](docs/src/features/one-operation-a-record-read.md) an archive a map holds open is one `OpenArchive`
    shared by its cache and every read in flight: **every holder releases its share** (`OpenArchive::release`),
    **a record is verified by the format its handle carries**, never by a lookup at the read, **never
    `DmaFile::clone()` an archive's file** (its close is refused while a clone lives), and **the cache keeps an
    archive only while `all_archives` names it**, which `remove_archive` takes it out of before it awaits.
    Since [Resolved #340](docs/src/appendix/resolved/orphan-archives-swept.md) a start sweeps every table's
    `archives/` of the files no map names (`fs/sweep.rs`), after the rehome and before any shard opens a table:
    **a file is removed only once no map on disk names it, its log replayed and its index read, and never while
    a shard runs**, since a fresh active archive is created before `all_archives` names it.
    Since [F155](docs/src/features/listing-fields-apart.md) a bucket's `ObjectMeta` partition of one record may have a
    **fields record** beside it (`ChainEntry::fields`), the row without its inline bytes: **the base is always the whole
    partition**, so `records()`, `is_single()` and `bytes()` never name it and every get, load, merge, cut, digest,
    snapshot and backup reads the base; **whatever counts, names or moves an archive's records takes `held_records()`**
    (the replay, the counters, the gather, the sweep, a rehome); a fields record is made only from the base beside it
    and dropped by any new base or fragment; only a walk of fields alone reads one, falling back to the base, and its rows
    reach the object layer only as `ListedEntry`s, which no commit takes; and **no cluster node writes one before wire 19
    is activated**, gated before a shard makes its tables (`FieldsGate`), a standalone node always.
    Since [F133](docs/src/features/bounded-records.md) a sorted partition past `max_record_bytes` is a base and
    the pieces its rows continue in (`ChainEntry::pieces`): **every reader of a chain reads its pieces** -
    "no fragments" is not "one record", which is `is_single()` - above all the counters and the sweep, or an
    archive holding pieces alone is deleted as empty; **`MapIntent` is append only and no larger than it was**
    (`Pieces` is boxed: a reader finds an old frame's root by the enum's size), `LoggedChain`'s bytes are
    pinned, and a slot's flags keep bit 0 for `REMOVED` and bits 1-7 for its piece count. Since
    [O165](docs/src/appendix/optimizations.md#o165-a-gets-load-of-a-partition-in-pieces-validates-every-piece-in-one-handler-call)
    a get's pieces are checked in the loader's task through the check the table gives its map (`set_checker`, beside
    `set_folder`), a sleep between two, and made archives on the loop by `ValidatedArchive::from_checked`: **every
    `ValidatedArchive` was validated as its own type, by `new` or by the `CheckedRecord::check::<P>` it was made
    from**, whose `TypeId` it holds to its own, and **the loader never checks two pieces in one poll**, nor yields
    between them by its queue alone, which leaves the reactor waiting for the queue's 100 ms preemption. Since
    [O201](docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call)
    and [O227](docs/src/appendix/optimizations.md#o227-a-write-into-a-sorted-partition-held-in-place-in-pieces-deserializes-every-piece-in-one-call)
    a merge's and a write's pieces are decoded in the loader's task too (`set_decoder`, `decode_piece`), a step a piece:
    a write that meets a copy held in place in more than one piece parks (`park_on_decode`) while the held pieces go to
    the loader by handle (`checked_again`, `LoaderMsg::Decode`). **A held decode lands only on the copy it was asked
    of** (`decoding`, which also keeps that copy off the eviction list), **a get or exists meeting a copy marked
    `decoding` parks behind its writes**, never reading it in place, and **a write parks on a decode at most once** (a
    released write carries `skip_disk`, a resumed apply `skip_disk = true`, and both deserialize on the loop). Since
    [O228](docs/src/appendix/optimizations.md#o228-a-get-of-a-partition-in-pieces-with-a-fragment-over-it-folds-and-deserializes-the-whole-partition-in-one-call-each)
    a get's base in pieces under fragments is handed on unfolded (`Loadable::Chain`), its pieces decoded and then each
    fragment checked and folded over them in the loader's task, a step a record (`set_fragment_folder`,
    `fold_fragment`, `SortedPartition::fold_counted`): **no piece holds a tombstone**, so a counted fold leaves none,
    and **a `Chain` reaches only a map with both the decode and the fold**. Since
    [O164](docs/src/appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones)
    bits 1-7 count runs where bit 14 of the slot's first-fragment index says its pieces are **packed**, each run a head
    cell and its records' sizes four a cell: **a packed run's records lie where `write_record` lays each after the one
    before** (`index::page::next_offset`), so never write anything between two pieces of a partition nor change
    `ARCHIVE_RECORD_ALIGN` or `RECORD_PREFIX_LEN` without a page format of its own, and **no cluster node cuts a
    partition past 128 records before wire 23 is activated** (`ArchiveMap::base_records`). Since
    [O167](docs/src/appendix/optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole)
    a merge rewrites only the pieces its batch and its fragments land in and keeps the rest where they lie, and a pass
    moves only a chain's pieces in the archives it empties: **a write lands in the last piece whose first key is at or
    before its own**, so **a piece's rows stay between its first key and the next piece's and a kept piece is never
    changed**, and **a chain is named in its pieces' order whatever archives and offsets they lie at**, which every
    reader takes it in, never sorted by offset. A condition judged in its piece is judged on the whole only while a
    condition reads its own row and no other. Since
    [Resolved #392](docs/src/appendix/resolved/scan-map-reads-paced-and-read-ahead.md) a walk page's view is
    `ArchiveMap::scan_walk`, whose cursors read the map's runs sixteen pages ahead into a scans' cache of the index's
    own (`PagedIndex::scan_cache`, `scan_cache_bytes`), apart from the point lookups' cache, **a driver's past its
    tablet and a scan's only through the tablets its own page reads, never past the last of them** (`ReadOn`, the
    page's tablets handed to each walk in `WalkCall::then`;
    [O181](docs/src/appendix/optimizations.md#o181-a-walk-of-one-tablet-in-no-key-order-reads-its-maps-sixteen-pages-ahead-for-its-next-walk-to-miss)): **every read a scan's page
    makes of its map is admitted through the `RunReads` its page hands down** (`PageMapReads`: its draws, **the pace
    and read slot of the device the map lies on**, never its archives' since Resolved #445), **never `Unpaced` but for
    a driver's page, a merge or a whole scan**, and **a merge forgets a
    retired run's pages from the scans' cache**, which holds pages and never a run's handle
  - `server/devices/` - A node's devices ([F85](docs/src/features/devices-and-pools.md)): the
    claim (`claim.rs`, three outcomes, a path never created), the probe (`probe.rs`, tmpfs and btrfs
    refused, a test's facts through `SHOAL_TEST_DEVICE_FACTS`), and `NodeDevices`, what was claimed,
    shared by the control thread that reports it and the executors that serve it. Since
    [F91](docs/src/features/rotational-devices.md) a disk the kernel calls rotational keeps a disk's
    rules at the claim, each refusing the node's start by name: XFS, one slice, a journal on an SSD
    (`journal: <dir>`, claimed and marked as a device is, `<journal>/<device>/slice-N/`, one a
    filesystem, never created), and a cache writing through unless `write_cache: on`. **A journal is
    never made again over a record**, and a slice reads only its own journal directory
  - `server/objects/` - Object work: executors of their own on `resources.object_cpus`
    (`executor.rs`, `ObjectStore` the handle), the budget every object buffer is drawn from
    (`budget.rs`), and the device store (`store/`: the chunk and its header, the journal of free
    segments and its seeded records, the free pool, the committer, the slice), and since
    [F90](docs/src/features/erasure-coded-pools.md) the code (`codec.rs`: one `matrix_of(k, m)`
    fixed forever, coders kept by thread, figures by node), run only on an object executor through
    `ObjectStore::compute` in steps of at most 64 KiB, never on a shard. **Every file the
    store is done with is closed explicitly** (`store::close`): glommio closes a dropped file on its
    next I/O cycle, and never when its executor stops. Since [F86](docs/src/features/replicated-pools.md)
    `serve.rs` answers a chunk request on a slice's owner (a whole chunk's pieces by one task a
    stream), `put.rs` is a put's pipeline (unit CRCs computed once, `k + f` a stripe), `lane.rs` the
    object lane (a link a remote slice an executor, a served lane handed in by a shard), and
    `faults.rs` the fixture's crash points, held stager and forced ids, and since
    [F108](docs/src/features/object-work-in-flight.md) `inflight.rs`, what each executor has in flight in
    atomics the store reads without its mailbox: **a gauge is held by a guard its work's end drops,
    never by a pair of calls**, and since [F109](docs/src/features/reads-from-stripe-buffers.md)
    `range.rs`, a read's range as the parts its stripes were read in (`RangeParts`, a reply's
    `range`): **a stripe answers exactly what was asked of it, or the read fails**, and a part is
    never changed once it is in a range. **Every chunk request is
    answered once**, and a dropped link answers every request it carried; **a reader's read is refused
    by its link's sweep once its answer has not come within `object_read_timeout`**, and nothing else
    is bounded there (item 316). **A served lane reads only
    while its writer writes**: an answer it cannot frame or write ends the lane, so its asker's link
    refuses what it carried (item 307). Since [F111](docs/src/features/lane-buffers.md) its writer
    takes every answer ready, in order, into one call (at most 64 answers and 4 MiB), and its reader
    reads a piece's units straight into a buffer its device writes from: **a frame's bytes are never
    read past what its head says**. **A full lane holds its
    sender while it writes** and refuses only once it wrote nothing for `STALL_AFTER` (item 238):
    never refuse a request because a queue is full, or a put that outruns 1 GbE loses live holders.
    **A staged record keeps every label it may be laid over** (`Record::also`) and an apply drops every
    record at or below the sequence it applied (item 239): a record that kept one could not apply once
    a fold moved its chunk, and writes in place stuck. **No walk of a chunk's records nests a call for each**: the
    apply and the chain keep their path in a vector (item 313), since a chain a disk's batched applies left
    a few hundred deep overflowed an executor's stack and ended its node. **Never `glommio::spawn_local` under a live `RefCell` borrow**:
    glommio polls the task it spawns before the call returns, so the task runs under the spawner's
    borrows (item 242: a stream's task panicked its executor on a failed slice's first piece)
  - `server/shard/objects/` - The coordinator of an object operation, on the shard it reached (F86):
    `place.rs` (a pool's pin, readiness and each stripe's holders), `put.rs` (inline, or registered,
    striped and made current), `write.rs` (read, stage, conditional commit; the small write in its
    commit, its fold and clear; extend and append), `read.rs`, `truncate.rs` (fence, then the
    entry), `decide.rs` (a stage its stager left, settled by its row from shard zero), and since F89
    `scrub.rs` (a light and a deep scrub of every placement group a shard leads, from a cursor
    committed in its placement state), and since F90 `erasure.rs` (an erasure coded stripe's
    gather, read, and write: whole, parity delta when `2d < k`, else reconstruct-write). **A stage
    is discarded only on a definite refusal or a committed fact, never after a timeout**, and
    **a record another record of its chunk stands on is decided with that one, never alone**: it
    is committed, and its row may have cleared past it while a disk's apply waits (item 283)
  - `server/tables/walk.rs`, `server/shard/walk.rs` - The walk of one tablet's rows
    ([F87](docs/src/features/tablet-walk.md)): a page's resident partitions and the archive map's
    view of its range captured on the loop in one step, read and merged off it, the copy checked
    before and after; `TabletWalk` keeps a driver's cursor and floor, and asks a shed page again for
    every driver (Resolved #345). A table's resident partitions are held by tablet
    (`server/tables/resident.rs`). **Never await between a page's capture and its archive view**, and
    a sorted partition with `check_disk` is merged over its archive, never taken whole. Since
    [F129](docs/src/features/drivers-on-the-rebuilt-walk.md) every page is planned on the loop and read
    on the rebuilt walk unless it asks to be captured (`WalkAsk::captured`, a backup archive's alone):
    **a driver's page is never paced by the scans' share nor drawn from the scan budget, and its encode
    steps are taken in order with its loop's messages, never from the second inbox**. Since
    [O197](docs/src/appendix/optimizations.md#o197-an-ordered-page-of-whole-rows-walks-each-partition-alone) a walk
    may name its partitions (`NamedKeys`, an ordered page of whole rows' step): **a walk of named keys hands them out
    in the order they were named, every comparison its merge, its reads ahead and its encode answers make going
    through `walk_before`**, and **captures every key it names, never a saved position**, so a page stopped part way
    covered a prefix in that order and a tombstone always shadows its archived copy. Since
    [F130](docs/src/features/loop-steps-by-kind.md) every step a page holds its loop for is counted by
    its kind, its thread's own cpu beside its wall (`server/step_clock.rs`): **a step's clock is
    started and stopped on its loop's thread with nothing awaited between**, and `steps`,
    `steps_past` and `longest_step_us` keep counting every step by the wall. **Every step's own cpu is read at its
    stop**: [O152](docs/src/appendix/optimizations.md#o152-a-steps-own-cpu-read-only-past-its-bound)'s read only past
    100 µs, sampled or teaching, was measured on the lab and not taken. Since
    [Resolved #450](docs/src/appendix/resolved/ordered-index-steps-counted.md) an ordered page's steps of its index,
    on its page's task, are a third kind (`indexes`): **each step is one future each of whose polls is a step
    (`StepPolls`), its clock started and stopped inside the poll, and everything the step does but a page of whole
    rows' walks is inside it, ~~a page of entries' last chunk placed in the step that ends it~~ every chunk of entries,
    the page's last among them, placed in a step of its own after the core is offered up, never beside a range's read**
    ([Resolved #455](docs/src/appendix/resolved/ordered-chunks-placed-apart.md)); a page of entries is one
    of its class's `pages`, which no walk counts. Since item 353 a long
    step's page faults and switches are read from its thread's counters outside its clock, **the
    stop's read only past 100 µs by the wall**, and a node keeps its scan steps by shard beside each
    shard's pinned cpu (`pinned_cpu`, `NodeStats::scan_steps_by_shard`). Since item 353's fix a capture
    is timed by its parts, by the wall alone (`CaptureClock`): **its parts lie inside its step's clock**,
    so its rest, the step's wall less its parts, is never below zero, and ~~**a capture's step allocates a fixed
    number of times whatever its tablet's keys, its map's runs and its delta's entries**~~ since
    [F136](docs/src/features/capture-allocates-nothing.md) **a warmed capture's step allocates nothing within its
    thread's pools' bounds, and past them at most once a collection**: its keys, its captured partitions and its
    view's delta copy go into buffers its thread kept (`KeyScratch`, `Resident`, `DeltaCopy`), emptied and kept again
    as its page ends (since [O202](docs/src/appendix/optimizations.md#o202-an-encode-steps-copies-from-room-its-shard-keeps)
    an encode step's copies too, `StepCopy`: **a kept copy is emptied before it is written again, and kept only by
    the thread it came from**, at most 4 MiB a thread and no buffer past a step's 64 KiB; one leaving in a
    connection's frames leaves its thread's keeping, `RecordBytes::into_chunk`; since [O230](docs/src/appendix/optimizations.md#o230-a-paced-scans-shards-still-purge-what-its-pages-free-outside-its-encode-steps) a page in rows' chunk roots too, `KeptRoot`: **a kept root goes back, emptied, to the room of the thread that made it, from whichever thread drops it**, under that room's lock, a refused one freed after the lock is let go, and **a root is reserved at what its rows hold where they lie, up to a step's bytes (`Gathering::root_room`), never at its size in line alone**, or rkyv grows it a doubling at a time into a class no root asks for and its room fills and refuses), the delta's values are `Rc<Change>` a copy shares, and **a scan's start copies the delta and
    takes the runs, its cursors made at its first read over the runs as they stood at its start**, never later.
    Since [F134](docs/src/features/walked-records-uncopied.md) every walk's archive read fills a buffer of the
    heap's (`read_run_shared`, `read_record_shared`) and a record whose every row is live is handed out where
    its read put it (`RecordBytes`): **a walk's record never leaves its executor as a glommio `ReadResult`**,
    since a page's answer crosses threads and `ServerMsg`'s `unsafe impl Send` checks none of it, **a walked
    partition's bytes are held no longer than its page's draw**, and a wave draws its reads in whole blocks at
    its map's read alignment and copy room only where a fold will make bytes. Since
    [O173](docs/src/appendix/optimizations.md#o173-a-record-is-validated-up-to-three-times-on-a-page-that-cuts-it)
    a record is validated once a page, by its first look, which keeps the archived type it validated as and its
    root (`RecordBytes::check`, a `Look` for a table's span and fold, `ValidatedArchive::from_record` for a fold over
    pieces, `piece.archived::<R::Partition>()` in the rows, aggregate and listing encoders): **a kept look is set only
    by validating those very bytes, every constructor sets none, and a copy of bytes of their own keeps none**. Since
    [O225](docs/src/appendix/optimizations.md#o225-a-1-mib-records-look-holds-its-shard-about-120-µs-in-one-step)
    **a record its read verified against its checksum is never validated on a walk** (`RecordBytes::verified`, made
    only by the map's shared reads of a format 2 archive; `Kept::verified`), so **every checksum must cover bytes the
    engine serialized or validated**: an archive pass holds a format 1 record to its type before it rewrites it
    (`decodes_as`), and an install validates what it is sent. A get and a cut still validate every read; a
    resident archive's records are shared keeping their load's validation (`SharedRecord`, `shared_record`) **only
    where a clone of its bytes is a handle to the same buffer** (`SharedBytes`). A record's span is learned once and
    kept for its cut, `walk_edge` gone. Every validation on a walk's path is counted on its shard's thread
    (`count_walk_validated`, `ScanFigures::validated`). Since
    [Resolved #377](docs/src/appendix/resolved/resident-row-held-once.md) **a row past a step's bytes is never copied
    by a fold**: a step takes it alone (`piece_ref`), and the fold (`walk_pieces`) hands a part or a base record of one
    live row past a step out where it lies (`lone_row`, `PieceSlot`), its draw kept as its piece's (`FoldRoom::kept_part`,
    `kept_record`). **A fold never borrows a part across records of the base** (`PartRows` is made each record from
    `HeldPart` and `PartState`) and **lets each part go, giving back what its step drew (`WalkPart::drawn`), once it is
    done with it**. **A record past its table's record bound is never folded**, so `fold_room_over` draws no room for
    it (`ArchivedWalk::record_bound`). **A split overlaid page holds no row it does not hand out**: a lone first step
    its window does not reach is set aside, and `clamp_parts` lets go of a part's rows past the cut, keeping its bounds,
    under which the archive's rows lie. Since
    [O191](docs/src/appendix/optimizations.md#o191-a-listing-of-inline-objects-reads-its-fields-records-a-few-at-a-time-scattered-by-merge-job)
    a scan page's walk's last wave reads its runs on into its page's later tablets' records lying right after them,
    and the page keeps them (`KeptRecords`, `WalkKept`, `ReadState::Kept`): **reading on never adds a read** (a run
    grows only through records within the run gap of its last, its span, and short of the wave's next run, from a
    look-on view of the page's next tablets that reads the map only through the scans' cache, `CachedOnly`, made and
    dropped off the loop and never kept in `PendingWalk`), **what it reads on is drawn apart and never waited for**
    (`PageDraws::try_cover`; refused, the runs are cut back before any is read), **a record read on is copied into a
    buffer of its own and one refused is dropped, never the walk's failure**, and **a walk takes a kept record only
    where its own view names that very place, only past its merge's fit check**. **Kept records are covered by
    permits of their own, never an answer's draws**: a walk is handed only its own tablet's, its permits drawn as the
    walk's and its bytes held (`start_reads`), and hands back what it left and read on split off its draws once
    (`KeptRecords::cover_from` in `walked_page`); **a page never holds what it kept while it waits for room** (a
    tablet's draw tries first, and a chunk's `given_up` lets the store go before its draw waits). Only a walk with a
    store, a pace and draws reads on: never a driver's, an ordered page's walk of named keys, a count of rows alone, a
    walk whose view ends before its tablet, or one `faults::hold_read_on` holds
  - `server/shard/scan.rs`, `server/tables/walk/rows.rs` - A client's scan page (M24): a task over the walk of one
    tablet, admitted once ([F141](docs/src/features/scan-pages-over-tablets.md)), its tablets read in ascending order
    until its rows, its answer bytes, its work or its deadline, **no executor reading a tablet it does not host**
    (`HostedElsewhere`), and **a page that covered a key answering with it**. A sorted partition that fits no page is
    handed out part way ([F142](docs/src/features/split-partitions.md)): **a position's sort key is the last row
    handed out, a hint is trusted only by its archive's stamp, and a hint marked `Position::SEARCHING` is where to
    look on from, never the record after the position**, a page reading no more than its work looking (Resolved
    #385). In rows ([F143](docs/src/features/scan-rows.md)) **every row read is a step's work, kept or not, and a row
    held to a filter offers the core up after it** (`Steps::offer`, Resolved #382), a chunk drawn before it is made.
    On the wire ([F144](docs/src/features/scan-pages-on-the-wire.md)) the refusals keep their order (a generated
    table, an uncommitted one, the `scan` grant, the fingerprint, the layout, the bounds), **a page is answered once**
    (its answer, one error frame, or its cancel's), every root of its body holds its draw, and at most
    `SCAN_PAGES_A_CONNECTION` (8) are in flight a connection. **Only a cancel and an ended connection
    `PageWatch::unask` a page**: one its waiter gave up is abandoned and still answered `Timeout` (Resolved #383).
    On a cluster ([F152](docs/src/features/cluster-scan-pages.md)) **every tablet's copy is judged by its group before an
    empty one is finished, a client's page reads a voter's copy alone** (`not_a_voter`: its map's spec and its applied
    membership; a driver's walk still reads a learner's), each group at or past its floor and at `Quorum` past a barrier
    (`page_copies`), and **what is waited for is waited for off the loop before the page takes a place**, every group at
    once and never twice (`wait_for_copies`, `Waited`), four pages waiting a place at most. Since
    [F156](docs/src/features/shard-aggregates.md) a page may be answered as an aggregate's partial
    (`tables/walk/aggregate.rs`): its walks read as a page in rows reads and **every live row it keeps is counted
    once and folded into each term where it lies**, a count alone of a scan that keeps every row taking each
    partition's live rows as the walk counted them; its answer has no body and **holds its connection's place until
    it is written** (Resolved #430). Since [O185](docs/src/appendix/optimizations.md#o185-a-count-from-an-archives-row-counts-without-reading-its-rows)
    such a count takes an unsorted table's archived partition's one row from its index entry (`EntryRows`,
    `ReadState::Counted`), never reading, drawing or pacing its record: **an entry's count is only ever the live rows a
    read would hand out**, which holds for an unsorted table only while a merge prunes a deleted partition rather
    than archiving its tombstone. Since [O231](docs/src/appendix/optimizations.md#o231-a-counts-walk-of-65536-small-archived-partitions-now-and-then-runs-slow)
    **a partition a count's walk counts, at its capture or from its entry, is no `WalkedPartition`**: its rows go into
    `WalkRows::counted` (`CountedPartitions`), which `AggregateBody::fold_counted` folds and the walk's bound of
    partitions counts (`handed()`); **a page answered in rows or partitions handed any is refused as internal**. And
    since Resolved #429 **a page reads a tablet on, a walk at a time, while each
    walk stops at its own bound and the page meets none of its own, its progress moved before each walk**, so a later
    walk's refusal ends the page at the last key it covered and never names a tablet it read part of
  - `pub use shoal_proto::shared` - so the whole of `server/` names the protocol unchanged.
    Depends on `shoal-proto`, and **never** on `shoal-client`
- **shoal-derive** - Procedural macros. Emits `::shoal::` paths only and depends on no shoal crate
- **shoal** - The facade. `default-features = false` drops `shoal-core` and leaves a client
- **shoal-client-check** - A schema that compiles against the client alone. Not a library: it
  exists to fail if a server path creeps back into the client half of `#[shoal::db]`
- **shoal-top** - The benchmark explorer ([F29](docs/src/features/benchmark-explorer.md)):
  `index.rs` holds the portable index types and depends on `serde` alone, and everything behind the
  `ui` feature draws them with `egui`/`egui_plot`. **`shoal-bench` enters it with
  `default-features = false`**, which is what keeps egui out of `cargo tree -p shoal-bench
  --no-default-features`. It must never depend on `shoal-bench`: that crate pulls `walkdir`, which
  does not build for `wasm32-unknown-unknown`, and the explorer's primary target is a browser
- **shoal-spike** - The Q1/Q13 spike ([F37](docs/src/features/node-identity-control-plane.md)): a
  binary, `publish = false`, that drives N openraft groups on one pinned glommio executor through
  a counting loopback network and prints what they cost; `fanout`
  ([F39](docs/src/features/membership.md)) prices the topology push and the status reports
  instead, and since X2 the pool map's frame beside it; `placement`
  ([X2](docs/src/object-storage/placement-simulation.md)) simulates S5's placement candidates in
  `src/placement/`, which is pure and names no engine type; `device`
  ([X6](docs/src/object-storage/device-store-ssd.md)) drives S6's device store in `src/device/`,
  where [X12](docs/src/object-storage/recovery-scrub-rates.md) adds real stripes, a rebuild and a
  deep scrub at four paces, and a chunk server (`stripes.rs`, `rebuild.rs`, `deep.rs`, `net.rs`),
  decoding with `rusty_erasure`, an edge the lockfile already held;
  `stream` ([X11](docs/src/object-storage/streamed-bodies.md)) drives frames between glommio
  executors and a tokio client in `src/stream/`, with the product's kTLS; `driver`
  ([X13](docs/src/object-storage/benchmark-shape.md)) measures the bench driver alone in
  `src/driver/` - seeded bytes made and checksummed, streamed to X11's server, a folder read -
  with the one dependency a spike here adds to the lockfile, crc-fast; `store`
  ([F85](docs/src/features/devices-and-pools.md)) retakes X6's figures from the product's store in
  `src/store.rs`, and `fanout` sizes the real pool map beside X2's model. Depends on `shoal` with
  the engine, and is the one place the control store is driven with three members in a group
- **shoal-spike-erasure** - The X4 spike ([erasure coding crates](docs/src/object-storage/erasure-coding-crates.md)):
  every erasure coding candidate S18 pinned behind one trait, checked against every loss pattern
  and timed on one pinned core. **Not a workspace member**: its manifest carries an empty
  `[workspace]`, so it has its own `Cargo.lock`, the erasure crates stay out of the workspace's
  ~~until M18 adds the chosen one~~ (the chosen one, `rusty_erasure`, entered it ahead of M18 with
  X9, ~~behind shoal-core's `x9` feature~~ through shoal-spike alone since F85), and `isa-l`'s C build (nasm, autotools, a `pkg-config` pinned at
  0.3.22 so libisal-sys's source fallback is reachable) never touches a workspace build. Deleted
  when M18 lands
- **shoal-spike-checksum** - The X5 spike ([checksums](docs/src/object-storage/checksums.md)):
  every checksum candidate S18 pinned behind one trait, held to published check values, compared
  across hosts, builds and ways of feeding it, and timed on one pinned core, with a CRC combine of
  its own written from zlib's method. **Not a workspace member**, for X4's reason: no candidate
  reaches the workspace's lockfile until M13 adds the chosen one. Deleted when M13 lands
- **shoal-spike-rows** - The X10 spike ([what a stripe row costs](docs/src/object-storage/stripe-row-costs.md)):
  ~~a schema of four persistent unsorted tables shaped like S3's generated rows (`ObjectMeta`,
  `StripeMeta`, a `StripeMeta` with a digest a chunk, and filler)~~ since M12 a schema of a bucket,
  `spike: Bucket<Spike>`, whose generated rows it drives, and filler, with a `generated` feature that
  opens the front door to them ([F79](docs/src/features/bucket-schema.md)); its node program `x10-node`, and
  `x10`, a driver that aims writes at one tablet group's tablets and at its leader, reads every
  member's `Replication` and `Stats` and every host's device and network counters around each cell,
  and carries every `shoaladm` command. A workspace member, since it adds no crate to the lockfile;
  thrown away like every spike's code
- **shoal-spike-small** - The X8 spike ([one small write, three ways](docs/src/object-storage/small-writes.md)):
  a schema of a row of bytes, X10's `StripeMeta` with a `pending` field and its `StripeHead`
  projection, and filler; its node program `x8-node`; `x8-holder`, S6's holder of a stripe chunk on
  one glommio executor (X6's ring journal and committer copied, a chunk file a slot, lanes under
  the product's mutual kTLS); and `x8`, a driver that writes one small write by a row, by S7's B
  and with its bytes in the commit, times each part, bounds the work a write leaves behind with a
  gate a holder, counts every member's WAL syncs and every holder's, and carries every `shoaladm`
  command. The holder's frames (`src/wire.rs`) are the spike's, not the product's. A workspace
  member, since it adds no crate to the lockfile; thrown away like every spike's code
- **shoal-spike-lane** - The X24 spike's holder and writer ([one 4 KiB write, three ways](docs/src/future-work/volumes/spikes.md#x24-one-4-kib-write-three-ways)),
  since 2026-12-30: `x24-holder`, one glommio executor a host that journals W17/W19 lane records (a
  64 B `WriteHead` of volume, stripe, blocks, label, epoch and allocation, `FUA` its one flag) with
  X8's ring journal and committer copied, the ring a log whose tail passes only records applied and
  synced; answers each write-through or write-back, syncs on a flush, applies in the background into
  W19 lane chunks (a header, entry blocks of a label and crc64 a block, 256 units of 4 KiB) where a
  record's label is higher, and serves reads (memory, chunk or zeros), stats and a sync-floor probe;
  and `src/lane.rs`, the tokio client x24-writer, X26 to X28 and X35 drive it with. Its lanes are under
  the product's mutual kTLS when certificates are given, plain TCP when not. Since 2026-12-31 a
  `Forward` (a `ForwardHead` of up to seven peers, then a write) is journalled here and sent on to
  each peer as a `Write` on lanes the holder opens and keeps (`src/holder/peers.rs`, its own leaf
  through `shoal::server::peer::tls::connect`), answered with every position's status and time
  (`ForwardOut`); and `x24-writer` (`src/writer.rs`): closed-loop tokio workers numbering writes
  under one writer number, each placed by its number alone, fanned out to every holder or forwarded
  through one, write-through or write-back with a flush every N, latencies by position in an
  hdrhistogram (`src/stats.rs`), each holder's counters and the host's link read around the run,
  and every block read back from every holder against the run replayed. Since 2026-12-31 X25
  ([a volume pool's geometry](docs/src/future-work/volumes/spikes.md#x25-a-volume-pools-geometry))
  runs it at three geometries (`wire::Geometry`, a holder's `--geometry`): `1m4k` (the above),
  `4m64k` (64 units of 64 KiB, a chunk's entries format 2, the 16 labels and the crc64 of a unit, 264 B,
  15 to an entry block; an apply reads each unit it lays into and does not lay whole, a read verifies
  whole units) and `4m4k` (1,024 units of 4 KiB, seven entry blocks). A chunk's header names its
  format, unit and units, and a holder refuses another's; `BLOCKS` (256) stays the most a run names
  and `MAX_STRIPE_BLOCKS` (1,024) the farthest. The writer fills a volume in order and times reads
  (`--place fill`, `--op read`), and `x25-list` (`src/list.rs`) times a chunks directory's listing,
  every chunk's header and entry blocks in one direct read. The frames
  (`src/wire.rs`) are the spike's, not the product's. A workspace member, since it adds no crate to
  the lockfile; thrown away like every spike's code
- **shoal-spike-scan** - The X16 spike ([the walk beside the foreground](docs/src/future-work/scans/walk-beside-the-foreground.md)):
  a schema of Cell, Big and Keyword, every table `dataset` so `shoaladm bench` drives them with its
  scan kind and `scan` event; its node program `x16-node`, its admin program `x16` (every `shoaladm`
  command) and `x16-data`, which writes Cell and Big from a seed and Keyword from the TMDB csv through
  the TMDB loader's own rows. A workspace member, since it adds no crate to the lockfile; thrown away
  once the scans spikes are done with it. Since [M24's exit](docs/src/future-work/scans/m24-exit.md) it has
  `Tagged`, a table with a filterable tag and a projection, appended to the schema, `m24-node`, a standalone
  node that writes its own figures to a file each second, and `m24-exit`, a driver of the reference cell's
  mixture and a typed `client.scan(..)` on one client (`src/exit.rs` its captures). Since M27's exit it has
  `SeriesLab` (`src/serieslab.rs`), the cell beside `Series`, a declared order of streams' sequences spread over four
  tablets a stream, served by `m27-node` and driven by `m27`, every `shoaladm` command
- **shoal-model** - The deterministic protocol model ([F36](docs/src/features/cluster-harness.md)):
  the contract P1–P6 as executable checks over a Raft-shaped tablet group, with saved schedules
  under `shoal-model/schedules/`. Since [X1](docs/src/object-storage/stripe-model.md) a second
  model beside it, `src/stripe/`: the object store's stripe protocol held to P7–P13 and P15–P17,
  its schedules under `schedules/stripe/`, kept as M11's acceptance tests; since the contract was
  agreed (2026-10-09) it runs X8's small write in its commit both ways at r3, with a setting for
  each rule that path depends on. A new field anywhere in a saved schedule (a knob, a weight, a row,
  a message) is `#[serde(default, skip_serializing_if = ...)]` at today's behaviour, and the
  generator draws nothing new for an old configuration, so every saved file and every block digest
  in X1's records stays the same - `stripe_search report` against `target/lab/x1/runs/` proves it.
  Since [X23](docs/src/future-work/volumes/model.md) (2026-12-30) a third, `src/volume/`: the volumes'
  writer lane, its volume rows and the stripe table's groups as atomic objects, slices that journal
  and apply by label, writers with their bars, marks and tracts, and the rebuild and move drivers,
  with a generator and a builder. Since x23-oracles (2026-12-31) its oracles judge a history against
  P27 to P34 and a progress bound (`oracle`, `progress`), from a ground truth (`truth`) rebuilt from
  the history alone: every slice records what it holds of a stripe in a `Holds` fact, written and
  durable, at the end of every step that changed it, and no oracle lays a record itself. The safe
  policy still breaks what ~~six~~ ~~five~~ ~~six~~ ~~five~~ ~~five~~ ~~five~~ four holes in the pages' rules and the model (two of them found 2026-12-31, one the fence below's cost to progress, and one takeovers that complete past it) and a triage, empty since, explain, each a found node of
  X23, held as known by `tests/volume_model.rs`, which fails on a break nobody filed or on one that
  no longer breaks. Since x23-marks-from-stale-views (2026-12-31) a missed mark names the positions
  it relies on (`GroupCommand::Mark`'s `relies`: a straggler's holders, or the positions a first
  touch listed whole) and commits only while each is current, a restart's mark relying on none; a
  fix that changes which marks commit moves the runs after its first change, so their breaks are
  attributed again. Since x23-older-boundaries (2026-12-31) a lane write carries every snapshot
  boundary its volume's row names, pending and complete (`Body::LaneWrite`'s and `Record`'s
  `boundaries`, a map written as pairs), so a slice whose first write past an older boundary comes
  after a newer snapshot still copies for it; it changed snapshot answers alone, and its trace found
  two more holes, a writer completing its own snapshot before touching the tracts it inherited
  dirty and a rebuild keeping its target's own snapshot copy. Since x23-rebuild-below-bar
  (2026-12-31) a rebuild's and a recovery's commit name the writer number each volume's copies
  carried (`GroupCommand::RebuildCommit`'s and `RecoverAll`'s `writers`, a map written as pairs),
  and the group refuses either while its bar for a volume is above it; a driver copies to every
  target, one that lacks nothing too, so every target's bar is raised to that number and no slice is
  brought current below its group's bar. Since x23-rebuild-races-excused-writes (2026-12-31) a
  rebuild begins by committing `GroupCommand::RebuildBegin` at the mark version and epoch it read,
  only while another position is current, which moves the epoch and sets the mark's `rebuilding`
  flag; its driver installs the begun epoch at every position's slice before it lists
  (`DriverPhase::Beginning`, then `InstallingBegin`), and the commit is refused unless the flag is
  still set at that epoch. A writer waits on a flagged position as on a current one
  (`PgState::awaited`), counting it toward no floor and never naming it a straggler, and a mark that
  lands on it gives the rebuild up; ~~a recovery begins nothing, since nothing is acknowledged while no
  position is current~~. `no_rebuild_commits_a_position_lacking_an_acknowledged_write` holds every seed
  to it. Since x23-view-keeps-lifted-marks (2026-12-31) a recovery begins alike, by committing
  `GroupCommand::RecoverBegin` at the epoch and the marks' versions it read, only while no position is
  current and every position it names is restart-marked, which moves the epoch and flags nothing; its
  driver installs the begun epoch at every position before it lists, and `RecoverAll` is refused at
  any other epoch. Without it a writer whose view kept one position's restart mark, while another
  volume's writer marked the rest behind its back, acknowledged on the others with the recovered
  position current and unanswered. `no_write_is_acknowledged_past_a_current_position` and
  `no_recovery_commits_a_position_lacking_an_acknowledged_write` hold every seed to it, and
  `a_recovery_fences_a_writer_that_kept_a_restart_mark` builds the hole by hand, as no seed shows it. Since x23-resent-clear (2026-12-31) a tract's clear is conditioned on the row's version as
  well as the writer number (`RowCommand::ClearTracts`'s `version`), so a resent clear that lands
  after a later mark of its tract is refused, and a writer acts on a row's answer about a tract only as
  its own request's: a clear's by its version, a mark's no older than the newest row it has seen and
  never on a tract it is clearing (`writer_receive`'s `settled`).
  `no_tract_reads_clean_under_its_writers_write_in_flight` holds every seed to it; it found the hole
  in 18 runs where the oracles had seen two. Since x23-snapshot-before-reconcile (2026-12-31) a writer completes its own snapshot, as an older writer's, only once every tract it inherited dirty is reconciled (`complete_snapshots`), since a takeover's boundary is above the old writer's unacknowledged writes, which may be held by some positions only until a first touch makes them agree; `a_takeover_completes_no_snapshot_before_reconciling` builds the hole by hand. The held snapshot can lie on a takeover's path to completion, so four seeds' takeovers complete past the progress bound (x23-takeovers-outlast-progress). Since x23-rebuild-keeps-stale-copies (2026-12-31) a copy, a rebuild's and a first touch's, carries every snapshot boundary the row or a source names (`Body::Copy`'s `boundaries`) and each snapshot as its sources hold it, their copy or else their live blocks at or below its boundary (`adopt`'s `Adopted`); a listing names the boundaries its slice knows (`Listing::boundaries`); the target learns them durably and lays each snapshot over its own copy by the one rule (`Chunk::copy_over`), and a first touch sends a copy only to a source that lacks it, a snapshot as it would answer it included (`Adopted::lacked_by`). `a_rebuild_lays_its_sources_snapshot_over_its_targets_copy` builds the hole by hand. Since x23-move-below-bar (2026-12-31) a move's begin installed at its arrival carries each volume's bar in the group as the begin left it (`Body::Install`'s `bars`, from `driver_decided`'s `MoveBegin` arm), and the arrival raises its own bar to each before it answers, since no first touch that finished before the move listed it and the move's copy carries the number its driver read at its start; `no_move_installs_an_arrival_below_its_groups_bar` holds every seed to it and `a_moves_arrival_refuses_the_writer_its_group_barred` builds the hole by hand. Its saved schedules (`schedules/volume/`) and search are still to come.
  Depends on `serde` and
  `serde_json` alone and names no shoal crate; keep it that way, since a schedule that needs the
  engine to replay is worth nothing
- **tmdb-dataset** - The TMDB dataset as a deployable database ([F54](docs/src/features/tmdb-dataset-deployment.md)),
  under `examples/tmdb_dataset/`: the library is the schema, `tmdb-dataset-node` is its
  `node::main`, and `tmdb-dataset-loader` is `load -i <inventory>` beside every shoaladm command
  and the UI as `tui`. Both binaries use the one `Tmdb` type, so they cannot disagree about the
  fingerprint. `shoaladm deploy` run in its directory finds `Tmdb` in the library and builds the
  same node itself
- **shoal-loadgen** - The schema generic benchmark ([F66](docs/src/features/dataset-benchmarks.md)):
  the dataset folder and its streaming readers, the preload and insert pool, the spec and its arm
  matrix, the seeded picker, per-second hdrhistogram windows, the driver, event window cutting,
  the capture and compare. Generic over `S: DatasetSupport`; the per-table pieces come from the
  table derives. **Links no engine** - `cargo tree -p shoal-loadgen | grep -c glommio` is 0. Since
  [F94](docs/src/features/bench-object-endpoints.md) its object driver runs over an
  `ObjectEndpoint`, a Shoal member's client or, behind `s3`, another store's S3 endpoint (SigV4,
  `UNSIGNED-PAYLOAD`, path style): **the time of an operation is the same span through either**, and
  `shoaladm bench s3` drives the others with the spec, arms and capture `bench run` uses
- **bench-dataset** - `examples/bench_dataset/`, a small catalog schema with a committed dataset
  (and a `dataset-bad/` refused by name) that the whole `shoaladm bench` path is tested against
- **shoaladm** - Deploying and operating a cluster over ssh ([F51](docs/src/features/cluster-deployment.md)),
  the inventory wizard ([F53](docs/src/features/inventory-wizard.md)), the cluster tab's model,
  and since [F63](docs/src/features/shoaladm.md) building a schema's programs from its project:
  `project` scans `src/main.rs` then `src/lib.rs` for `#[shoal::db]`, `build` generates a wrapper
  crate under the project's `target/shoal-build/` and runs cargo, `cpu` probes a host and names
  its `-C target-cpu`, `config` reads `~/.config/shoal/config.yaml` and installs programs under
  `~/.local/shoal/bin`. That file's `shoalctl` section is the UI's: shoaladm carries it unread, and
  `shoalctl/src/settings.rs` reads it, refusing an unknown key at start. **Never rewrite the file whole over a
  person's own**: `Config::set_default_inventory` edits its one line. The binary knows no schema: for a command that connects it builds the
  schema's admin program and `exec`s it. Since F66 `bench/` is `shoaladm bench`: the bench's own
  cluster (`owned.rs`, every root moved and checked disjoint), host changes undone on every way out
  (`hosts.rs`), events, `--profile` builds (a wrapper of their own, `build::Flavor`), and the run on
  a thread of its own drawn in the stats view. **Links no engine** - `cargo tree -p shoaladm | grep -c glommio`
  is 0 - and every dependency is one the lockfile already resolves. Since F86 nodes may share a
  machine (`deploy/machines.rs`): behind one ssh target each gets a unit `shoal-<cluster>-<node>`,
  a directory of its own and listeners on its own address, refused by name if their cpus, roots or
  devices overlap; a node alone keeps `shoal-<cluster>`. Since item 353's fix every unit runs its allocator at
  `MIMALLOC_PURGE_DELAY=100` (`ALLOCATOR_PURGE_DELAY_MS`): **never `-1`**, since a node's budget is judged on its
  resident memory every 250 ms, and a delay past that check would let a node evict again before its last eviction showed.
  Measured by O195 (2026-12-10, in process at a node memory of 4 GiB): with `-1` a node past its memory evicts at every
  check and sits past its floor, 1.70 times the partitions, since its resident set never falls. No other setting of
  mimalloc's bounds the purge's bursts of 1 to 2.5 ms either, v3 included (`shoal-spike-scan/results/o195/`).
  Since O194 (2026-12-09) every unit also runs `MIMALLOC_GENERIC_COLLECT=1000000` (`ALLOCATOR_GENERIC_COLLECT`),
  mimalloc's clamp: its periodic walk of a thread's whole heap, at the default 10,000 slow allocations, ran inside a
  shard's polls some thirty times a second for about 600 µs. **Never drop or lower it**: a loaded shard's polls carry
  the walks again. What a rarer walk defers is blocks other threads freed, and beside the cell a node held no more for
  it (`shoal-spike-scan/results/o194/`)
- **shoalctl** - The terminal UI, a library entered by `shoalctl::cli::main_blocking::<DbClient>()`
  and a binary that builds that program for the project's schema and runs it (F63). Depends on
  `shoaladm` for the cluster tab's model and for connecting to a deployed cluster; links no engine. **Every write it
  sends goes through `guard::enter`** (`shoalctl/src/guard.rs`), which refuses it in a read-only session and else holds
  it as a preview until a second `Enter`; a new kind of write is a `WriteKind`. **SHQL's writes
  are `ParsedWrite`, bound by `QuerySupport::bind_write` or `parse_write` and never by `parse`** (F188): a tab previews the
  statement it will send, and sends that one. **A binder answers a `BoundWrite`**, so the condition of a statement's `IF`
  is never left behind (F189), and an empty condition is none. **What a tab runs is started by
  `tasks::spawn` and its handle kept in `ScanView::task`**, since `ScanView::stop` aborts it to have the client cancel what
  it is owed; a write's handle is never kept, as a write is never cancelled. **Nothing it runs may print while the UI is
  up**: `shoalctl/src/log.rs` logs to a `CappedFile` under the state directory and never by `tracing-appender`'s rolling
  file, which prints when it cannot rotate, and the `Log` is dropped only once the terminal is restored (item 69)

### Key Abstractions

**Table Types:**
- `Bucket<Marker, Db, TableNames>` - Not a table: the two persistent unsorted tables a bucket's
  metadata lives in, generated by `#[shoal::db]` and held by its field ([F79](docs/src/features/bucket-schema.md)).
  No `Drop` impl, since the generated `shutdown` moves its tables out
- `PersistentSortedTable<T, Storage, TableNames>` - Partitioned + sorted with disk persistence
- `PersistentUnsortedTable<T, Storage, TableNames>` - Partitioned only with disk persistence
- `EphemeralSortedTable<T>` / `EphemeralUnsortedTable<T>` - In-memory only. **Aliases**, not
  implementations: the same two tables with `NoStorage` as the engine, so they cannot drift from
  the persistent pair ([F9](docs/src/features/ephemeral-tables.md)). A schema writes one generic
  and the macro fills the rest in. Nothing they hold is ever evicted, and nothing survives a
  restart.

**Macros:**
- `#[derive(ShoalSortedTable)]` - Generates query structs (Get, Insert, Update, Delete) and trait impl for sorted tables
- `#[derive(ShoalUnsortedTable)]` - Same for unsorted tables
- `#[shoal::db]` (`#[shoal::db(client)]` for the client half alone; there is no `shoal_db`) - Attribute macro that rewrites table field types (adds `<Self>` to storage and `TableNames`; for an ephemeral table there is no storage generic to add it to, so `Self` is pushed as one) and generates `TableNames` enum, `*Client` struct, `QueryKinds`/`ResponseKinds` enums. It classifies a field by looking for `Sorted`/`Unsorted`/`Persistent`/`Ephemeral`/`Bucket` in the first segment of the type name, so a table type named anything else is a compile error with a span. Since [F79](docs/src/features/bucket-schema.md) a field `posters: Bucket<Posters>` (a unit struct marker) is a bucket: it generates two persistent unsorted tables, `PostersObjectMeta` and `PostersStripeMeta`, whose rows' content is `shoal::shared::objects`, a `{Db}Buckets` enum and the marker's `BucketRows`. The fields are read once into a model (`shoal-derive/src/schema.rs`) every generator reads; a table is reached through its access path (`self.posters.objects`). **A client's query of a generated table is refused `GeneratedTable` at the front door whoever asks** (`refuse_generated`, before `authorize`), and no table grant reaches one

**Field Attributes:**
- `#[shoal_table(db = "DbName", dataset)]` - `dataset` lets the table be loaded from a dataset file
  and benchmarked by name (F66); the row must also derive `serde::Deserialize`
- `#[shoal(partition)]` - Partition key (required)
- `#[shoal(sort)]` - Sort key (sorted tables only): any `SortKey`, several fields making a tuple, whose archived
  form orders as it does (Resolved #42, #207); chrono's times through `shoal::time` (F131)
- `#[shoal(filter)]` - Filterable field
- `#[shoal(aggregate)]` - A field a scan's aggregate may sum, or take the least or greatest of: an integer of up to
  64 bits, a float, an option of one or an alias of either, named on the wire by its position, so it moves no
  fingerprint ([F156](docs/src/features/shard-aggregates.md))
- `#[shoal(update)]` - Updatable field
- `#[shoal_table(db = "DbName")]` - Links table to database schema

### Server Model

- One shard per CPU core (cpu 0 reserved for coordination; a cluster node also reserves the
  control core's whole physical core for its control thread unless `cluster.control_core_shared`)
- Since [F139](docs/src/features/io-workers-off-the-shards.md) `resources.io_worker_cpus` places every shard's io_uring
  workers, which run what its rings cannot complete inline (each WAL batch's `fdatasync`), and its glommio blocking thread:
  `own` (each on its shard's cpu, as before), `control`, `spare` or a list, resolved at the start (`server/io_workers.rs`) and
  registered by the glommio fork as each shard's main ring is created (`LocalExecutorPoolBuilder::io_worker_cpus`). **The set
  never holds a shard's cpu**, since Linux 7.0 leaves a worker on its executor's cpu when the set holds it; **the registration
  comes before an executor's first request**, since a worker started before it keeps its cpu; and **every cpu is judged online
  here**, since the kernel takes an offline one without a word
  **`own` is the default, and is never moved off without a node's syncs measured where they are sent from**: a sync
  goes through the hardware queue of the cpu that sends it, and on the lab (O147's A/B, 2026-11-10) five shards' syncs
  sent from two cpus went through two of a 970 EVO's per-cpu queues, and the cell lost a quarter of its inserts (O171)
- Since [F47](docs/src/features/local-rehome.md) a shard is two things: an *executor*, one per
  core, that owns the `Shard-N` files, and a *slot*, the shard a peer names. A cluster node's
  slots (`cluster.slots`, one per core by default) are claimed once into the marker's `shards`
  and never move - every group identity is hashed from them - and `shoal-hosting.json` says
  which executor hosts each slot and owns each tablet (`server/hosting.rs`); a standalone node
  hosts per tablet. Changing `resources.cores` is a rehome (`server/rehome/`) run before any
  shard starts under `shoal-rehome.json`, a manifest resumed at its step: fold, copy the moving
  archived records, move the moving groups' WAL entries and sidecars through `GroupStore`,
  reclaim, finalize. A peer never learns an executor number: `peer::listener::dispatch_target`
  is the one place a slot becomes one, and a group's address on this node is `spec.me(node)`,
  never the executor id. More cores than slots is refused; grow past them with a `Replace`.
- Since [F44](docs/src/features/repair.md) every archive record is `[size][gxhash64][payload]`
  behind a format 2 header, written by `write_record` and verified by `ArchiveMap::read_record`
  and nowhere else; a scrub is `Command::scrub`, a command whose tablet is `SCRUB_TABLET`,
  applied in committed order and never handed to a compactor; a quarantine is
  `MachineState::quarantined`, persisted under `wal/Shard-N/quarantine/`, decided locally and
  committed through the node's report; `Repair` is driven by the group's leader in
  `shard/repair.rs` with every phase committed before the step it names, and a durable copy is
  repaired by restarting its group from its held checkpoint with the received file pending
- A `cluster:` block makes the node a cluster member ([F37](docs/src/features/node-identity-control-plane.md)):
  `server/meta.rs` mints a `NodeId` and a `ClusterId` into a format 3 marker (**a standalone marker's `tables`
  records each persistent table's fingerprint, judged by `record_tables` right after the claim and by an export before
  its fold, before any table's file is opened; added to only, never forgotten**, item 503), `server/control/`
  runs an embedded `openraft 0.10.0-alpha.34` group on a glommio `AsyncRuntime` written there, and
  `ShoalPool::topology()` reports what it committed. Absent, none of that exists
- Since [F39](docs/src/features/membership.md) the group is the cluster's membership: a node with
  `seeds` joins through them as a learner, the leader promotes voters up to `control_voters`, a
  `TabletMap` built from the committed state is pushed whole to every shard (`server/map.rs`)
  and to every subscribed client, admin operations ride the client connection, writes are
  admitted against the write quorum, and the leader's phi-accrual detector (`control/detector.rs`)
  commits a silent member `Down`. Never hold a `RefCell` borrow across an `.await` on the control
  core, and never retry a proposal on a metrics change without a backoff - both starve the one
  executor RaftCore, the links and the loop share. The control store is no exception: a log
  rewrite that held its state across its file writes met a replication stream's read (item 245).
  **A control append waits for its answer at least `CONTROL_APPEND_FLOOR` (1 s)**, never openraft's
  heartbeat-long budget, which dropped every late answer and left a leader without a lease; votes keep
  openraft's (Resolved #358). Each member keeps an `ElectionRecord` (`control/elections.rs`, item
  432) its loop, network, listener and log share: its last 64 changes of standing, every append, vote
  and pre-vote answer timed on both ends against the budget its head carries, and each vote's durable
  save, read whole by `ShoalPool::control_metrics()`; a `NotLeader` names how its proposal's search
  ended (`NoLeaderEnd`), and a control RPC's timeout its kind and budget. Keep it on the control thread
  and out of every per-append path but a comparison. The control listener answers a `Join`, a
  `StatusReport` or a forwarded `Propose` off its loop, so the appends and votes behind one on its
  connection are never held. **A shard offers the control thread a request through `control::offer` (or
  `offer_proposal`), never a bare `try_send`** ([Resolved #489](docs/src/appendix/resolved/full-control-channel-read-as-sent.md)):
  its channel is a `kanal::bounded(64)`, and kanal answers a full one `Ok(false)` and drops the request, so only
  `Ok(true)` is taken. A refusal is `NotTaken::Busy` (asked again after a pause, the loops' 500 ms or
  `CONTROL_BUSY_RETRY`; an admin call answered `Shedding`) or `Gone`, and only a report the control thread took is
  a shard's `last_report`. `offer_tests::every_control_request_is_offered` scans the engine for the bare form.
  **Judge any other bounded kanal `try_send` by `Ok(true)` too**
- Since [F46](docs/src/features/capacity-rebalancing.md) a member has a `phase` beside its
  `health` - `Member`, `Leaving`, `Removing`, `Removed` - and `is_placeable` is the one
  placement check; a `Down` verdict under `auto_remove_after` opens a grace the leader counts
  in committed eighths (`GraceElapsed`) and expires into a removal plan; `Decommission`,
  `Remove`, `Maintenance` and `Rebalance` are operations recording plans (`control/plan.rs`)
  whose steps the pure planner (`control/planner.rs`) derives from the sets as served, the
  members' weights and the archived bytes and free bytes they report - kept in the leader's
  memory, never committed - and the leader issues as ordinary moves; a drained member is
  tombstoned before it leaves the control group and its identity is refused at every door.
  Every stream a node sends draws on one token bucket (`stream_bytes_per_sec`, one `StreamBudget`
  a node handed to every shard since Resolved #204; a bucket a shard before it), a shard
  installs `concurrent_streams` at once, and `disk_reserve` is checked by the planner and again
  by the receiver at the begin. Since [F82](docs/src/features/root-capacity.md) a node reports
  every storage root (`StatusReport::roots`: size, free bytes, device, uses) and both checks judge
  every root a move writes by one rule, `shoal::shared::capacity::RootCapacity::need`: every root
  keeps the reserve, and the primary or a throughput root keeps the move's bytes too. The append
  reserve reads the WAL's root alone
- Since [O63](docs/src/appendix/optimizations.md#o63-leadership-never-returns-to-a-groups-placement-primary) a shard
  hands a group it has led for `BALANCE_SETTLE` back to the voter its lead belongs with (`balance_leadership`: the
  placement primary, or F58's weighted choice), one a `BALANCE_INTERVAL`, only when every voter's matched index is
  within `BALANCE_LAG` of its log and the target answers `MayLead` yes. **A lead is handed only to a copy that has
  applied within `BALANCE_LAG` of what it was told committed** ([Resolved #494](docs/src/appendix/resolved/handback-waits-for-apply.md)):
  `MayLead` answers no while the copy still applies, under the append reserve or with slow links; an ask never sent
  or unanswered within `MAY_LEAD_TIMEOUT` is a no; a refused group is asked again after `MAY_LEAD_RETRY` (10 s), a
  handed one after `BALANCE_RETRY` (60 s). Never take an unanswered ask as a yes: a transfer cannot be taken back
- Since [F41](docs/src/features/read-consistency.md) a read is served at `One` or `Quorum`: a
  `Quorum` read obtains a `ReadIndex` barrier from its group's leader - its own handle when it
  leads, `ReplicateKind::ReadBarrier` over the lane when not - and waits for its own apply
  through it on a spawned task that posts `ServerMsg::ReadReady`; a committed write's answer
  carries a `SessionToken` a later read is served past. Every gather (`server/shard/gather.rs`)
  has a slot per share, an attempt per bundle and a deadline (`networking.query_deadline`), the
  sweeper runs on every node, and a read refusal is answered as a response, never through the
  metadata's carried failure, which cannot reach a sealed answer. The read options and token
  sections ride the wire only between peers that granted `CLIENT_CAP_READ_OPTIONS` at the hello.
  Since [F100](docs/src/features/lease-reads.md) a node with `cluster.replication.lease_reads` takes a
  barrier on a group it leads as openraft's `LeaseRead` while a quorum acknowledged it within half
  its lease, and a round otherwise; off by default. **Never call `ReadPolicy::LeaseRead` without
  `Lease::holds_for_reads` first**
- Since [F40](docs/src/features/replication.md) every tablet is replicated: a shard hosts one
  `openraft` group per table and replica set the map derives (`server/map.rs`, `GroupSpec`),
  its log is the shard's shared format 2 WAL (`server/wal/`, one fsync per batch across groups),
  a write is a `Command` proposed through the local replica and applied in committed order by
  `apply` on every replica (`server/shard/groups.rs`), and a cluster node writes no intent log.
  Never await a group's `apply` on the shard loop - `Raft::new` re-applies the checkpoint on the
  caller's task, so groups start on spawned tasks and the loop only receives; only the placement
  primary initializes a fresh group; and a sealed WAL segment is handed to a compactor only once
  every group applied past it and deleted only once every group purged past it. **A hand-off finds a
  segment's frames in steps (`shard/handoff.rs`, O200), but it judges and sends them at one moment.**
  Its finish judges the segment resolved again, drops a forgotten or departed group's frames and a
  moved checkpoint's frames at or below it, and begins again if a left-out group is hosted since.
  Its sends, `mark_handed` and `compacting.insert` are one synchronous call: a `SegmentCompacted`
  that reached the loop before its table was in `compacting` would pin the segment and every later
  checkpoint of the table. A sweep never walks a hand-off already begun. Since
  [F138](docs/src/features/wal-segments-written-ahead.md) a node may write its WALs `direct` or `shared`
  (`cluster.replication.wal_mode`, `wal/direct.rs`, `wal/flush.rs`): **a direct segment is zero filled and
  synced with its directory before its first batch and never reused, a recovered segment with frames is
  never written directly, a write is durable only through a flush begun after it completed, a failed
  shared flush poisons its device's group for good, and `shared` is refused off XFS and ext4**, where an
  overwrite is not in place. **A checkpoint write's
  capture and its sidecar's encoding are its task's, a group a step** (O159): a group's checkpoint and
  entries are read in one borrow, and the capture whole is what a group started from reads
  (`KeptCheckpoint`); taken whole on the loop they held a Zen1 shard 16 ms at every compacted segment. **The shard loop
  yields between messages, and a replication link's answers reach the network from the link's own
  task, never through the loop's queue** (item 284): a burst of client queries otherwise held a
  leader's cores, links and answers until its lease lapsed. A member's unanswered requests are its
  silence only while it sends nothing (`member_quiet_for`, by member). **A shard's loop never awaits a
  core**: its groups' cores are probed at most once a second on a task of its own, which posts the dead
  back (`ServerMsg::CoresProbed`, Resolved #352). **The loop's turn polls its rings once `storage.loop_poll_budget`
  (100 µs) has passed since its executor's last poll** (`glommio::yield_if_past`, Resolved #547): its queue is the
  default, at no goal, so `yield_if_needed` alone gives way at a 100 ms timer, and in a burst every task it spawned
  (a write's DMA write and fdatasync, a relay, a timer) waited that long a step. Never leave a busy loop's yield to the
  timer alone, and never take a budget of nothing
- Since [O192](docs/src/appendix/optimizations.md#o192-a-segments-merge-holds-its-shards-thread-for-milliseconds-a-poll)
  **every table's compactor runs in its shard's merge queue** (`MergePriority:{shard}`, medium's 500 shares,
  `steps::MERGE_GOAL` of 500 µs, the write queue's own, which cost a saturated shard none of its inserts where 100 µs
  cost 5.6%), **never in medium**, whose 100 ms goal makes no yield real: `yield_if_needed`
  gives the core up only on a latency-ring event (a socket's receive, another thread's wake, the preempt timer at the
  shortest goal active), and `yield_task_queue_now` never polls the reactor. **Every loop of a merge takes
  `steps::merge_step` between items**: frames (read in spans of `SEGMENT_SPAN`, since a buffered read's kernel copy
  runs in the poll that submits it), partitions looked up, judged, read, applied and written, fields records, the
  sort (`KeyOrder`, keys in runs of 2,048), the repoint, and the map's `lookup_many`, stage and run merges every 64.
  **A merge's repoint may step because every partition it writes stays resident until the job marks it evictable**;
  a pass's and an install's repoint in one poll (`repoint_whole`'s `stepped`). `faults::hold_merge_yields` runs a
  node as before O192 for an A/B in one binary, and `faults::time_merge_polls` times every compaction job's polls by
  phase (`shoal/tests/merge_holds.rs`)
- Since [F85](docs/src/features/devices-and-pools.md) a node claims the devices in
  `storage.devices` and serves their slices on object executors of its own, one a cpu in
  `resources.object_cpus`, taken off the shards one thread at a time and started in `ready` after
  the shards answer; **object work never runs on a table shard**. Each executor has three queues at
  a 100 µs goal and a budget carved from `node_memory` before the rows'. A device's identity is
  committed by `ObserveDevices` and its failure by `ReportDevices` (`seq` ordered), both behind wire
  8; the pool map rides `ControlState` and the shard-only half of `TabletMap`, and its generation
  never moves on health. Placement is weighted rendezvous on `rendezvous::LOG2_TABLE`, integers
  throughout; never take a weight as a float or a logarithm from libm. Under `apply_sync: shared` an
  apply is durable by a sync of the slice's `flush` file, correct only while a chunk is overwritten
  within written extents: ~~never fallocate,~~ never extend or leave an unwritten extent in a chunk
  or a pool file, and since F96 never name a fresh file before every byte of it is written and it is
  synced by itself. ~~No client's byte reaches a device until M15~~
- Since [F86](docs/src/features/replicated-pools.md) a replicated pool's objects past the inline
  threshold are stripes on devices across nodes: a pool is pinned by the control leader's `PinPool`
  at the generation it was first ready at and places there until M16; a stripe's commit is F68's
  conditional write on its row's sequence, its bundle id the write's, the stripe's and the try's,
  and a reused identity on a generated table is answered `IdentityReused` "applied" or "refused";
  a missed position is the write's label with its tag's top bit set; a write under the pool's
  `small_writes` rides its commit as the row's pending bytes. Bytes between nodes ride
  `Lane::Object` (wire 9, `CAP_OBJECT_LANE_V1`), whose hello names a slice and whose connection is
  handed to the object executor that owns it. A slice keeps a chunk's previous state until its next
  apply. **Nothing is decided by a time a row carries**
- Since [F88](docs/src/features/recovery-and-moves.md) a placement group's state is its tablet
  group's (`MachineState::placement`, `shoal-proto/src/shared/placement_state.rs`): an epoch, its
  generation and positions, a move in flight, and the missed record derived at apply from committed
  rows; persisted as of the checkpoint inside the retry table's sidecar and carried in a snapshot's
  tagged trailer (format 3), a copy that cannot know it stalling. Every stripe commit claims the
  epoch it was staged under and is refused `Placement` at any other, its frame excluded from
  compaction (`ShardWal::exclude`); placement commands ride `PLACEMENT_TABLET` and never reach a
  compactor. Each shard runs a rebuild task and a move task over the stripe groups it leads
  (`shard/objects/recover.rs`, `moves.rs`), every request they make a background one that ~~waits
  for its slice's foreground~~ goes unpaced while its slice is idle and, since
  [F179](docs/src/features/latency-levels-in-the-object-store.md), its device open to Bulk, and otherwise takes its
  **floor** (one piece a slice at a time, its device's last floor piece's time from F128's share, settled by what it
  took, an overrun owed), and draws on its device's `recovery_ceiling`, but a confirmation and a listing.
  Since F179 an object executor runs `ObjectCritical` (2,000 shares, 50 µs) above its foreground, apply and
  background queues; a request, a job and a remote send carry a level, which the store's handle carries
  (`ObjectStore::at`) and the object lane's head names in its first reserved byte, Standard as none; and **every
  object I/O is counted at its level on its device's pace**, in a slot an executor after the shards'
  (`ObjectPlan::pace_slots`), a pace made for object devices even with scans off. **A scrub takes the floor only once
  no rebuild or move piece is in flight or waiting on its slice** (`SliceState::recovery_idle`).
  **A move's slot moves no topology version and is read from the control thread, never from a
  shard's map** (item 243). **A rebuild is never staged and left, and no slice applies a whole
  chunk older than its own**; **a moving position counts as
  holding a label only where both its slices hold it**; a pool's groups move to its `target`, a
  failed device on a live node is retired, and a down node is held through its grace. **A slot
  bounds bytes, never safety** (item 250): a group whose old holders list nothing of it moves with
  no admission, ahead of the rest, and its copier takes a slot before its first byte arrives. A
  device serves nothing once it failed, was retired or was removed (`DeviceRecord::serves_nothing`,
  item 333): a removal never fails it. Wire 10
- Since [F89](docs/src/features/scrub-and-repair.md) a chunk that fails its own checksum, found by a
  read, an apply, a listing or a deep scrub's `Verify`, is **set aside** in its slice's `quarantine/`
  (`Slice::quarantine`), missing to every path from then on, counted against its device - ten in ten
  minutes fail it - and removed only once a whole chunk placed at its id verifies. A read's failure
  marks its position missed (`Meta::mark_missed`), and a rebuild marks a corrupt source in the commit
  that makes its target current and reports a stripe no copy verifies as lost. Each shard drives a
  light and a deep scrub over the stripe groups it leads (`shard/objects/scrub.rs`), one placement
  group at a time from a cursor in the group's `PlacementState::scrub`, moved by `ScrubBegin`,
  `ScrubStep` and `ScrubEnd`, which **move no epoch**; a step from anywhere but where the cursor was
  read is refused. A scrub's request (`ChunkRequest::Scrub`) waits for its slice's foreground **and
  recovery**, holds the slice's one scrub permit and draws on the device's ceiling. **A scrub never
  makes a position current: it marks, and F88's rebuild mends.** A rebuild and a scrub of one shard
  hold a stripe's row (`MetaClient::hold_row`) from their read to their commit. Wire 11
- Since [F91](docs/src/features/rotational-devices.md) a disk's slice is on an object executor no
  SSD's shares (the last; jobs and remote sends are dealt round the others), and **every slice's
  applies run on the apply queue, counted as `applying`, never as foreground**: a rebuild, a move and a
  scrub wait for every apply in flight. A rotational slice's applies wait for a batch
  (`store/applier.rs`) issued whole once its foreground is done or one bound (`apply_batch`, 100 ms)
  has passed; a range of its chunk is read in one span, and since [F105](docs/src/features/store-reads-in-place.md)
  every slice's is, each unit verified in the buffer the device put it in and a range the file gives
  whole answered from those buffers (`Span`, `!Send`, holding its read's draw); **a cache never holds
  a device's buffer**. Since [F110](docs/src/features/store-checks-in-place.md) a read whose answer
  crosses to a shard (the store's `serve`, never a lane's `answer`) reads its run in one read into a
  buffer of the heap's (`read_run`, the fork's `read_into_at` into an `OwnedDmaBuffer`) and hands it
  over as `ChunkBytes::Shared`, its draw inside: **a buffer handed to another thread is always the
  heap's**, and shared bytes are copied before they change. The store's checks read in place
  (`read_in_place`), and an apply writes a record's units from the journal's buffers. A whole stage beside a journal elsewhere joins
  its own device's flush before its record is synced. Devices sharing a journal are one `device`
  domain (`journal:<id>`). A pool that says `media: rotational` cuts `k` chunks of 4 MiB or more and
  survives two losses unless `accept_rebuild_exposure`. A lost journal's disk serves with a fresh one
  and its node asks a light scrub at once. Wire 13
- Since [F90](docs/src/features/erasure-coded-pools.md) an erasure coded pool stores a 4 MiB stripe
  as `k` contiguous data chunks and `m` parity chunks as long as the first; a data chunk past a short
  stripe's end is never stored and its position is current by definition. A chunk's header, a
  piece and a listed entry carry the stripe's length, which a rowless stripe is judged by. **A
  decode takes only bytes at the label the row names** (`erasure::take`): never a chunk of a write
  ahead or behind. Every erasure coded write is staged, never ridden in its commit; a parity holder
  stages the new values a change folds to (`StageParity`), never the change, and reads its own
  parity at the label it expects; a commit's `ChangedUnits` names only the touched positions. An
  erasure coded position's missed record is always whole and is rebuilt by decode from `k` that
  verify; a move copies the same position or decodes. A deep pass checks one placement group in
  `parity_every` against its data by 4 KiB summaries (`VerifySummary`), and counts a mismatch
  without mending it. Wire 12
- Since [F92](docs/src/features/reclamation-and-device-lifecycle.md) what nothing refers to is removed
  on the committed fact that frees it. Every chunk names its **owner**, the consumer's key for its
  entry (`path_key` for a bucket), in its header's bytes 112 to 120, its pieces, its listing and its
  row, and an entry keeps a retired object's `extent`. **A holder removes a retired object's chunks or
  a released group only under a seal** (`ChunkRequest::Seal`, `store/slice/reclaim.rs`) set before the
  driver's strong read of the fact; a sealed request waits, never refused, and a removal under a seal
  that lapsed or was replaced is refused `NotSealed`; **a slice refuses a write of what it removed
  for a seal's lapse after** (`refuse_removed`, `Removed`), so a late piece never brings it back, and
  a put removes what a stale placement made it write on a holder its group moved off **on every
  way out of its check, refused or committed** (Resolved #253). **Shard zero of every node sweeps its slices of stray groups** (`Reclaimer::sweep`): a
  group whose state neither places on a slice nor names it left, and is not moving, is removed under
  a seal set before the read that found it so; one the pool's target places there is never read, and
  a release takes its group's emptied directory, or every pass finds it again. Each shard's
  reclaimer (`shard/objects/reclaim.rs`) walks the object entries it leads every `reclaim_poll` and
  takes a retired object past `reclaim_grace` on its own clock - chunks, rows tombstoned then
  deleted, id - and a live object's oldest floor by X1's `Reclaim`; the move driver releases every
  slice a switch or an abort names in `PgState::left`; a light scrub asks a row-less chunk's owner
  and removes what its entry names nowhere.
  **Registration never brings a retired id back**: a try given up after writing answers `Abandoned`,
  which a client that minted its identity puts again under a new one. **`PgState::left` and
  `PgView::left` are always written**: the sidecar and a placement answer are postcard, which skips no
  field safely. A device is drained, removed and tombstoned, reweighted, and drained past
  `checksum_drain` failures; **a drained, retired or removed device never begins an era again**, its
  node refuses to serve it by name, and a removal is admitted on committed facts alone
  (`ReportDevices::empty`). A pinned pool is fitted again at every generation. Wire 14
- Since [F93](docs/src/features/operations-and-the-real-cluster.md) a schema has a **lineage**, its
  id after every field (`SCHEMA_LINEAGE`, and `FINGERPRINT_LINEAGE` with the client wire mixed in),
  which a hello, a join and a client are judged by, and each table a **fingerprint** of its own that
  stands wherever a schema id stood for one table. The cluster's schema is committed
  (`ControlState.schema`) and moves only by `ExtendSchema`, once every member's committed record
  holds it; a query of a table not committed is refused `UncommittedTable`, and a build below the
  committed schema stops. **Every `QueryKinds` payload is boxed** (`AsBox`, held by a const assert
  to `QueryShape`): an inline payload changes every bundle's stride with the next append. A restore
  judges each file by its table's fingerprint, never a schema id; a bucket is backed up as its
  objects, `<path>/<op>/<Bucket>/<group>.objects`, each at one state, and never as its rows, and
  **a restore judges every bucket's archives whole at the scan, each tablet in exactly one**, from
  the tablets each manifest names (item 315). **Every node writes an ended backup's record beside its
  files** (`<path>/<op>/backup.json`, `ControlPlane::record_backups`, from committed state alone, the
  same bytes on each), and **a restore reads it before any file and refuses a backup without one**,
  a failed group, a written file not gathered and a file it does not name (item 322); a group's table
  and tablets are kept at the request (`BackupRecord.placed`), since its identity cannot name them. A
  stripe whose holders are past its row (`Label::ahead_of`) and whose row a second `Quorum` read
  leaves unchanged is refused `Behind` by name and kept for `ResolveStripe`. **A group's checkpoint
  moves for every segment it is done with**, its table merged anything there or not (item 258). Wire 15
- Since [F198](docs/src/features/pool-write-policy.md) **a pool has a write policy and a binding a kind**:
  `PoolSpec::writes` (`PoolWrites`, `committed` unless set, or `attached`) and `Binding::kind` (`ConsumerKind`,
  a bucket, a volume set or a file tree), each left unwritten at its default so every policy before reads committed
  and every binding a bucket, byte for byte. `storage.volumes` and `storage.trees` bind beside `storage.buckets`.
  **A pool's writes never change**: `apply_extend_schema` refuses an extension that changes them, by name, and a
  standalone node records them in its marker (`StorageMeta::pool_writes`) and refuses a start that changes them.
  **A binding's kind decides its pool's writes**, a bucket committed and the other two attached (`PoolsConf::check`,
  ahead of the schema's check), and an attached pool is replicated and solid state. **Every kind's names are one
  namespace and its consumer ids one space**, minted in name order (`ObjectPolicy::bind`), so a bucket-only
  policy keeps the ids it always had; a minted name never changes kind (`StorageMeta::consumer_kinds`). `pool_of`
  answers buckets alone; no driver dispatches on `writes` yet (reef's `m32-dispatch`). No wire: an attached pool
  is refused by an older build's `deny_unknown_fields`
- Since [F96](docs/src/features/chunk-file-classes.md) a stripe chunk's file is the **class** of
  units it holds (`class_units`: the fewest, a power of two, capped at the chunk's), and nothing is
  written ahead: a whole chunk takes a file of its class a removed chunk gave back, or makes one as
  `free/<len>/<n>.tmp`, allocated, its units, zeros to its class and header written, and synced by
  itself, then renamed over its chunk or into the pool under its record. The pool keeps at most
  `free_files` a length. **A chunk is never extended in place**: a write that takes a chunk past
  its class (`Geometry::outgrows`) reads the units it does not carry and is staged whole, an erasure
  coded one rewritten whole (`plan_write`), and a holder refuses a stage of units past its file's
  real room `Invalid`, which a rebuild answers with a whole copy. A small write rides its commit
  only inside its class. **A holder sizes a file by class only once wire 16 is activated**
  (`CLASS_WIRE_VERSION`, `Lanes::classed`); no frame moved. Wire 16
- Since [Resolved #336](docs/src/appendix/resolved/restore-drives-fenced.md) a restore's group is driven by
  one drive at a time once wire 17 is activated (`RESTORE_FENCE_WIRE_VERSION`): every progress carries the
  term of the group's lead its drive drives under (`GroupRestore::term`, read again after the install's
  restart), `apply_restore_progress` refuses an older term or a retried try `Superseded`, **never moves a
  group's phase back**, and answers a drive behind the record `RestoreAhead` with it, which its loop drives
  again from. **A drive learns where its group stands from the answer to its commit, never from its map**;
  below 17 the term is set aside as a build before it drops it. No frame moved. Wire 17
- Since [F151](docs/src/features/scan-wire-version.md) a cluster answers a client's scan only once wire 18 is activated
  (`SCAN_WIRE_VERSION`): **a connection's grant of `CLIENT_CAP_SCANS` is judged once, at its accept, from its shard's
  map** (`StreamSettings::answers_scans`), and **no committed grant names `scan` below 18**, held out at the proposal,
  refused at every replica's apply (`change_grants`) and held out of a bootstrap's seed (`seeded_grants`, Resolved #404),
  which `shoaladm`'s bootstrap grants again once it activated 18. Every node with scans on paces a scan's answers to its
  link's share (F147), a cluster's too. No frame moved. Wire 18
- Since [F155](docs/src/features/listing-fields-apart.md) a cluster's merges, passes and installs write a bucket's fields
  records only once wire 19 is activated (`FIELDS_WIRE_VERSION`): a build before it ends its intent log at a `Fields`
  frame and cannot follow an index slot's fields bit, so a node rolled back before activation meets none. No frame moved.
  Wire 19
- Since [F156](docs/src/features/shard-aggregates.md) a cluster answers a page as an aggregate's partial only once wire 20
  is activated (`AGGREGATE_WIRE_VERSION`): **a connection's grant of `CLIENT_CAP_SCAN_AGGREGATES` is judged once, at its
  accept, beside scans** (`ScanAnswers`), a standalone node granting it always, and the read relay ends a connection
  that sends an aggregate's page it was not granted, since a build before it ends one for that body. Wire 20
- Since [F191](docs/src/features/grouped-aggregates.md) a cluster answers an aggregate's page by group only once wire 33 is
  activated (`GROUP_WIRE_VERSION`), a standalone node always: **such a page is told by its bound on its answer's bytes**
  (`ScanPage::is_grouped`), which no other aggregate's page may set, so a build before it refuses it by name and no
  capability bit is spent. Its rows fold into `Groups` where they lie, its answer's body is chunks of kind 6, and **a
  page ends only between walks, with every row it folded in its answer**, each walk sized by what its rows could add
  (`grouped_walk_bytes`) and **what its groups hold kept drawn until the answer is written** (`keep_draws`). **The
  sketch's hash and registers never change**, since a client folds every node's. Wire 33
- Since [F192](docs/src/features/running-operations.md) `Shoal::running` lists the scans every member reads pages of and the split
  reads still owed a share, and `Shoal::stop` ends one: `AdminKind::Running` and `Stop`, answered by the member asked, never
  committed, and sent to a cluster only once wire 34 is activated (`RUNNING_WIRE_VERSION`), since a member built before ends the
  connection on a kind it cannot decode. A node's scans are on its `RunningBoard` (`server/running.rs`, in `Comms`), entered and
  left a page at a time; its split reads are asked of each shard's gathers **on a task, never on the loop**
  (`shard/running.rs`). **A stop is answered `Stopped` (34) and never `Cancelled`**, which a client drops as its own cancel's
  acknowledgement; **the write relay writes the answers of a bundle someone else stopped** (`CancelBoard::was_stopped`, asked only of
  one already covered) and drops those of one its client cancelled; a write is never stopped. `viewer_of` alone says who sees
  what. Both of the board's tables are bounded, and a scan past the bound runs unlisted, never refused. Wire 34
- Since [F193](docs/src/features/hot-partitions.md) `Shoal::partitions` and `show_shql` name a table's largest partitions, or those its
  queries name most: `AdminKind::Partitions`, answered by the member asked and sent to a cluster only once wire 35 is activated
  (`PARTITIONS_WIRE_VERSION`). Every shard is asked by a `ServerMsg::Partitions` (`shard/partitions.rs`). **The largest** are a pass on a
  task: a tablet's resident sizes from the loop, laid over its chains' bytes from the archive map (`tables/sizes.rs`), at the
  scans' pace. **The busiest** are counted in `Shard::handle_query` alone, since a parked query runs again past it, in a sketch of
  4,096 (`server/partitions.rs`), **and only while somebody asks**: the list of counts is empty otherwise. The winners alone have a
  record read, for their key. `judge_table` says who may read a table whole, for a scan and this. Wire 35
- Since [F182](docs/src/features/standalone-stats.md) a standalone node answers `AdminKind::Stats` about itself, as the leader of a
  cluster of one (`shard/stats.rs`). Each shard is asked for its report by a `ServerMsg::Figures` **only when somebody reads**, and a
  task folds them with the one `NodeStatsTracker` in `Comms`, which starts again after 30 s unread. **A shard that does not answer
  refuses the read**, since a sum without it makes a table look smaller. `ShardReplication::tables` says what a shard with no groups
  holds, **and is empty on a cluster node**, whose copies it would count as led. Per-table write rates read zero there
- Since [F194](docs/src/features/group-by-several-fields.md) a group is by up to six fields, answered by a cluster only once wire 36 is
  activated (`GROUP_FIELDS_WIRE_VERSION`). **An ask of no field or one keeps version 1's bytes**, and one of several is version 2 in
  the same 80. Its key is `GroupKey::Several`, **the last variant, so one field's answer keeps its bytes**, and a row's borrowed key
  hashes as the kept one does. Wire 36
- Since [F195](docs/src/features/partition-totals.md) a `SELECT` of aggregates is a get with terms: `Aggregate`, the last variant of
  `SortedQuery` and `UnsortedQuery`, answered `ResponseAction::Total`, **both boxed so no archived enum grows**. **`fold_by` selects the rows
  `get_by` does**, so a change to one is a change to both. A total parked on several reads keeps a failure in its `PendingTotal` until none is
  waited for. An older node cannot decode the query and ends the connection, so it is **gated on both sides**: the client reads the
  activated wire first (`is_served`), and the coordinating shard refuses before it forwards. Wire 37
- Since [F196](docs/src/features/null-tests.md) a scan's `WHERE` tests any optional field for a value (`NullTests`, by position as a group's
  fields are). They follow the page's archived `ScanSpec` in a trailer that **must stay the spec's tail and end in sixteen bytes of
  `0xFF`**: an older build reads those as the projection's tag and refuses the page, where it would ignore anything in front. **A scan with
  a test is not plain**, or it would be counted from row counts, and **whatever judges a row asks `HeldSpec`**, never the filter alone. Wire 38
- Since [F158](docs/src/features/bucket-listing-on-the-shard.md) a cluster lists a bucket only once wire 21 is activated
  (`LISTING_WIRE_VERSION`), a standalone node always. A listing is a scan page of kind 2: **its target is the bucket's
  `BucketId`, never its generated table** (`judge_listing` maps it, a page of kind 1 naming the table still refused
  `GeneratedTable`), **it is admitted by `scan` on the bucket**, which `read` never grants, and its fingerprint is
  `listing_fingerprint` of its `ObjectMeta` table's. Its walks read fields alone, a resident row captured as its fields
  (`EncodeAsk::fields`), and **only `ListedObject::from_archived` makes an entry**, of a live one's fields and never its
  bytes, metadata or tags, in chunks of kind 4 riding the rows body (`RowsBody::place`). **`LISTING_LAYOUT_VERSION` moves
  with any change to a `ListedObject`'s archived bytes.** No capability bit: an older build refuses a page of kind 2 by
  name and keeps its connection. Wire 21
- Since [F166](docs/src/features/ordered-pages.md) a cluster answers an ordered page only once wire 22 is activated
  (`ORDERED_WIRE_VERSION`), a standalone node always: **a connection's grant of `CLIENT_CAP_ORDERED_SCANS` (bit 7, the
  hello's last) is judged once, at its accept, beside scans**, and the read relay ends a connection that sends kind 3
  ungranted, since a build before it ends one that names it. An ordered page reads **one tablet's range of its table's
  order index**, between encodings of that tablet, **never a tablet marked for its entries to be made again** (F165,
  refused `Unavailable`), its index's pages paced by ~~the archive map's device~~ **the device its maps lie on, never its
  archives'** (`ArchiveMap::maps_pace`, Resolved #443) after each step, **its waits summed across its walks and its
  index** and the page ended short past a second (Resolved #444), and its position the
  last encoding it covered. **`ORDERED_LAYOUT_VERSION` moves with any change to an `OrderedEntry`'s archived bytes.**
  Since [Resolved #461](docs/src/appendix/resolved/ordered-entries-handed-out-in-place.md) a chunk keeps its entries
  back to back in buffers it never gives up and archives its root from them (`tables/walk/ordered.rs`): **`EntryRef` and
  `ChunkRef` keep an `OrderedEntry`'s and a `GetRows`'s fields in their order**, so a field added to either is added to
  its shape, and `a_chunks_root_is_never_grown` holds the bytes to an owned chunk's. Since
  [Resolved #462](docs/src/appendix/resolved/ordered-range-copy-held-to-its-answer.md) **a range copies of each delta
  map at most as many live entries as it hands back and as many removals as it passes over**, a map stopped short
  bounding what it answers, and **a page's `RangeRead` and `OrderedChunks` are its shard thread's** (`OrderedScratch`),
  **given back with no run, page, pace or place of the page's in them**.
  Wire 22
- Since [O164](docs/src/appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones)
  a cluster's merges, passes and installs cut a sorted partition into more than 128 records, its pieces packed in its
  index slot, only once wire 23 is activated (`PACKED_PIECES_WIRE_VERSION`), a standalone node always: a build before
  it reads a packed slot's runs as an index past its page and panics. No frame moved. Wire 23
- Since [O166](docs/src/appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record)
  a snapshot file of format 4 carries a partition in pieces as its records, its base and each piece in sort order under
  its key, in a row, where a cut folded it into one and an install cut it again: **a cluster cuts format 4 only once wire
  24 is activated** (`SNAPSHOT_PIECES_WIRE_VERSION`, `SNAPSHOT_V4_FROM_WIRE`), since a build before it installs each
  later record of a key over the one before, and an export always writes it. **Every reader of a snapshot takes a
  partition through `SnapshotReader::next_partition`**, never assuming a record is a partition; **an install holds a
  partition's records to `IntentReadSupport::check_pieces` before it writes them as they came** (each holds a row, each
  begins past the last row of the one before; an unsorted partition is never more than one), and refuses a key the file
  names twice; and **a restore file is never written past its cluster's activated format**: below 24 a backup holding
  pieces is refused by name (`in_pieces_past`). A partition with fragments over it is still folded. No frame moved. Wire 24
- Since [Resolved #378](docs/src/appendix/resolved/update-row-bound.md) **an update is held to its node's row bound**
  (`Conf::row_bound`: a standalone node's body bound, a cluster node's frame), refused `RowTooLarge` when the row it
  leaves measures past the bound and more than before (`partitions::row_grows_past`). A standalone node judges it
  before it is logged; **a cluster proposes a bounded intent (`Bounded`, `BoundedConditional`) only once wire 25 is
  activated** (`ROW_BOUND_WIRE_VERSION`), and **every apply, fold and replay judges it against the bound it carries,
  never a node's own setting**, so a frame changed between apply and fold moves no verdict. **A bounded intent's payload
  is boxed (`AsBox`)**, so it adds nothing to the intent enum's inline size and every earlier intent keeps its bytes
  (`undeclared_queries_and_intents_archive_to_frozen_bytes`): **any variant appended to an intent enum is held so**. **A row's measure is
  `archived_len`, every write rounded up to 16 bytes, never rkyv's exact length**, which a hash map's iteration order
  can move between copies. **Every peer link refuses a peer naming another `max_frame_bytes`** (`judge_frame`,
  `PeerRefusal::FrameMismatch`), after the cluster and membership it names. No frame moved. Wire 25
- Since [F190](docs/src/features/conditions-on-any-field.md) a write's condition may be `WriteCondition::Holds`, a value
  in any field of its row (`{Row}Held`, `if_holds`): **a cluster proposes one only once wire 32 is activated**
  (`HELD_WIRE_VERSION`, `WriteCondition::wire`, which names what each kind needs). `is_held` and `is_held_archived`
  **compare by the field's own equality, the archived one deserializing the fields named**, so a resident copy and one on
  disk judge alike. **A variant appended to `WriteCondition` is boxed**, so no earlier query or intent moves a byte
  (`a_filterless_tables_conditions_archive_to_frozen_bytes`). SHQL binds an `IF` of filter fields alone to `Matches`,
  which wire 7 takes. Wire 32
- Since [F185](docs/src/features/conditions-on-a-nan.md) `if_holds` makes `WriteCondition::HoldsSame` of values with a `NaN` in
  them (`names_nan`), which any `NaN` in its place holds: **a cluster proposes one only once wire 39 is activated**
  (`NAN_HELD_WIRE_VERSION`). Judged by `is_held_same` and `is_held_same_archived`, through `HeldProbe`, which asks a field's
  `HeldField` and otherwise its `==`. **What a logged condition answers never changes**: `is_held` stays `==`, `HeldField`'s impls
  stay as they are, and a new judgement is a new variant behind a wire of its own. Wire 39
- Since [F186](docs/src/features/typed-grid-values.md) `TableRowFormat` hands out each field as text `read_typed` reads back as
  its value, or refuses (`parser/debug.rs`): its debug text where that reads back, else its literal (`Literal::of`) in the same
  notation. **Every table and projection field type is `serde::Serialize`.** **`is_plain` lists only types whose debug text always
  reads back**, since they are not checked. A read's `WHERE` takes lists and maps, parsed by the client alone
- Since [O203](docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot) a sorted
  partition's chain keeps the live rows of its base and pieces (`ChainEntry::rows`), logged as a boxed
  `MapIntent::Counted` and paged in a counted slot, 32 bytes, its page's format word 1: **a cluster counts a chain only
  once wire 27 is activated** (`ROW_COUNTS_WIRE_VERSION`, `ArchiveMap::counts_rows`), a standalone node always, since a
  build before it ends its map's log at a `Counted` frame and never reads a page's format word. **`rows` never counts a
  fragment**: a fragment keeps its base's count, and a count reads a chain with one. **Every writer of a chain carries
  its count or says it has none**: a whole merge, an install and a folding pass count what they write
  (`IntentReadSupport::live_rows`, `archived_rows`, `record_rows`), O167's piece merge takes the old count less and
  plus its rewritten pieces' rows (none where the old chain had none), and a fragment, a pass that moves records as
  they lie, `gather`'s singles (`ArchiveContents::rows`) and a rehome copy it; **`apply_change`'s old chain is what the
  index holds, rows and all**. A page holds counted slots only where one of its chains is counted, so an unsorted
  table's map never changes, and **a page naming a format past this build's is `MapCorruption`**. A count's archived
  chain its slot counts is never cut nor read (`entry_counted` before reads.rs's cut checks, `page_fit`'s
  `entry_counted`). No frame moved. Wire 27
- Since [O214](docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll) an
  archive map's run is written whole (`SHOALRUN`, one rkyv `WholeFooter`, the bytes every run had before) or paged
  (`SHOALRN2`: the directory and the filter as sections after the pages, written and read a 64 KiB block a step, each
  block's gxhash in a small `PagedFooter`). **A cluster writes paged runs only once wire 28 is activated**
  (`PAGED_FOOTER_WIRE_VERSION`, `ArchiveMap::pages_footers`), a standalone node always, a rehome and an ungated map
  never, since a build before it refuses a `SHOALRN2` trailer and with it the map. **A paged open holds each section to
  its place before anything is sized by it**: the directory right after its pages, the filter after the directory,
  the footer after the filter, every sum checked (Resolved #433's rule). **A commit builds its run from its writer and
  reads nothing back**, so a run stored wrong is found at its next open. **A stage installs its run first, then takes
  what it wrote out of the delta 64 entries a step**, each only while the delta still holds that change: a reader sees
  a change in the delta, the run or both, never in neither, and a lookup or scan takes the delta and the run set
  together before it awaits. `faults::hold_map_commit_steps` runs the commit as before. No frame moved. Wire 28
- Since [F172](docs/src/features/scrub-shortfall.md) a scrub step past wire 29 (`SCRUB_SHORTFALL_WIRE_VERSION`) is
  tag 9, carrying in one byte the holders its placement group was judged without (passed over or unlisted). A step that
  does not say keeps tag 6's bytes. **No driver proposes tag 9 before 29 is activated**, since a build before it refuses
  a placement command it cannot decode while every other copy applies it. Each cursor kind's `ScrubShortfall` (`short`,
  `counted`, `last`) moves only past a step's checks. A begin counts from nothing, and an end makes the count the last
  pass's, none unless every step said. **The cursor's serde never writes it**: the retry sidecar carries each group's
  pair past its payload (both encoders, inside the checksum, read by `decode_payload` through `take_from_bytes`), and
  a snapshot carries it in trailer section 2. Each is written only when a shortfall holds anything, so a cluster that
  never counted writes the bytes it always did. The figures `light_short`, `deep_short` and `*_uncounted` are gauges
  `take_cursors` takes, and `served()` is unchanged. No frame moved. Wire 29
- Since [F173](docs/src/features/latency-levels-on-the-wire.md) a request names its latency level in header flag bits 9
  and 10 (`Flags::LATENCY_LEVEL`: `00` its kind's default, `01` Critical, `10` Standard, `11` Bulk). A bundle always
  carries it. **A `ScanPage` or `ObjectOp` carries it only down a connection whose `HelloAck` set
  `READS_LATENCY_LEVELS`** (bit 9, meaningful on `Hello` and `HelloAck` alone), since a build before it refuses any flag
  on a page, and any but `STREAMED` on an operation, and ends the connection: a new flag on either head needs the same
  gate. A forward carries the bundle's level in `ForwardPreamble` byte 33, zero for none. Critical needs
  `Privileges::CRITICAL`, granted by name alone and never in `ALL`; `Privileges::admits` judges it beside the work's
  privilege in `authorize`, `judge_scan`, `judge_ordered`, `judge_listing` and `handle_object`, refused `Unauthorized`
  by name, never lowered. **No grant naming `critical` commits below wire 30** (`LEVELS_WIRE_VERSION`): not at the
  proposer, not at apply, and not in `seeded_grants` (`Privileges::held_below`). ~~Nothing honours a level yet (M40's
  later steps).~~ A shard's loop and its tasks honour it since F174. **Standard where it is above its kind's default (a
  whole scan, a listing or an aggregate) needs `Privileges::STANDARD` or `CRITICAL`** since Resolved #537:
  `Privileges::needed_for(kind, latency)` is the one rule, `admits(kind, latency)` takes the request's `RequestKind`, an
  ungranted page waits in the inbox as Bulk (`ServerMsg::placement`'s judge takes the level), and no grant naming
  `standard` commits below wire 31 (`STANDARD_GRANT_WIRE_VERSION`), at the proposer or at apply, whose generic check
  refuses whatever `Privileges::GATED` holds out. No frame moved. Wire 30
- Since [F174](docs/src/features/latency-levels-in-the-shard.md) a shard's loop drains its one kanal channel at each
  turn (`Shard::next_message`) into `LeveledInbox` (`shard/inbox.rs`): System, Critical, Standard and Bulk, the
  highest level's head taken first, a lower level's once its head has waited `FORCED_EVERY` since first passed over
  and `FORCED_DUTY` times its last forced hold, a clock a level. A message that came alone with nothing held is
  handled as it came and reads no clock. `ServerMsg::placement` says where each waits. **No client message is
  System**: `Subscribe` and `Admin` are Standard. **A connection's opening (`NewClient`) is never held**, handled as
  it is drained, or a forced lower turn could take its first bundle before it, judged by no grant. **A client's
  `ClientGone` is a fence** behind the lowest level the connection used: every message a client
  connection's read relay sends goes through its `RelayTx`, which keeps it; a peer lane's `ClientGone` waits behind
  Bulk. **A client's `Cancel` is no fence, and waits at System as a peer's does** (Resolved #511 and #512): every
  bundle, object operation and scan page it may cover is minted its attempt by `Shard::arrival` as the shard drains
  it from its channel, in arrival order, and the cancel takes its bound there too, so a retry sent after it at any
  level is never covered, and a page still queued when its cancel is handled is answered Cancelled. A cancel so
  handled before its bundle follows the bundle's forward: `flush_forwards` reads `CancelBoard::bound` as it queues a
  forward and sends the peer cancel right behind it (`send_peer_cancel`), as `forward_cancel` does for shares already owed. A landed read's
  `MarkEvictable { behind }` is a fence behind the lowest level it released (#546), the log's completions are System
  (#515), a partition read's answer waits at the highest level parked on it (`LoadedPartition::level`, a `LoadLevel`,
  moved up by `LeveledInbox::raise` while held; #513, #514), and every other internal message waits `Beside`
  Standard, counted at no level (#528). A client's message waits as Critical only for a principal
  that may name Critical (`NewClient::critical`, judged at the handshake by `CriticalGate::admits`: no principal, an
  admin, or `critical` on any table or bucket). A routed query's steps take `QueryMetadata::latency`, which the
  coordinator resolves (`or_default`), and a partition read's answer carries it back (~~`LoadedPartition::latency`~~ `LoadedPartition::level`, the highest level parked on the read).
  **`Comms::queued` counts what the inbox holds** (`Comms::held`), and the loop's idle and flush checks ask the inbox
  beside the channel. `CriticalPriority` (2,000 shares, 50 µs) runs a Critical request's tasks (`Shard::spawn_at`),
  and the scan queue a Bulk one's; the one `FsLoader` runs in Critical's queue and spawns each read by level through
  `level_queues`, which **`Shard::new` installs before any storage spawns its loader**. A connection whose hello set
  `CRITICAL_CONNECTION` (bit 10, on `Hello` and `HelloAck` alone, echoed before the proof) and whose principal may
  name Critical has both relays spawned into `CriticalPriority` for its life. The client sets
  `StreamConfig::critical_connections` (two) apart for its Critical bundles. No frame moved, no wire version
- Since [F176](docs/src/features/latency-levels-io-priority.md) every task queue in glommio's fork has an I/O priority
  (`io::IoPriority`, none until `ExecutorProxy::set_io_priority`), which a source takes as `Reactor::new_source`
  makes it and `fill_sqe` writes into its SQE's `ioprio` after the prep. `level_queues::install` sets
  `CriticalPriority` to best effort 0 and the scan queue to best effort 7; every other queue carries none (Q63: a level
  of best effort each, never real time, idle on no device). A scan's page (`shard/scan.rs`) and a scan's walk
  (`shard/walk.rs`, `WalkClass::Scan`) run under `level_queues::at_level` (glommio's `io::with_io_priority`), so
  they read at their page's level in the scan queue. **Only a read's and a write's SQE carry an `ioprio`**
  (`UringOpDescriptor::carries_io_priority`): on a socket's send, receive and accept the field holds flags, and older
  kernels refuse a nonzero one on an fsync, fallocate, open, close and statx. **A scoped priority never reaches a task
  spawned inside it**: `LocalExecutor::spawn` takes the scope out around a task's inline first poll. **A task that
  serves a level other than its queue's runs under `at_level`**, or its reads carry its queue's
- Since [F181](docs/src/features/latency-levels-latency-ring.md) a task queue in glommio's fork may be marked for
  latency reads (`ExecutorProxy::set_latency_reads`), which a source takes as `Reactor::new_source` makes it, in the
  borrow that takes its I/O priority (`current_source_io`), and `ring_for_source` sends a marked source's file read
  (`SourceType::Read`) to the latency ring whatever its device, so its completion ends the running poll at once.
  `level_queues::install` marks `CriticalPriority` and `ObjectCritical` alone. **Only Critical's queues are marked**:
  every completion on the latency ring preempts, and Critical is rare by its grant. **Only a file read moves**: a
  write, a sync or a socket's request there would preempt for work no Critical request waits on. **Every ring
  registers the same buffer arena**, or a fixed read on the latency ring fails. A Critical scan's page and walk run
  in the scan queue and keep their device's ring. `faults::keep_critical_reads_on_main_ring` is read once, at
  `install`, and only a measurement sets it
- Since [F97](docs/src/features/disk-reads-by-queue.md) a read from a pool of copies on disks
  (`PoolSpec::is_rotational`) asks the current holder with the fewest reads queued first
  (`ObjectStore::queue_of`: a local slice's foreground in flight and never fewer than the reads this
  node chose it for, `SliceState::chosen` since item 314, a remote slice's reads this node has
  outstanding, each counted by `read_from` under a guard from the choice), a local copy on a tie and
  remote ties in turn; a pool on SSDs reads its local copy first. **Count a read only through
  `read_from`'s guard**, never by a pair of calls a cancelled read could leave half done.
  Since [F101](docs/src/features/disk-read-margin.md) each remote holder's queue carries the node's
  `storage.object_timings.disk_read_margin` (`order_by_queue`), four by default; `null`, the local
  copy first
- Since [F102](docs/src/features/read-unit-cache.md) a node may keep `resources.object_cache` (~~none unless
  set~~ an eighth of `node_memory` unless set on a node that claims devices since
  [F107](docs/src/features/cache-default-share.md), settled at its start, carved out of `node_memory`
  beside `object_memory`) of the units its object reads verified:
  each object executor keeps a `UnitCache` (`server/objects/store/cache.rs`), shared out by the
  slices it owns and given to each as it opens. A reader's read takes a range from it only when
  every unit is held at a label it asked for, and fills it under the chunk's read lock. **A unit is
  put in only once a read verified it, at the label the read made**, **every change a slice makes
  to a chunk drops its units** (`Slice::uncache`, beside `drop_previous` and `keep_previous`), and
  **a background or scrub request neither takes from it nor fills it** (`serve_as`, which `gate`
  hands it in its class since item 299: only a whole chunk's pieces are unwrapped)
- Since [O229](docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop)
  an evicted loaded tree past `memory::FREE_PIECE_ROWS` is freed on its shard's own thread, a piece a poll on a task
  in the medium queue (`free_evicted`, `memory::free_in_pieces`, `Shard::begin_freeing`): **never free one from another
  thread**, whose frees would wait on the shard's collection of them, **its bytes leave the shard's counter at the
  eviction**, not at its last piece, and **a check past the node's memory while a tree is queued puts its eviction off
  once**, sharing O219's `owed_deferred`, so never two checks running.
- Since [item 504](docs/src/appendix/resolved/apply-reads-left-unlisted.md) **a read's landing that releases no query
  lists its partition there if it is evictable** (`list_if_evictable`, sorted and unsorted): an apply's read parks
  nothing on the table, so no replay's `MarkEvictable` follows it, and a write it then makes takes the partition off
  again. **A landing and the resumption of the apply batch that asked for it run in one handler**, with no eviction
  between, and **every write takes its partition off the list before it changes it**.
- Since [item 492](docs/src/appendix/resolved/replayed-deletes-left-resident.md) **a sorted partition a marking's
  sweep leaves with no row is dropped at that marking, never listed** (`drop_emptied`), unless a read, a decode or a
  parked query waits on it (`loading`, `decoding`, `stale`, `blocked`): a start's replayed deletes leave such copies,
  charged nothing, and a shard holding only them never passed its budget to evict them. A drop leaves the counter and
  the list together, as an eviction does.
- Since [item 338](docs/src/appendix/resolved/resident-floor-reserve.md) a node's **floor**, what it holds resident
  that eviction cannot free, is judged: the eviction list keeps the charge of what it names summed (`EvictionList`,
  `server/memory.rs`; **change it only through its methods**), every shard publishes that and its rows at each memory
  check (`NodeRows`), and a check past `node_memory` by more than the node's evictable rows hold is past the floor.
  **Judge it by what eviction could free, never by every row**: a row past its last archive is in no list, and judged
  as a row it had every check evict what the foreground read back. **Never evict at every check there**: the check is
  counted (`floor_checks`) and warned of, and each shard holds its evictable rows to a reserve,
  `memory_budget / ROW_RESERVE_SHARE`, a pass above it (`MemoryPressure::Floor`) leaving three fifths of it. A pass
  past `node_memory` by no more than the evictable rows hold runs as #149's did. A node whose resident set at ready,
  less its rows and with object work and scans carved out, reaches `node_memory` is refused by name
  (`Resources::check_floor`, before the object executors start)
- Since [O198](docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard) **a
  client's scan page that finds its shard's scan class full waits in the shard's place queue** (~~`Walks::place_queue`~~
  `LevelPlaces::place_queue`, each latency level's own since [F178](docs/src/features/latency-levels-places-and-budget.md),
  with its own places, share and drain,
  ~~four a place~~ since [O220](docs/src/appendix/optimizations.md#o220-a-page-shed-past-a-shards-place-queue-waits-out-its-clients-shed-wait) as many as it drains in the client's least shed wait,
  `SCAN_SHED_WAIT_LEAST`, the mean time between placements measured only while pages waited, four to 32 a place), its
  first draw given back, and a freed place goes to the page `FairShare::next` ranks first: the
  principal holding the fewest places, then its scan holding the fewest, the one waiting longest. **A place is never
  held free while a page waits in the queue**: a page takes a place only where one is free and nothing is queued, or
  as the queue's pick, which holds its place (`placing`, counted in the class) while a task draws its first draw again
  off the loop and posts it back (`ScanCall::placed`); `place_next` runs after every scan message, after every
  `handle_scanned` and before the loop waits again, so a place an admin walk frees is placed too. A page finding the
  queue full is judged at its door (`FairShare::door`), and gone pages are swept at the next ask or freed place.
  `FairShare::admit`'s give-way and #463's `asked_again` are gone with it.
- Since [F117](docs/src/features/scan-class.md) a table shard has a third queue, the scan queue (100 shares, 100 us),
  where a scan's walk page reads in 64 KiB steps (since
  [O224](docs/src/appendix/optimizations.md#o224-a-scans-poll-ends-only-at-its-queues-preempt-timer-which-a-gets-arrival-cannot-cut-short)
  `Steps::scan`, each ending its poll once the shard's last io poll is `scans.poll_budget` past, through the glommio
  fork's `yield_if_past`, since a get's readiness is a `PollAdd` on the main ring that only a poll reaps; **only the
  scan queue's steps take a budget**: a driver's planned page and a merge yield at their queue's timer alone, and an
  offer reads the clock once in `OFFERS_A_CLOCK`; since
  [O223](docs/src/appendix/optimizations.md#o223-a-client-pages-cut-and-its-look-and-a-chunks-rows-and-its-serialize-share-one-poll)
  a client page's cut of a partition inside its records takes `Steps::between`, a step that reads the clock every
  time, between the cut and its look), and its loop a second inbox (`shard/idle.rs`) whose steps run only
  while no message waits, or one at most every 10 ms and fifty of its holds. **A scan page's copy, boundary and
  installs are read at its capture from the second inbox, never carried from its admission**, and a driver's page
  is captured at its admission, as it always was (F116's class decides which), and since F129 planned there, its
  encode steps taken from the main inbox in order. Since
  [O174](docs/src/appendix/optimizations.md#o174-a-page-takes-one-round-trip-of-its-shards-loop-for-every-tablet-that-holds-anything)
  a scan page's capture step also captures up to `AHEAD_TABLETS` (16) of its page's next tablets ahead of their walks
  (`capture_ahead`), **none once the step has held its loop `AHEAD_TIME` (50 µs), none its table's counts call large
  (`tablet_counts`, over `AHEAD_RESIDENT` resident), none a test refuses, and none holding bytes of its own**, each
  kept in the shard's one deque (`Walks::ahead`) with its copy as its capture read it. **Its walk reads it, on its own
  message, only while `ahead_holds`**: the same first walk, kind, fields, count and floor, no more asked than its
  capture took (`PendingWalk::lower_to` never raises a bound), and the same group and installs at an applied index no
  lower; its reads are judged by `copy_changed` against its capture's copy. **A tablet taken ahead never outlives its
  page**: `handle_scanned` lets its page's go before anything else, a walk past one lets it go, and a stopping shard
  every one. A thread keeps `RESIDENT_SMALL_BUFFERS` small deques and `DELTA_POOL_BUFFERS` delta copies enough for a
  run, so a warmed step asks the allocator for nothing. Since [F124](docs/src/features/scan-page-planned.md) a scan's page is
  planned there (`WalkBounds::plan`), copying nothing, and **every planned partition is encoded in a step of the second inbox
  over a fresh lookup of its key, an overlay folded only over the map as it is after that step, never the plan's view**.
  Since [F125](docs/src/features/page-reads-in-runs.md) it reads its archives in waves ahead of its merge
  (`tables/walk/reads.rs`): **a wave is drawn whole before any read is issued and each read paced before it is, a record
  of a run is verified as a read of it alone is, and a run that cannot be read whole is read again a record at a time**.
  Since [F126](docs/src/features/encodes-in-steps.md) **no encode step takes more than 64 KiB of a partition and a row**,
  **nor more rows than its table's steps on the shard have shown 50 µs holds** (item 347, `EncodeCosts`),
  **nor more than its copy takes in 25 µs of its loop, and a partition is taken whole and uncopied only within 64 rows**
  (item 350, `ENCODE_COPY_TIME`, `ENCODE_ROWS_WHOLE`):
  a sorted partition's rows past the last piece's a step, an accessible one's bytes shared. Since
  [F137](docs/src/features/encode-steps-together.md) a partition's first step takes the small planned partitions after
  it too (`ENCODE_KEYS`, 64, one `encode_tablet` call a step): **those bounds are the step's sum, every partition after
  its first is taken whole or left, never cut, none starts past the copy's deadline**, a continued partition is asked
  alone, and **a step its rows allowance ended teaches however few rows it took** (`EncodeTook::held_by_rows`). And
  **every piece of an
  overlay folded over its archive as the map holds it after the last step, never before any piece's**; since
  [O172](docs/src/appendix/optimizations.md#o172-a-partition-handed-out-part-way-under-an-overlay-or-fragments-reads-more-than-its-page)
  a page cut inside an overlaid partition reads a window of its archive before the later steps, so **its chain is
  taken again after the last step and the window read again if it moved**, and **an overlay's parts are clamped at
  the page's cut before they are folded**; a fragment's span is kept on its map by where the fragment lies alone. Since
  [F127](docs/src/features/folds-in-steps.md) **a fold of a scan's page yields after every 64 KiB of rows**, a partition
  handed out in pieces (`WalkedPartition::more`: **a reader of a sorted walked partition reads every piece**), and **a
  page's copy is checked before what its reads found**, so a page read across an install quarantines nothing.
  Since [F119](docs/src/features/scan-pacing.md) a scan page's
  archived reads take their bytes from their device's pace (`server/scans.rs`, set on each table's `ArchiveMap`): its
  ceiling always and its trickle too while any shard has a foreground read in flight there. ~~Since O208 a device's ceiling
  is `scans.ceiling` where named, else by what the kernel says of its disk (`conf::scan_ceiling`: 256 MiB solid state,
  100 MiB rotational), read once as `Paces::of` makes its pace.~~ Since [F175](docs/src/features/latency-levels-at-a-device.md)
  a device's pace is **a gate by level**: every I/O on it is counted at its level on its shard's slot (`TablePace::io`, a
  `DeviceIo` guard: a get's read at its request's level; a WAL batch, an intent log's write and sync, a merge and an
  order index's commit at Standard). A solid state device's gate (`with_gate`, `levels.bulk.hold`, 5 ms) is open to Bulk
  once no Standard or Critical I/O was in flight within the hold, judged on Bulk's take and **never with a clock read on
  the foreground's path**; open, Bulk takes nothing, and shut, F128's share alone. **A Standard or Critical scan read is
  never held.** A rotational device keeps the ceiling and trickle (`levels.bulk.disk`). A root's `media` overrides the
  probe (`Paces::with_media`). **Every I/O a foreground waits on, on a table's device, holds a `DeviceIo` at its level.** **A foreground read is
  counted from before it asks its device until its last byte is read, on its own shard's cache line, and never while
  its outcome waits to be sent**. Since [F128](docs/src/features/device-time-pace.md) its device time too, from a share
  of the device's busy time a second at what the scans' own reads have shown a byte costs (**every scan read charged
  and taught the whole blocks it touches, each at least 4 KiB, an index page's read among them**, since Resolved #449:
  a lone small record taught its latency over its own bytes), at most sixteen scan reads in
  flight a device, and a page that has waited a second for its device ends short between waves. **Never cut a read to
  the pace**: a disk's cost a byte rises as its reads shrink, which would cut them to single records. **A chunk and its
  time are sized from one reading of the cost, again at every ask, and no take holds more than a bucket's burst**; **a
  page's waiter gives it up only after a whole deadline without progress**. Since item 346 **a wave's reads are paced a
  group at a time, as many as the device holds in flight within one take, and go out together**: a read paced alone goes
  out alone once the share binds, and the device's time a byte is then learned as one read's whole latency. Since item
  355 **a device serves its scans' waiting takes, and their reads waiting for a place, in the order they came**, the head
  alone asking and keeping its turn through its own waits, its place left on every way out (a bucket grants a take only
  whole, so a page asking a burst starved behind pages taking less), and **a page its waiter gave up takes and reads
  nothing more** (`PageWatch`): its waits end, its merge ends at its next step, and it is counted as given up.
  Since [F135](docs/src/features/scan-budget-floor.md) **a node's scan budget is never less than the largest row it
  admits** (`Conf::scan_floor`: its request body bound and 64 KiB), and **the scan budget serves its waiting draws in
  turn** (`Budget::in_turn`), by latency level, then by arrival since
  [F178](docs/src/features/latency-levels-places-and-budget.md) (`LeveledTurns`, a lower level's head passed over for
  10 ms served next): a draw that does not wait is refused while one ~~waits~~ at its level or above, or a forced one,
  waits, and only the head, the draw served next, waits past its own bound. **Never let a draw behind the head wait past its own bound**, or the head waits on room a draw queued
  behind it holds; **never await a draw on a shard's loop**, and **never make the object store's budget `in_turn`**
  until its draws are shown to need it
- Uses `glommio` LocalExecutor for thread-per-core async I/O
- `kanal` channels for lock-free inter-shard communication
- Consistent hash ring for partition routing

### Client Model

- `Shoal<S>` wraps TCP connection pool (min 10, max 50 connections)
- Three streaming modes: `send()`, `stream()`, `stream_unordered()`
- UUID-based query tracking for response routing
- Since [F74](docs/src/features/client-routing.md) a client routes by topology by default: a
  `RouteTable` built from every pushed frame (`shoal-proto/src/shared/routes.rs`) sends a write and
  a strong read to its group's preferred leader and a read at `One` to a holder, a bundle bound for
  several nodes goes as runs under its own id and indexes, and a pool to each node opens on first
  use. **A test, arm or tool that means to reach one node pins `Routing::Endpoints`** - the
  fixture's `pinned()`, shoal-bench's `Context::client()`, `contend` - or it stops exercising the
  forward path it is about. The placement rule lives once, in `shoal-proto/src/shared/placement.rs`
- Since [F80](docs/src/features/object-wire.md) `client.bucket::<M>()` is a bucket's handle: `put`,
  `get`, `read_at`, `stat`, `delete` and `open` (an `ObjectFile` that reads and seeks), each one
  object frame on a connection set apart for long streams, retried under the same identity, a
  read's CRC-64/NVME ~~checked as it arrives~~ checked over its whole range once it is in (`client/objects.rs`,
  `judge`; [Resolved #366](docs/src/appendix/resolved/wire-comments-and-answer-head.md)). ~~Every object is held in its
  path's `ObjectMeta` entry until M14 gives a pool a device; writing in place is M15's~~ Since
  [F86](docs/src/features/replicated-pools.md) it writes in place, appends and truncates, reads in
  ranges of at most `max_read` restarting if the object changes under it, and `ObjectFile` writes
  as `AsyncWrite`
- Since [F145](docs/src/features/scan-driver.md) `client.scan(MovieScan::new())` reads a table whole from a standalone
  node (`client/scans.rs`): a stream an executor learned from the pages' own `HostedElsewhere` refusals, **no row of a
  page handed on until its whole answer is in, held to the page that asked it, and every chunk validated**, **every ask
  under a fresh page id**, a checkpoint over exactly the pages handed out whole, and `split(n)`. **A short or empty page
  never ends a scan**, and **its patience counts what the scan waits, never what its caller takes between pages**
  (Resolved #384). SHQL's `SCAN` and shoalctl's paging share the driver ([F146](docs/src/features/shql-scan.md));
  `SELECT` never scans. Since [F153](docs/src/features/cluster-scan-driver.md) a client routing by topology scans a
  cluster by a state of its own (`client/scans/cluster.rs`, synchronous and tested apart): **every unfinished tablet is
  in exactly one place**, a lane, one page in flight or resting; **a page is judged against the floors held at its ask**
  and dropped whole below one; **a floor never lowers** and comes from answers and tokens alone, sent under the group an
  answer named or the route table guesses; **at `Quorum` one page in flight takes a group's barrier**; and **every
  stream takes from its own lane before any steals**. A client pinned to its endpoints is refused a cluster's scan
- Since [F156](docs/src/features/shard-aggregates.md) `client.aggregate(MovieScan::new(), Aggregates::new().sum(..))` asks
  a scan whose pages answer partials, `aggregate_shql`/`aggregate_text` SHQL's `SCAN COUNT(*), SUM(f) ... FROM`: **each
  partial is held to its page's terms and its table's field kinds before anything is folded** (`Partial::from_answer`),
  **and handed out once, where a scan of rows hands a page out**, so a checkpoint covers exactly what was folded and a
  caller that resumes keeps its total beside it; `Scan::total` folds every page left. Since
  [F191](docs/src/features/grouped-aggregates.md) `client.aggregate_groups(MovieScan::new(), Grouped::new().by(..))` and
  `groups_shql`/`groups_text` ask one by group: **`Groups::from_answer` holds a page's groups to its ask before anything is
  folded**, the client holds every group with no limit, and `aggregate_shql` and `groups_shql` refuse each other's statements
- Since [F167](docs/src/features/client-ordered-scan.md) `client.ordered(ReadingScan::under(placement).from(..).to(..))`
  reads one placement value of a declared table in its declared order (`client/scans/ordered.rs`), its entries or, by
  `ordered_rows`, its whole rows: **a scan of each tablet the value spreads over, one tablet a scan, through the scan
  driver**, so routing, floors, barriers and refusals are a scan's; **no entry is handed out while a tablet not finished
  has none in hand**, and one at or before the last handed out ends the scan; its checkpoint's cursors are **each its
  own tablet's bytes and the last encoding's rest**
- Since [F75](docs/src/features/client-cancel.md) a result stream that ends before its answers
  are all in - dropped, timed out, or failed - cancels what it is still owed on every connection
  that owes it (`client/cancel.rs`, `cancel_owed`). A pooled connection's write half is shared
  (`ConnShared`) so a cancel can reach it after the send returned it to the pool. **Every frame a
  client writes on a pooled connection goes through `ConnShared::write`**, which writes queued
  cancels first; that ordering is what keeps a retry behind its cancel. **A slot is taken out of the client's map only by
  `forget_slot`**, which lets go of the write halves it holds: the map frees what it removed late, and for a dropped client never,
  so a bare `remove` leaves its connection open for good (Resolved #565)

### Wire Protocol

Every frame begins with an eight byte header - version, message type, two flag bytes and a
32-bit length that counts every byte after it - and a connection opens with a handshake that
carries the schema fingerprint ([F10](docs/src/features/framing-and-protocol-evolution.md),
`docs/src/architecture/wire-protocol.md`).

- Client→Server: `[8-byte header][26-byte trace context, if flagged][rkyv-serialized Queries]`, at
  `CLIENT_WIRE_VERSION` 6 since [Resolved #453](docs/src/appendix/resolved/key-named-for-every-table.md), every query
  naming its key beside its identity. **A forward carries a client's bundle whole, so it crosses only between nodes
  whose data lane grants `CAP_NAMED_BUNDLES_V1`** (optional peer bit 9): a share for a peer up without it is failed by
  name, one that comes up such a lane is refused, and a link that is down queues as before.
- Server→Client: `[8-byte header][16-byte query id][48-byte session token, if flagged][16-byte leader hint, if flagged][rkyv-serialized ResponseKinds]`
- Since [F73](docs/src/features/bodies-across-frames.md) a body longer than a frame is a stream,
  between peers that agreed to `CLIENT_CAP_STREAMS` at the hello: an opener (`Queries` or
  `Response` with `Flags::STREAMED`, declaring the length), then `Data` frames
  `[8-byte header][16-byte id][8-byte offset][bytes]` with `Flags::LAST` on the final one. Every
  frame is judged by `stream::Inbound` in `shoal-proto`, and one that breaks its stream ends the
  connection. A bundle that fits the server's frame is framed exactly as before, the server
  routes a streamed bundle only once `BodyAssembly` holds all of it, and `shard/outbox.rs` writes
  whole frames between a long answer's data frames. The client keeps
  `StreamConfig::dedicated_connections` apart for long streams; never send one on the shared pool
- Since [F80](docs/src/features/object-wire.md) an object operation is `ObjectOp` (type 28), a
  fixed little-endian head of 56 bytes then the path and a put's attributes, answered by one
  `ObjectAnswer` (type 29), an 80 byte head and a tail; a put's bytes and a read's range are F73's
  `Data` frames under the operation's id. Sent only on a connection granted `CLIENT_CAP_OBJECTS`
  (bit 4), which a server grants only beside streams. **Neither head is an archive**, a frame that
  cannot be right ends its connection, and a request a bucket does not serve is answered by name.
  On a server an operation is a task on the coordinating shard that sends ordinary queries of the
  bucket's `ObjectMeta` row through the shard's ~~object lane~~ metadata client (`MetaClient`,
  `server/shard/objects/`, `ServerMsg::Internal`, `Front::Internal`); **every internal bundle has a
  fresh v7 id and no meter**, and **an object reply is never passed through `answered`**. Since
  [F86](docs/src/features/replicated-pools.md) the object lane is the peer lane of chunk bytes:
  `ChunkRequest` (type 30) and `ChunkResponse` (31), fixed little-endian heads, never archives.
  Since [F106](docs/src/features/lane-copies.md) a holder writes a read's answer as its head
  (`ChunkReply::bytes_head`) and the buffers its store read it into, one vectored frame, and the
  asker keeps the bytes in the body its link read (`decode_owned`, `ChunkBytes`); **a served answer
  holds its buffers, their draw and its request's room until it is written**, and the glommio fork's
  streams write a vector as one `sendmsg` of at most 1,024 buffers, never with `MSG_ZEROCOPY`. A
  piece's and a unit's bytes are `bytes::Bytes`, shared by every holder's request, sent as parts
  (`encode_parts`) and sliced from the serving lane's body (`decode_shared`): **a request's carried
  bytes are never changed once shared**. A small frame is one segment since, and the kernel probes
  a lone segment's loss only after its minimum RTO, so **the replication and control lanes set
  `TCP_RTO_MIN_US`** (`cluster.transport.rto_min`, 5 ms; `peer::lane_takes_rto_min`): at the kernel's
  200 ms a table's strong reads across hosts had a 110 ms tail beside a full link. **A client's
  connection holds `networking.rto_min` until its first object operation** (`ClientRto`), and **a
  lane of bytes keeps the kernel's**: a connection idle past its timeout restarts its window, which
  at 5 ms on every connection made gets at one in flight 0.61 times as fast
  ([Resolved #304](docs/src/appendix/resolved/lone-frame-loss-probe.md)). Since
  [F112](docs/src/features/object-congestion.md) **an object lane, and a client's connection from its
  first object operation, may run under a named congestion control at both ends**
  (`cluster.transport.object_congestion`, `networking.object_congestion`,
  `ShoalBuilder::object_congestion`; ~~`bbr` unless named~~ the host's unless named since
  [F113](docs/src/features/slow-start-after-idle.md)): a host that refuses it keeps the host's, said
  once, and **its name is judged a word before a unit, run as root, writes it**
  (`sockets::is_congestion_name`). **Never default it to BBR without its retransmissions read**:
  where gets met at one link it resent 15 to 29 times the segments cubic did. Since F113 shoaladm
  keeps every window through an idle with each node's host's `net.ipv4.tcp_slow_start_after_idle =
  0`, in `/etc/sysctl.d/60-<unit>.conf`; **a unit's file carries the host's own value from before any
  Shoal unit set it, and `destroy` puts it back only once no Shoal unit's file remains**
- Since [F144](docs/src/features/scan-pages-on-the-wire.md) a scan's page is `ScanPage` (type 32), answered by one
  `ScanAnswer` (33) under the page's id and its body in F73's `Data` frames of at most `SCAN_DATA_FRAME_BYTES`
  (256 KiB), sent only on a connection granted `CLIENT_CAP_SCANS` (bit 5), which **a node grants only where it answers
  scans, a standalone node before M25, and only beside streams and cancels**. A page's frame is held to
  `MAX_SCAN_PAGE_FRAME` before anything is allocated for it, a frame that cannot be right ends its connection, and a
  page the node will not serve is answered by name. A `Cancel` of a page's id stops it at its next step.
  Since [F147](docs/src/features/scan-link-pace.md) a node reads its interfaces' speeds at its start and every connection
  writing a scan's answer is paced by the kernel (`SO_MAX_PACING_RATE`) to its part of `levels.bulk.link_share` (25%, `scans.link_share` before F175) of the
  link it leaves by, the link's rate shared out among the connections streaming one there, at most a data frame unsent
  (`server/link_pace.rs`, `ConnPace` in `write_replies`): **only a connection's own write relay sets its socket's pace**,
  since a descriptor is reused once closed, **a connection counts on its link through a guard**, a whole frame asks the
  pace nothing, and loopback is never paced, **nor a connection whose peer is one of the host's own addresses**, which
  rides loopback whichever of them it reached (Resolved #423). A client's scans ride ~~`scan_pool`~~ `scan_pools`, apart from the connections its objects use. Since [F177](docs/src/features/latency-levels-at-a-link.md) **only a Bulk scan's answer paces a connection** (`ReplyKind::is_bulk_scan`, the reply carrying its page's level from `ScanPage::latency_level`), its packets at `TC_PRIO_BULK` (`SO_PRIORITY` 2) while paced, read first and put back by the same relay when it is let go; a Standard or Critical scan's frame is another stream's, never paced, while every scan's stream is still what the write watch reads (items 380, 397). A link's speed is its interface's capped by `networking.link_speed` (`capped`; once `scans.link_speed`, refused by name), so a named speed never raises one, and a client keeps a Bulk page's scan connections apart from the others' (`ScanPools::for_level`), since a pace is a socket's
- Since [F156](docs/src/features/shard-aggregates.md) a page's body byte may be 2, an aggregate's: its terms (4 bytes each,
  counted at the head's 66..68) between the positions and the spec, and an answer with **no body, never `STREAMED`**, its
  count `rows_out` and each term's value (32 bytes, counted at 76..78) between the map and the position, sent only on a
  connection granted `CLIENT_CAP_SCAN_AGGREGATES` (bit 6). **A term names a field by its position, and every count is
  capped at sixteen before anything is sized by it**
- Since [F75](docs/src/features/client-cancel.md) `Cancel` (type 12) is `[8-byte header][16-byte
  bundle id]`, sent only on a connection granted `CLIENT_CAP_CANCEL` and answered with exactly one
  `Error` frame of code `Cancelled` (33). It covers the arrivals of the bundle on its connection
  before it, bounded by the coordinating shard's attempt counter: the read relay hands it to that
  shard's own queue behind the bundles it read. Every shard reads the node's `CancelBoard`
  (`server/cancel.rs`) before it runs a query and answers a covered one `Cancelled` - **refused,
  never dropped** - and only a read: **a cancel never stops a write**, whose answer alone is
  dropped. `Outbox::cancel` takes back what the relay owes, and every answer carries the
  coordinator's attempt, the flushed path's too.
  **Keep `CancelBoard::covers` one atomic load while the board is empty**; it is on every query's
  path. A `PeerCancel` follows forwards only down a data lane that negotiated `CAP_CANCEL_V1`
  Since [F114](docs/src/features/early-cancel-cut.md) the read relay leaves a cancel for the write
  relay as it reads it (`ReplyBacklog::note_cancel`), which cuts a stream of the bundle already begun
  before its next frame; **no stream of a cancelled bundle opens between its cut and its
  acknowledgement** (`Outbox::hold`), since a client ends its connection on a second opener under an
  id it is still assembling, and the write relay yields between stream frames so the read relay runs

## Configuration (shoal.yml)

```yaml
resources:
  cores: 12                    # Number of cores for shards
  exclude_cores: [12, 13, 14, 15]  # Physical cores to exclude, both SMT threads of each
  memory: "4Gi"                # Memory limit; exceeding it evicts 40% of current usage
  object_cpus: [1]             # F85: one object executor a cpu, needed by any device
  object_memory: 256MiB        # F85: the object budget, carved out of memory before the rows'
  object_cache: 2GiB           # F102: the units reads verified, answered again without a device; F107: an eighth of memory unless set, 0 for none
  scan_memory: 64MiB           # F118: a scan page's buffers, drawn before allocated; 8 MiB a shard unless set (F125), none with scans off; never under the largest row admitted and 64 KiB (F135)
storage:
  default:
    filesystem:
      latency_sensitive:
        path: "/opt/shoal"
      throughput_sensitive:
        path: "/opt/shoal"
  devices:                     # F85: a pool's disks, each a mounted directory, never created
    - {path: /mnt/nvme1/shoal, class: ssd}    # slices, weight, reserve, apply_sync, journal_size, free_files
    - {path: /mnt/hdd0/shoal, class: hdd, journal: /mnt/nvme1/shoal-journal}   # F91: a disk's journal on an SSD
  pools:                       # F80: a bucket's storage, committed at bootstrap
    fast: {class: ssd, redundancy: {replicas: 3}, inline: 16KiB}   # F85: placement_groups; F86: small_writes
    bulk: {class: hdd, media: rotational, redundancy: {replicas: 3}}   # F91: 4 MiB chunks, two losses survived
  buckets:
    Posters: {pool: fast}      # every declared bucket bound, or the start is refused
tracing:
  level: Info                  # Trace/Debug/Info/Warn/Error/Off
scans:                         # F116: a scan's walk pages, admitted apart from the drivers'
  enabled: true
  pages_in_flight: 2           # at each latency level (F178); four to 32 a place more wait in its level's queue (O198, O220)
levels:                        # F175: what Bulk takes of a device and a link; the old scans.* pace keys are refused by name
  bulk:
    hold: 5ms                  # a solid state device stays shut to Bulk this long after Standard or Critical I/O
    device_time: 75ms          # F128: Bulk's floor while shut, a rotational device's share always; the object store's floor too (F179)
    depth: 16                  # F128: Bulk reads in flight on a device at once (O146); never under 4 (O155)
    link_share: 25%            # F147: of each link's speed, Bulk's answers alone (F177); null for none
    disk:                      # F119: a rotational device's pace, whatever else uses it
      ceiling: 100MiB
      trickle: 2MiB
```

## Usage Pattern

```rust
// 1. Define table with derive macros
#[derive(ShoalUnsortedTable)]
#[shoal_table(db = "MyDb")]
pub struct MyTable {
    #[shoal(partition)]
    pub id: u64,
    #[shoal(filter)]
    pub name: String,
}

// 2. Define database schema
#[shoal::db]
pub struct MyDb {
    pub my_table: PersistentUnsortedTable<MyTable, FileSystem>,
}

// 3. Start server
let conf = Conf::from_file("shoal.yml")?;
let pool = ShoalPool::<MyDb>::start(conf)?;

// 4. Create client and send queries
let client = Shoal::<MyDbClient>::new("127.0.0.1:12000").await?;
let mut results = client.send(queries).await?;
```

## Key Dependencies

- `rkyv` - Zero-copy serialization (all data types must derive rkyv traits). **0.8.18 at least**: before it,
  its check never held an archived B-tree's or hash table's stored count to what it holds, and both iterators
  trust that count (Resolved #368, #470). Never lower the floor; `shoal-proto`'s `traits::tests` fail on 0.8.12
- `glommio` - Thread-per-core async runtime with DMA filesystem support
- `gxhash` - Fast hashing for partition keys
- `kanal` - Lock-free channels
- `bb8` - Connection pooling
- `openraft`, `base2histogram` and `libmimalloc-sys` - forks beside the repository (`../openraft`, `../base2histogram`,
  `../libmimalloc-sys`), each the published crate in its first commit and Shoal's patches after it, entered through the
  workspace's `[patch.crates-io]` as glommio's fork is (O158). Commit a change there on its current branch; never push.
  `libmimalloc-sys` (O219) adds a thread's purge budget to mimalloc v2, `MIMALLOC_PURGE_BUDGET` in µs: unset or 0,
  ~~as every node's unit leaves it,~~ every purge is mimalloc 2.2.4's own. Since 2026-12-19 every unit `shoaladm`
  renders sets it to 50 (`ALLOCATOR_PURGE_BUDGET_US`, `shoaladm/src/deploy/unit.rs`), and a shard past its node's
  memory pays what its thread owes a piece a poll before it evicts (`memory::pay_owed`)
  `openraft`'s replication task takes a pending command before a commit sync (item 464, `dbb48d2`), and while a backoff
  holds it sleeps first and sends the member's matching point alone, reading the batch once an answer clears the backoff
  (O221, `0cd023b`, `StreamState::next_request`). **Both of Shoal's networks rely on openraft's
  `stream_append_sequential`**, which sends one append and reads its answer before it asks for the next: a
  `stream_append` override that pipelined would ask before the answer, and sleep and send another empty append
