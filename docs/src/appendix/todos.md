# TODOs and Unbuilt Work

Two lists: the `TODO` markers actually present in the source, and the larger pieces that the
code implies but does not contain.

Open defects are catalogued separately in [Known Issues](known-issues.md), and fixed ones in
[Resolved Issues](resolved-issues.md). Several entries here overlap; where they do, the issue
entry has the detail.

## In-code TODOs

**Eight** `TODO` comments and no live `todo!()` outside `target/`. The five struck-through rows
below have been done and are kept for their links.

This said "seven" until the [August 2026 review](review-2026-08.md) counted them; eight rows were
listed below it the whole time. Every citation in the tables was re-resolved in the same sweep and
all eight had drifted.

### Storage

| Location | TODO | What finishing it involves |
| --- | --- | --- |
| ~~`.../fs/compactor.rs:201`~~ | ~~`does anything else need to be done to remove this partition from archive maps?`~~ | **Done.** The answer was yes. `MapIntent::Remove` was added, the prune path logs it and drops the entry from `to_archive` after the sync: [Resolved Issues #5](resolved/resurrected-deletes.md). |
| `.../fs/compactor.rs:471` | `make size configurable` | Move `MIN_ARCHIVE_COMPACTABLE` and the hardcoded 50% utilisation threshold into `FileSystemTableConf`. |
| `.../fs/map.rs:368` | `make issue about SerializedMap not needing to track active` | `SerializedMap` does not persist the active archive id, so every restart mints a new one and orphans the previous active archive until compaction reclaims it. Either persist it or document the churn as intended. |
| ~~`.../fs/loader.rs:128`~~ | ~~`todo!("Add back onto loader channel")`~~ | **Done**, and not by requeueing. The answer was that a read has to report how it went whether it succeeded or not, because a load completing is the only thing that releases the queries parked on it: [Resolved Issues #16, 51](resolved/partition-load-failure.md). |
| ~~`.../fs/loader.rs:137`~~ | ~~`handle this error`~~ | **Done.** A read task can no longer fail — it reports every outcome to its shard itself, so the shutdown drain has no error to decide about. Same page. |
| ~~`.../fs/loader.rs:157`~~ | ~~`do something with this error`~~ | **Done.** Same, on the steady-state path. Same page. |

### Server

| Location | TODO | What finishing it involves |
| --- | --- | --- |
| `shard.rs:63` | `do something with this error` | `client_rx_relay` panics on any non-EOF socket error. Should tear down the one connection. |
| `shard.rs:141` | `detect collisions?` | Client UUIDs are generated without checking `client_map`; a collision panics at `shard.rs:916`. The client does exactly this check for query ids (`client.rs:193-203`) and could be copied. |
| `shard.rs:147` | `do this with a task queue?` | Per-client relay tasks run on the executor's default queue, so client IO is unprioritised relative to background writes. |
| ~~`.../persistent/unsorted.rs:867`~~ | ~~`handling a partition missing`~~ | **Done.** The startup-path `panic!` is a `warn!` and a skipped intent now. See [Resolved Issues #9](resolved/orphaned-update-intents.md). |

### Client and UI

| Location | TODO | What finishing it involves |
| --- | --- | --- |
| `shoal-client/src/client.rs`, `is_valid` | `implement a ping/pong type request?` | `is_valid` calls `peer_addr()`, which cannot detect a dead peer. ~~Needs a message-type field the wire format does not have~~ — the format has one since [F10](../features/framing-and-protocol-evolution.md), and `Ping` and `Pong` are message types 7 and 8 with nothing behind them. What is left is a send, a handler, and a deadline: [D6](../direction/connection-pool.md#health-checks-that-work). No longer a flag day. |
| ~~`shoal-client/src/client.rs`, `ShoalQueryStream::send`~~ | ~~`make it so we don't need to do this`~~ | ~~`ShoalQueryStream::send` overwrites `queries.id` on every bundle. The stream's id should be set at construction.~~ It still overwrites it, now with a fresh identity per bundle rather than the stream's, which is the point: [Resolved #138](resolved/stream-bundle-identity.md). The TODO is gone. |
| ~~`shoalctl/src/app.rs:465`~~ | ~~`Handle insert mode for editing rows`~~ | ~~Insert mode edits the query bar only;~~ The comment went with the handler it sat in when shoalctl's [keymap](../operations/shoalctl.md#keys) replaced it (2026-12-22). Insert mode still does nothing: result rows are read-only. Writing would also need SHQL to parse mutations. |

## Larger unbuilt work

Implied by the code's shape but not present.

### Object storage

Planned and not built, as a part of its own: [Object Storage](../object-storage/overview.md).
Buckets declared beside tables in the `#[shoal::db]` struct, objects of any size reached by a
path and writable at any offset, their metadata in generated unsorted tables and their bytes
replicated or erasure coded over named storage pools of devices, scrubbed for bitrot, and benchmarked by
`shoaladm bench`. ~~Nothing of it exists in the tree.~~ ~~M11 to M15 are built~~ M11 to M19 are built, by
[F78](../features/object-harness.md), [F79](../features/bucket-schema.md),
[F80](../features/object-wire.md), [F85](../features/devices-and-pools.md),
[F86](../features/replicated-pools.md), [F88](../features/recovery-and-moves.md),
[F89](../features/scrub-and-repair.md), [F90](../features/erasure-coded-pools.md) and
[F91](../features/rotational-devices.md): a replicated or erasure coded pool's objects are written,
read, written in place and truncated across nodes, recovered, moved and scrubbed, on SSDs and on
disks; ~~recovery, scrub, erasure coding, rotational devices,~~ reclamation and operations are M20
and M21.

Three pages of that part are lists of work rather than design, and they are where to start:

- [S1](../object-storage/prerequisites.md) is what Shoal has to gain first, each row labelled
  required or optional with its reason. Ten rows are required. ~~Five of them can start today
  with no object store in sight: known issues 46, 198 and 202, the device faults in the cluster
  fixture, and operation kinds and byte counters in `shoal-loadgen`.~~ ~~Six~~ ~~Seven~~ ~~Eight~~ ~~Nine~~ All ten are done: the
  conditional write ([F68](../features/conditional-writes.md)), items 198
  ([Resolved #92, #198](resolved/composite-partition-key.md)), 46
  ([Resolved #46](resolved/unmarked-directory-refused.md)) and 202
  ([Resolved #202](resolved/append-batch-bytes.md)), the driver's kinds and byte counters
  ([F69](../features/driver-operation-kinds.md)), the fixture's device faults
  ([F70](../features/storage-faults.md)), more than one frame a query
  ([F73](../features/bodies-across-frames.md)), a member's failure domain
  ([F81](../features/failure-domains.md)) and every root's free bytes
  ([F82](../features/root-capacity.md)), and the walk of one tablet's rows
  ([F87](../features/tablet-walk.md)). ~~The four left each wait on an open question~~ ~~Of
  the~~ ~~four~~ ~~three~~ ~~two~~ ~~one left,~~ ~~a member's failure domain and~~ ~~free bytes for every root can start, since X2
  settled what placement reads.~~ ~~The tablet walk and more than one frame a query wait on open
  questions.~~ ~~More than one frame a query can start too, since X11 answered the part of Q26 it
  waited on;~~ More than one frame a query was built once X11 answered the part of Q26 it waited
  on; ~~the tablet walk waits on Q17~~ the tablet walk was built once the user decided the part of
  Q17 it waited on, what a driver asks it for. Several entries further down this page are rows of that table now, and each says so
  where it stands.
- [Exploratory spikes](../object-storage/spikes.md) is the fourteen spikes, X1 to X14, that
  have to report before the milestones can be trusted: a model of the write protocol, a
  placement simulation, measurements on the lab, and a reading of Ceph at its source. The
  erasure coding crates ~~are~~ were compared by X4, which chose `rusty_erasure`
  ([its record](../object-storage/erasure-coding-crates.md)), and the checksums by X5, which
  chose CRC-64/NVME through `crc-fast` ([its record](../object-storage/checksums.md)).
  Placement was simulated by X2, which chose weighted rendezvous for a placement group's set,
  with its positions held by the tablet group
  ([its record](../object-storage/placement-simulation.md)). The device store on SSD was measured
  by X6 ([its record](../object-storage/device-store-ssd.md)), the metadata rows by X10
  ([its record](../object-storage/stripe-row-costs.md)), and the client wire's streams by X11,
  which put object bytes on connections of their own in 1 MiB frames
  ([its record](../object-storage/streamed-bodies.md)). The benchmark's object dataset was written
  down and its seeded bytes measured by X13, which found one core makes them faster than any lab
  device takes them ([its record](../object-storage/benchmark-shape.md)). Ceph and S3 were read at
  the source by X14, with a Ceph on the lab beside the reading. It corrected three pages that
  leaned on recalled Ceph and recorded what the metadata leaves room for a later listing and
  gateway ([its record](../object-storage/ceph-and-s3-sources.md)). The write protocol was
  modelled by X1, which found S7's direction safe once ten rules the pages stated were repaired;
  its model and schedules ~~are~~ were M11's acceptance tests already, and M11 was delivered by
  [F78](../features/object-harness.md) on 2026-10-11
  ([its record](../object-storage/stripe-model.md)). The last, X12, paced a rebuild and a deep
  scrub by a device's idle time and found a rotational pool has to survive a second loss while it
  rebuilds ([its record](../object-storage/recovery-scrub-rates.md)).
- [Milestones](../object-storage/milestones.md) is M11 to M21, provisional until the spikes
  report. Every spike has reported, and the gate before M11 was passed on 2026-10-09: P7–P19
  agreed, once X1's model had checked the small write in its commit that X8 added
  ([the record](../object-storage/contract.md#before-m11-the-contract-agreed-and-q27s-path-modelled-2026-10-09)).
  ✅ M11 was delivered on 2026-10-11 by [F78](../features/object-harness.md): the byte ledger,
  the emptied device and the flipped bit, and the check on the part's acceptance tables. M12,
  buckets in the schema, is next, and everything it waits on is done.

One collision with a decision this book has already taken is recorded there and ~~not resolved~~
was decided by design on 2026-10-17 ([Q31](../object-storage/contract.md#q31-a-schema-change-a-backup-a-restore-and-force_recover-2026-10-17)): a
schema change is a new cluster and a restore, a restore carries rows and not object bytes, so
adding a table to a cluster that holds objects would strand them
([Q31](../object-storage/contract.md#questions-to-answer)). An append of tables or buckets is made
rolling, a restore judged table by table, and a bucket backed up as its objects; ~~M21 builds all of
it~~ ✅ [F93](../features/operations-and-the-real-cluster.md) built all of it at M21, and what it
leaves is [below](#what-q31-left-for-later).

### A listing index and an S3 gateway

Out of scope by the decisions of 2026-10-02, ~~and not designed~~ and designed since 2026-10-25 as
a plan: an unordered listing of a bucket first, ~~then~~ built at M26 ([F158](../features/bucket-listing-on-the-shard.md),
[F159](../features/client-listing.md)), then this index or an ordered `ObjectMeta` for a
later ordered one ([W9](../future-work/scans/bucket-listing.md)).
[X14](../object-storage/ceph-and-s3-sources.md#what-the-metadata-must-keep-possible) recorded
what the metadata leaves room for, and the shape each would take, so that neither needs a
schema change later:

- **A listing index**: a table ordered by the path's unnormalised bytes, beside `ObjectMeta`,
  which is partitioned by a hash of the path and so lives in other tablets. S3 promises a
  listing that sees a write as soon as it is acknowledged, and nothing here commits across
  tablets, so it would be updated as RGW's is. An entry is marked pending before the object's
  commit and completed after, and a lister that meets a pending entry asks `ObjectMeta`.
- **A gateway's multipart**: the parts' numbers, sizes and checksums, up to 10,000 an object,
  kept after completion as S3 keeps them. They go in a table of the gateway's own, keyed by the
  object id, since `ObjectMeta` is bounded.
- **MD5 ETags**: not computed. S3 itself serves ETags that are not MD5s, so a Shoal ETag is
  derived from the object id and its content version; a gateway that wants MD5s for single PUTs
  computes them as the bytes arrive.
- **Versioning**: no old version of an object is kept, and nothing here designs keeping one.

### Storage pools for a file system and block volumes

~~Not designed, and not part of the object storage plan beyond what it reserves.~~ **Planned on
2026-10-26** in Future Work as [Block volumes](../future-work/volumes/overview.md) and
[A network filesystem](../future-work/filesystem/overview.md); ~~nothing of either is built~~ nothing of either is built but
their shared prerequisite, a pool's write policy and bindings beyond buckets ([F198](../features/pool-write-policy.md),
2026-12-30). A file system
in the manner of CephFS and block volumes in the manner of RBD are expected after buckets, and
**on the same storage pools**: one `ShoalStoragePool` is to serve a bucket, a file system and a
block volume at once, ~~as one RADOS pool can serve RGW, CephFS and RBD~~ which a RADOS pool does not:
RGW, CephFS and RBD share a Ceph cluster, each in pools of its own
([X14](../object-storage/ceph-and-s3-sources.md#9-how-osds-are-deployed-whom-a-pool-serves-and-crimson)).
A pool per consumer was rejected for that reason ([S4](../object-storage/pools-and-devices.md#alternatives-rejected)).
**Since the decision of 2026-10-26 that holds within a write protocol and not across them**: a pool's
write protocol is its policy, `committed` for buckets and `attached` for volume sets and a file tree's
files, so a bucket and a volume use two pools, which may share devices and space
([the volumes' decisions](../future-work/volumes/overview.md#decisions-taken-on-2026-10-26)).

What the plan reserves for them, so that neither needs a second storage layer:

- **A consumer, not a bucket, is what a pool serves.** A binding points a consumer at a pool
  and mints it a consumer id that is never reused
  ([S4](../object-storage/pools-and-devices.md#pools-and-bindings-are-policy)). ✅ Since
  [F198](../features/pool-write-policy.md) a binding says its kind, a bucket, a volume set or a file
  tree, and a pool its `writes`, which each kind's binding must match.
- **The consumer id is in every stripe's key and every chunk's identity**, so placement
  groups, the files on a slice, scrub and recovery never meet two consumers' stripes under one
  name, and never ask what kind of consumer they serve.
- **A stripe is consumer neutral**: a fixed-size run of some owner's bytes, which a file's or
  a volume's offsets map onto as an object's do.
- **Reclamation's question is the one a consumer answers**: whether an owner id is still
  named. A bucket answers it from its `ObjectMeta` rows; a file system would answer it from
  its own metadata.

~~What is left for whoever designs them: where a file system's metadata lives (tables, as a
bucket's does, or something with directories and rename), what a block volume's write
ordering promises over a stripe's, and whether a volume wants smaller stripes than a pool's
buckets do, which the fixed geometry of a pool would then make a second pool.~~ The plans answer
each:

- **A file system's metadata lives in generated tables**: a namespace table whose create, unlink and
  rename inside a directory are one command in one tablet, and whose operations across tablets are
  decided by a record ([W31](../future-work/filesystem/namespace.md),
  [W33](../future-work/filesystem/cross-group-operations.md)).
- **A volume's writes are ordered by its one writer's numbers**, with no commit each, and a superseded
  writer is barred where its writes land ([W17](../future-work/volumes/writer-lane.md),
  [W18](../future-work/volumes/attach-and-takeover.md)).
- **A volume wants smaller units, and a pool of its own**: 1 MiB stripes of 4 KiB units unless X25 says
  otherwise, a geometry each pool already names, in an attached pool the write policy would give it anyway
  ([W16](../future-work/volumes/volumes-and-rows.md#geometry)).
- **Reclamation gains a second question**, whether a writer may have writes in flight on a stripe, which a
  volume answers from its tract bitmap ([W20](../future-work/volumes/placement-under-a-writer.md#reclamation)).

#### What F198 left for later

[F198](../features/pool-write-policy.md) fixed a pool's write policy and a binding's kind before the
first attached pool exists. It left, each with its reason:

- **A schema that declares a volume set or a file tree** (reef's `m30-declaration` and
  `m36-declaration`): `Served::volume_sets` and `Served::trees` stay empty from
  `QuerySupport::served()` and the control state's `served_of` until `Volumes<M>` and `FileTree<M>`
  exist, so every `storage.volumes` and `storage.trees` binding is refused until then.
- **shoaladm's inventories' `volumes` and `trees`**, filled empty in `cli.rs`, the wizard and
  `deploy/upgrade.rs`, for the same reason.
- **The drivers' dispatch on a pool's writes** (`m32-dispatch`): placement, scrub, reclamation,
  moves, recovery and the groups still walk every binding of `ObjectPolicy::bindings` alike, which
  holds while no volume set can be bound.
- **An attached pool's default geometry** ([Q47](../future-work/volumes/contract.md#questions-to-answer),
  after X25): an attached pool cuts by buckets' defaults until it is decided.
- **A standalone node upgraded and its pool made attached in one restart** takes the pool as new: a
  marker before F198 recorded no writes. Closing it would need the stripes on the node's devices read
  at the start, and no attached pool can be bound to make it matter before M30.

### Retiring `shoal-bench`

[F66](../features/dataset-benchmarks.md)'s `shoaladm bench` is meant to become how Shoal is
benchmarked, and `shoal-bench` is to be retired once it does. Until then `shoal-bench`, its corpus
under `docs/perf/runs/`, the frozen B1 baseline, the generated pages under
`docs/src/performance/` and the [explorer](../features/benchmark-explorer.md) stay exactly as they
are. What has to exist before they can go:

- **A results page or explorer index for `shoaladm bench` captures.** `show` and `compare` print
  text. `render` and the explorer read only `shoal-bench`'s corpus, and they are the only way
  anyone reads a capture's charts today. *In part since [F94](../features/bench-object-endpoints.md):*
  `shoal-bench render-stores` draws one page's charts from `shoaladm bench` captures,
  [the store comparison](../object-storage/store-comparison.md)'s, through mirror structs of the
  capture; a page or an index for any capture is still to be built.
- **A committed bench schema and dataset for the engine's own questions.** `shoal-bench`'s
  isolating workloads (resident against archived gets, ephemeral against persistent pairs, the
  fanout and transport arms) answer questions about the engine rather than a schema. They need a
  schema and dataset of their own, and a spec per question, so the same questions can be asked
  through `shoaladm bench`.
- **The configuration sweep as overrides.** F66 has the `overrides:` axis. The fifty-eight
  `macro/conf/*` arms, and the test that every sweep brackets the committed value, have not
  been written as specs.
- **The micro layer stays** (`cargo bench -p shoal --features bench`). It was never
  `shoal-bench`'s to retire.
- **CLAUDE.md's Benchmarking section**, and [Optimizations](optimizations.md)' rule that an entry
  names the benchmark that would show it, are rewritten around `shoaladm bench`.

### What F66 left undone

Each of these was left out of [F66](../features/dataset-benchmarks.md) on purpose:

- **An open-loop load generator.** Every worker is closed loop, so a stall delays the queries
  behind it rather than piling them up. That is coordinated omission, written down rather than
  discovered. An offered rate (`--rate`) with latency measured from the scheduled send is the
  fix. It matters more for a stream of object bytes than for a row
  ([S15](../object-storage/performance.md#what-it-costs)). **Half built by
  [F72](../features/bench-paced-stream.md)**: the driver paces an arm with latency from each
  slot (`ArmSettings::pace`), and a run drives one table that way beside its main load. The
  main load's `--rate` is left, below.
- **Update and delete workloads (~~mixes~~ until [F67](../features/bench-run-wizard.md)), and a
  partition scan of a sorted table.** A workload is reads and inserts. An update needs an update field's value to write, which a dataset row has, and a scan
  needs a limit, which a spec would carry. ~~Operation kinds a schema supplies, and bytes counted
  in every window, are now a required prerequisite of object storage, placed at the start of its
  first gate~~ Operation kinds a schema supplies, and bytes counted in every window, were
  delivered by [F69](../features/driver-operation-kinds.md) as a prerequisite of object storage
  ([S1](../object-storage/prerequisites.md#required),
  [S15](../object-storage/performance.md#what-the-driver-gains)); update and delete would be two
  more kinds of the same mechanism, which no schema supplies yet. A scan of a whole table, timed
  page by page, is planned with a kind of its own and a `scan` event on
  [W12](../future-work/scans/performance.md#what-the-driver-gains).
- **`perf record` beside the heap profiles.** `--profile` builds with frame pointers, so a `perf`
  run on each node during an arm would attribute cpu as the heap dumps attribute memory.
- **`--stages`, hotpath and OTel export.** The stage breakdown ([F6](../features/stage-breakdown.md))
  needs the client half built with `stage-profile` as well as the node, so the admin program
  would be a second flavor too. hotpath and the OTel metrics `shoal-workload` exports were
  not asked for.
- **A reset restored from a backup.** A reset is a whole bootstrap and a preload, minutes per
  arm on the lab. Restoring a backup taken after the first preload would skip the preload, for
  [F49](../features/backup-and-recovery.md)'s cost.
- **Compressed datasets and parallel parsing.** One reader thread per table parses its file.
  `feed_wait_ms` says when that is what was measured. A `.csv.gz` is refused as an unknown
  extension.
- **Count-mode arms.** An arm runs for a duration. `shoal-bench`'s count-based workloads have no
  equivalent.
- **Per-operation fault windows.** Windows are cut at second resolution. `shoal-bench` cut at
  each operation's time.

### What F71 and F72 left undone

Each of these was left out of [F71](../features/bench-device-memory.md) or
[F72](../features/bench-paced-stream.md) on purpose:

- ~~**A paced main load, `--rate`.** The driver paces an arm already; the main load would set
  `ArmSettings::pace` from a flag. What is left is the arm's name (a paced arm and a closed one at
  the same bundle are different measurements and need different ids), and whether a paced arm's
  rate is a fact `compare` refuses on or a metric it reads.~~ Built as [F170](../features/bench-offered-rate.md)
  (2026-11-27): rates by workload, the arm keeping its id, and the spec's digest, which `compare`
  refuses on unless `spec` is waived, telling an offered arm from a closed one.
- **More than one paced stream, or one on the wizard.** A list of `Paced` would drive several
  tables at several rates. The wizard passes the one stream through and does not edit it.
- **The paced stream cut into an event's windows.** An event's before, during and after are the
  main load's. The paced stream's series shows an event second by second, with no ratio of its
  own.
- **`/proc/<pid>/io` beside the device counters.** It would split what a node's process asked to
  write from what the device wrote, the filesystem's share, as the cluster testing's
  [second table](../cluster-testing/performance.md#write-amplification-by-device-and-filesystem)
  did. It needs each node's pid and root on its host.
- **The preload's device counters.** Only arms are read.
- **WAL and archive bytes apart on one device.** A trace of writes by file name, as
  [O62](../cluster-testing/performance.md#o62-the-archive-map-rewrite) took with bpftrace, would
  split them. On separate devices the capture already reports them apart.

### What X13 left for the driver

[X13](../object-storage/benchmark-shape.md) wrote the object dataset down as types and measured the
bytes a driver makes, and built none of it into the driver. M13 builds what it chose:

- **The described dataset in `shoal-loadgen`**: `Description` (objects, sizes, seed, generator),
  `SizeDistribution`, its digest in the capture's `DatasetFacts` beside F66's file digests, and the
  description itself kept whole, since it is a few lines. X13's types are in
  `shoal-spike/src/driver/dataset.rs`.
- **SplitMix64 in counter mode as the generator, frozen by its digests.** `splitmix64-ctr/1`, with
  X13's three digest cells held as literals by a test, as M13 freezes X5's checksum vectors. A
  second generator is a new name, never a change to this one.
- **A body made frame by frame on the stream's task**: a `BodySource` the object kinds read from,
  filled into the frame buffer as each frame goes, and the unit's CRC-64/NVME taken as the client
  takes it anyway. An object operation is a sequence of frames, which F69's one query an operation
  cannot carry yet ([F69](../features/driver-operation-kinds.md#limitations)).
- **Read-back by making each unit again**, beside the wire's own check, and a mismatch reported by
  object and offset.
- **Each driver thread's busy share in the capture**, every second, with the rate a fully busy core
  would reach. The capture's `driver_cpu_pct` sums the process.
- **A folder scanned with its SHA-256 beside the reads, several files at once.** On one thread the
  hash cost a cold scan a third, and a file at a time a small file's scan half.

### What X1 left for M15

[X1](../object-storage/stripe-model.md) settled the stripe write's rules in a model and built none
of them into the engine. ~~M15 builds them, and the model's schedules are what each is held to:~~
✅ [F86](../features/replicated-pools.md) built every one of them for a replicated pool on
2026-10-13, and `stripe_rows_follow_the_model` holds a stripe row's next states to the model's
over every saved schedule and generated ones. The commit's condition is on the row's sequence
alone: a pool is pinned at one generation until M16, so there is no placement group's to compare.

- **The commit's condition**: equality on the row's sequence and the placement group's generation,
  F68's `if_matches` on two filter fields; the stager declines to propose on a row stamped or fenced
  past the epoch it read.
- **A tag a try**, with the row group's retry table answering a retry whose first try committed.
- **An untouched holder's confirmation** in the write's round, counted toward `k + f` in place of
  the row's word.
- **The holder's rules**: a partial stage only over a label it can make, every committed record a
  named label stands on kept, the staged copy kept until its apply is synced whatever excludes it,
  one position a stripe, and a chunk's previous state kept until its next apply.
- **The truncate's fence** on the stripe its cut falls inside, the `Advance` that moves the epoch
  past a fence a dead truncate left, zeros for the units a floor hides, and tombstones for
  reclaimed rows.
- **The reader's rows at `Quorum` after its entry**, and its entry read again for a row stamped
  past it.
- **The small write in its commit**, held to the contract on 2026-10-09 before the gate before M11
  agreed it ([X1](../object-storage/stripe-model.md#a-small-write-in-its-commit)): the row's field of pending bytes, merged by a later small write and
  bounded by the threshold; every position of such a write confirmed as an untouched chunk is; the
  fold, journalled as a committed record over a label of the bytes' chain, answered once synced,
  and telling the holder the labels it folds from are committed; a read naming those labels, which
  a holder that can make one answers with; the leader's clear, which hears every holder out and commits once `k + f` hold the label,
  moving the sequence and marking the rest missed; a staged write over pending bytes carrying
  them; and reads, rebuilds and moves laying them over a chunk at their base.

And three things it did not settle, each a design to write before M15 or M16 builds over it:

- **A cheaper default read.** A row at `One` checked against a sequence the entry records for its
  last extension would need no barrier; it was not modelled.
- ~~**What keeping a previous state costs a partial write in place**: a copy of the range it
  overwrites, which [S6](../object-storage/device-store.md) has not priced.~~ Priced by F86: the
  units an apply overwrites read first and held in memory, about 35 µs on a one-unit apply in a quick
  run on europa's Optane, and nothing a whole chunk's hard link costs
  ([the figures](../features/replicated-pools.md#performance)).
- **A move under continuous writes.** The model's move copies, then switches on condition nothing
  committed meanwhile, and fails if something did. [S10](../object-storage/recovery.md#moves)'s
  `Both` phase, staging on both generations, is what lets a move finish under writes, and it was
  not modelled.

And from the small write in its commit, three more ([X1](../object-storage/stripe-model.md#a-small-write-in-its-commit)):

- **A stage of part of a chunk over pending bytes.** The model's chunk is two units, so every
  staged write over pending bytes at r3 covered the chunk whole. A product chunk is many units: its
  stage carries the pending units with its own as new values, over the label the row names, and a
  holder at a label of the bytes' chain journals the fold beneath it in the same sync. Written, and
  checked by no model run. Built so by F86, and still checked by no model run.
- ~~**How long the clear waits for a slow holder.** The model's clear waits for every holder's
  answer, and one that is down answers at once. A product leader needs a deadline, past which it
  clears with the `k + f` it has and marks the slow one missed, to be rebuilt.~~ Built by F86: the
  writer waits `clear_wait`, two seconds, then clears with the `k + f` that hold the label and marks
  the rest missed; a shard that meets a dead writer's bytes for that long does the same.
- **An erasure coded small write.** Its parity has to move with it, through the commit or a
  stage: M18 models and measures it before any pool of that kind takes the path. M18 left every
  erasure coded write staged, with the user: [below](#an-erasure-coded-small-write-in-its-commit).

### What F79 left undone

[F79](../features/bucket-schema.md) delivered M12: a bucket declared in a schema, its two generated
tables, its identity and its grants. Each of these was weighed and left on purpose.

#### ~~A pool binding in the fingerprint test~~

~~S2's `bucket_declaration_moves_the_fingerprint_and_its_binding_does_not` asks that rebinding a
bucket to another pool move neither the fingerprint nor the schema id. Bindings are M13's committed
policy, so at M12 the test holds what a deployment can say about a bucket, its grants: two nodes
granting it differently accept one client. M13 adds a node bound to another pool to the same test,
when a binding exists to change.~~ ✅ Done by [F80](../features/object-wire.md): the test starts a
third node with Posters bound to a pool of 2+1 and a 4 KiB threshold, and the same client is
accepted.

#### The derive's helper structs name `rkyv`

The rows `#[shoal::db]` generates for a bucket derive rkyv through `::shoal::rkyv` and size
themselves through `::shoal::deepsize2`, so they need nothing a schema did not declare. The table
derive's own helper structs - `{Row}Get`, `{Row}Update`, `{Row}Filter` and the rest, about fourteen
sites in `shoal-derive` - derive `::shoal::rkyv::Archive` without `#[rkyv(crate = ::shoal::rkyv)]`,
so they expand to `::rkyv` paths and a schema crate still declares `rkyv`, a bucket-only one
included. Adding the attribute to each would close the last of
[item 54](resolved/macro-emits-three-crates.md)'s paths that are the macro's rather than the
author's; it changes no archived byte, so it can land at any time.

#### Retiring `open-generated-tables`

`shoal-core`'s `open-generated-tables` feature routes a client's query of a bucket's generated
tables instead of refusing it, for X10's driver, which writes the generated rows itself to price
them. It is a spike's switch in the product's tree: never a default, built only through
`shoal-spike-rows`'s `generated` feature, and announced by the node that has it. It goes when the
spike goes, at the latest when M13's object operations write the rows themselves and a harness can
drive those instead.

#### A retired object's size

An entry's retired list keeps each retired object's id alone. Reclaiming a retired object's stripe
rows then needs the tablet walk ([S1](../object-storage/prerequisites.md#required), M16) to find
them, where its size and geometry would let reclamation name each stripe's key. Whether the row
keeps them is M20's, with the walk's cost known. The walk is built
([F87](../features/tablet-walk.md)), and its cost is on its page: finding one object's stripes is
a walk of every tablet of the bucket's stripe table, since a stripe's key is a hash.

### What F80 left undone

[F80](../features/object-wire.md) delivered M13: the object frames, pools and bindings as committed
policy, objects held in their rows, the bench's object arms and the checksum. Each of these was
weighed and left on purpose.

#### Per-unit checksums on a streamed put

A put names one CRC-64/NVME of all its bytes, and the server checks it before committing. S12's
design checksums each chunk unit from the caller to the disk, so the slice that stores a unit binds
the client's CRC of it without reading the bytes ([X5](../object-storage/checksums.md)). No unit
exists before a pool has a device. ~~M15's put carries a CRC a unit, in the data frames or a trailer,
and the server folds them with `checksum::Chain` into the whole put's, which is what the head names
today.~~ [F86](../features/replicated-pools.md) left the client's wire as it was:
the object executor that cuts a put computes each unit's CRC once as the bytes arrive, sends it with
the unit so no holder reads the bytes again, and holds the folded whole to the head's. A client's
CRC a unit is still this todo: it would cover the bytes from the caller, where today a unit's
checksum covers them from the coordinating node.

#### ~~Writing in place and truncating~~

~~`write_at` and `truncate`, and an `ObjectFile` that implements `AsyncWrite`, were left to M15 with
the user (D3). Every object is a row at M13, so a write in place would rewrite the row, and M15's
stage, commit and apply is the path S7 designed for it.~~ Built by
[F86](../features/replicated-pools.md): `write_at`, `append` and `truncate` on the bucket handle, and
`ObjectFile` writing as `AsyncWrite` through a mebibyte it buffers.

#### Pools and bindings in the inventory wizard

The wizard keeps an inventory's `pools` and `buckets` as it read them, and offers no field for
either. A form for a pool's facts, checked as `PoolSpec::check` checks them, and a binding chosen
from the schema's buckets, is the shape. Until then they are written by hand.

#### Media in the inventory wizard

The wizard keeps each root's `latency_media` and `throughput_media` as it read them while their directory is set,
and offers no field for either ([Resolved #541](resolved/root-media-unread.md)). A choice beside each directory, of
`rotational`, `solid_state` or what the kernel says, is the shape, offered where the host's probe could not read the
root's media. Until then they are written by hand.

#### Object bench gaps after M13

- **No delete arm.** An arm's read-back needs what it wrote, so a mix that deletes would read back
  against a shrinking set. A delete arm reads back the objects it did not delete and expects the
  rest gone.
- **No attributes.** A description makes bytes, never a content type or user metadata, so the
  attributes' cost on a put and a stat is not measured.
- **No folder of real files.** X13 measured reading one cold and hot. A dataset of real files
  needs its digest taken over the files, and a read-back against them rather than bytes made again.
- **The client's retries are not counted.** An object operation is retried under its identity
  inside the client, so the bench sees a retry as latency and its `retried` stays zero. F80's
  baseline could not say whether its three-node tail was retries. The client counting its retries
  by code, and the capture keeping them beside each kind's window, is the shape.
- **An object task that gives up is neither logged nor counted.** A task whose internal query
  outlives the query deadline and its slack fails that query `Timeout`, re-reads its row and
  answers. A `WARN` naming the operation and the query, and a count in the shard's figures, would
  have told F80's baseline whether its maxima past eleven seconds were that.
- ~~**`--preload` in rows leaves an object arm at half.**~~ **Done**: a count is that many objects
  since [Resolved #276](resolved/object-preload-and-wrap.md), and since
  [F104](../features/memory-in-a-capture.md) a bucket may name a preload of its own
  (`--preload-file`). What follows is the todo as it was filed. A preload given as rows, `--preload 0`
  among them, is a table's; an object arm reads only a percent and takes half of every
  description otherwise. [F86](../features/replicated-pools.md#on-the-lab)'s streaming put met it
  as 32 puts of 1 GiB before its arm. `0%` gives one object. An object preload of its own, by
  count, is the shape.
- **A long operation's MiB/s is the window's.** An arm's MiB/s divides the bytes of every
  operation that ended in the measured window by the window, so an operation longer than a few
  seconds is counted whole or not at all. F86's 1 GiB puts read 68.3 MiB/s where each moved 54.6.
  The bytes each operation moved within the window, or a rate an operation, is the shape.
- **The object preload waits for no pool's pin.** It starts once writes are admitted, and a
  cluster pins a pool a few seconds later, so a preload put can meet `NotReady`, "not placed yet",
  and lean on the client's retries. Waiting for every bound pool to be pinned before the preload
  is the shape.

#### Each driver thread's busy share

[X13](../object-storage/benchmark-shape.md#recommendation) asked that an object run's capture keep
each driver thread's busy share, since a pool of several devices takes more than one core's bytes.
The object driver records the process's cpu a second, as F66's table driver does, from
`/proc/self/stat`: 100% is one core's worth across every thread. That says whether the driver was
the limit at the lab's one device a host. Reading `/proc/self/task/*/stat` a second, and keeping the
busiest thread beside the sum, is the shape for M14's pools.

#### ~~A `pools` command in the admin tool~~

~~The `pools` admin read answers with a node's applied pool policy and its bindings' consumer ids,
and the fixture reads it to show a joiner holding the bootstrapper's policy. `shoaladm`'s cluster
actions have `grants` and no `pools`, so an operator sees a deployment's policy only in its
inventory and the nodes' rendered files. The action is a read like `grants`, drawn the same way.~~
Built by [F85](../features/devices-and-pools.md) as the `pools` cluster action, a read like
`grants` in `shoaladm` and shoalctl. It reads `pool_status` and draws each pool's policy as
placement reads it (its class, its width, the chunks a write needs, its level), its devices and
domains against that, its free and usable bytes, its fallback and what it is short of. A binding's
consumer id is still read only through the `pools` admin read, which no action draws.

#### What F85 left for later

[F85](../features/devices-and-pools.md#limitations) built M14 and left these out on purpose:

- **Devices in the inventory wizard.** The wizard keeps an inventory's `devices` as it read them, at
  every level, and offers no field. Probing a host for its mounted filesystems, their type and
  whether the kernel calls each disk rotational, and offering each as a device with a class, is the
  shape, beside the pools form above.
- **An open-file cache for a slice.** Each operation opens its chunk's file and closes it again. A
  small cache of open files on the slice's executor, closed explicitly when it is evicted and when
  the slice closes, would save an open and a close a write, which matters only once M15 drives
  small writes at a rate.
- **Tombstones for discarded stages (optional).** A discarded stage's record is dropped, so after a
  crash a stage that lost its commit comes back as staged until M15's stripe row excludes it again.
  P16 makes that safe. A tombstone a discard would make it not happen, at a journal write a discard.
- **A bench override that changes devices.** The bench makes its devices once, at a run's start.
  An override that names other devices is laid over the copy, and its directories are never made.
- ~~**The free pool's refill writes a chunk's bytes twice**, a performance finding filed as
  [O102](optimizations.md#o102-a-whole-chunk-costs-its-device-twice-its-bytes).~~ ✅ Done by
  [F96](../features/chunk-file-classes.md): the refill is retired, and a whole chunk's file is made
  for it and synced by itself.

#### What F86 left for later

[F86](../features/replicated-pools.md#limitations) built M15 and left these out on purpose:

- ~~**A rebuild and a move over pending bytes**, named in M15's deliverables, are M16's, where rebuilds
  and moves exist; a staged write and a read over them are built.~~ ✅ Built by
  [F88](../features/recovery-and-moves.md#rebuilding-a-stale-position): a source is read at the row's
  label exactly, which over pending bytes only a holder that folded them holds.
- ~~**Exceptions for a consumer bound after its pool's pin.** A pinned pool is never fitted again, so a
  bucket bound to it later draws plain placement. M16's moves are where a pool's fit can change.
  Since [F88](../features/recovery-and-moves.md#moves) a pinned pool's groups move to its target, but
  its fit is still the one before its pin, below.~~ ✅ Since [F92](../features/reclamation-and-device-lifecycle.md#a-devices-life)
  a pinned pool is fitted again at every generation the map moves to, every bound consumer's
  exceptions with it, and its groups move to the fit.
- **A dead writer's pending bytes in a stripe nobody touches** stay in its row, read correctly and
  bounded by 64 KiB. A shard's decide poll could also walk the rows its node holds pending bytes in,
  which needs the tablet walk. The walk is built ([F87](../features/tablet-walk.md)); the poll's walk
  is not.
- **A long read's ranges spread over the set-apart connections.** A read is answered `max_read` at a
  time on one connection, the next range asked once the last is in; asking a few ahead on several
  connections is the shape, with S12's window over all of them.
- **`put_from` and `get_into`**, a file's or a writer's bytes streamed without the caller holding
  them; `ObjectFile` reads and writes in the meantime.
- **`object_queue_bytes` in the inventory.** A node's file may set it; the inventory renders the
  default, 16 MiB.
- **A retry table on the standalone node.** A stripe commit resent after an unknown outcome is applied
  again there, the same bytes at the same place, where a cluster's groups answer it as the try it
  was. It is safe, and it is not the same write.

#### What F87 left for later

[F87](../features/tablet-walk.md#limitations) built the walk of one tablet's rows and left these out
on purpose:

- **A walk across tablets.** A walk is of a tablet, or a range inside one; a table is walked tablet
  by tablet, which is what a driver of a placement group needs.
- **A count of walks in a node's figures.** A page's figures are its answer's, and `Stats` keeps no
  count of pages, partitions or time held.
- **A `shoaladm walk`.** `tmdb-dataset-loader walk` carries it for the lab; a `shoaladm` command of
  that name would clash with it, since the loader flattens every `shoaladm` command, and every
  schema's admin program would want the dataset check the loader does.
- ~~**Item 241's fix**, the scrub's cut and the digest of a sorted partition written before it was
  read. The walk's fold, an overlay merged over its archived rows, is the shape it would take~~
  ✅ Done by [Resolved #241](resolved/sorted-overlay-digested-whole.md): both fold an overlay over
  its archived rows by the rule a read merges by, the cut off the loop.
- **A partial sort of a tablet's resident keys.** A page sorts every resident key of its range
  past the cursor before it captures; selecting the first ones the page can hold would keep a page
  of a tablet of very many resident partitions shorter. On the lab a tablet held about two dozen
  movies and a page held its loop for 0.1 ms at the median, so the sort was not measured apart.

#### What F88 left for later

[F88](../features/recovery-and-moves.md#limitations) built M16 and left these out on purpose:

- **A standalone node's recovery.** It has no tablet groups to hold a record or an epoch, so it stays
  at its pool's pin and a holder that missed a write there stays stale. The shape is the cluster's:
  the record kept beside the standalone node's retry table, which it does not have either (F86).
- **A planner over placement groups by bytes and reserve.** Admission counts the moves arriving on
  a device, sixteen, and judges nothing else; a move onto a device short of space is refused at its
  stage. S10's planner would order moves by the bytes each group holds and admit one only within the
  arrival's reserve, F82's rule for a table's moves.
- ~~**Fitting a pinned pool again.** A pool is fitted only while it holds nothing (F85), so its target
  places with the weights and exceptions fitted before its pin, a joining device by its capacity
  weight. A fit at a new generation, proposed as a target is, would let a pool's groups follow it.~~
  ✅ Built by [F92](../features/reclamation-and-device-lifecycle.md#a-devices-life), once the cluster
  speaks wire 14.
- ~~**Reclaiming what a move leaves.** The old holders' chunks and a retired device's record stay; M20.~~
  ✅ Built by [F92](../features/reclamation-and-device-lifecycle.md#what-a-move-leaves): every slice a
  switch or an abort leaves is released past its grace, and a device is removed and tombstoned.
- **A units rebuild's checksums compared with its source's.** Each unit's checksum is computed from
  the bytes the source verified and sent, and the chunk's table is not compared afterwards.
- **The destination fetching from its source.** A rebuild's and a move's bytes go through the node
  that drives them, filed as [O110](optimizations.md#o110-a-rebuilds-bytes-pass-through-the-node-that-drives-it).

#### What F89 left for later

[F89](../features/scrub-and-repair.md#limitations) built M17 and left these out on purpose:

- **`ResolveStripe`**, an operator's word on a stripe that stopped with its evidence: copies that each
  verify and disagree, or a stripe no copy verifies. F89 logs each by name and counts it in `pools`;
  ~~the verb that names what to trust, or declares the stripe lost, is M21's (S14).~~ ✅ Built in part
  by [F93](../features/operations-and-the-real-cluster.md#a-stripe-ahead-of-its-row): `lost`
  declares any stripe lost, and `accept` settles a stripe whose holders are ahead of its row; which
  of two copies that each verify to trust is not built ([below](#what-f93-left-for-later)).
- ~~**A put's chunk judged against its object's entry.** A chunk at a put's label with no row is
  presumed a live put's; telling one of an object replaced or deleted needs an answer from an object
  id to its path, which M20's reclamation needs too.~~ ✅ Built by
  [F92](../features/reclamation-and-device-lifecycle.md#what-a-light-scrub-cannot-explain): a chunk
  names its owner, and a light pass asks the owner's entry.
- **A scrub of a consumer, a device or a slice.** `scrub` asks a pool alone; S14's verb names the
  smaller scopes.
- **A rebuild's piece held to one at a time a slice.** A scrub's is (X12's pacer, F89); a rebuild's
  and a move's wait for the foreground and the ceiling but not for each other, and sixteen moves
  arriving on a device may send pieces at once.
- ~~**Draining a device past its checksum limit while it serves.** F89 fails it, as an operator's
  order does, so its good chunks are copied from other holders; a drain that kept it serving needs
  `DrainDevice` (S14).~~ ✅ Built by [F92](../features/reclamation-and-device-lifecycle.md#a-devices-life):
  three failures in a day drain a device, before ten in ten minutes fail it.
- **A mark committed from another shard over a rebuild's read.** A rebuild holds its row on its own
  shard and reads it again before it commits, but a read's mark from another node can land between;
  the chunk is set aside and the next light pass marks it again. A condition on the position's label
  in the commit would close it.

#### ~~A scrub's figures say what its passes passed over~~

**Done in [F172](../features/scrub-shortfall.md)**: past wire 29 every scrub step says what its placement group was
judged without, every copy's cursor counts the groups a pass judged short, and a pool's figures (`light_short`,
`deep_short`) and `shoaladm`'s scrub follow say a scrub was served short of a holder. What follows is the todo as it
was filed.

[Resolved #475](resolved/restarted-member-judged-by-its-last-run.md) left this out on purpose. A pass judges a
placement group without a holder its driving shard's map has down, or one that did not list the group, and steps the
group as done. That is right, since a pass cannot wait for a node that may stay down for days. But the pass's
*served* state reads the same as one that reached every holder. Only the pass's INFO line says what it passed over
(`passed_over`, `unlisted`). A figure beside `light_pending` and `deep_pending` would let `shoaladm`'s scrub wait say
a pass was served short of a holder: the groups judged without one, counted until a later pass reaches them. ~~Its
shape waits on item 491, which changes what the gauges count.~~ Since [Resolved #491](resolved/scrub-served-by-every-group.md) every report
counts the groups its gauges were read from (`counted`), and a count of groups judged short of a holder would add up
beside it the same way.

#### A scrub's shortfall in the stats tab

[F172](../features/scrub-shortfall.md) left this out on purpose. The stats tab's `pools` group draws a member's
`scrub pending` and `scrub findings`, not the placement groups its groups' last passes judged without a holder
(`light_short`, `deep_short`). `pools` and a scrub's follow say it, which is where an operator waits on a scrub. A
metric beside `scrub pending` (`shoaladm/src/cluster/stats/metrics.rs`) would let a member's be watched over a run.

#### A scrub follow reads through the leader a local answer names

[Resolved #491](resolved/scrub-served-by-every-group.md) left this out on purpose. A `PoolStatus` answer from a member that does not lead the
control group holds only its own groups' figures, so it calls a scrub served only if that member leads every stripe
group, and it says `source: local` with the leader's client address (`leader_client`). `shoaladm`'s and
`shoalctl`'s scrub follow (`Follow::Scrub`, through `follow_once`) then names the leader and goes on reading through
the member the operator reached, so a scrub followed through one never reads done. The stats tab already dials the
leader a local view names and asks it instead (`leader_stats` in `shoaladm/src/cluster/stats.rs`, with the dial its
caller gives). A follow could do the same, so a scrub followed through any member ends once it is served.

#### What F91 left for later

[F91](../features/rotational-devices.md#limitations) built M19 and left these out on purpose:

- **Disks in the inventory wizard.** As F85 left it, the wizard probes no host's disks. For a disk the
  shape is S4's: one slice, an SSD of the host to journal on, XFS alone, the cache turned off, and a
  pool of 4+2 proposed with `media: rotational`.
- <a id="whether-disks-may-share-an-executor"></a>**Whether disks may share an executor.** Every disk
  of a node is on one executor, which X7 could not judge with one disk a host. Two disks a host, each
  driven alone and then together on one executor, beside an SSD's slice on another, would say.
- <a id="a-cache-of-chunks-a-disk-read"></a>~~**A cache of chunks a disk read.**~~ **Done, wider, by
  [F102](../features/read-unit-cache.md)**: a cache of the units every object read verified, on every
  executor, disks' and SSDs' alike, in a budget of its own. What follows is the todo as it was
  filed. A range's units are
  read in one span, as decided with the user, so a reader of small ranges of one chunk pays a seek
  for each. A small cache of whole chunks on a disk's executor, drawn from the object budget, would
  let one read serve the next.
- **A chunk's header cached for a stage.** A part of a chunk's stage reads the chunk's 4 KiB header
  from the disk to know the label it stands on. Kept from the last apply or read, it would take that
  seek off the stage.
- **A journal that fails at run time failing its devices together.** Each fails at its own next
  journal operation; a shared state of the journal failing every device on it at once is the shape.
- **A lost journal's scrub on a standalone node.** It warns and scrubs nothing, since a standalone
  node scrubs nothing (F89).

#### What F92 left for later

[F92](../features/reclamation-and-device-lifecycle.md#limitations) built M20 and left these out on
purpose:

- <a id="seat-takeover"></a>**Seat takeover (`replaces`).** A new device drawn for exactly its
  predecessor's placement groups, so a replaced disk refills only what its predecessor held. The pool
  map has `replace_in_seat` (F85); the operator's verb that names a successor, and the admission that
  holds it to a device removed or retired, are not built. Deferred with the user on 2026-10-16: a new
  device joins under its own seat and is filled by the fit.
- **A coordinator's word to its holders when it retires an object.** The reclaimer finds a retired
  object at its next walk, past the grace; a coordinator could hand it the id at once, so a pool under
  churn holds less waiting to be found.
- **An index of the entries with something to reclaim.** The reclaimer walks every entry of every
  object tablet a pass; a small committed set of the rows that retire something, or a floor, would let
  a pass read those alone.
- **The consumer's answers kept across a light pass.** A scrub asks the owner's entry once an object a
  placement group; an object striped over many groups is asked about once each.
- **`pools` at the pool's target, not its pin.** A pool's readiness line counts its devices at its
  pinned generation, so a device removed since stays in the count as failed (`devices 5/6` on the
  lab after a removal); judging it at the target, as a write's readiness already does, counts what
  places now.
- **A device's phase in `status`.** Draining, retired and removed are in `pools` and `admin devices`;
  the cluster tab's device lines show what the device's node reports.
- **A reweight that moves only what it changes.** A reweight refits every pinned pool at the new
  generation, so the groups the fit's other weights moved move too.
- ~~**A sweep of a drained or retired device for what no group places there**, which would remove a
  put's copy its coordinator died before removing
  ([Resolved #253](resolved/put-left-on-moved-holder.md#still-open)). It lists every placement group
  of every ended device's slices a pass, so it waits for a case the put's own removal leaves.~~
  Built as item 253's third step, on every serving slice and not only an ended device's: the lab's
  third drain found a rebuild's or a move's late copy needs it too. A group its pool's target places
  on the slice is never read, so a settled pool costs a pass one directory listing a slice.
- ~~**Item 250's first half on an erasure coded pool**, a group never written that still places at a
  generation naming a failed or removed device, which a replicated pool's fixture rows did not
  reproduce.~~ Reproduced at r3 and 2+1 with admission held, and fixed:
  [Resolved #250, the rest](resolved/empty-groups-move-without-a-slot.md).

#### What Q31 left for later

[Q31](../object-storage/contract.md#q31-a-schema-change-a-backup-a-restore-and-force_recover-2026-10-17) decided what a schema change, a backup, a restore and `force_recover` mean for a cluster
holding object bytes, and left these out on purpose:

- **A schema change other than an append, made rolling**: a table removed, renamed, or its row
  changed. Each is still a new cluster and a restore, whose objects are backed up and put again.
- **A restore that adopts a lost cluster's devices.** Rejected for now ([S14](../object-storage/operations.md#alternatives-rejected)):
  a backup of objects answers a lost cluster without an exception to the refused old identities.
- **A point-in-time restore, and a backup of one bucket or one table alone.** A backup is of every
  table and every bucket, each at its own boundary or state.
- **Shipping an object archive.** `ship-backup` ([F59](../features/backup-shipping.md)) copies every
  host's files to every host, and an archive is as large as its objects; a restore that reads each
  archive from the host that wrote it would ship nothing.
- **A backup across clusters whose pools differ.** A restore puts every object into the pool the
  destination binds its bucket to; a destination whose pool cannot hold them, by class or by space,
  is refused by readiness, and no plan says so before the restore starts.

Everything else Q31 decided ✅ [F93](../features/operations-and-the-real-cluster.md) built at M21:
the rolling append, the restore judged table by table, the archive of a bucket's objects with its
frame, and the named refusal of a stripe ahead of its row with `ResolveStripe`.

#### What F93 left for later

[F93](../features/operations-and-the-real-cluster.md) built M21 and left these out on purpose:

- **An operator's word on which of two verified copies to trust.** `ResolveStripe` accepts a label
  past a stripe's row that `k + f` holders agree on, or declares the stripe lost; a stripe whose
  copies each verify and disagree at the label its row names, or an erasure coded stripe whose data
  and parity disagree, can only be declared lost. Naming one copy, or the data over the parity,
  needs a resolution that rewrites the others from it.
- **A list of the stripes behind their rows.** A stripe ahead of its row is refused by name and
  counted `behind` by a scrub, and nothing names which; an operator finds each by its refusal. A
  read of the placement groups' records of them would be the list, with the sequence to resolve each
  against.
- **A move and a backfill past a stripe behind its row.** A placement group holding one waits for
  its resolution, so one unresolved stripe holds its group's move.
- **An archive read across a pool.** A bucket's objects are read by the shard leading each
  `ObjectMeta` group, one object at a time; reading a group's objects through several coordinators
  would make a backup's rate a pool's.
- **A restore that keeps object ids.** A restore mints new ones, which is right for a new cluster and
  wrong for anything outside it that stored an id; keeping them needs the destination to reserve ids
  it never minted.
- **An accepted stripe's length from its holders.** `ResolveStripe`'s `Accept` commits the row's own
  length beside the label it accepts, and an extending write whose commit was lost moved the stripe's
  length past it. A holder's `Confirm` answers no length; carrying the chunk header's stripe length in
  it would let an accept take the length its holders agree on
  ([Resolved #265](resolved/accept-counts-empty-chunks.md#still-open)).
- **The wizard's judgment of a prebuilt program's schema.** The Storage page reads a schema's buckets
  from its project's source; a draft naming a built program and no project is judged against its
  bindings alone. The admin program could be asked, as `deploy` does.

#### Rebinding a bucket on a running cluster

The policy is committed once, at bootstrap, so moving a bucket to another pool is a new cluster.
It is an admin operation on the committed policy, minting nothing new for a binding that keeps its
consumer, and it means something only once M14's pool map places a pool's chunks.

#### Guarding `crc-fast`'s AVX-512 tier

`crc-fast` `1.10.0` chooses its VPCLMULQDQ tier without checking `avx512bw`, and that tier's
CRC-64/NVME path runs a BW instruction for inputs of about 271 bytes and more
([F80](../features/object-wire.md#the-checksum)). Every CPU the lab or a cloud ships with
VPCLMULQDQ has BW, so it is inert, but a virtual CPU model offering one without the other would end
a node with `SIGILL`. The fix belongs upstream: report it, and move the pin when a release checks
the feature.

### What X12 left for M16 and M17

[X12](../object-storage/recovery-scrub-rates.md) settled how a device's background is paced and
built none of it into the engine. M16 and M17 build it:

- ~~**A pacer on the slice's executor**: a rebuild's or a scrub's piece issued only while the slice
  has no foreground operation in flight, one piece at a time, under the device's byte ceiling.~~ ✅
  Built: a rebuild's and a move's by [F88](../features/recovery-and-moves.md#budgets), and a
  scrub's, one at a time a slice and behind recovery, by [F89](../features/scrub-and-repair.md#pacing).
  The harness's gauge, entered at each foreground operation's slot and left at its end, is the
  shape (`shoal-spike/src/device/paced.rs`).
- **The background's queue**, below the foreground's, at a latency goal of 100 µs, its cpu cut in
  steps of a 64 KiB unit.
- ~~**A rotational pool's redundancy refused below two losses** unless accepted by name,~~ ✅ Built by
  [F91](../features/rotational-devices.md#pools) for a pool that says `media: rotational`. Left: the
  inventory wizard proposing 4+2 for one ([below](#what-f91-left-for-later)).
- ~~**The parity check on a sample of deep scrubs.** Its sample decided with F89, a quarter of a pool's
  placement groups a deep pass; the check is M18's.~~ Built by [F90](../features/erasure-coded-pools.md#the-scrubs-and-the-parity-check).

And what it did not settle, each to be decided before the gate that builds over it:

- **What an SSD's foreground is held to while it rebuilds** (M16). No pace that rebuilt anything
  kept the 970 EVO's p99 under twice its own, and none of either kind kept the Optane's, 86 µs at
  the read, under either line. An added latency in milliseconds is one answer. A background whose
  cpu runs on an executor apart from its slice is another, and neither was measured.
- ~~**The sample of the parity check, and how scrubs are staggered** (M17).~~ ✅ Decided with
  [F89](../object-storage/contract.md#m17-scrub-and-repair-2026-10-15).
- **Moves' budget** (M16). A move is a rebuild's shape with no decode, and no side ran one.
- **A rebuild spread over many destinations**, which the arithmetic assumes adds up while the
  network allows. The lab has one disk a host.
- **Why europa's executor starts a foreground operation 0.6 to 0.9 ms late beside its disk** with
  nothing else running, where titan's and hyperion's start 0.06 to 0.09 ms late. Not traced.

### Retiring `render` in favour of the explorer

[F29](../features/benchmark-explorer.md) is meant to become how the numbers are read, and the eleven
generated pages are meant to go. It does not replace them yet, and the gap is worth stating rather
than discovering.

What the committed pages are that a WebAssembly application is not:

- **Diffable.** A capture's effect currently shows up as a reviewable diff under
  `docs/src/performance/`. An app shows nothing in a pull request.
- **Checkable.** `render --check` is the mechanism that says the committed pages describe this tree.
  Something rendered at view time is always current and therefore never verified.
- **Deterministic, as a tested property.** The four rules in `render/page.rs` exist because the
  output is compared byte for byte. `tests/chart_geometry.rs` and `tests/css_sync.rs` are both
  SVG-shaped and neither transfers.
- **Readable with no toolchain.** The pages are legible in an editor, on a forge, in `grep` and to a
  screen reader, and the book builds from a clean checkout with no `wasm32` target and no
  `wasm-bindgen`. Every chart also carries an `aria` description, which a canvas does not.
- **Archival.** A page states the commit it was rendered against. An app renders whatever the corpus
  holds now.

So `render` does not get deleted; it gets **reimplemented on top of `explore::project`**, which is
why that function takes a `&Page` and touches no filesystem. Before that is worth doing the explorer
needs the two index sections below, the `configuration.md` *Real?* gate — a tuning table without it
is a table of noise with nine confident recommendations in it — and a static export path so that
something `--check`-able still exists.

### The index's two missing sections

[F29](../features/benchmark-explorer.md) draws the macro layer only, so
[`micro.md`](../performance/micro.md) and [`attribution.md`](../performance/attribution.md) have no
counterpart in it. Both are additive and the index is shaped for them: a new
`#[serde(default)]` section, `INDEX_VERSION` to 2, and two more arms in the projection — `gather`
already reads the hotpath and stages artifacts that a version 1 index discards, which is what makes
this cheap.

- **Attribution** needs `HotpathProfile::output` (scope, calls, percentiles, total — never
  `percent_total`, [item 53](known-issues.md)) and `StageReports`' buckets. Both are **attribution
  only**: the explorer must refuse to put a scope total on the same axis as a macro measurement, the
  same way `attribution.md` is a page of its own rather than a section beside numbers that measure.
  [F30](../features/plot-axis-units.md) is the mechanism for that refusal and the place to add it —
  a scope total gets a `Unit` and a `KeyUnit` of its own and the picker ~~disables~~ **hides** the
  rest, rather than a second rule being invented for a second layer. There is a second half of that
  mechanism now: [F31](../features/metric-availability.md) made `Index::units` read the measurement
  before calling it comparable, so a scope total also needs a `Metric` arm whose `value` returns
  `None` for a macro point and vice versa. Get that pair right and the picker, the metric list and
  `Source::series` all refuse the mixture without another rule being written.
- **Micro** needs criterion's four estimates plus `Page::repeats`, which is what the noise band is
  drawn from.

### The configuration sweep has no useful sweep view

[F20](../features/configuration-sweeps.md)'s fifty-eight arms are one grid cell —
`macro/grid/unsorted/r50/1024` — with exactly one field of the server configuration moved. So on
every one of the explorer's five sweep axes they all sit at the *same* position, and
[F30](../features/plot-axis-units.md)'s curve key separates them into fifty-eight curves of one
point each rather than one vertical stack of fifty-eight. That is honest and it is not useful.

[F32](../features/chart-line-identity.md) made it slightly less useful again, deliberately: hue now
carries the **table**, and all fifty-eight of these run against `persistent_unsorted`, so they are
fifty-eight curves in one colour separated only by a marker that wraps every six. The old rule gave
them eight rotating hues before it wrapped, which was more distinguishable and meant nothing. Neither
is a chart worth reading, and the sixth axis below is still the fix.

The timeline is the right view for them and already works. What would make the sweep view work is a
sixth axis reading the **conf knob** the sweep moves — `arms::conf_knob` and `conf_value` already
exist on the `shoal-bench` side and neither is projected into the index. It was not built because
the axis is not numeric: a durability barrier and a buffer size are a nominal and an ordinal scale,
and `SweepAxis::format` assumes a quantity. That is the real work, and it is not large; it was left
out of F30 because F30's job was to stop wrong charts being drawn, not to add a right one.

### A readout row names the line, not the workload

[F33](../features/chart-readout.md)'s readout lists every drawn line's value in the column the
pointer is over, and names each row the way the legend names it: `f28-rearchive ·
persistent_unsorted`. That is the **curve**, and a curve is several workloads wherever the sweep axis
is what separates them — which is the normal case, since a sweep is one line walking a recorded fact
across its arms. So a reader looking at a point cannot ask which arm produced it.

It was left out rather than guessed at, because `Series` carries no per-point provenance: a point is
`(f64, Option<f64>)` and the series knows its name, its capture, its hue and its mark. The two ways
to fix it are a third element on the point — the workload index, which widens every point in the
chart's hot path — or a lookup back through `Index` from `(capture, key)`, which re-derives what
`Source::series` already knew and would have to agree with `split_curves` about which arm sits where.
The second is the right one and is not small; the first is small and puts drawing state on a
structure that a live server will also have to fill.

Where the curve was already split per workload by [F32](../features/chart-line-identity.md)'s
`split_curves`, the name **is** the identifier and the question does not arise. That is what makes
this a gap rather than a defect: the case where it matters most is already covered.

### The four mandatory blocks are written in markdown and drawn as literal text

`Family`'s four blocks ([F18](../features/results-pages.md)) were written for mdbook and are full of
`**bold**` and `*italic*` runs. They are projected into the explorer's index verbatim — which is the
point, and `the_four_blocks_are_carried_whole` asserts it byte for byte — and then handed to
`ui.label` on a plain `&str`, which renders the asterisks. So the panel along the bottom of the
explorer shows `The **latency** is a service time` with the markers in it.

Found while moving that panel and folding it. Not fixed there because the honest fixes are both
larger than they look: rendering markdown means `egui_commonmark` and a dependency in a crate whose
manifest is explicit about not growing one, and stripping the markers means either mutating text
that a test asserts is carried unchanged, or teaching `render/family.rs` to hold structured spans
that both surfaces render — which is the right answer and is a day's work for a cosmetic problem.

### `theme::faded` and `INTERVAL_ALPHA` are dead

Both were written for an interval band between a workload's fastest and slowest run, and the plot
draws no such band. Nothing outside `theme.rs` names either. They are kept rather than deleted
because the band is a real thing to want — the corpus records the spread and `Metric::Spread` puts
it on the value axis, but nothing draws it *around* a line — and the reasoning in `faded`'s comment,
that a band is its line's hue rather than a neutral grey so two overlapping bands still say which
line each belongs to, is the part worth keeping. If the band is not built, delete them.

### A live view of a running server

`shoal-top` is named for what it is meant to become rather than for what it does. Every chart is
written against `index::Source` rather than against `Index` for this reason: a live trace feed is
another implementor of one trait, not a rewrite of the drawing code. Nothing has been built for it,
and the shape of the feed — whether the server pushes, whether it is the stage instrumentation
already in the tree, and what a window over an unbounded stream means for an axis that currently
holds a fixed set of captures — is undecided.

**Where the client half of this now lives.** Six of the entries below are about the client or the
wire it speaks, and they have grown a design rather than staying sketches. That design is the
[Direction](../direction/overview.md) chapter, which says how each would be built, what it would
cost, and in what order — this page still records *that* they are unbuilt, and each entry points
at the page that now carries the *how*. Nothing there is built either.

### Distribution

~~`ShardContact` has one variant:~~ Since [F38](../features/inter-node-transport.md) it has two:

```rust
pub enum ShardContact {
    /// This shard is on our current node
    Local(usize),
    /// This shard is on another node, reached over a peer link
    Remote { node: NodeId, shard: u16 },
}
```

`shoal-core/src/server/shard.rs`

~~The `match` in `Comms::send` (`comms.rs:46-58`) has one arm.~~ `Comms::send` refuses a remote
contact as `NotLocal`, and the coordinator accumulates remote shares into one forward per node
instead. Everything above it — the tablet map, `ShardInfo`, the `Join` broadcast — was already
shaped for a multi-node cluster; ~~the transport and membership are missing. Adding a `Remote`
variant is the seam.~~ ~~the transport exists and membership is missing: a node's peers come from a
static `placement` a test or the benchmark harness writes, not from anything the cluster agrees on.~~
Since [F39](../features/membership.md) a node's peers are the members the control group
committed: a `TabletMap` pushed whole from the control thread, and the `placement` block is gone.

The tablet map ([items 11, 12, 37](resolved/tablet-ring.md)) changed what this costs. Ownership is
now *stored* per tablet rather than derived from a hash, so the multi-node work is to make that
table authoritative and movable rather than to reimplement routing. Two consequences worth
knowing before starting:

- **Replication widens the stored value.** `tablets: Vec<u16>` becomes a replica set per tablet,
  primary first. On a token ring the replica set is a walk that skips vnodes belonging to a node
  already chosen and filters by rack and DC; with tablets it is simply the value. That is the
  ugliest part of the equivalent Cassandra code and Shoal does not have to write it.
- **Somebody has to own the table.** A derived mapping needs no coordination — that is the whole
  virtue of consistent hashing, and it is what is being given up. Scylla puts the tablet table
  under Raft. This is less additive than it sounds, since membership and failure detection need
  consensus anyway.

Also needed for a real cluster, and built: replication ([F40](../features/replication.md)),
membership and failure detection ([F39](../features/membership.md)) and rebalancing
([F46](../features/capacity-rebalancing.md)).

The *client* half of this is now designed separately.
[D7](../direction/shard-aware-routing.md) covers routing a query to the shard that owns its tablet
from the client rather than from a coordinator, which is a prerequisite for multi-node routing and
not a substitute for it — the transport and membership work above is unchanged by it.
*Built to the node by [F74](../features/client-routing.md); what it left is under
[Client routing](#client-routing).*

**Where the rest of this now lives.** The transport, membership, replication and failover
halves grew a design and then an implementation: the [Distributed Shoal](../distributed/overview.md)
chapter describes the cluster as it runs - the `Remote` variant is
[C2](../distributed/transport.md), the replica set per tablet [C4](../distributed/tablet-map.md),
the placement authority [C3](../distributed/membership.md), and the "actual work" the
tablet-ring page deferred is [C5](../distributed/replication.md) through
[C8](../distributed/rebalancing.md). Every milestone is delivered, M0 through M10c, as
[F36](../features/cluster-harness.md) through [F50](../features/cluster-operations.md); the
[milestones page](../distributed/milestones.md) records each gate and what met it, and
[C15](../distributed/open-issues.md) indexes what is still open. This entry no longer records
that anything is unbuilt; what each feature left undone on purpose is the lists below, which
are the record the next change starts from.

**What F50 left undone, deliberately.** Recorded here so the next milestone starts from the
list rather than from the diff:

- ~~**Issuing and distributing certificates.** A leaf is issued for a node id by the operator
  and placed by the operator; nothing mints one at first boot, since the id is minted at the
  first claim and a leaf without a node in it is refused under the binding. A `shoalctl`
  `issue` that takes the authority's key and a node id is the shape; not built.~~ **Built by
  [F51](../features/cluster-deployment.md)** for the nodes `shoaladm` (`shoalctl cluster` until [F63](../features/shoaladm.md)) deploys: the node
  program's `claim` gives the id before the first start and the deployment issues and places the
  leaf. A standalone `issue` for a node deployed some other way is still not built.
- ~~**A physical capture.** The record and the launcher exist and the launcher was proven
  against no host but by its command lines~~ - the launcher is still unproven on a real host,
  but since F51 three real hosts exist (`shoaladm/inventories/lab.yml`) and a deployed cluster
  on them is. The capture on unequal hardware, and the render of it, are still the benchmark
  host's.
- **A cluster-wide reload.** `ReloadTls` reaches the node the connection did; a fan-out that
  asks every member to reload and reports each is a loop an operator runs, and the cluster
  tab's `reload-tls` reaches one node.
- **Per-tablet readiness and a lag histogram in the cluster tab.** The frames carry a node's
  widest lag and its groups' counts; a per-tablet view needs a read the control plane does not
  answer yet.
- **A remote launcher that reads the host's own configuration.** The remote `shoal.yml` is the
  operator's to write with local storage paths; the launcher copies the staged file and nothing
  else, and refuses a build that is not its own by digest.

**What F55 left undone, deliberately.** Recorded here so the next change starts from the list
rather than from the diff ([F55](../features/cluster-upgrade.md)):

- **A schema, archive or marker upgrade.** `shoaladm upgrade` replaces the program only. A schema
  change is still a new cluster and a restore, and a format change has no migration in place.
  An append of tables or buckets is an upgrade from M21 ([Q31](../object-storage/contract.md#q31-a-schema-change-a-backup-a-restore-and-force_recover-2026-10-17)),
  and `upgrade` connects with the admin program it replaces.
  The upgrade's gate and waits are where a migration step would go.
- **Configuration and unit changes.** The rendered `shoal.yml` and the unit are left as they
  are. A `--reconfigure` that re-renders both from the inventory needs the claim's identity
  and a leaf that is still valid, and neither changes, so it is mostly plumbing.
- **Failure domains.** ~~The inventory has no rack or zone, so the upgrade~~ Since
  [F81](../features/failure-domains.md) an inventory names each node's host, and since
  [F83](../features/rack-and-zone-domains.md) its rack and zone, and the upgrade still
  restarts one node at a time where runbook 7 allows a whole domain at once. On the lab every
  node is a host of its own, so a domain at once is a node at once; a host of several nodes, or a
  rack, would be the case that saves time.
- **A grace hold for an up member.** `Maintenance` suspends only a grace that is already open,
  so nothing stops a short `auto_remove_after` from expiring during a restart. A
  `Maintenance` that marks an up member as expected down would close this, but it is a
  control-state change.
- **More than one `.prev`.** One generation is kept. A numbered history would need a policy
  for how many to keep and a way to name which one to roll back to.

**What F52 left undone, deliberately.** Recorded here so the next change starts from the list
rather than from the diff:

- **Partitions and bytes before compaction.** Both come from the archive map, so a row counts
  once the compactor archives it; a freshly written or freshly fed node reads low. Counting the
  resident partitions no archive names yet is the shape, and has to agree with the map on a
  partition that is both.
- **Ephemeral tables' size.** They have no archive map and report no partitions or bytes; their
  write rates are counted. A resident count per group from the partition maps is the shape.
- **Catch-up bytes over the log.** Stream rates are snapshot bytes; a learner fed by
  `AppendEntries` shows little stream, and a plan's current throughput reads low for it. The
  replication lane's own byte counters per group are the shape.
- **A standalone node's write rates, by table.** ~~A standalone node refuses admin requests, so it has no
  `Stats`, and shoalctl's [sidebar](../operations/shoalctl.md#what-each-table-and-bucket-holds) has nothing to say of its tables.~~ It
  answers `Stats` about itself since [F182](../features/standalone-stats.md) (2026-12-26). What is left is each table's writes, which are counted where a
  group applies them, so they read zero there. Counting at
  `tables.handle` is the shape. It adds work to every write, so it wants a before and after on the lab.
- **The bench over a standalone node.** [M24's lab exit](../future-work/scans/m24-exit.md) (2026-11-12) met
  two things in its way. ~~A standalone node's scan, step and eviction figures are read only in process
  (`ShoalPool::read_verb`), so the exit's node, `m24-node`, wrote them to a file each second.~~ They are in its `Stats` since
  [F182](../features/standalone-stats.md). What is left:
  `shoaladm bench` cannot drive a client's scan beside a cell. It scans by the admin walk, and
  `--addr` refuses every event, which is why that exit has a driver of its own. A `scan` event that takes the client's driver would let
  the bench run that exit.
- **An export.** The figures are a read a tool polls, not a metrics endpoint; a Prometheus or
  OTLP exporter reading the tracker's output on the control thread is the shape
  ([Observability](#observability)).
- ~~**Latency beside the rates.** The server counts what it applies, not how long a client
  waited; the bench's `p99_ratio_permille` stays the one measure of what a rebalance costs the
  foreground.~~ **Done** by [F65](../features/query-figures-home-tab.md): every node counts
  what its clients were answered, by kind, and how long they waited, as p50 and p99 over about
  ten seconds, and `shoaladm stats` opens on a home tab that charts them. The bench's
  `p99_ratio_permille` is still the measure a capture judges a rebalance by, since the node's
  figures are a trailing window and not a capture's distribution.

**What F51 left undone, deliberately.** Recorded here so the next change starts from the list
rather than from the diff:

- **Client-facing TLS.** A deployed cluster's peer lanes are mutual TLS; `networking.tls` for
  clients is not rendered, so a client and the admin's SCRAM exchange cross the network in
  plaintext. The authority the deployment already keeps could issue the listener's leaf.
- **More than one node per host.** The inventory refuses two nodes on one address, since the
  ports are the deployment's, not the node's. Per-node ports would lift it.
- **Rendering the rest of `cluster:`.** Only the keys a deployment has to set are rendered, plus
  `migration.retire_after`, which bounds how fast `add --rebalance` finishes; every other tuning
  key stays at its default. A passthrough block in the inventory is the shape.
- **Removing one node.** `destroy` is the whole cluster; one node leaves by runbook 4 through the
  cluster tab. A `cluster remove <node>` that decommissions, follows the plan and deletes the
  unit is the shape.
- **Building the program.** The inventory names a program the operator built for the oldest
  cpu; the deployment refuses a wrong one at the claim by its SIGILL rather than building one.

**What F53 left undone, deliberately.** Recorded here so the next change starts from the list
rather than from the diff ([F53](../features/inventory-wizard.md)):

- **Per-table storage in an inventory.** The engine takes `storage.tables.<name>` with its own
  latency and throughput paths. An inventory renders only the default pair per node, so every
  table of a node shares its two directories. A `tables:` map under each level's `storage` is
  the shape, and its roots would have to join `NodeStorage::roots` in the engine's order.
  The object storage plan gives an inventory `devices`, `pools` and `buckets`
  ([S4](../object-storage/pools-and-devices.md#inventories)), which is a different thing: a
  device is not a table's path, and this entry stays open beside it.
- **Moving a deployed node's storage.** Its directories are rendered at `bootstrap` or `add`,
  and an edited inventory describes directories the running node does not use. A
  `cluster restage <node>` that stops the node, moves its roots and renders the file again is
  the shape. Until then a node's storage changes by `destroy` and a fresh deployment, or by
  removing it and adding it back.
- **Keeping an inventory's comments through `--from`.** The wizard re-serializes the parsed
  inventory, so every comment in the source (`lab.yml`'s notes included) is dropped and every
  default is written out.
- **Judging a node's resources against its probe.** A probe reports a host's cpus, memory and
  free space, and nothing compares them to the cores and memory the node is given or to a
  minimum free space.

**What F49 left undone, deliberately.** Recorded here so the next milestone starts from the
list rather than from the diff:

- **Shipping, retention and age of a backup.** A backup's files land on each group's
  leader's own disk under the path given; copying them out of the failure domain, keeping N
  of them, and tracking the age of the newest are the operator's, and C9's RPO/RTO
  objectives have nothing to read yet. A `backups` policy with a destination and a keep
  count is the shape; nothing is built.
- **A point-in-time or partial restore.** A restore is once, into an empty new cluster, of
  every table the files name. Restoring one table into a populated cluster, or a set of
  backups to a point between them, needs a merge rule the record does not have.
- **A recovery to more than one survivor.** `force_recover` keeps the node it runs on and
  nothing else; two survivors with the same history would still have to be recovered one at
  a time, the second joining as a fresh identity. A recovery that names several survivors
  and reconciles their logs is the general membership problem with no quorum to solve it,
  and is not scheduled.
- **A set the survivor never held.** With more nodes than the factor, a set every member of
  which was lost is gone and its `Remove` plans stay blocked; the page says so and a
  restore from a backup is the answer. A recovery that seeds such a set from a backup file
  in place is not built.
- **The backup arm at full scale.** `macro/cluster/background/backup` ran at smoke scale on
  the development host to prove it runs; the number is the benchmark host's. A restore is
  priced by nothing.
- **An export unit test beside the fixture.** `export_archives` has no test in `shoal-core`,
  since no schema lives there; the fixture's migration test is the test. A `shoal` integration
  test that exports a two-executor directory and reads the file back with `SnapshotReader`
  would cover the storage step without a cluster.

**What F48 left undone, deliberately.** Recorded here so the next milestone starts from the
list rather than from the diff:

- ~~**An optional capability.** `Negotiated::has` is the gate and `REQUIRED_CAPABILITIES` is
  every bit that exists, so nothing is optional and the gate has nothing to gate. The first
  feature that wants to be spoken to a peer without it is the one that leaves its bit out of
  the required set and gates at the place it is acted on; the shape is there so that it costs
  no version bump.~~ The first is `CAP_PRE_VOTE_V1`
  ([Resolved #144](resolved/post-heal-elections.md)), with no version bump.
- **A schema change as a rolling operation.** Explicitly unsupported: a join with another
  `schema_id` is refused and the path is a new cluster and a restore of a backup or an export
  ([F49](../features/backup-and-recovery.md)), ~~which the restore refuses as built
  ([item 255](resolved/restore-judged-by-table.md))~~
  which judges each table by its own fingerprint since F93
  ([Resolved #255](resolved/restore-judged-by-table.md)). A schema id that names a *compatible* change -
  a field added with a default - would need the derive to fingerprint compatibility rather
  than identity, which is a design and not a gap. ✅ The design, for one kind of compatible
  change, is [Q31](../object-storage/contract.md#q31-a-schema-change-a-backup-a-restore-and-force_recover-2026-10-17)'s: a table or a bucket appended to a schema, judged by the schema's
  lineage, the id of every prefix of its fields, and committed by `ExtendSchema`, ~~built at M21~~
  ✅ built by [F93](../features/operations-and-the-real-cluster.md). A
  field added to a row is not one: it changes its table's row, and stays this entry's.
- **A marker format migration in place.** The refusal now says a marker is never migrated in
  place and where the way out is. Deliberate, and the same answer as the schema.
- **Healing the records before an activation.** A record persisted by a build from before
  the wire fields reads the floor until an activation writes the reported versions into it;
  `Members.wire` folds in what the node heard on its own links and, on the leader, the
  reports, and the activation never relies on the records. A leader that re-observed every
  member it heard a different version from would converge the views earlier, at the cost of
  a log entry per member per upgrade; not built, since the view is honest where an operator
  asks and the judgment does not need it.
- **A previous-binary run in the count.** `rolling_upgrade_from_previous_binary` runs when
  `SHOAL_PREVIOUS_TEST_BINARY` names a build and skips by name otherwise; it was run once,
  against the binary of the commit before F48, and passed. A CI job that builds the previous
  tag's fixture binary and sets the variable is the piece that would make it a standing test.
  ~~Before it is one, the row has to learn the previous build's newest version: it expects an
  upgraded node to speak `MIN_PEER_VERSION` to a node still on the previous build, which held only
  while the previous build's newest was the floor, as F48's 4 was. A link speaks the lower of the
  two builds' newest (`PeerHello::negotiate`), so against a build of 16 the row would read 16 where
  it expects 4.~~ Found by reading while wire 17 came in with [Resolved #336](resolved/restore-drives-fenced.md),
  which ran the in-tree pinned rows instead (`rolling_upgrade_survives_operations_and_failure`,
  `mixed_versions_exchange_real_cluster_operations`). The row learns it since
  [O214](optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll): it asks a node still on
  the previous build its `newest` (`WIRE`) and expects the lower of the two on each link, the floor where a build too
  old reports none. Against the commit before O214 (wire 27) it read 27 where it had expected 4, and failed so; it
  then passed, the cluster rolled to 28 and activated it. Only the CI job is left.

**What F47 left undone, deliberately.** Recorded here so the next milestone starts from the
list rather than from the diff:

- **Per-tablet hosting on a cluster node.** A cluster node deals slots, so twelve slots on
  eight executors is four executors with two and four with one; a per-tablet deal would be
  exact but a replication frame names a slot and no tablet, and the listener has no group's
  tablets to dispatch by. The per-slot balance is the price of dispatch without a map.
- **Slot growth.** `cluster.slots` is fixed at the first claim and bounds the executors; a
  node that needs more than it claimed is replaced onto a fresh identity by M9b's `Replace`.
  Growing the slots in place is re-cutting every set on every peer, which is M9a's move for
  every set at once and was not built as a local operation.
- **A byte-weighted deal.** `Hosting::plan` deals by count; the reported archived bytes per
  tablet that the planner already reads could weight it, so a shrink lands the heavy tablets
  apart. Deterministic only if the weights are recorded on the manifest, which is the piece
  that was not built.
- **A live rehome without a restart.** The rehome runs under the directory's lock before any
  shard starts; moving a slot between executors while serving is a same-node move under
  writers, which is M9a's phases on a local lane, and nobody has asked for the start time it
  would save ([O59](optimizations.md#o59-the-rehome-runs-on-one-core-and-blocks-the-start)).
- **`storage.tables` roots in the crash matrix.** The rehome moves a table's files under the
  table's own settings, but every crash test runs one root; a second root is marked and locked
  since [Resolved #43](resolved/marker-every-root.md) and still untested under a crash, and a
  second root on another device twice so.
- **A growth arm and a standalone arm.** `macro/rehome/shrink` prices a cluster node's shrink;
  a growth's donor keeps its dead records ([O58](optimizations.md#o58-a-rehomes-moved-records-are-copied-and-a-donors-archives-keep-the-dead-ones))
  and a standalone node's fold of intent logs is never priced.

**What F46 left undone, deliberately.** Recorded here so the next milestone starts from the
list rather than from the diff:

- **Per-device and per-pair budgets.** `stream_bytes_per_sec` is one bucket per sending node
  across every stream; a node with two storage devices shares it, and a pair has no budget of
  its own beyond the destination shard's `concurrent_streams`. The device behind a table's path
  is not something the configuration names, though since [F82](../features/root-capacity.md)
  every root's report says which device it is on (`RootCapacity::device`), which a budget for
  each device could be keyed by. ~~The bucket is in fact built for each shard and not
  for the node:
  [item 204](resolved/stream-budget-a-nodes.md).~~ It is one a node since
  [Resolved #204](resolved/stream-budget-a-nodes.md).
  A budget for each device is designed for a storage pool's devices in
  [S10](../object-storage/recovery.md#budgets); a table's streams would still share what they
  share today.
- **A budget that adapts to the foreground.** [C8](../distributed/rebalancing.md#transfer-budgets)
  asks for background work reduced when the foreground's tail or a replica's lag passes a
  threshold; the budget is a constant, and the envelope is what the arms measure under it.
- **A replication factor change**, and with it a decommission from three nodes to two at a
  factor of three, which stays blocked by name. `SetReplicationFactor` is not an operation.
- **`SetPolicy` for the grace.** `auto_remove_after` is the bootstrap's; changing it is a
  bootstrap, and it is not per member.
- **Cancelling a `Decommission`, or undoing a removal.** A leaving member goes back to a plain member only
  when its plan fails, and a removing one never; there is no operation that takes either back. Planned on 2026-12-30
  as the filesystem plan's `undo-removal`, after the tmdb cluster was rebuilt to clear a member stranded so
  ([item 573](known-issues.md#573-a-grace-past-its-end-records-an-expiry-plan-no-member-can-carry-out-and-strands-the-member)):
  an admin's `Readmit { node }`, under a wire of its own, that cancels every plan naming the member and makes it a
  member again, judged safe only while every set it is still in holds its copy caught up and no move of those plans is
  between configurations. A tombstoned identity stays gone, and rejoins under a new one
  ([F56](../features/cluster-rebuild.md)).
- **Resident bytes as a weight.** A set is weighed by its archived bytes; a fresh learner's
  rows and a volatile table's weigh nothing until a compaction, and a volatile group reports
  zero.
- **A plan preview.** The record's first steps and blocked reason are the preview; there is no
  dry run.
- ~~**The failure domain.** C8's placement priorities name it; a member has no domain and the
  planner spreads by node alone. Now a required prerequisite of object storage: a failure
  domain on a member lands at the start of the gate that places stripe chunks
  ([S1](../object-storage/prerequisites.md#required)), and
  [S5](../object-storage/placement.md#failure-domains) is the first thing that reads it. Where
  it comes from was decided on 2026-10-03 (`cluster.failure_domains: {host: <name>}`, the host
  defaulting to the OS hostname); whether placement reads it waits on Q19 placement reads
  it: X2 decided that a pool under a host domain never puts two chunks of a stripe on one host
  ([Q19, in part](../object-storage/contract.md#q19-in-part-placement-2026-10-03)).~~ Built by
  [F81](../features/failure-domains.md): a member's host is on its committed record, the
  planner's drain prefers a destination on a host the set does not stand on and its rebalance
  never lowers a set's hosts, and voter promotion prefers a learner on a host no voter stands
  on. What F81 left is below.
- **Spreading by host on its own.** F81's planner prefers a new host when it moves a set, and
  no plan moves a set for its hosts alone: a set already doubled on a host, or a voter seat on a
  doubled host, stays until a drain or a rebalance moves it. A `Spread` plan that moves the
  copies sharing a host, one a set, and a voter swap the leader drives when a learner on a new
  host is up, would finish the job. Neither is needed while the lab's three hosts hold every set.
  Since [F83](../features/rack-and-zone-domains.md) the same is true of a rack and a zone, and
  such a plan would judge every level, widest first, as the drain does.
- **`Initialize` in host order.** The placement rule's sets are windows over the initialized
  order ([C4](../distributed/tablet-map.md#the-placement-rule)), so two nodes of one host side by
  side in it are in the same sets. `shoaladm` initializes in inventory order; ordering the list so
  neighbours stand on different hosts, where they can, is a change to the tool, not to the rule,
  and no group identity moves for it. Since F83 the order would interleave zones, then racks, then
  hosts.
- **A field for the failure domain in the inventory wizard.** It carries `failure_domains` on a
  node or a group through an edit unchanged and has no field to set one, as for `lead_weight`.
  Since F83 that is a host, a rack and a zone, none of which it has a field for.
- ~~**A level above the host.** `cluster.failure_domains` refuses `rack:` by name, and the record
  is a map of levels so a rack is another key
  ([S1's optional row](../object-storage/prerequisites.md#optional)). It waits on a deployment
  with a rack to name.~~ Built by [F83](../features/rack-and-zone-domains.md): a zone and a rack
  above the host, named per node or per group, committed on the record, shown in `status`, read by
  the planner and promotion widest first, and accepted in a pool's `failure_domain`. What F83 left
  is below.
- **The nesting checked by the engine.** Only `shoaladm`'s `validate` refuses a host in two racks
  or a rack in two zones. The control leader sees every committed record and could report a
  hierarchy that does not nest on `Members`, beside the members it names. It should report it, not
  refuse it: refusing an observation would leave a node unobserved for another node's mistake
  ([F83](../features/rack-and-zone-domains.md#alternatives-rejected)).
- **A pool under a level nobody names.** A member that names no rack stands in its host's rack, so
  a pool under `failure_domain: rack` on a cluster that names no rack would place by host. Whether
  M14 refuses such a pool by name, as it refuses one wider than its domains, or places by the
  fallback and says so, is M14's to decide, beside its feasibility check
  ([S4](../object-storage/pools-and-devices.md#what-a-node-checks-before-it-serves-a-pool)).
- **A hotspot threshold**, Q8's last half: a single hot partition is as indivisible as C8 says.

**What F82 left undone, deliberately.** [F82](../features/root-capacity.md) reports every storage
root and judges a move on every root it writes. Decided with the user on 2026-10-12, these were
left:

#### The append reserve on a node's other roots

`replication.append_reserve` ([Resolved #156](resolved/wal-failure-stops-the-node.md)) reads the
root the WAL is on, and a node whose archive root fills goes on leading. Under the reserve a node
hands on its leads because a WAL write that fails stops the node. A full archive root is a
compactor's problem: a compaction that fails after writing ends the compactor
([item 91](known-issues.md)). Taking the least free of every root in `check_disk` would make a node
lead nothing for its archive disk too. That is a change of what the reserve means, and it costs a
few `statvfs` a second a shard. It waits on item 91's fix, which decides what a full archive root
should do to a node.

#### A table's own root charged its own bytes

The planner charges every root of a destination the whole set's bytes, by its uses. A table with
a pair of its own (`storage.tables`) holds only that table's share of a set, so a root of its own
is charged more than lands on it. Charging it its table's share would need each table's bytes in
the report and each table's roots at the planner. No deployed node has such a root, since
`shoaladm` renders no `storage.tables`.

#### A device counted once

Two roots on one filesystem are judged one at a time against the same free bytes. A move whose
partial and archives share a device needs the stream twice, and is checked for it once:
[item 233](known-issues.md#233-a-snapshot-install-holds-its-stream-twice-and-the-reserve-check-counts-it-once).
Every root's `device` is reported so that the fix can group roots by it.

**What F45 left undone, deliberately.** Recorded here so the next milestone starts from the
list rather than from the diff:

- ~~**Transfer budgets.** Bytes per second per source, destination and device, a disk reserve for
  the old and new generations, and a blocked reason when reserves are short
  ([C8](../distributed/rebalancing.md#transfer-budgets)). A move feeds its learner as fast as the
  bulk lane runs and `catchup_lag` is the only pacing. M9b.~~ Built by
  [F46](../features/capacity-rebalancing.md): one token bucket per sending node, a stream cap
  per receiving shard, a disk reserve checked by the planner and the receiver, and a plan
  blocked by name. Per device and per pair are not built - see below.
- **A per-tablet snapshot.** A learner is fed the whole group's cut, every tablet the set
  shares, and one inside the retained log is fed a cut anyway when the leader has one newer
  than its purge point ([O55](optimizations.md#o55-a-learner-inside-the-retained-log-is-fed-a-snapshot-when-the-leaders-cached-cut-is-newer-than-its-purge-point)).
- **Same-node moves, replication factor changes and an operator-chosen destination shard.**
  A move is one member replaced by another in place, on the shard the rule gives the set's
  first tablet; a set's shard on a node is not a choice yet, and the factor is the policy's.
  ~~M9b for the factor~~ the factor stayed the policy's at M9b - see below - ~~M9c for the
  shard~~ at M9c the shard a peer names is a slot that never moves, and which executor hosts
  it is the node's own ([F47](../features/local-rehome.md)); a set's slot on a node is still
  the rule's.
- **A second forward hop with a relayed answer.** A stale route is refused by the node that
  meets it and sent once more by the origin; a middle node relaying a third node's answer would
  reach the same holder in the same round trips and needs a frame path nothing else does.
- **A stream retry.** A move whose snapshot transfer fails inside `cluster.migration.timeout`
  is fed again by openraft's own backoff; past the timeout the move fails and is asked again.
- ~~**A move of a node's every set at once**, which is the rebalancer's plan rather than an
  operator's request. M9b.~~ Built by [F46](../features/capacity-rebalancing.md) as a plan
  whose steps are moves, one per member at a time under `cluster.rebalance.moves_per_node`.
- **A cluster-wide retirement grace.** `retire_after` is a node's setting; a stale router's
  window is the source's.
- **Apply-time expiry.** Expiry is judged on the coordinator's own replica; a replica that has
  forgotten more refuses more. Making the watermark deterministic across replicas would need it
  in the log.
- ~~**A volatile group that loses a majority's memory at once** elects an empty leader over a
  full survivor.~~ An empty copy that held the group before neither initializes it again nor
  grants to an empty candidate, so the survivor leads
  ([Resolved #109](resolved/volatile-majority-loss.md)). Since
  [Resolved #142](resolved/volatile-amnesiac-vote.md) it grants no vote at all for two election
  timeouts, so one member's lost memory cannot elect a follower missing what it committed.

**What F44 left undone, deliberately.** Recorded here so the next milestone starts from the
list rather than from the diff:

- **Routing around a quarantined copy per table.** The map names the quarantined group's
  tablets on the member, and the ring is per tablet, so a holder is passed over for every
  table's reads of those tablets while the refusal at the holder is exact. A ring per table is
  what would narrow it, and nothing else on the read path is per table yet.
- **A digest kept in the map.** A scrub reads every archived partition of a group once per
  pass ([O54](optimizations.md#o54-a-scrub-reads-every-archived-partition-of-a-group-once-per-pass));
  an incremental per-partition digest the compactor writes beside each entry would make a
  pass a walk of the map - and would be a digest the compactor computed, which is not evidence
  against the compactor.
- **A default for `scrub_interval`.** Off until the background arm has run at full scale on
  the benchmark host; the smoke run priced the loop's hashing and not the disk.
- **A volatile copy's repair under test.** `QuarantineAction::Rebuild` restarts an ephemeral
  group empty for its leader to feed, and no fixture test drives it, since every fault verb
  needs an archive to fault; a fault verb over an ephemeral table's resident partitions would
  be the test.
- **A sorted table's canonical cut under the fixture.** The fold is unit-tested and the sorted
  table's cut runs in no fixture test, the schema having no persistent sorted table; adding
  one changes every cluster test's group count, which is why it was not.
- **The archive generation on the record.** `Repaired` carries the boundary and the verified
  index; the compactor tracks no generation number to carry.
- **A rebuild-by-scan of a lost map.** The header and the size prefix now make an archive
  self-describing, which a scan needs; the scan is still not written
  ([archive checksums](#archive-checksums)).
- **Retrying a scheduled scrub refused stale.** The proposal carries the map's version and a
  version that moved between the tick and the commit refuses it; it waits for the next
  interval rather than being sent again.
- **Item 99's remainder.** A log truncated to a shorter one that still holds frames is fed by
  the leader as a reversion and counted by nobody
  ([Resolved #99](resolved/durable-log-reversion.md)).
- **The background arm at full scale.** Smoke scale on the development host showed the shape
  with every partition resident; the capture is the benchmark host's.

**What F43 left undone, deliberately.** Recorded here so the next milestone starts from the
list rather than from the diff:

- **A snapshot per tablet.** A snapshot is per group, and a group is every tablet a replica
  set shares, so a returning node installs the whole table on the placements where every
  tablet is on every node. A move ~~or a split (M9a) is what would need~~ feeds its learner the same whole cut ([F45](../features/replica-migration.md)), and a split would need a narrower one; the
  file's records are keyed by partition hash with the tablets in the manifest, so a per-tablet
  filter is a reader change rather than a format change.
- **Pinning the archives instead of copying them.** The cut writes every record into one file;
  the archives could be pinned and streamed in place
  ([O52](optimizations.md#o52-a-snapshot-copies-every-record-of-the-archives-into-one-file)).
- **A partial that survives a receiver restart.** The assembler's state is in memory, so a
  receiver that restarts mid-stream starts the stream over; writing the received prefix's
  extent beside the partial would let it resume
  ([O53](optimizations.md#o53-the-assembler-keeps-a-map-of-received-chunks-and-forgets-them-on-a-restart)).
- **A time budget for retention.** `retained_bytes` is bytes of sealed WAL; a budget in
  seconds is the other half of what Q9 asked for and nothing reads a segment's age.
- **Telling a stream that cannot keep up to stop.** A member fed snapshots faster than it can
  install them is fed another; nothing counts the repeats per member or refuses past a count.
- **A returning node's own retry table under test.** The identity test goes through the
  leader; a test that makes the returning node lead its group after the install would exercise
  the reseeded table itself.
- **The catch-up arms at full scale.** Smoke scale on the development host showed the shape
  and no catch-up, since the outage outlasts the absence there; the capture is the benchmark
  host's, and a smoke schedule long enough for the survivors to serve writes while the node is
  away would be a third arm rather than a change to these two.
- ~~**Item 106.** A member isolated on every lane long enough to inflate its term trips an
  openraft debug assertion in the control plane when healed.~~ A member that can reach nobody
  stops standing ([Resolved #106](resolved/isolated-member-term-inflation.md)); ~~pre-vote, which
  would cover a partial partition too, is still unbuilt~~ pre-vote, which covers a partition by
  dropped packets and a partial one too, is built ([Resolved #144](resolved/post-heal-elections.md)).

**What F42 left undone, deliberately.** Recorded here so the next milestone starts from the
list rather than from the diff:

- **Moving leadership.** Toward a reader, back to a returning node, or off a node that leads
  too much: an election puts it where it puts it and nothing transfers it. openraft has
  `trigger().transfer_leader()`; what is missing is the policy that would call it, which is
  M8's repair or a load-aware transfer C7 schedules separately.
- ~~**Identity expiry.** `retry_floor` is on the checkpoint and nothing reads it; an identity
  below the floor is applied as new. M9a's `retry_identity_survives_snapshot_and_migration`
  is the test that will read it, and the answer for an identity below the floor should be a
  refusal by name, not a second apply.~~ Built by [F45](../features/replica-migration.md): the
  refusal is by name, `IdentityExpired`, judged before proposal against the identity's own
  time and the table's eviction watermark rather than the floor, which an identity a client
  holds cannot be compared to.
- **A stream retry.** `stream_with` ignores `retry`: a bundle that is open-ended has no answer
  to compare a second attempt against, and the ordered stream would have to know which indices
  the caller already saw. The single-bundle retry covers `send_one_with` and `exec_with`.
- **A coverage list on the response frame.** Still the slot on the coordinator; still nothing
  reconciles across shares.
- ~~**A shorter failover window.** The follower lease is `election_timeout_max`, twice the
  base, so a failover takes two to three times the base.~~ **Built as [F62](../features/failover-window.md)**
  in round 16 of the cluster testing: the lease is the base and the window one and a half to two
  bases. What stands of this entry: openraft ~~has no pre-vote and~~ has
  pre-vote, now on ([Resolved #144](resolved/post-heal-elections.md)), which protects a leader
  rather than replacing one faster, and has no way
  to expire a follower's lease early; a link that dropped could be a hint to elect, but the
  other followers would still refuse the vote inside their lease.
- ~~**A returning leader's own re-election.** Refused by the same lease until it lapses;
  a hop that lands on a member that is `Electing` could be answered `NotLeader` at once rather
  than waiting the election out, which would make the returning node's window a burst of
  refusals rather than a stall.~~ Both built by
  [Resolved #103](resolved/returning-leader.md).
- **The transport's floor is the file's.** `reconnect_min` bounds how long a hop to a dead
  peer waits; it is not on the map, so two nodes can disagree about it where they cannot about
  the failover base.
- **A pause and a partition arm.** The failover arm kills; the fixture pauses and partitions.
  A capture of either is a second and third arm on the same harness, with the fault kind on
  the record already.
- **A retrying client's view of the same fault.** The arm's client does not retry, on purpose;
  the arm that drives with `identity` and `retry` measures how well the retry hides the outage
  and belongs beside this one.

**What F41 left undone, deliberately.** Recorded here so the next milestone starts from the
list rather than from the diff:

- ~~**A read retry within its budget.** The attempt is minted per bundle on the coordinator and
  echoed by every share, so a late one is dropped by identity; nothing reroutes yet. The reroute
  has to invalidate the old attempt's slots and re-forward the bundle's bytes, which is M6's
  retry work beside the write retry.~~ Built by [F42](../features/primary-failover.md), under
  the same attempt and slot rather than a new one: a share the link never wrote was never
  seen, so the slot still waits for exactly it.
- **A coverage list on the response frame.** Coverage is the slot on the coordinator, and no
  reply is built from fewer covered slots than slots; the client sees a complete answer or one
  error and cannot see which partitions were covered. It would ride the response under the same
  capability bit the token section does, once something reconciles across shares.
- **`Primary` as a routing choice.** Not a level, decided under Q5 ([C13](../distributed/protocol.md#q5-at-m5));
  "execute the share at the leader" is a third arm of the match in `await_read_barrier` and
  additive, for a caller that would rather pay the hop with the rows than with the barrier.
- **A read arm with a write background.** The three read arms carry no writes on purpose, so the
  barrier's cost is not inside a difference that also holds follower lag; the arm that reads
  under a write stream belongs beside the open-loop capacity schedule above and reads the same
  way.
- **A sorted table in the fixture.** A third table is nine more groups a node at a factor of
  three on every fixture test's start; the limit proof in `responses.rs` and `sorted.rs`'s own
  limit tests cover the sorted shape ~~until M9a needs a second persistent table anyway~~; M9a moved the fixture's two tables and needed no third.
- **Drawing the two wait stamps.** `StageStamps` carries `barrier_wait` and `apply_wait` since
  F41 and the stage report renders neither, so the read arms stay out of the stage layer; the
  waits are on `cluster.reads` instead, summed and per node. Rendering them is the one change
  that would put the arms into `STAGED_WORKLOADS`.
- **Moving leadership toward a reader.** A strong read through a follower hops to the leader on
  every read; nothing transfers leadership. ~~M6, with the failover work that decides where
  leadership lives.~~ M6 decided it stays where the election put it; see F42's list below.
- **Cancelling a barrier's work at the deadline.** A read that times out is answered and its
  wait task finishes on its own; ~~the `Cancel` question below covers what stopping it would buy~~
  since [F75](../features/client-cancel.md) a read its client cancelled is refused once its waits
  are over, and the wait task still runs to its deadline
  ([below](#what-f75-left-undone)).

**What F40 left undone, deliberately.** Recorded here so the next milestone starts from the
list rather than from the diff:

- ~~**Installing a snapshot.** A member behind its leader's purge point is refused by name over
  the replication lane and in the state machine; M7 transfers the archives, and until then
  `retained_entries` is the whole catch-up budget.~~ Built by [F43](../features/node-recovery.md):
  a snapshot per group, streamed over the bulk lane and installed under a marker, with
  `retained_bytes` bounding the sealed WAL.
- ~~**A durable low-water mark for the retry table.** Dedup is a 4096-entry LRU per group, in
  memory, rebuilt from the log on restart; an identity older than that is applied as new. M6.~~
  Built by [F42](../features/primary-failover.md): `retries.bin` beside the checkpoint, the
  floor on it; expiry is ~~M9a's~~ [F45](../features/replica-migration.md)'s.
- ~~**Stepping an isolated leader down at its lease.** It learns it is not one when its lease
  expires and a write through it before then is `OutcomeUnknown` at the write deadline; M6 turns
  that into `NotLeader` at the lease.~~ Built by [F42](../features/primary-failover.md) as a
  judgement rather than a step-down: a lapsed lease is `NotLeader` before anything is appended.
- **Moving leadership back, or the write ring with it.** The placement primary is preferred
  at first start by a head start and by nothing after; ~~a node holding no replica of a tablet
  routes its writes to the primary's node whoever leads. ~~M5 and~~ M6; M5 left it where it was.~~
  since [F42](../features/primary-failover.md) a non-holder routes by health, `Up` first.
  Leadership itself is still not moved, on purpose; see F42's list below.
- **An open-loop capacity arm.** The three arms are closed loops at one depth, which cannot
  expose an overload pause or a lag that grows; the schedule C10 asks for, with completion
  against scheduled issue times, is the arm that would.
- **The one-node overhead series at matched shards.** `overhead/nodes/3` runs three shards a
  node where `nodes/1` runs twelve, because the machine has eleven free cores; a `nodes/1`
  twin at three shards would make the series a series.
- **A live fold of the replication report.** A peer's control plane folds what its shards sent
  on the last tick, so an admin read is a tick behind, and since
  [O199](optimizations.md#o199-a-shards-tick-builds-its-whole-replication-report-on-the-loop) the
  steps a report is built in besides; the harness sleeps two ticks before it reads. A read that asks the shards would be exact.
- **`All` from a notification rather than a poll.** The proposer polls the group's metrics
  until every voter's matched index covers the entry; correct, and a poll.
- **A unit test of the command encoding across the two storage engines.** It holds by
  construction - the ephemeral table is the persistent one with `NoStorage` - and the fixture's
  `volatile_replication_uses_common_encoding` tests it on the wire.

**What F39 left undone, deliberately.** Recorded here so the next milestone starts from the list
rather than from the diff:

- **Per-tablet map records and deltas.** The map is an ordered node list pushed whole, which the
  fanout spike prices at under 16 KiB for sixty-four members; ~~per-tablet records arrive when a
  tablet can move (M9a)~~ a record per set that moved arrived with [F45](../features/replica-migration.md), and a delta arrives when a whole map is too large to push.
- ~~**A second `Initialize`**, and placing anything on a node admitted after the first. M9a.~~
  Built by [F45](../features/replica-migration.md): a node admitted after the placement is
  placed by a `Move`, which brings it into a replica set under a data configuration; a second
  `Initialize` is still refused, naming the move.
- ~~**Grace expiry, `Leaving`, `Removing` and removal.** A `Down` episode is minted and committed
  so that M9b has something to name; nothing acts on it.~~ Built by
  [F46](../features/capacity-rebalancing.md): the grace is counted in committed increments and
  expires into a removal plan, `Leaving` and `Removing` are phases beside the health, and a
  removed identity is tombstoned.
- ~~**The certificate-to-node binding** the `shoal-node://<id>` SAN is written for. Q11's identity
  half is the incarnation; the certificate half is still unread.~~ Bound by
  [F50](../features/cluster-operations.md).
- **A detector grace that is a setting** rather than five intervals, and the `Detector` view on a
  follower meaning more than its local table.
- ~~**A refusal kind beside a refusal's reason**, so an admin client gets a code rather than a
  sentence to parse.~~ Built by [Resolved #98](resolved/admin-refusal-kinds.md).
- ~~**A data quorum that refuses writes a partitioned leader's stale map admits.** M4's.~~
  Built by [F40](../features/replication.md): the write is proposed to a group that cannot
  commit it and is answered `OutcomeUnknown` at the deadline.

**What F38 left undone, deliberately.** Recorded here so the next milestone starts from the list
rather than from the diff:

- **A pure `local_shard` control.** The hop arm on a four-shard node is a stated 75/25 mixture,
  because the kernel picks the accepting shard and nothing in a release build reports it to a
  client. The per-query control needs a shard-addressable connection, which is
  [D7](../direction/shard-aware-routing.md)'s design; when it exists the arm can become pure and
  its `expected_mix` become `{same: 0, local: 100}`. [F74](../features/client-routing.md) built D7
  to the node and not the shard, so this still waits ([Client routing](#client-routing)).
- ~~**`ShoalPool::transport()` across every shard**, not shard zero's view.~~ Built by
  [Resolved #95](resolved/transport-view-every-shard.md).
- ~~**A consumer for `transport.ping_interval`** - the failure detector, M3's
  ([item 96](resolved/ping-interval-consumer.md)).~~
  Built by [F39](../features/membership.md) as the control thread's pinger, beside the detector
  and not as it ([Resolved #96](resolved/ping-interval-consumer.md)).
- ~~**Retrying a forward.** `attempt` is carried and always zero; a shed, a lost link and a
  deadline are answered with a code and left to the client. M6's identity is what makes a
  server-side retry safe.~~ Half built by [F42](../features/primary-failover.md): a forward the
  link never wrote is sent to another holder once, and everything else is the client's under
  its identity - the server never re-sends a frame that was written.
- ~~**The certificate-to-node binding** the `shoal-node://<id>` SAN is written for, with the
  joiner (Q11). The joiner came ([F39](../features/membership.md)) and fences by incarnation;
  the binding is still open, above.~~ Bound by [F50](../features/cluster-operations.md).
- **Draining the serving node's stage records.** A query served for a peer is stamped
  `served_for_peer` in the peer's process; the harness drains only its own. The origin's record
  now carries the op and the hop, which is enough for the report; the serving side's stages are
  a second population nobody has looked at.
- **The `ClusterFactsLite` mirror carries `hop` and not the placement or the transport
  counters.** The explorer has no axis for either; when it grows one, the mirror grows with it.
- **The `serve --staged` shape as the separate driver.** C10 prefers node zero out of the
  measured process; the harness keeps it in, recorded as `driver: "in-process"`. Moving it out
  means every node a `serve` child and the driver on `--server --cluster-facts`, which is the
  runner-side spawn path this feature chose not to build.

**What F37 left undone, deliberately.** Three pieces of C1's design were not built and are
recorded here rather than dropped:

- ~~**A `Join` intent for the marker.** `ClusterIntent` has `Standalone` and `Bootstrap`; joining is
  refused at `Cluster::validate` naming M3. A joiner's directory before it is admitted — a node id
  and no cluster yet — looks exactly like a standalone directory, and the marker has no field
  that tells them apart. M3 has to add one (a `mode` the claim records, or an `adopting` state)
  and decide what a joiner that never finished joining is refused as; deciding it now, with no
  joiner to test against, would be guessing.~~ Built by [F39](../features/membership.md) as
  format 3's `mode` - `standalone`, `cluster`, `joining` - with `ClusterIntent::Join`; a
  joiner that never finished is refused by `bootstrap: true` and by a standalone configuration,
  each naming the joiner.
- **Enforcing the replication policy.** `write_consistency`, `read_consistency` and
  `replication_factor` are recorded in the control state and reported in the topology view;
  ~~nothing acts on them~~ since [F39](../features/membership.md) a write needs the members its
  consistency implies to be up, and is refused `QuorumUnavailable` otherwise; ~~what is written
  still lives in one copy.~~ ~~A one node cluster serves every read and write locally.~~ ~~M4 and M5 own the
  enforcement, and `active_rf` — the members that could hold a replica, capped at the desired
  factor — becomes a count of placed replicas when C4's tablet map has something to place.~~
  Since [F40](../features/replication.md) the write half is enforced whole - `Quorum` and
  `All` by the group, `One` refused - and `active_rf` is the copies every tablet has; the read
  half, `Primary` and `Quorum` reads, is M5's.
- **A page for the cluster benchmark family.** `macro/cluster/overhead/nodes/1` lives on
  *Every workload* with its family's four blocks, and since [F38](../features/inter-node-transport.md)
  so do the three hop arms, as the `cluster-hop` family. A page that draws a series needs a
  series ~~, which is a `nodes/3` arm, which is M2's transport~~ - the hop arms are one, three
  points wide - and a committed capture to draw it from, which is the benchmark host's to take.
  The families and the group exist so the page has somewhere to attach.

And two things the Q13 spike found that are design inputs rather than defects: **heartbeats do
not coalesce across openraft groups**, so a tablet-per-group data plane at 4096 tablets on one
shard is not viable at any heartbeat interval a failure detector would want, and the grouped
tablets alternative Q1 named is the expected shape for M4; and **fsyncs from independent groups on
one thread queue behind each other** (395 µs alone, 10.8 ms with sixty four leaders writing at
once), which is the number Q2's shared physical WAL has to beat. Both are in the
[decision record](../distributed/protocol.md#q1-and-q13-at-m1).

#### ~~Leadership is spread evenly, whatever each member can do~~

**Done as static weights in [F58](../features/weighted-leadership.md)**: a member's `lead_weight` decides its share of the leads by weighted rendezvous, and the placement's primaries are untouched. Weighing by measured commit latency is filed below as its own todo. What follows is the todo as it was filed.


`shoal-core/src/server/shard/groups.rs`, `balance_leadership`. Since
[O63](optimizations.md#o63-leadership-never-returns-to-a-groups-placement-primary) a group's lead
goes back to its placement primary, and the placement spreads primaries evenly over the members.
On the lab's unequal hosts, the fastest node leading more than its share did better than an even
split. The planner already weighs members by `weight` for data ([F46](../features/capacity-rebalancing.md));
choosing primaries by the same weight, or by measured commit latency, would put more leads where
writes commit fastest. Not done because it changes the placement's primaries, which every group
identity and every initialization reads, and deserves its own design.

#### Lead weights from measured commit latency

`shoal-core/src/server/replication/admission.rs` (`ProposalPermit::drop` knows each commit's time),
`control/stats.rs`, `server/map.rs`. [F58](../features/weighted-leadership.md) weighs leads by a weight
the operator sets. Deriving it instead from each member's measured commit latency would follow a
host whose disk degrades. It needs the latency reported per member, a controller on the control
leader that commits weights, and hysteresis, since a member's latency rises with the leads it is
given. Not done until the lab shows static weights gain anything
([round 12](../cluster-testing/performance.md#weighted-leadership)).

Round 13 measured the case it was for, a disk that degrades in service, and it does not need it.
With hyperion's syncs four times slower (a 10 ms `dm-delay`), the cluster lost about 2%, and
weights that moved hyperion's leads away gained nothing
([cluster testing, round 13](../cluster-testing/correctness.md#a-slow-disk-again)). A slow copy
falls behind, and its groups commit on the other members. So this stays unbuilt.

#### ~~The inventory wizard has no field for `failover`~~

**Done in [F57](../features/cluster-reconfigure.md)**: a `Failover base` field on the Shape page, validated as the inventory is. What follows is the todo as it was filed.


`shoaladm/src/wizard/form.rs`. The [cluster testing](../cluster-testing/performance.md#failover-time-against-primary_failover_after)
chapter added `failover` to the inventory (rendered as `cluster.primary_failover_after`) to
measure failover against it. The wizard carries an inventory's value through an edit unchanged,
but cannot set or show one, so a `failover` is written by hand. It was left out because the
form's field list, its layout and its validation messages are each their own change, and the key
had one user.

#### `ServerMsg`'s `unsafe impl Send` covers every variant

`shoal-core/src/server/messages.rs`. The enum asserts `Send` wholesale so it can travel kanal
channels, and a handful of its variants carry state that must stay on one shard (a partition
read, a built snapshot, a group's machine state). So the compiler checks nothing that goes into a
message that does cross shards, and an `Rc` in `QueryMetadata` crashed every cluster node on a
two-partition get ([Resolved #133](resolved/read-plan-rc-across-shards.md)). The fix there was a
test asserting `Send` for `ReadPlan` and `QueryMetadata`. The shape that would check everything is
two message types: a `MeshMsg` that is `Send` by the compiler's own judgement, for what crosses
shards, and a shard-local message for the rest, received on the same loop. That touches every
`send` into the mesh, so it was left for its own change.

### Client routing

What [F74](../features/client-routing.md) left, each recorded with its reason:

- **Routing to the shard, not just the node.** A query that reaches its node is handed to the
  executor hosting its slot over a channel, the hop D7 called plausibly noise. Reaching the
  executor needs a client port an executor, advertised in the frame, or steering a connection to
  a core, and a pool a node and core. Not built, by the user's decision on 2026-10-09: the hop is
  in process, and the ports reach the listener, the configuration, the inventory, the renderer and
  every firewall. The hop arms' pure `local_shard` control waits on it.
- **A hello that names the node.** A client trusts a member's advertised address; a node's
  `HelloAck` naming its node and cluster would let a client drop a pool that reached the wrong
  server. Needs the handshake's body, which has no reserved byte left.
- **A topology through the node pools.** Only the endpoint pool's connections subscribe, so a
  client whose every endpoint is gone stops hearing new versions while its node pools still work.
  One node connection subscribing once the endpoints are gone would close it.
- ~~**Leader hints.** A write answered after a hop could say who led, so a client's next write to
  that group goes there before the balancer hands the lead back.~~ Built by F74 itself, once the
  lab showed routing worth little without them: a committed write that hopped names its leader.
  **A hint on a strong read's answer**, from the barrier it asked of the leader, is not built.
  Since [Resolved #223](resolved/leader-hints-lapse.md) a hint lapses after five seconds, because
  a read never corrected one; with a hint on a read's answer a client that only reads would follow
  a lead the balancer cannot hand back, rather than ask a barrier of it on every read. A read's
  answer carries no token to name its group, so the hint needs its group beside it in the frame,
  and a read is answered from four places (sealed in the table, gathered from shares, forwarded
  whole, refused), each of which would carry it.
- **Fewer frames for a bundle of writes**
  ([O97](optimizations.md#o97-a-write-bundle-routed-by-topology-is-sent-as-many-small-frames)),
  and **a client-side merge for a get spanning nodes**
  ([O98](optimizations.md#o98-a-get-whose-keys-live-on-several-nodes-is-still-gathered-by-one)).
- **Suspicion that learns.** A node is routed around for a fixed two seconds after a connection to
  it dies owing answers, by each client on its own.
- **A member whose pools could not be built is not suspect.** While its build waits out its backoff
  ([Resolved #416](resolved/member-lookups-retried.md)) its runs are still planned to it and sent
  through the endpoints, which forward them, rather than to another holder. Not built: it changes
  what a failure does rather than how long it lasts, and the endpoints answer what they are sent.
- **The bench's wizard does not offer routing.** `shoaladm bench run --routing` and a spec file's
  `routing:` set it; the wizard's form leaves the default, `topology`.
- **`macro/cluster/routing/*` arms in shoal-bench (optional).** F74 measured itself with
  `shoaladm bench`; a pair of shoal-bench arms, appended to `workload_ids::IDS`, would keep the
  comparison in the captured corpus.

### Handing a bulk lane to its slot's executor

[F84](../features/replication-lane-handoff.md) hands a replication lane to the executor hosting
the slot its hello names, and nothing else; the user chose replication lanes alone on
2026-10-12. A bulk lane is the next candidate:

- **What it carries.** A shard's bulk link to a peer carries snapshot streams, each for one slot
  (`BulkRoute::target_shard`), and today every chunk is read on whichever executor the kernel
  chose and sent to the slot's host as `ServerMsg::SnapshotBytes`.
- **What it would take.** Key `Shared::bulk` in `replication/network.rs` by member, as F84 keyed
  the replication links. Name the slot in the bulk lane's hello, and let
  `peer::handoff::destination` hand a bulk lane too. `serve_bulk` would then run on the
  installing executor, and its `SnapshotBytes` to its own queue would stop crossing cores.
- **What it would save.** The cross-core hop of every snapshot byte. That is a move's or a
  recovery's whole stream, gigabytes at a time, but rare next to the replication lane's every
  write.
- **What to watch.** `PROBE_BULK` drives the data path's bulk lane through `Peers`, which names no
  slot. `BulkLaneEnded` is broadcast per node and would stay so.

### Rebalancing

~~Today the shard count is part of the on-disk format — intent logs are `Shard-N-active` and
each shard has its own archive map. Changing `resources.cores` between restarts now **refuses to
start** rather than silently stranding data, since `StorageMeta` records the count a directory was
written by ([Partitioning](../architecture/partitioning.md#limitations)) — a better failure, but
not a fix.~~ Since [F47](../features/local-rehome.md) the files are still named `Shard-N`, but
`N` is an executor and a node-local table says which executor owns each tablet and hosts each
slot; changing `resources.cores` between restarts moves the vanished executors' files onto the
live ones before a shard starts.

~~Two pieces are needed, in this order.~~ Of the two pieces this section asked for, the first
was built and the second was not needed:

**Persist the tablet assignment.** ~~`Ring::new` recomputes `i % shard_count` on every start, so a
tablet is movable in principle only: nothing can move one and have the move survive a restart.
The map has to become durable state before it can become editable state. It is small — 4096
entries — and `StorageMeta` is already the file that per-node durable facts belong in.~~ Built
as `shoal-hosting.json` beside the marker ([F47](../features/local-rehome.md)): 4096 owners
and one host per slot, the identity when absent, and a standalone node's ring is built from it.

**Key storage by tablet rather than by shard.** ~~This is the larger half and the reason changing
`cores` cannot work today. If intent logs and archive maps were named by tablet id instead of by
`Shard-N`, moving a tablet between cores or nodes would be moving a file and flipping one map
entry, rather than rehashing everything.~~ Not built, on purpose: the hosting gives the same
indirection in one file, and the rehome moves records between executor maps rather than files
between directories - a copy the reclaim makes a plain delete
([O58](optimizations.md#o58-a-rehomes-moved-records-are-copied-and-a-donors-archives-keep-the-dead-ones)).
It was deliberately not built with the tablet map, for a
sequencing reason worth recording: what the layout should be depends on how migration streams
data, ~~and that protocol does not exist yet~~ and that protocol is [F45](../features/replica-migration.md)'s,
which moves a set's history through its group rather than its files. The tablet id — the name
that makes it expressible — exists either way.

~~Still needed on top of both: a way to discover files belonging to shards that no longer exist,
and a rebalancer that decides *when* to move a tablet rather than merely how.~~ The first is the
rehome's manifest; the second is [F46](../features/capacity-rebalancing.md)'s planner.

A third piece appears once the map is editable, and it is on the client side:
[D7](../direction/shard-aware-routing.md#5-staleness-which-is-what-makes-it-safe) — any client
holding a copy of the map holds a stale one during a move, so the map has to carry a version and
a query routed against a stale one needs a forwarding/refresh path. The original requirement to
forward rather than ever refuse is superseded by [C4](../distributed/tablet-map.md#staleness):
bounded forwarding may return a structured routing error, and write retries preserve operation
identity. Dead sources and stale routing loops must not become indefinite waits. Since
[F74](../features/client-routing.md) a client does hold a copy, and its stale routes take the
forward path; the structured error is `StaleTopology`, which a client retries since
[Resolved #220](resolved/stale-topology-retried.md).

**Where this now lives.** [C8](../distributed/rebalancing.md) in the
[Distributed Shoal](../distributed/overview.md) part designs the rebalancer, the move, and the
storage questions the second piece left open. The initial design keeps shared physical WALs
per shard/table for batching, while logical tablet histories, checkpoints and migration manifests
remain independent. Tablet-organized immutable files are an explicit option; an archive index
alone does not solve recovery of vanished shards. [C7](../distributed/failover.md) defines atomic
snapshots and retained history; [C4](../distributed/tablet-map.md) separates placement intent from
data-protocol authority. [M9a/b/c](../distributed/milestones.md#m9-migration-and-the-rebalancer)
split safe migration, capacity-aware policy and local shard-count changes. ~~All remain
unbuilt.~~ All three are delivered: [F45](../features/replica-migration.md),
[F46](../features/capacity-rebalancing.md), [F47](../features/local-rehome.md).

### Sort-key range predicates — built

`WHERE title >= 'M' AND title < 'N'`, and the cursor to page a partition with, are
[F1](../features/sort-key-ranges.md). Two pieces of what that section asked for were deliberately
left out and are still open.

**`BETWEEN`.** `title BETWEEN 'M' AND 'N'` is sugar over `>= AND <=`. Its inner `AND` collides
with the `AND` that joins clauses, so `where_conditions` needs to know it is inside a `BETWEEN`
when it meets one, and the completion state machine needs its own `Expecting` states for the same
reason — `AND` is already a transition out of `Continuation`. It buys nothing the two operators do
not, which is why it was not built with them.

**Prefix ranges over a composite sort key.** Several `#[shoal(sort)]` fields make a tuple `Sort`,
and the typed API can already range over whole tuples since a tuple is `Ord` - ~~can~~ could, if
such a table compiled: ~~it does not, since a tuple is not `RkyvSupport`
(item 207)~~ it does since [Resolved #42, #207](resolved/sort-keys-of-any-type.md), a tuple of keys
being a `SortKey`. What neither front
end can do is bound a *prefix* — `(author, title) >= ('Le Guin', ..)` — which needs synthesized
minimum and maximum values for the remaining elements, so `Sort` would have to name them. ~~SHQL
cannot reach a composite sort key at all
(item 42).~~ SHQL names a composite sort key by a point or a set of points on every field, and
refuses one named in part or bounded by a range by name, since each is a prefix range
([Resolved #42](resolved/sort-keys-of-any-type.md)); this is the work that would lift both
refusals.

Also still true, and worth keeping in front of anyone who reaches for a range to make a read
cheaper: a **cold partition is read whole either way**, since there is no index within a partition
on disk. A range changes what is deserialized and what crosses the wire, not what is read.

### Projections — built

A get can be answered with a named subset of a table's fields instead of whole rows, in the typed
API and in SHQL, as a scan can ([F197](../features/shql-scan-projection.md)), and it reads only those fields out of an archived partition
([F2](../features/projections.md)). Four pieces of what a projection could be were deliberately left
out.

**A column list in SHQL.** `SELECT title, year FROM Movie` is still a parse error. A response is an
archive of a concrete type and the client reads it without deserializing, so an arbitrary set of
columns has no type to be. Answering one would mean a per-query row shape and a client that walks
bytes by offset instead of by type — a different protocol, not an extension of this one.

**Deriving a projection from a field list.** A projection is a struct that has to be written out,
and there is nothing that turns `#[shoal(project(id, title))]` into one, or that says "everything
but `data`". This is only ergonomics, but it is the ergonomics people will ask for first.

~~**Projections on ephemeral tables.** An `EphemeralTable` cannot be a field of a `#[db]` struct, so
there is nowhere to declare a projection for one. It carries an `ShoalProjection<Row = Self>` bound
and answers with whole rows. Fixing it is the same work as making ephemeral tables usable in a
database at all.~~ Done by [F9](../features/ephemeral-tables.md), and by exactly that route: the
ephemeral tables are aliases for the persistent ones, so they carry the projection support the
persistent tables already had rather than gaining any of their own. Covered by
`shoal/tests/ephemeral_sorted_table.rs::projection_returns_only_its_own_fields`.

**A projection on `MemItem`, so the projection read path has an ephemeral control.** `Item`
declares `ItemKeys` and [F9](../features/ephemeral-tables.md)'s `MemItem` declares nothing, so
there is no storage-free control for reading a projection the way there now is for reading whole
rows. It is one struct and one attribute; it was left out because F2 shipped without a projection
benchmark at all and adding one is a separate piece of work from adding the table it would run on.

**An instrumented run of `macro/insert_ephemeral`.** Its `profiles()` is `false`, so the `hotpath`
and `stage-profile` layers never run it. Subtracting its profile from `macro/insert_unsorted`'s
would attribute the storage layer function by function rather than as one wall clock difference.
Turning it on doubles the two most expensive phases of a capture, which is why it is off; the
right shape is probably a flag that opts a named workload into the instrumented layers for one
capture rather than a permanent `true`.

**A fast path through the ephemeral tables.** They are the persistent tables with the disk
removed, so an insert is still wrapped in an intent, parked in `PendingResponse`, and released on
a shard sweep rather than answered inline, and every partition is still behind a `MaybeLoaded`
that can only be the loaded arm. A leaner table was
[deliberately not built](../features/ephemeral-tables.md#alternatives-rejected) — a second
implementation of the table interface with no trait keeping it honest is how the unsorted
delete/update asymmetry happened. The version worth having instead is inside the existing tables,
guarded on the engine: `commit` could report that its response needs no parking, and the
`check_disk` probe could be skipped for an engine that never has anything on disk. Both are
measurable against `macro/insert_ephemeral` and `macro/get_ephemeral`, which is what makes them
worth attempting at all. **The probe half is now much smaller than it was.**
[Resolved #80](resolved/never-flushed-partitions.md) records the engine's answer, so a resident
partition is asked once rather than once per query — what is left is ~~the first get of each
partition, and~~ every get of a partition the table has never held. Since
[O210](optimizations.md#o210-a-sorted-partition-written-fresh-stays-an-overlay-after-its-merge-so-a-scan-reads-its-archive)
a partition the table started is whole from its first row, since `NoStorage` rules every key out, so no
get of it asks. That last case is the one this would still remove, and it is the same case the
persistent table also pays.

~~**A projection that leaves out the partition key.** A projection has to carry its table's partition
key, because the shard collecting the shares of a split get asks each row which partition it came
from. Lifting that means carrying the grouping on the wire instead, which is
[O18](optimizations.md#o18-the-gathered-reorder-rehashes-every-rows-partition-key).~~ **Done.**
[F27](../features/grouped-responses.md) carried the grouping on the wire, and
[Resolved #365](resolved/projection-without-its-partition-key.md) took the derive's requirement away,
which had outlived the reason for it.

Also still true, and the same caveat a range carries: a **cold partition is read whole either way**.
A projection changes what is deserialized and what crosses the wire, not what is read.

### Intersection across partitions (a real `AND` on one field)

`WHERE keyword = 'giant worm' AND keyword = 'alien'` reads as "movies with both keywords" and
is currently a parse error telling you to write `IN (...)` if you meant either of them. There is
no way to ask for both.

The reason is what a partition holds. `MovieByKeyword` is partitioned by keyword and sorted by
title, so each keyword's partition is the list of titles carrying it. Answering the
intersection means reading every named partition in full, keeping the titles each one holds, and
returning only the titles present in all of them. Three things make that different from the union
a get does today:

- **It cannot early exit on a limit.** A union can stop as soon as it has enough rows, because
  every row it has is an answer. An intersection cannot: a title is only known to qualify once
  every partition has been checked, so `LIMIT 2` still reads all of them. The
  `PendingGet::filled_before` rule (`server/tables/persistent.rs`) that lets a limited get skip
  later partitions has to be switched off for one.
- **It has to happen after the shares are gathered,** not on each shard. Two keywords will
  usually live on different shards, and neither can tell whether a title it holds is in the
  other's partition. So the intersection belongs beside `order_by_partitions` in
  `Shard::handle_gathered` (`server/shard.rs`), which means `ResponseAction::merge` needs to
  learn a second mode rather than always taking the union.
- **It needs a row identity to intersect on.** For a sorted table the sort key is the natural
  one — two `MovieByKeyword` rows are the same movie when their titles match — but that is a
  convention of this schema rather than something the table declares. A general answer wants
  the row type to name the field the intersection is over, which is a new `#[shoal(...)]`
  attribute.

The cheaper alternative is a secondary index: a table keyed by movie holding its keywords, so
the question becomes a single partition read and a filter rather than a scatter-gather. That is
a larger feature but it is the one that scales, since the intersection above is `O(rows in the
largest partition)` however few rows come back.

Until one of those exists, the parse error is deliberate. The spelling used to be accepted and
answered as a union, which is the opposite of what it says.

### Full boolean `OR`

`OR` currently joins conditions on one field, where it means the same thing as `IN`. Crossing
fields is rejected. There are three separate cases hiding behind "support `OR`", and they are
not equally hard.

**Same field — built.** `keyword = 'a' OR keyword = 'b'` is a union of partitions, which is
what `split_by_shard` already does with a list of keys.

**Between filters, under a pinned partition — answerable, unbuilt.**
`keyword = 'a' AND (title = 'x' OR watched = true)` is a per-row predicate evaluated inside a
partition that has already been selected, so nothing about the access path changes. What
changes is the filter representation. A generated `*Filter` is a struct of `Option<Vec<T>>`
fields and `is_filtered` is a straight-line conjunction over them
(`shoal-derive/src/tables.rs`), which can express "any of these values, for every named field"
and nothing else. A disjunction needs:

- a recursive predicate tree replacing the filter struct, which has to be an rkyv `Archive`
  type — recursive, so its archived form is boxed (`rkyv::boxed::ArchivedBox`) rather than
  inline
- an evaluator over that tree for both `is_filtered` and `is_filtered_archived`
- parentheses and precedence climbing in the parser, since without grouping the tree can only
  ever be one level deep and is not worth having

**A partition key `OR`'d with anything — not answerable.** `keyword = 'a' OR title = 'Alien'`
asks for every row titled `Alien` in any partition. The only access path is by partition key
and there is no scan, which is also why the `WHERE` clause is mandatory. This case has to stay
an error whatever else is built, so `OR` will always be legal between some field pairs and
illegal between others. Scans, planned on [Scans](../future-work/scans/overview.md), do not change
this: a scan is a statement of its own, `SCAN`, and `SELECT` keeps its mandatory key
([W10](../future-work/scans/api.md#shql-and-shoalctl)).

There is a structural problem past the parser too. With standard precedence,

```sql
WHERE keyword = 'a' AND title = 'x' OR keyword = 'b' AND title = 'y'
```

is two disjuncts with *different filters per partition set*. `SortedGet` carries one `filters`
for all of its `partition_keys` (`shared/queries/sorted.rs`), so this has to become two gets.
That breaks the one-response-per-query contract `Gather` (`server/shard.rs`) and the client's
index-ordered stream (`client.rs`) both rely on, and leaves `LIMIT` undefined across them.

The way through is to normalise the parsed expression into disjunctive normal form, reject any
disjunct that does not constrain a partition key, and group the rest into `(partition_keys,
filter)` pairs. Disjuncts sharing a filter collapse into one get. The ones that do not need
either a get that carries a filter per partition group, or a response model where several gets
answer under one index — which is the same machinery a real `ORDER BY` across partitions would
want, so it is worth building once rather than twice.

### An error channel in the protocol

> **Landed as [F11](../features/error-channel.md).** What follows is what is left of this entry,
> and the part of it that was wrong.

`ResponseAction` now carries an `Error(ResponseError)` variant and the frame format constructs its
reserved `Error` type, so a server-side failure has somewhere to go. This entry claimed that
"items 51, 55, and 56 all want the same variant". Two of them did.
[Item 55](known-issues.md#55-a-get-that-found-nothing-is-reported-as-a-query-that-failed) did not:
a get that found nothing is a query that *worked*, and what it wants is for `send_one` to take a
`QuerySuceededOpts` rather than always using the default. Filing it here made it look blocked on a
wire change for a year when it was a local edit to one function.

What this entry still holds:

- ~~**The eight `storage.commit(..).unwrap()` sites.** This entry's original claim — that an error
  variant "would unlock replacing most hot-path panics with recoverable errors"
  ([Known Issues #16](resolved/hot-path-panics.md)) — is now true and untaken. A full
  disk on an ordinary insert still panics the shard, and it now has somewhere to report instead.~~
  **Taken** — [Resolved #16](resolved/hot-path-panics.md). The claim was true; the full disk was
  not what reached those sites, and was item 122, since
  [resolved](resolved/intent-log-failure.md).
- **`Flags::IS_ERROR` on a response frame whose payload is an error.** F11 sets it on `Error`
  frames only. Setting it on responses would mean threading a flag through `client_tx_relay`'s
  `(Uuid, Span, StageStamps, AlignedVec)` tuple, and so through `ServerMsg::NewClient`,
  `client_map` and `Shard::reply`, to teach the relay about a payload it exists to treat as opaque.
  Worth doing when something needs to branch on it without decoding the payload; not before.
- **An index in the `Error` frame.** Its query id is a bundle id, so a frame-level failure fails a
  whole result stream rather than the one query in it that failed. The two reserved bytes after the
  code are where an index would go.

### Backpressure

~~Every channel is unbounded (item 15).
Bounding them requires deciding what to do when a shard is saturated — shed load, block the
coordinator, or reject the client — which requires the error channel above.~~ **Built for the
shard mesh** ([Resolved #15](resolved/shard-mesh-admission.md)): the decision is shed, at
admission, by the coordinator routing a client's query to a shard whose queue already holds
`networking.max_queued_queries` messages, answered `Shedding` at once and retried by the client.
~~What is left is the remainder the known issues page keeps under the same number - the
response and pending structures bounded by admitted work alone.~~ **Built for the rest**
([the remainder](resolved/backlog-bounds.md)): a write past `networking.max_pending_writes` and a
read past `networking.max_parked_queries` are shed before they commit or park, and a client
connection owing `networking.max_queued_replies` answers is not read until they drain.

### Timeouts

~~Nothing anywhere has a deadline: no query timeout on the client, no timeout on a blocked
query waiting for a partition, and no timeout on the connection pool beyond the initial
connect.~~ **Since [F41](../features/read-consistency.md) every bundle has one on the server**:
`networking.query_deadline`, ten seconds unless a bundle names less, from its last byte off the
socket; a split query's gather, a forward and a strong read's waits all expire at it and the
query is answered `Timeout` once ([Resolved #33](resolved/gather-expiry.md)). What is still
missing is the rest of this entry: a client-side deadline, a deadline on a query parked on a
partition load that neither completes nor fails, and a pool timeout past the initial connect.

The client half is designed in [D6](../direction/connection-pool.md#deadlines), which adds one
thing this entry does not: **a deadline without a way to cancel converts a slow query into a
leak.** A client that gives up has to tell the server, or the server keeps working and writes into
a channel with no reader — the same failure as
[item 60](known-issues.md#60-a-result-stream-that-is-not-drained-to-the-end-leaks-its-slot-in-the-client),
reached from the other side. ~~That needs a `Cancel` message type~~ — and **it does not need one at all**: the leak that
sentence names was closed from the other end by [F11](../features/error-channel.md), so a deadline
without a `Cancel` is a deadline and not a leak. See [`Cancel`, and what it would actually
buy](#cancel-and-what-it-would-actually-buy). ~~The work a timed-out query leaves the server is
still done~~ Since [F75](../features/client-cancel.md) a result stream that ends on the client's
deadline cancels what it is still owed, so the server stops what it has not started.

~~A partition load that never completes parks its queries permanently.~~ A partition read that
*fails* now releases them ([Resolved Issues #16, 51](resolved/partition-load-failure.md)). One
that neither completes nor fails still parks them permanently, and that is what a deadline here
would cover — the difference matters, because the first was a bug in the read path and the
second is the absence of a deadline.

### `Cancel`, and what it would actually buy

> **Landed as [F75](../features/client-cancel.md)**, at the expensive depth and a step past it:
> the relay drops the answers, the shard stops the work, and a peer that was forwarded shares
> stops them too. The bundle id question below was settled for the bundle, with the header's
> flags kept free for an index, and a cancel bounded by the coordinator's attempt counter so a
> retry under the same id is untouched. The lookup is one atomic load while nothing is
> cancelled; F75's page prices it. What follows is the entry as it stood, and
> [What F75 left undone](#what-f75-left-undone) is what is left of it.

**Dropped from [D6](../direction/connection-pool.md)'s scope**, deliberately, and recorded here
rather than left implied. `Cancel` is message type 12, defined and unwired since
[F10](../features/framing-and-protocol-evolution.md). D6 treated it as a prerequisite for both the
deadlines and the `Drop`, on two premises that
[F11](../features/error-channel.md) had already made false: an orphaned response is a `WARN` and a
`continue` rather than a killed read loop, and the `channel_map` entry a `Drop` has to remove comes
out with a synchronous call. So without `Cancel` there is no leak, no hang and no wrong answer —
only wasted server work and response bytes written to a socket whose reader discards them, which is
a performance claim, and [Optimizations](optimizations.md) forbids acting on one before a benchmark
exists that would show it. Nothing in `shoal-bench` abandons a stream.

The object storage plan is the first design that could have needed it, and it is written so
that it does not: a read is answered range by range as the caller asks, so a reader that seeks
away stops by not asking for the next one
([S12](../object-storage/wire-and-client.md#ranged-frames)). `Cancel` is listed there as an
optional prerequisite, with that reason ([S1](../object-storage/prerequisites.md#optional)).

There are two depths, and **the cheap one does not buy what the expensive one is for**:

| Depth | What it costs | What it buys |
| --- | --- | --- |
| Drop at the connection relay | a `protocol/cancel.rs`, a message-type dispatch replacing `decode_request`'s `.expect(Queries)` in `client_rx_relay`, and an `Rc<RefCell<HashSet<Uuid>>>` shared with `client_tx_relay` | the bytes are not written. The shard still does the work |
| Cancel at the shard | a `ServerMsg::Cancel` broadcast the way `NewClient` is, plus an **expiring** cancelled-set on every shard — a cancel can arrive before, during or after its query — and a lookup on the path `macro/transport/send_one/small` measures | the work stops |

The case that motivates cancellation at all is a timeout storm: a short deadline against a slow
server, at concurrency, with the server grinding on queries nobody will read. Only the second row
addresses that, and it is the row that puts a lookup on the hot path and an unbounded-unless-expired
set on every shard.

**One thing to settle before building either.** The wire query id is a *bundle* id
(`shoal-proto/src/shared/queries.rs`, `Queries::default`), so a `Cancel` naming one cancels every
query in that bundle. ~~On the streaming path a whole session shares one id, which makes `Cancel` and
`ShoalQueryStream::close` near-synonyms.~~ Since [Resolved #138](resolved/stream-bundle-identity.md)
every bundle of a stream has an id of its own, so a cancel of a stream is a cancel of each of its
bundles still owed answers. A per-query cancel needs an index, and
[F11](../features/error-channel.md) already identified where one would go: the two reserved bytes
after the error code. ~~Settle it~~ Settled by F75 for the bundle: no caller abandons less than one.

### What F75 left undone

[F75](../features/client-cancel.md) stops what a cancel finds waiting. What it does not reach,
recorded so it is not rediscovered:

- **Work already running.** A shard that dequeued a query runs it; nothing interrupts a scan or a
  write being applied. A client's scan has ended between its reads since [F144](../features/scan-pages-on-the-wire.md), and any
  client's is stopped from another since [F192](../features/running-operations.md). A query parked on a partition load replays and runs, since refusing its
  replay would leak the rows a parked get keeps in `PendingGets`; it could be refused if the table
  forgot those rows at the same moment.
- **A strong read's waits.** The barrier and apply waits run on a detached task to their deadline,
  and only the read after them is refused. Stopping the task would need it to watch the board.
- **Writes.** A cancel never stops a write: a caller that stops waiting for one has not withdrawn
  it, and refusing it would lose a write without a word. A caller that means to withdraw writes
  would need a cancel that says so - a flag of its own - and even then only a write not yet
  proposed could be refused.
- **A per-query cancel.** A flag and a capability of their own, with an index after the id; no
  caller needs one yet.
- **A share rerouted after a peer cancel.** A stale route or a lost link sends a share to another
  holder under the same attempt, and the cancel already passed is not sent after it.

### Cancelling a departed client's work

A client that closes its connection leaves every query it had queued to run: `ClientGone` drops
its channel, its gathers and its board entries, and its answers go nowhere. Recording one cancel a
connection, every bundle below the coordinator's counter, on the board at `ClientGone` would stop
them through the same checks [F75](../features/client-cancel.md) added, if the board learned a
cancel of every bundle of a connection. Not built: a client that leaves mid-query is rarer than one
that abandons a stream, and every structure already settles when it does.

### Choosing a default for the query deadlines

[F17](../direction/connection-pool.md#deadlines) ships `Deadlines::request` and `Deadlines::idle` as
`Option<Duration>`, both `None`. That is the choice that breaks nothing on landing and it gives
nobody the stability D6 exists for — a caller who never reads the docs keeps the hang. **The
server's half was chosen at [F41](../features/read-consistency.md)**: `networking.query_deadline`
defaults to ten seconds, which is the number `shoal.yml` resolves to without naming it, so the
frozen baseline stayed comparable; a bundle's `SendOptions::deadline` shortens it per send and
travels on the wire, which is why it is not a `Deadlines` field. The client-side half - what a
caller does when the server's answer never comes at all - is still this entry.

The reason it was not decided there is that a non-`None` default changes the behaviour of every
existing caller, including `shoal-bench`, and the evidence for a number does not exist yet: nothing
has run the `transport/*` workloads with deadlines on. Do that first, at both row widths, and pick
from what the tail actually looks like rather than from a round number.

### Retrying more than a single-query bundle

[F17](../direction/connection-pool.md#retries) retries `send_one` and `exists` only — single-query
bundles where nothing has been delivered to the caller yet — on `ErrorCode::ConnectionLost`, under
`RetryPolicy::ReadsOnly`.

`exec` and `send` are harder for a reason that is not idempotency: both may have handed responses
to the caller before the connection died, so replaying the bundle would deliver some of them twice.
Retrying them means either buffering until the bundle completes, which gives up the streaming the
API exists for, or replaying only the indices not yet seen, which needs the server to answer a
bundle partially. `stream` is harder again, since its bundle is open-ended.

Note this is a *different* problem from the one below, and the two are often confused: this one is
about a client that has already returned rows, and that one is about a server that has already
applied a write.

### An idempotency key, so a write can be retried

**Built for a cluster node by [F42](../features/primary-failover.md)**: the key is the bundle id
a caller pins with `SendOptions::identity`, which every replicated command carries as its
`RequestId`, and the server remembers the last 4096 per group across a restart and past the
purge point. What remains is the standalone node, which has no retry table ~~, and expiry, which
is M9a's~~; expiry is [F45](../features/replica-migration.md)'s. The rest of this entry is the question as it was asked.

A client cannot retry a write. `Get` and `Exists` are idempotent and `Insert`, `Update`, and
`Delete` are not (`shared/responses.rs:27-39`), so a bundle lost to a dead socket can only be
replayed if the server can recognise a repeat. That needs a per-query key the server remembers for
long enough to answer the second copy with the first one's answer — a server feature, and the only
thing standing between [D6](../direction/connection-pool.md#retries) and retrying anything rather
than only reads.

Worth knowing before designing it: [FoundationDB](../direction/prior-art.md#foundationdb) does not
solve this, it sidesteps it — it retries the *transaction*, so the request-level question never
arises. Shoal has no transaction to retry, so it has to answer the question directly.

### ~~Conditional writes in SHQL~~

**Built** as [F189](../features/shql-conditions.md) (2026-12-22): `IF NOT EXISTS` and `IF <filter field> = <value>`, a clause
of their own rather than the `WHERE` sketched here. What was filed:

[F68](../features/conditional-writes.md) built conditional writes as typed queries only, because
SHQL ~~is~~ was SELECT only ([SHQL](../api/shql.md)). The pieces would carry over: `WHERE pk = .. AND
version = ..` builds the table's filter through `shql_build_filters` unchanged, and `IF NOT
EXISTS` is `Absent`. ~~What is missing is the write grammar itself, `INSERT`, `UPDATE` and
`DELETE`, and a second parsed form beside `ParsedSelect`.~~ [F188](../features/shql-writes.md) built both
(`ParsedWrite`), so what is missing is the `IF` clause and its binding. ~~It was not built because no caller
wanted to write through SHQL, and conditional writes alone are not a reason to start.~~ shoalctl
does now: its plan, kept in reef, decided on 2026-12-22 (Q64) that its edits are SHQL statements
bound by generated code. `shql-writes` there built the grammar, and `shql-conditional` is the
conditions after it.

### Refusals in the figures

[F68](../features/conditional-writes.md) counts a refusal two ways, and neither is complete.

- **The query meter** counts a `refused` answer as its own kind, but only one the node sealed
  itself. A forwarded query's answer is counted by the kind of the query it carried, because the
  relay does not read a peer's answer ([F65](../features/query-figures-home-tab.md)). So on a
  cluster `refused` undercounts, and a refused forwarded update reads as an update.
- **A group's write counters** count a refusal as a `miss`, beside an update of a row that was
  not there.

A `refusals` counter in `WriteCounters`, and the forwarded answer's kind read from the answer
(which needs the relay to validate a peer's bytes, and is the cost F65 avoided), would close
both. The object store's commits make a refusal rate a figure worth watching on its own.

### Conditions beyond equality

A [F68](../features/conditional-writes.md) condition is the table's filter: equality, or one of
a list of values, on `#[shoal(filter)]` fields. The object store's commits need no more (a
sequence, an epoch and a generation are each compared for equality), and
[Q25](../object-storage/contract.md#questions-to-answer) is where more would be asked for.
[X10](../object-storage/stripe-row-costs.md) drove both generated rows' commits on equality of one
field each, and Q25 is recorded in part without asking for more. A
`version < n` ~~or a condition on a field that is not a filter~~ would need its own predicate type
beside `Filters`, judged in the same two functions. **A field that is not a filter is built**, as
[F190](../features/conditions-on-any-field.md) (2026-12-23), whose `{T}Held` is such a type and holds equality alone:
a range is still open.

### An in-process client for a colocated application

The one genuinely compelling non-tokio client is an application already running on glommio that
wants to query a Shoal server in the same process. Serving it with a glommio TCP client is the
wrong shape ([D5](../direction/runtimes.md#recommendation)): the right one hands a `Queries` bundle
straight to the local shard's channel and skips the socket, the framing, and both serializations.

It is a different feature from runtime portability and is filed separately so that portability is
not built to serve a case it serves badly. It is also the only path in this repository that could
answer what the wire actually costs, by being the same query with the wire removed.

### Per-table authorization

**Built by [F77](../features/authorization.md).** ~~[D3](../direction/authentication.md) gives a
connection a principal and deliberately stops there.~~ ~~**[F12](../features/authentication.md)
built the principal**, so this is unblocked rather than blocked. A connection that authenticated
carries a `Principal` — a name and the mechanism that proved it — and **nothing reads it**.~~

~~What that principal may read or write is a server-side catalog problem — somewhere to store
grants, a check on the query path, and a way to express them in SHQL — and none of it is client
design.~~ The three parts as built: the grants are committed cluster policy, seeded from the
bootstrapper's `auth.grants` (a standalone server reads its own); the check is the coordinating
shard's, before anything is routed; and they are written with the `grant` and `revoke` admin
operations rather than in SHQL. What F77 left is below.

It was filed rather than sketched while there was no principal to design for, and stayed filed
after F12 removed that reason; F77 picked it up as the object store's optional prerequisite
([S1](../object-storage/prerequisites.md#optional)).

### What F77 left undone

Each was weighed while [F77](../features/authorization.md) was built and left out on purpose.

#### `GRANT` and `REVOKE` in SHQL

SHQL ~~is a read parser~~ reads and, since [F188](../features/shql-writes.md), writes rows, as a human types it into the query bar ([SHQL](../api/shql.md)), and grants are
admin operations, versioned and audited, which the cluster tab's command line already takes as
`grant <principal> <table|*> <privileges>`. A `GRANT read ON Movie TO reader` would be a second
parsed form beside `ParsedSelect`, turned into the same `AdminKind::Grant` by the UI rather than
sent as a query; it was not built because nothing but the spelling would change, and
~~[conditional writes in SHQL](#conditional-writes-in-shql) is filed for the same reason~~ conditional writes in SHQL,
once filed for the same reason, were built as [F189](../features/shql-conditions.md) when shoalctl's edits needed them.

#### The inventory's grants on a cluster that exists

An inventory's `grants` are rendered into every node's `auth.grants`, which only a fresh bootstrap
reads. Editing them later changes no grant, and re-renders every file so a `reconfigure` restarts
the nodes for nothing. A deploy that reconciles them - reading the cluster's `Grants` and sending
the `grant` and `revoke` that make it match the inventory - would make the inventory the source of
truth; it is a decision about which of the two an operator edits, and was not taken without one.

#### Users and grants in the inventory wizard

The [wizard](../features/inventory-wizard.md) has no fields for `users` or `grants`; it carries an
inventory's through unchanged, as it carries the replication block.

#### Roles

Grants are to principals by name. A role - a named set of grants a principal is given - would be a
`roles` kind beside `tables` in a principal's grants and a catalog of roles beside the principals,
compiled into the same table of privileges, so nothing on the query path would change. Nothing has
asked for it.

#### Admin reads by principal

Every admin read - `Members`, `Readiness`, `Stats` and the rest - is answered to any authenticated
principal, and `Stats { table }` reports a table's rows and bytes. Holding a read to a grant would
need deciding which reads are a table's, and `Grants` is the one narrowed today.

### The rest of authentication

Four pieces [F12](../features/authentication.md) deliberately did not build, smallest first.

**SASLprep.** RFC 5802 says to normalize a password before deriving from it and the build does not,
so two clients that disagree about the Unicode normalization of a non-ASCII password derive
different keys. It costs a dependency (`stringprep`) and is the identity function on ASCII, which
is every password this database has been given. The place it goes is `ScramClient::new` and
`StoredCredential::from_password`, and both have to change together or existing credentials stop
matching.

**Credential reload.** Users are read once, at startup, and derived per shard. Adding, removing or
rotating one means restarting the server. The awkward part is not re-reading the file, it is that
each shard holds its own `Rc<CredentialStore>` and nothing exists to hand all of them a new one.

**Rate limiting a login.** Nothing bounds how often a peer may connect and guess, and each guess
costs the server a PBKDF2 derivation — which is the wrong side of that trade, since the client can
send a garbage proof without doing one. Also filed in [Known Issues](known-issues.md), because the
absence is a defect rather than a missing feature.

**A re-auth ticket.** [D3](../direction/authentication.md#what-it-costs) proposes one to collapse
SCRAM's rounds on the second and subsequent connections of a pool. It is worth having **only behind
TLS**: a ticket in `Hello` is a bearer token, replayable by anything that sees it, which is exactly
what the options table rejected a bearer token for. Filed here rather than acted on, and it should
not be picked up before [D4](../direction/encryption.md). **D4 has since been built**
([F14](../features/encryption-in-transit.md)), so the precondition is met and this is now merely
unbuilt — and it matters more than it did, because kTLS made TLS session resumption unavailable, so
the ticket went from one of three mitigations for the fifty-handshake problem to one of two.

### The rest of encryption

~~Three pieces [F14](../features/encryption-in-transit.md) deliberately did not build, and one it
could not.~~ Three pieces [F14](../features/encryption-in-transit.md) deliberately did not build, one
it could not, and one the store comparison found missing.

~~**A deployment whose peers speak plaintext.**~~ **Done by
[F103](../features/plaintext-peer-lanes.md)**: an inventory's `plaintext_lanes: true`, off unless named, fixed at bootstrap.
What follows is the todo as it was filed. shoaladm renders `cluster.tls` for every node it
deploys, so every lane between nodes runs under mutual TLS, the object lane under kTLS, and no
inventory can say otherwise. The engine runs without it: `cluster.tls` is optional, and the
fixture's clusters run plaintext unless `.peer_tls()`. The store comparison deployed every other
store without encryption between its nodes and Shoal with it, which nobody noticed until O104's
diagnosis (2026-10-22). kTLS was 15% of an object executor's time in 2+1 gets on one host
([where the executor's time goes](../object-storage/store-optimizations/object-lane.md#where-the-executors-time-goes)).
An inventory key would let a comparison run like for like, and let a deployment on a network it
trusts skip the cost.

**A transition between TLS and plaintext lanes.** [F103](../features/plaintext-peer-lanes.md) fixes a
deployment's kind of lane at bootstrap, since a TLS node and a plaintext one never form a lane:
each reads the other's first bytes as a frame it cannot parse. An acceptor that peeks at a
connection's first byte, `0x16` for a TLS record against a wire version below it, could serve
either kind while a cluster rolls from one to the other. It works only while the wire version
stays below 22, and the switch is rare enough to be a new cluster, so it is not built.

**Key updates, and the confidentiality limit that goes with them.** Once the kernel owns the record
layer, rustls is out of the data path and neither peer generates a `KeyUpdate` — so none occur, and
the AES-GCM message limit rustls normally enforces is enforced by nothing. Both peers being ours is
what makes this survivable rather than a hole. `ktls::enable` keeps the `KernelConnection` for the
life of the connection precisely so that handling one is a call site rather than a redesign:
`update_tx_secret` and `update_rx_secret` hand back the new keys, and the socket takes them the same
way it took the first pair. What is missing is the trigger — a byte counter and a
`setsockopt`, or reading the kernel's key-expiry signal.

**Session resumption**, which kTLS cost outright. A ticket after the handshake is a non application
record and a plain `read` fails it with `EIO`, so `send_tls13_tickets = 0`. Recovering resumption
means either handling control messages through `recvmsg` with a `CMSG` loop — which reaches the
read path this whole feature exists to leave alone — or the re-auth ticket above, at the Shoal
layer rather than the TLS one. The second is the cheaper answer and is why that entry now matters
more.

**mTLS.** `AuthMechanism::MutualTls` is still defined and still refused, in `server_auth` and in the
client's `authenticate`. There is a TLS layer to read a certificate subject off of now, so this is
the new arm in two matches [D3](../direction/authentication.md) predicted, plus a client
certificate on `TlsClientOptions`, a CA on the server's config, and a subject-to-`Principal`
mapping. The last of those is the part with a real design question in it.

**Channel binding for SCRAM.** F14 makes `tls-exporter` available, which closes what
[F12](../features/authentication.md) had to decline: its gs2 header is still `n`, and a `y` there
without support is exactly the downgrade `y` exists to detect. Note the interaction — the exporter
has to be taken from rustls *before* `dangerous_into_kernel_connection` consumes the session.

### Archive map reconstruction

Archives write a size prefix before each partition specifically so a map could be rebuilt by
scanning — the comment says so (`.../fs/compactor.rs:306-310`). No such path exists, so
`ShoalError::MapCorruption` is fatal even though every byte of data is intact. Since the map was paged
([F76](../features/paged-archive-map.md)) a manifest that fails its checksum still fails the
shard's start, and an index page that fails its checksum fails every lookup it serves; a rebuild
would now write a run from the scan rather than a whole map, and is still not built.

### Migrating a standalone node's tables to a changed row

Since [Resolved #503](resolved/standalone-table-fingerprints.md) a standalone node refuses a build that serves a
persistent table at another fingerprint than its marker recorded. The only ways past the refusal are the build that
wrote the directory, or an empty directory and a reload. Decided with the user on 2026-12-28, while planning item 503:
the conversion is the engine's, since only a build of the schema reads the old bytes as their type and `shoaladm`
links no engine, and `shoaladm` drives it on a deployed node. It is drawn in the filesystem plan as
`table-row-migration` (optional, any time). The sketch, settled when it is planned:

- **The previous row declared beside the table**: an attribute naming it, and `From<Previous>` for the row, matched
  against the marker's record. A build declaring no previous row, or one at another fingerprint than the record's, is
  still refused by name, its files untouched.
- **The rewrite offline, before any shard opens a file**: the intent logs folded first, then every archive rewritten
  as the new row, resumable by a manifest as a rehome is ([F47](../features/local-rehome.md)). The record moves to the
  new fingerprint only once every shard's files are rewritten.
- **`shoaladm upgrade` names each table a node will migrate** before it stops the node, comparing the node's record
  with the new build's fingerprints, keeps a copy of the directory it can roll back to, and refuses a table with no
  declared path. `shoaladm` deploys only clusters today, so driving a standalone node also needs it to deploy one.
- **A cluster's row change stays a new cluster and an import**, as `ExtendSchema` refuses any change to a committed
  table.

### Observability

Nothing a monitoring system can read exists — no metrics endpoint, ~~no counters, no gauges~~
([Observability](../operations/observability.md#what-is-missing)). Since
[F52](../features/cluster-stats.md) a cluster node does count its writes, per group, and keeps
them with its tablets, archived partitions and bytes as trailing rates the `Stats` admin read
answers; that is a surface an exporter could read, and nothing exports it yet. Since
[F64](../features/stats-tui.md) `shoaladm stats` charts those figures over half an hour, but the
history is the view's own and ends when it exits: a monitoring system's retention is still
what this item asks for. Since [F65](../features/query-figures-home-tab.md) the same figures
count what each node's clients were answered, by kind, with p50 and p99 waits from a histogram
the node keeps, which is the latency this item's metrics surface would have wanted first. Two pieces of this were
carved off by [item 9](resolved/orphaned-update-intents.md) and are worth naming separately,
because that item deliberately stopped short of both.

**A metrics surface.** `RecoveryStats` is counted per table, summed per shard by the derive
generated `ShoalDatabase::recovery_stats`, and emitted as one event per shard. The accessor
exists precisely so something can read the numbers rather than parse them out of logs; nothing
does. Whatever gets built should expect to carry more than recovery — resident bytes, LRU depth,
compaction backlog and blocked-query count are the other obvious first residents. The write
counters and partition counts [F52](../features/cluster-stats.md) added are the first
residents that are not recovery, and [F65](../features/query-figures-home-tab.md)'s answers by
kind and their latency histograms the next; the node's control thread already folds them every
report tick (`NodeStatsTracker`), which is where the rest could join them.

**Aggregating across shards.** The recovery summary is per shard, and there is no pool-wide
total, because `ShoalPool::start` spawns its shard threads and returns without joining them —
there is no moment at which every shard has finished starting. Giving the pool that moment is
the actual work here, and it would be useful well beyond recovery: a readiness endpoint needs
exactly the same thing.

A third piece is smaller but blocks testing either of the above: `trace::setup` is never called
by the library, ~~only by the example binary~~ ~~**or by anything else** — the example does not call
it either~~ — **the example calls it again**, and holds the `TraceGuard` that flushes on drop, so
its spans do reach a collector. ~~`shoal-workload`, `shoalctl` and every test still install
nothing[…] a benchmark capture's `tracing` section configures nothing~~ — **`shoal-workload`
installs one now** and a capture honors its config, since
[F34](../features/benchmark-tracing.md), which also answered the second of the two decisions the
item named: a capture keeps getting the subscriber the file asks for, and the level it ran at is
recorded on the artifact so a comparison across a change to it is named rather than silent.
~~`shoalctl` and~~ Every test still installs nothing (`shoalctl` has kept [a log](../operations/shoalctl.md#the-log) since
2026-12-22), so no test can observe any event the server emits
([Test Coverage](test-coverage.md)), and the *first* decision — whether a library should install a
**global** subscriber at all — is still unmade. Filed as [item 69](known-issues.md).

Note that a test cannot simply call `setup` to get around this: it installs a **global**
subscriber, so the first test to call it would decide what every other test in that binary sees.
F34 did not change this — it moved the install onto a binary, which is the right home for a global
one and is no help to a test. What closes the coverage gap is a **non-global** path out of
`trace.rs`, something like `trace::subscriber(conf, &TraceOptions) -> impl Subscriber` with
`setup_with` built on top of it, so a test can scope one with
`tracing::subscriber::with_default` for its own duration.

**What F34 gave is the benchmark's metrics, not the engine's.** `shoal-bench` reports throughput,
wall clock and latency percentiles per workload run over OTLP, which is enough to chart a capture
as it happens and nothing at all about a server running on its own. Everything the paragraphs above
ask for — resident bytes, LRU depth, compaction backlog, blocked-query count, and `RecoveryStats`
as a number rather than an event — is still missing, and the pipeline F34 built in
`shoal-bench/src/workloads/harness/metrics.rs` is the wrong side of the crate boundary to supply
it. What it does supply is the config: `Tracing::metrics` and `Tracing::metrics_sink()` live in
`shoal-core`, so a server-side exporter has somewhere to read its endpoint from already.

**A per-query latency histogram over OTLP.** Deliberately not built by F34, and the reason is worth
keeping: `Measurement::record` is on the measured path, so an instrument there would make a traced
capture slower than an untraced one by an amount that is a property of the metrics module rather
than of the database. The shape it would give — latency *within* one run rather than one point per
run — is real and is currently only available from a sampled trace. Anything that builds it has to
either pay for it outside the measured window or accept that the arm carrying it is not comparable
to one that is not.

~~**A trace context on the wire, so a client's spans and a server's are one trace.**~~ **Done**, by
[F35](../features/wire-trace-context.md), which built the first of the two shapes below exactly as
this entry called it: the `Flags` bit, the widened request preamble, `PROTOCOL_VERSION` to 3,
extraction in `client_rx_relay` and injection where the client frames a bundle. The note about the
client's sampler was right too, and is now a documented limitation rather than a prediction.

Two things this entry did not see. The context has to be **a read of its own** rather than the
front of the body buffer, because that buffer is an rkyv archive accessed in place — which is what
makes the preamble variable length rather than the body variable shape, and is the real argument
against the rejected alternative as much as the fingerprint is. And joining the *send* to the
server was only half the work: a query's answers arrive in a detached reader shared by every query
on the connection, so the return half needed `Waiter` to park a span the same way
`QueryMetadata.span` does on the server.

What it built, kept for the reasoning:

- **A `Flags` bit plus a widened request preamble.** The request preamble is eight bytes and
  carries no query id at all (`shoal-proto/src/shared/protocol.rs`), while the *response* preamble
  is twenty-four; twelve of the sixteen `Flags` bits are free. A bit saying *a W3C `traceparent`
  follows* lets a peer that sets it and one that does not both be understood, at the cost of a
  variable-length preamble and a `PROTOCOL_VERSION` bump to 3. ~~This is the one to build.~~ Built.
- **A field on `Queries<S>`.** Much less code, and it moves `SCHEMA_FINGERPRINT`
  (`shoal-proto/src/shared/traits.rs`), which both peers exchange and refuse each other on
  mismatch — so every client and every server has to be replaced at the same instant, for a field
  that is empty whenever nobody is tracing. Not built, and the fingerprint turned out to be the
  weaker half of the argument: bumping the version byte moves it too, so **both** shapes cost one
  flag day. What actually separates them is that a flag bit makes the *next* optional block a call
  site rather than another bump, and that the rkyv field would sit inside the archive every shard
  reads on the hot path.

~~**Still open beside it: `shoalctl` installs no subscriber**, so an operator running it gets no
output from the seven client spans that now exist. Three lines, unblocked, and named again below.~~ It keeps
[a log](../operations/shoalctl.md#the-log) since 2026-12-22, whose events name the spans they happened in. It exports no span.

**Link a flush to the writes it made durable.** `StreamWriter`'s `fdatasync` tasks, `ArchiveMap`'s
writers and `FileSystemCompactor` are each their own trace, deliberately: one flush covers every
write it happened to catch, so it is the child of none of them. The same argument that made a
partition read a *link* rather than a parent for all but its requester applies here, and the
machinery is the same — `follows_from` off the parked `QueryMetadata` in `PendingResponse`. What is
missing is a span to link *to*: the detached IO tasks in `stream.rs` do not carry one to the
`DataFlushed` that wakes the shard. Worth it because "what made my write durable" is the one
question the flush pipeline cannot currently be asked.

**A span per shard-share of a split query.** A get naming partitions on three shards fans out to
three `Shard::handle_query` spans, all siblings under one `Coordinator::route`. That is correct and
slightly lossy: the shares are distinguishable only by which shard recorded them, and the gather
that merges them is a fourth sibling rather than their parent. A span per share, with the gather as
its parent, would say which shard was slow without reading timestamps. Not built because it is one
more span per shard per split query on a path that is already the expensive one.

**Install a subscriber in `shoalctl`.** Three lines, unblocked, and nothing has needed it yet.
Without it an operator gets no output from the client's spans or from the `event!(Level::ERROR, …)`
calls that report a dead connection or a refused frame.

**Promote eviction drift to a `WARN`.** The eviction event now carries a `drift` field — the gap
between what a pass actually dropped and what the shard counter moved by, which is non zero only
when the counter had already floored ([Resolved #13](resolved/eviction-log-underflow.md)). It is
deliberately an `INFO` field rather than a warning, because
[item 22](known-issues.md#22-size-accounting-inconsistencies) makes drift ordinary and a warning
would fire on healthy runs. Once item 22 is closed, non zero drift becomes an invariant violation
and should say so at `WARN`. Doing it before then trains people to ignore it.

### Benchmark coverage the harness does not have

[F3](../features/performance-harness.md) built three measurement layers and left four gaps in
them, and [F5](../features/flushed-sweep-gate.md) found a fifth. Each was deliberate, and each is
worth more than most of what is above it on this page, because the harness decides what evidence
any future optimization can produce.

[F8](../features/purpose-built-workloads.md) closed several of these and narrowed another. What it
did **not** close is marked below; what it added instead is at the end of this section.

**A micro-benchmark of the storage write path.** This is the important one. `write_helper`
dominates the profile at 32.6 ms per call, five orders of magnitude above the partition insert
it persists ([Performance Baseline](../performance/baseline.md)) — and it is the one
layer with no confidence interval around it, so any change to it can only be judged by a
measurement whose spread is 10.5%. It was not built because timing `StreamWriter::write` and
`start_sync` means driving a glommio `LocalExecutor` from inside criterion's sampling loop,
through `Criterion::iter_custom`. If that proves unworkable, a standalone binary emitting the
same JSON shape is an acceptable substitute.

**Still open, and the substitute now exists.** [F8](../features/purpose-built-workloads.md) built
that standalone binary — `shoal-workload` — and gave `ServerNeed` a `None` arm precisely so a
workload can drive engine internals inside its own `LocalExecutor` with no server at all. Nothing
uses that arm yet. Writing `micro/write_path` against it is now a matter of writing the workload
rather than of solving the executor problem.

~~**An `Async` vs `Fsync` capture.** The single comparison that would isolate the cost of the
durability barrier, on a config change alone, with no code change. It is cheap. It has not been
run. [F8](../features/purpose-built-workloads.md) made it nearly free to build — `ConfOverrides`
already carries per-workload configuration and `insert_unsorted` is the arm it would pair against
— and deliberately did not build it, to keep the first workload set reviewable. It is the cheapest
remaining item on this page.~~ **Built**
([F20](../features/configuration-sweeps.md)), as two arms of a nine-knob sweep rather than as one
comparison. This entry was right that it was cheap and right about why it had not been run, and it
missed the reason: there was nowhere to put the answer. One number, on no page, comparable to
nothing. What it costs to *build* an isolated capture was never the binding constraint — what it
costs to make one **readable** was, which is why the durability pair arrived alongside eight other
sweeps and a page whose job is to say which of the nine moved anything measurable.

The arm it pairs against is not `insert_unsorted`, as this entry expected, but the grid's reference
cell `macro/grid/unsorted/r50/1024` — because a barrier is a property of a *workload's* write path
and the reference cell is the one every other page already quotes. `macro/conf/storage/durability/r50/fsync`
duplicates that cell deliberately, since an arm that ran in a different storage directory under a
different port is not a control for one that did not.

~~**`wire_codec` and `routing` benches.** `rkyv` round trips over `Queries` and `ResponseKinds`,
and `Ring::find_shard` / `split_by_shard`. Between them they are what O1, O18, O19 and O20 are
about, and none of those four can currently be adjudicated at all
([Optimizations](optimizations.md#which-entries-a-benchmark-can-currently-adjudicate)).~~ **Both are
built** — `wire_codec` by [F10](../features/framing-and-protocol-evolution.md), `routing` by
[F24](../features/routing-benchmarks.md).

**Right that nothing blocked them, wrong about what they would adjudicate.** Of the four entries
this paragraph named, `routing` settles **none**. O18 and O19 are not about a payload width, so
`wire_codec` does not reach them; O20 is about *residency* — whether a get should read a partition it
may not need — and nothing in the micro layer varies what happens to be resident. **A benchmark
specified by the code it touches is not the same as one specified by the question it answers**, and
this entry named four `O` numbers by pointing at two functions rather than at four questions.

What it did buy was larger than the list: `find_shard` is now known to be **constant** — 392 ps flat
to 0.4% across a 64× change in the ring, which is the property the tablet ring was built for and
which nothing had checked — and `split_by_shard` turned out to be **quadratic in the key count**,
filed as [O39](optimizations.md). That second one also qualifies a curve already in use, since
`macro/fanout/n` now has two known quadratics under it and cannot attribute a bend to either.

**Correction, filed while building [F8](../features/purpose-built-workloads.md).** These were
listed here, under the heading about macro coverage, as though they needed the workload harness.
They do not. An `rkyv` round trip and `Ring::find_shard` are pure CPU over plain data and need no
server, no executor and no storage backend — they belong beside `shoal/benches/partitions.rs` in
the **micro** layer, where they would get criterion's sampling and a confidence interval instead of
a wall clock with an 11% spread. They were not built there because nobody had noticed they could
be. Nothing blocks them.

**Second correction, filed while writing [Direction](../direction/overview.md).** These two, plus
the `transport/*` workloads below and client-side `tracing` spans, are step 0 of that whole chapter
— **nine design pages, and not one of them can be adjudicated until they exist**. ~~`wire_codec` is
what would catch a [D2](../direction/framing.md) header that accidentally unaligned the payload~~ —
it is built ([F10](../features/framing-and-protocol-evolution.md)) and that claim about it was
wrong: a criterion benchmark measures nanoseconds and a misaligned rkyv access is a `bytecheck`
failure or undefined behaviour, so the alignment guard is a unit test and `wire_codec`'s value is
the three questions it does answer — what the header costs, what validating an arriving bundle
costs ([O1](optimizations.md)), and what building a response costs ([O2](optimizations.md)). The
plaintext-versus-TLS pair [D4](../direction/encryption.md) needs is a *precondition* rather than
a follow-up; and `routing` is a hard dependency of [D7](../direction/shard-aware-routing.md), whose
whole value rests on a hop nobody has measured. *D7 was built to the node by
[F74](../features/client-routing.md), whose lab A/B measured the hop between nodes it removes; the
hop between cores it leaves is the `routing` micro benches' and the hop arms'.* That raises what these are worth considerably
above what this entry claimed when it was filed against four `O` numbers.

**The `transport/*` half of that is now built** ([F13](../features/transport-workloads.md)), which
takes the D4 precondition with it — the plaintext arms exist and ~~the TLS arms are one axis away~~
~~**the TLS arms are built too** ([F14](../features/encryption-in-transit.md)), so the pair is
complete at sixteen arms and has not been captured.~~ **It has now been captured**, as
`f14-encryption`, together with forty-eight sweep arms that vary row width, load depth and client
count. See [F14](../features/encryption-in-transit.md#performance). What that capture did *not*
answer is the connect cost, for the reason [O30](optimizations.md) now records.
The client-side `tracing` spans and the two micro benchmarks are still missing, so the *subtraction*
this paragraph wanted is not available: a transport sample bounds the client and the server
together and does not separate them.

**A table-layer bench, over `PersistentSortedTable::get`.** The gap that was not known to be a gap.
The micro layer stops at `SortedPartition`, so everything between a query arriving at a table and
reaching a partition is unmeasured: the `partitions` and `blocked` map lookups, `to_blocked`,
`PendingGet`'s slot bookkeeping, and the replay path a get takes when it parks on a disk read.
`optimizations.md` listed **O5**, **O12** and **O13** as adjudicable by `partition_sorted/*` and
`seek_bytes/*`; none of those benches builds a table at all, so all three were uncovered while
appearing covered. O13 is the reason this matters rather than a bookkeeping point — its quadratic
term migrated from the blocked path onto the resident get path, widening as it went, and no
benchmark was positioned to notice. What is needed is a get over *n* partition keys, *n* varying,
against both a resident table and one whose partitions have to be read, so the O(n²) term is
visible as a curve rather than argued from the source.

The obstacle is that a `PersistentSortedTable` needs a storage backend and a loader channel, so
this benchmark needs a glommio `LocalExecutor` inside criterion — the same `iter_custom` problem
the write-path benchmark above has, and a reason to solve it once for both.

**Half answered from above, and the criterion half is still open.**
[F8](../features/purpose-built-workloads.md) built `macro/fanout/{resident,evicted}/n` across
*n* ∈ {1, 2, 4, 16, 64, 256}: a get over *n* partition keys, both arms, exactly the shape this
item asks for. It needed no executor inside criterion, because driving
`PersistentSortedTable::get` through a live server and a real client does not need one — the
obstacle is real from below and absent from above.

It is **not** the benchmark this item asks for and does not close it. Every fanout sample includes
the wire, the routing, `split_by_shard`, the response merge and the client, so a number from it is
not a cost of `PersistentSortedTable::get`; it is a cost of a query that reaches one. What it can
do is answer the *question* O13 poses, since a quadratic term bends the curve against a flat
control at *n* = 1 whatever constant overhead sits on top. What remains here is the isolated,
criterion-sampled version — and that still wants the executor.

**Half of this closed on the way past.** [F4](../features/validated-archives.md) gave `MaybeLoaded`
a defaulted buffer parameter, which made the enum constructible outside a running server for the
first time, and `partition_sorted/maybe_loaded/*` now measures the real `get` and `exists` on both
arms. That is one layer below where O5, O12 and O13 live, so **it does not adjudicate any of them** —
but it does mean the boundary this gap describes moved from `SortedPartition` up to
`PersistentSortedTable`, and that the remaining obstacle really is the executor and nothing else.
It also settled the shape the eventual bench should have: a control that the change cannot reach and
a null on the other arm of the same dispatch, which is what caught
[O24](optimizations.md#o24-two-benchmarks-move-with-the-shape-of-the-binary-around-them).

**A fifth gap, added by [F5](../features/flushed-sweep-gate.md): the shard loop is unreachable from
a test.** `Shard` has no `#[cfg(test)]` module, and constructing one takes a live glommio reactor, a
ring, a channel mesh and a storage backend, so the loop's control flow — flush-when-idle, the
flushed sweep gate, the eviction trigger — is only ever exercised end to end through a real server.
F5 could pin the two *premises* its gate rests on as unit tests, but not the gate. That is why its
integration coverage catches a broken gate by hanging rather than by failing an assertion, which is
the worst way to learn something is wrong. This is the same executor-inside-criterion obstacle as
the two benchmarks above, arriving from the test side instead, and it is a third reason to solve it
once.

~~**Per-query macro timing.** `--per-query` was specified and not built. The macro harness still
takes one `Instant` per batch and copies it across every query in it, so there is no per-query
service time.~~ **Done.** [F8](../features/purpose-built-workloads.md) added a second driver: a
`per_query` workload runs at a bounded concurrency with one query per slot, so send-to-response is
that query's service time. Both drivers exist on purpose — saturating is still the only way to
measure throughput, and stamping each query *under* saturation measures queueing rather than
service. Which of the two a number came from is recorded per workload in the artifact, and a
comparison never joins one to the other. The batch-level numbers were kept for exactly the reason
this item gave: the recorded spread figures were measured that way.

**Multi-capture comparison, on the micro layer.** ~~`scripts/compare.sh` takes one capture per
side.~~ `shoal-bench compare` still does, for the micro layer. It needs to take
several, because one cannot be trusted: across four identical repeats `get_key/4096` moved 22%
and reported its outlying value with a ±0.2% confidence interval
([Performance Baseline](../performance/baseline.md#what-the-micro-layer-can-actually-resolve)).
The protocol therefore requires a confirming repeat, and the tool cannot express it — the
confirmation is a manual step today, which means it is a step that will be skipped. Taking
`--against` several times per side and comparing observed ranges rather than point estimates
would fix it, and would also give a real per-benchmark noise band instead of the two duration
tiers, which are themselves only an approximation fitted to four repeats.

~~The same is true of the macro layer.~~ **Done for the macro layer.** [F7](../features/bench-runner.md)
made every macro capture keep each run's own distribution, and a macro comparison is judged on
whether the two observed intervals are disjoint rather than on a percentage. What remains is the
micro half above. Note the asymmetry is not an oversight: the macro layer already ran five times
per capture and only threw the runs away, whereas making the micro layer do the same means
running criterion several times over, which costs minutes rather than seconds.

**Provenance drift in `docs/perf/sources.json`.** [F7](../features/bench-runner.md) decides whether
a capture still describes the current code by hashing the sources each layer measures, and the
list of those sources is maintained by hand. ~~It will drift.~~ **It did** — six of its seventeen
paths named files [F15](../features/client-server-split.md) had moved, including the protocol module
`wire.rs` measures, and a missing path is skipped silently
([Resolved #78](resolved/sources-manifest-drift.md),
fixed). **The cheapest thing that would have caught it is a test asserting every path in the file
resolves**, which costs nothing and does not exist; that is the first thing to build here, ahead of
the mode below. The design makes drifting safe in one
direction only — a missing path yields a capture wrongly called *unaffected*, never one wrongly
called *fresh* — but a `--strict-stale` mode that treats any commit move as stale regardless of
digests would give a way to distrust the list deliberately.

~~Two smaller things: the macro layer needs a 65 MB dataset that is not in the repository and that
no script fetches, so a clean checkout cannot reproduce that layer at all;~~ **the dataset is
gone** — every workload generates its rows from `--seed`, so a clean checkout reproduces the macro
layer with nothing fetched ([F8](../features/purpose-built-workloads.md)). ~~Still open: `client.rs`
has neither `tracing` spans nor `hotpath` scopes~~ — **it has both**, since
[F16](../features/client-builder.md), and `f22-row-size.hotpath.json` reports five of them
(`read_frame` 200,022 calls, `next` 200,001, `send` 2,001, `connect_to` 35, `track_response` 2).
**What is still open is the subtraction it was asked for**: a macro sample bounds the client and the
server together, and having a scope on each end does not separate them — that needs the two halves
measured against a common clock, which is what the stage layer does and what no macro number does.
So the share of measured latency that is the harness's own is still unknown, for a narrower reason
than this entry gave.

**`--stage-sample` does not bind on the per query path.** Both halves of a stage record sample on
the query index, which is what makes them keep the same queries and gives the join something to work
with. A workload driven a query at a time sends bundles of one, and a one query bundle's index is
always zero — so `index % rate == 0` for every query however the rate is set, and both halves keep
everything. That is agreement rather than a defect, and it is not what the flag says: the memory
figure in [F6](../features/stage-breakdown.md)'s limitations does not apply to a grid arm at all.
Fixing it properly means a key both halves can derive that is not the index — the driver's own
sequence number would have to reach the server, which means the wire format. Cheaper and probably
enough: refuse `--stage-sample` above 1 for a workload whose timing is `PerQuery`, so the flag fails
rather than silently doing nothing. Found while fixing
[item 76](resolved/stage-join.md).

**A stage report covers the warmup as well as the measured queries.** Both halves start recording
with the first query, and the latency samples start after the warmup, so the two describe different
populations of the same run. `stage_profile::reset()` is exactly the mechanism that would fix it —
it now has a caller, between a workload's seed phase and its measured phase — but there is no hook
between the warmup and the queries after it, because the drivers count the warmup inline rather than
announcing when it ends. Adding one means the drivers gaining a notion of a phase boundary, which
nothing else currently wants. Also found while fixing [item 76](resolved/stage-join.md).

**A workload that churns connections.** Every benchmark client opens one pool and holds it for the
whole run, so nothing measures what a connection costs to open and close. Since
[Resolved #32](resolved/client-gone-broadcast.md) a close costs one `ClientGone` per shard, the
same as a connect's `NewClient`. That cost is argued there, not measured. A workload that opens a
connection, sends one bundle and closes it, over and over, beside the reference cell, would
measure the handshake, both broadcasts and the teardown together, and would show whether either
broadcast needs to go to fewer shards.

**`storage.flush_interval` is not in the configuration sweep.** It bounds how long a shard whose
queue never drains leaves a staged write unsubmitted
([Resolved #36](resolved/staged-tail-deadline.md)), and its default of 1 ms is reasoned, not
measured. A `conf/storage/flush_interval` sweep would bracket it (say `0ms`, `1ms`, `5ms`, `20ms`).
That is a new workload family, and it changes every workload's fingerprint through `ConfOverrides`,
so it was left out of the fix. The grid's mixed arms at depth are where the default would show if
it cost anything.

### The row-size axis

Six benchmarks that between them would turn most of
[Row size and what it costs](../tables/row-size.md) from an argument into a measurement. That page
names four mechanisms behind the throughput fall past a kilobyte and could isolate none of them,
because the axis had a 64× hole in it, ran at one load depth, ran at one mixture, and had no
per-stage attribution at more than one width. Ordered cheapest first, which is also the order they
were worth reaching for.

**All six are built** ([F22](../features/row-size-benchmarks.md)) and `f22-row-size` **captured
them**. Five answered; the sixth joined zero queries and answered nothing
([Resolved #76](resolved/stage-join.md)). ~~That instrument is fixed now, and the sixth answer is
waiting on a capture taken with it rather than on the defect.~~ **`f24-routing` took that capture
and the sixth answered**, so all six are closed.
Each entry below is struck through with what it turned out to cost, including the two places it cost
more than it said, and now with what it said. What none of the six closes is at the end.

**What they came back with**, shortest form — the argument is on
[Row size and what it costs](../tables/row-size.md#what-it-settled--six-of-six-in-the-end):

| # | Verdict |
| ---: | --- |
| 1 | Answered. Response decode ×432.8, encode ×72.2 over 64 B → 64 KiB, against a control flat to 0.25% |
| 2 | Answered, **and the entry's shape was wrong** — 1.22× at 64 KiB rows, but the gain is in records per buffer, not at the threshold |
| 3 | Answered, and the knee is in the *tail* rather than in throughput: 52× p99/p50 at 128 KiB, recovering to 7.4× at 4 MiB |
| 4 | Answered, and it was most of the wide-arm latency — 1.3–2.5× spread at every width at depth 1 |
| 5 | Answered. Write path owns below ~64 KiB, read path above it |
| 6 | ~~**Did not run.** Zero joined records at all three widths~~ — **answered on the retake.** `f24-routing` joined every record at all three, and the answer is `reply_serialize` ×238 and `execute` ×65 on the read path, `client_serialize` ×503 on the write |

**The new gap, and it is cheap.** Filling the 8 KiB → 512 KiB hole left the *other* one: the fixed
widths still jump 1024 → 8192, and the intent log's staging buffer sits at 4096 in the middle of it.
Two arms at 2 KiB and 4 KiB on the persistent unsorted table would bracket the boundary and say
whether there is a discontinuity there at all — which is the one thing
[O34](optimizations.md#o34-a-record-wider-than-the-staging-buffer-defeats-intent-log-batching) still
cannot state, now that the `latency_buffer` sweep has established the setting is worth 1.22× at
64 KiB. **Still open, and now open on the other side of the fix**: O34 was
[built](../features/self-sizing-staging-buffer.md) without it and re-captured at +22.0% without it,
so these two arms would now measure whether the self-sizing buffer has a discontinuity at the floor
rather than whether the old writer had one at the buffer. The question is the same and the code
under it is not. Two arms, appended after the existing widths so no identifier moves.

~~**A width axis on `wire_codec`.** The cheapest item in this whole section. `shoal/benches/wire.rs`
sweeps *bundle size* (1, 10, 100 queries) and *response cardinality* (16, 256, 1024, 4096 rows) with
a fixed row of about thirty bytes, so it never varies payload **width** at all. Adding a width axis
measures the per-byte half of [O1](optimizations.md) and [O2](optimizations.md) directly, in the
micro layer, with criterion's confidence interval rather than a wall clock — and it needs no server,
no executor and no storage backend. Seconds of machine time, one file.~~ **Built**
([F22](../features/row-size-benchmarks.md)), as a second row type and four `wire_codec/width/*`
groups rather than a width added to the existing ones — widening `TitleByKeyword` would have kept
all thirty nine existing identifiers and changed what every one of them measured, against a frozen
baseline. Right that it was one file and seconds of machine time. Not yet captured.

~~**The `latency_buffer` sweep repeated above the buffer.** `macro/conf/storage/latency_buffer/*` runs
its five rungs at the grid's reference cell of 1 KiB, which is below the step at 4096 that
[O34](optimizations.md) is about, so it reports 1.06× and a `yes` in the *Real?* column for a setting
whose actual effect it cannot see. The same five rungs at 8 KiB — and ideally again at 64 KiB —
adjudicate O34 outright. Ten arms.~~ **Built** ([F22](../features/row-size-benchmarks.md)), at
exactly ten arms. A repeat carries its width in its identifier and the existing forty eight do not,
so no capture was orphaned, and `arms::conf_sweeps` keys on the width as well as the knob — a knob
at two widths is two sweeps, or the difference between the widths reads as a difference between two
values of the setting. Not yet captured.

~~**Fill the 64× hole: 16, 32, 64, 128 and 256 KiB.** The width sweep goes 8 KiB → 512 KiB with nothing
between, so the knee's location and sharpness are inferred rather than measured, and a step at 4096
is indistinguishable from a slope that starts near it. Twenty arms across the four tables. **Note
what it costs:** this edits `grid.rs`, which moves the source fingerprint of *every* grid workload,
so every existing capture is correctly reported as no longer describing them. That is a reason to
batch it with the two items below rather than to skip it.~~ **Built**
([F22](../features/row-size-benchmarks.md)), batched with the two below exactly as this entry said
to, at twenty arms. The widths are a second array rather than five entries spliced into `WIDTHS`,
because a workload's position in `workload_ids::IDS` decides its port. This entry was right about
the fingerprint cost and it did not mention the other one: the grid growing in front of the
configuration sweep re-ported all forty eight of its arms. Not yet captured.

~~**A depth-1 arm at each width.** Every grid arm runs at 32 outstanding queries, at every width. At
4 MiB that is 128 MiB in flight against a key space of sixty four partitions, so the arm measures
queueing and partition contention as much as service time — and a latency past the knee of a
throughput curve is a measure of queue depth, which is the condition
[Tuning](../operations/tuning.md#start-here) says invalidates everything else. Eleven arms on one
table separate the two. This is [what F17 left undone](#what-f17-left-undone)'s depth-ladder entry,
and the wide end is where it bites hardest.~~ **Built**
([F22](../features/row-size-benchmarks.md)), at fifteen arms rather than eleven — the axis had grown
by the time it was taken, and the reference width was already `macro/grid/depth/1`, which the two
ladders now share rather than mint twice.

~~**The width axis repeated at `r0` and `r100`.** The 1 KiB → 8 KiB divergence between the persistent
and ephemeral halves is a *write*-path effect measured under a mixture that is half reads. Sweeping
width at `r0` says how large it is when the whole mixture is writes, and at `r100` isolates the
read-path per-byte cost with no intent log in the way. Twenty-two arms per table, or eleven if only
`r0` is taken. This is the concrete case behind
[what F17 left undone](#what-f17-left-undone)'s "no interaction between axes".~~ **Built**
([F22](../features/row-size-benchmarks.md)), at both ends and on all four tables rather than the one
this entry costed — 120 arms. It needed no renderer change to be *selected* correctly, because the
existing charts filter on the read share an arm recorded rather than on its name.

~~**The stage breakdown at more than one width.** The one that would change the most. The stages layer
records nineteen points per query and runs against a single workload, so nothing says *which* stage
grows with bytes. Running it at 1 KiB, 8 KiB and 512 KiB would attribute the fall to `decode`,
`durable_write`, `reply` or the socket, and would replace most of the argument on the row-size page
with a measurement. It needs no new workload — only the `stage-profile` build pointed at three
existing arms instead of one.~~ **Built** ([F22](../features/row-size-benchmarks.md)). Right that it
needed no new workload and wrong that it needed nothing else: the two instrumented layers shared one
list, so pointing the stage layer at three arms would have tripled the hotpath phase, and both
layers handed every workload the *same* artifact path, so the second report would have landed on top
of the first. That second half is [item 73](known-issues.md), half fixed and half still open. The
list and the artifact are now per layer and per workload.

**What the six do not close.** The grid is still a cross rather than a cube: `r0` and `r100` are
swept at a load depth of 32 and the depth-1 ladder is swept at `r50`, so a cost that appears only at
one query outstanding under a pure write mixture is invisible to both. The depth-1 ladder is one
table, so the persistent-against-ephemeral subtraction that makes a width effect attributable to
storage ([F9](../features/ephemeral-tables.md)) does not exist for the depth axis — the cheapest
thing that would fix it is the same fifteen arms on `unsorted_mem`. The `wire_codec` width axis
stops at 64 KiB, because every criterion sample builds a response and sixteen 64 KiB rows is already
a megabyte of it. And the per-stage breakdown is drawn at the mean of every query rather than at a
rank, so *which* stage makes the tail is a question nobody has asked yet; the report already holds
six ranks, so this is a renderer change and not a capture.

### What F8 left undone

Workloads were specified and deliberately not built, to keep the first set reviewable. **Five of
them are one file each against an existing trait**, and the harness already carries everything they
need:

- **`sort_select/{all,keys,range}`** — the three arms of `SortSelect`.
  [F1](../features/sort-key-ranges.md) shipped with no benchmark at all and this is what would
  give it one.
- **`projection/{full,projected}`** — a narrow projection against a whole wide row. Same for
  [F2](../features/projections.md); the `ItemKeys` projection already exists in the workload
  schema for it.
- ~~**`transport/{send_one,send_batched,stream,stream_unordered}`** — the four client transport
  modes over an identical query mix. This is also the only thing that could say how much of a
  measured latency is the harness's own, which is the open item above, **and it is what every page
  of [Direction](../direction/overview.md) is blocked on** — the client is the one layer of this
  system whose total has never been bounded.~~ **Built**
  ([F13](../features/transport-workloads.md)), as **eight** workloads rather than four. This entry
  specified the mode axis and missed the one that decides whether the set can do its job: a second
  axis on row width, a 256-byte row against a MiB one. The page most blocked on these is
  [D4](../direction/encryption.md), whose question is a *per-byte* cost, and four 256-byte
  workloads would have answered it with a number near zero — at that width the fixed per-response
  costs dominate and the four modes spread nearly 4×, while at a MiB they collapse into one number
  because the wire is the whole cost. What remains open is the subtraction the entry hoped for: a
  sample still includes the server's work, and separating the two needs the client-side spans
  [O28](optimizations.md) asks for.
- ~~**`durability/{fsync,async}`** — see the `Async` vs `Fsync` item above.~~ **Built**
  ([F20](../features/configuration-sweeps.md)), as `macro/conf/storage/durability/r50/{fsync,async}`.
  Note it is *not* under `macro/durability/` as this entry names it: a configuration arm belongs
  with the other configuration arms, because what it varies is the server rather than the query.
- **`mutate/{update,delete,exists}`** — entirely unmeasured today.

**Two need something that does not exist yet**, and are not one file each:

- **`compaction`** needs a way to force a compaction and observe it from a client, which means a
  server-side counter first. Its wall clock would otherwise be dominated by the write path it is
  trying to isolate.
- **`recovery`** needs a second `ShoalPool::start` in one process — which is the thing
  [F8](../features/purpose-built-workloads.md) deliberately avoided, since glommio pins its shards
  at start and there is no supported way to undo that — or the two-process crash-test shape in
  `shoal/tests/utils.rs`, which [F36](../features/cluster-harness.md)'s cluster fixture and
  `shoal-workload serve` now give the benchmark the pieces of. The `RestartAfterSeed` arm restarts
  *between* phases, in separate process lifetimes, which is not the same thing.

~~**A readiness signal in `ShoalPool::start`.** F8 replaced the five-second sleep with a probe that
retries a real query until one is answered, which is correct but is still the client working
around a missing server facility. `ShoalPool::start` spawns its shard threads and returns without
joining them, so there is no moment at which the pool knows every shard has bound.~~ Built as
`ShoalPool::ready` by [F36](../features/cluster-harness.md)
([Resolved #38, 58, 88](resolved/pool-readiness.md)). The probe stays, for the question it
answers — whether an encrypted arm's handshake works — and now runs after `ready`, so it no longer
logs a dozen refusals. The pool-wide recovery summary described earlier on this page is still
open: `ready` knows when every shard has finished starting, which is the moment it needs.

**The evicted fanout arms warm up as they run.** A restart empties memory, but the first query to
touch a partition faults it back in and it stays there. The fanout arms read 4,096 partitions
repeatedly, so at *n* = 256 a full run touches each about fifteen times and roughly 93% of its
reads hit something already resident. The consequence is visible in `f8-powersave`: the evicted
arms' medians converge on the resident arms' as *n* rises while their p99s separate by up to 11×.
The cold reads are in the tail rather than the middle. Fixing it means either many more partitions
— which makes the seed phase dominate the run — or evicting between queries, which measures
eviction as well as reading. Neither is obviously right, which is why neither was done.

**Confirming the O13 curve.** `macro/fanout` was built to make O13's quadratic term visible and
the first full capture does not establish it — see
[Optimizations](optimizations.md#which-entries-a-benchmark-can-currently-adjudicate). What is
needed is a capture on a `performance` governor and a committed tree, and a second one confirming
it, which is the protocol this repository already requires of the micro layer. Until then O13
remains argued from the source.

**A frozen macro reference.** `docs/perf/baselines/B1-performance.json` is the frozen *micro*
baseline and is unaffected by F8. There is no frozen macro reference for the new workloads:
`f8-powersave` was taken on a `powersave` governor and a dirty tree, so it is a first capture
rather than a baseline. Establishing one means a `performance`-governor run on a committed tree,
committed as `B2-workloads`. Note `promote` cannot enforce this — it only knows about micro
baselines — so it is a convention rather than a mechanism.
[F17](../features/workload-grid.md) sharpens what such a reference should be taken over: the grid's
reference cell is the one point four separate sweeps cross at, so a `B2` that covered the grid would
be a reference for the whole cross rather than for a list of unrelated workloads.

### What F17 left undone

The grid is a **cross, not a cube** — each axis swept fully against a fixed reference of the others.
What that buys is a capture of four to five hours instead of an overnight one; what it costs is
every entry below.

- **No interaction between axes is measured.** A cost that appears only at a wide row *under a
  write-heavy mixture* is invisible to both sweeps, because the width sweep runs at `r50` and the
  mixture sweep runs at 1 KiB. The cheapest thing that would find one is a third sweep at a second
  reference — say the width axis again at `r0` — which is eleven more arms per table rather than the
  two hundred and sixty four a full cube costs. ~~Nobody has looked for such an interaction; the
  claim that there is none is an assumption, not a finding.~~ **Somebody has now looked, and the
  assumption is wrong.** Over the octave 1 KiB → 8 KiB the persistent arms lose 31% of their
  throughput and the ephemeral arms lose 6%, which is a width effect that lives entirely in the
  write path and is being measured under a mixture that is half reads. The `r0` sweep this bullet
  proposes is exactly what would size it, and is [filed above](#the-row-size-axis) with the reason.
  See [Row size and what it costs](../tables/row-size.md). ~~The `r0` sweep this bullet proposes is
  exactly what would size it~~ — **that sweep is built**
  ([F22](../features/row-size-benchmarks.md)), at both ends of the mixture and on all four tables
  rather than the eleven arms per table this bullet costed. ~~It has not been captured, so the
  interaction is still known to exist and still unsized.~~ **Captured and sized**: over 1 KiB →
  8 KiB the pure-write arm falls to 58.8% of its own 64 B rate while the pure-read arm holds at
  96.7%, so that octave is the write path and essentially nothing else. Past ~64 KiB the two cross
  and the read path falls about three times as fast. The interaction is real, it is now measured at
  both ends of the mixture, and what remains unmeasured is the *cube* — a cost that needs a pure
  write mixture **and** a particular load depth together is still invisible.
- **YCSB workload E (short range scans) and F (read-modify-write) are not built.** E needs a scan
  over a sorted table whose partitions hold many rows, which is a different seeding shape from
  anything the grid does — every grid arm writes one row per partition so that the four tables stay
  comparable. F needs a read and a write of the same key inside one logical operation, which the
  disjoint-range write scheme deliberately makes impossible. Both are real gaps against the
  published YCSB set and both are more than one file. Scans across partitions are planned on
  [Scans](../future-work/scans/overview.md); YCSB workload E stays optional there
  ([W1](../future-work/scans/prerequisites.md#optional)).
- **Writes are inserts, never updates in place.** The reasoning is on
  [F17](../features/workload-grid.md) and it is sound, but it means the update path — the one an
  `#[shoal(update)]` query drives — is measured by nothing at all, which the `mutate/*` entry above
  already asks for.
- **The depth ladder covers one cell.** Every other arm in the grid is assumed to sit at the same
  point on its own throughput curve as the reference cell does, and that assumption has not been
  checked at the wide end, where the byte budget makes an arm's query count two orders of magnitude
  smaller. **The wide end is now known to be where this bites.** At 4 MiB the depth of 32
  is 128 MiB outstanding against a key space of sixty four partitions — fewer keys than the load is
  deep — so those arms measure queueing and partition contention as much as service time, and
  [Row size and what it costs](../tables/row-size.md#what-the-capture-cannot-tell-you) cannot
  attribute its own percentiles because of it. ~~A depth-1 arm at each width is
  [filed above](#the-row-size-axis).~~ **Built** ([F22](../features/row-size-benchmarks.md)): the
  whole width axis at one outstanding query, on the persistent unsorted table, crossing the ladder
  at `macro/grid/depth/1`. Every arm that is not on that table is still assumed to sit where the
  reference cell does.
- **The skew sweep measures a resident table.** Its gap is locality inside a table that fits in
  memory, not a hit rate against disk, so it is a floor on what skew is worth rather than an
  estimate of it. Measuring the other case needs a working set deliberately larger than
  `resources.memory`, which is a seeding shape nothing here has.
- **No comparison against another database.** The identifiers and `ScaleFacts` are shaped so a
  foreign system's numbers could be described in the same schema — the axes are recorded as fields
  rather than only in the identifier string, which is the part that would otherwise have to be
  reverse-engineered. Nothing that would consume such a capture is built, and a fair comparison
  needs more thought than a schema: the other system's client, its durability setting and its own
  saturation point all have to be argued about before a number means anything.

### What F20 left undone

The configuration sweep is a cross for the same reason the grid is, and pays the same price. It also
inherits one gap the grid does not have: it measures a machine as much as it measures a database.

- **A narrow capture cannot reach the pages, and narrow captures are what the tooling encourages.**
  `render` picks its current capture as the newest one carrying a *micro* layer, so anything taken
  with `--group` or `--layer macro` is committed, listed, and never drawn
  ([item 77](known-issues.md#77-a-macro-only-capture-can-never-reach-the-pages-it-was-taken-for)).
  The cheap fix is not to mix captures within a page — that is the thing
  [Baseline](../performance/baseline.md) forbids — but to let a page label a row whose arm a newer
  capture has re-measured, the way the freshness table labels a stale layer. Until then the way to
  get a narrow answer onto a page is `render --current <label>`, which requires the capture to be
  complete enough to draw every page, or a full capture at two hours.
- **No interaction between two settings is measured.** A write-behind depth that only pays off at a
  large buffer shows as two flat sweeps, and nothing would say so. The cheapest thing that would
  find one is a second reference for the storage half — the write-behind ladder repeated at
  `latency_buffer/64Ki` — which is five more arms rather than the twenty-five a full cross of those
  two costs. As with the grid: the claim that there is no interaction is an assumption.
  **[F23](../features/self-sizing-staging-buffer.md) made one of these pairs matter rather than
  merely possible.** `max_buffer_size` and `write_behind` multiply: the staging half of a writer's
  memory is `(write_behind + 1) × max_buffer_size`, per table, per shard, and with the shipped 128
  and 256Ki that is 33 MiB a writer at its worst. Nothing measures whether a deep queue of large
  buffers beats a shallow one, and nothing sweeps `max_buffer_size` at all — it is the first knob
  added to the configuration since this page was written that has no sweep. Adding one is five arms
  and it changes no existing identifier; adding a *cross* against `write_behind` is twenty-five.
- **The storage knobs are swept at `r50` only.** A setting that only bites under sustained writing
  is being asked half a question. Repeating the six storage sweeps at `r0` is twenty-three more
  arms and would say whether the barrier's group-commit behaviour changes the shape of any of them.
- **The storage knobs are swept at one row width as well**, and for `latency_buffer` that is worse
  than the mixture gap above. The sweep runs at the reference cell's 1 KiB rows against a 4096 byte
  staging buffer, where three records already share an aligned write — so it is measuring the flat
  side of a step. `StreamWriter::prep` stops batching entirely once a record exceeds the buffer
  ([O34](optimizations.md)), which is where the setting's whole effect lived and where the sweep
  never went. The 1.06× it reports is a `yes` in the *Real?* column for a question asked at the one
  width whose answer is no. ~~The five rungs repeated at 8 KiB are
  [filed above](#the-row-size-axis).~~ **Built** ([F22](../features/row-size-benchmarks.md)), at
  8 KiB and at 64 KiB, and the configuration page now labels every sweep with the width it ran at so
  the 1.06× row no longer stands alone. What this bullet did not say, and what building it showed:
  the *other* five storage knobs are still swept at 1 KiB alone, and nothing has asked whether any
  of them is a step too. **And what building the answer showed**: those ten arms settled O34, O34 was
  [built](../features/self-sizing-staging-buffer.md), and the knob they sweep is now a floor rather
  than the buffer size — so a capture of them is flatter than the one that justified them, for the
  good reason rather than the bad one. `f23-staging-buffer` took exactly that capture: 1.225× of
  spread at 64 KiB rows became 1.010×.
- **The memory sweep brackets one working set.** Its rungs are sized against the reference cell's
  own — about 1.6 MiB a shard from the seed plus half as much again from the run — so `1Mi` and
  `4Mi` straddle it and the rest are flat. What that cannot say is whether the *ratio* it finds
  holds at a working set a hundred times larger, where compaction and eviction have far more to do.
  Answering that needs a seeding shape deliberately larger than the limit, which is the same thing
  the skew sweep's entry above asks for; building it once would serve both.
- **Nothing checks that the recommendations are acted on.** `every_sweep_covers_the_shipped_default`
  asserts the sweep brackets what `shoal.yml` says; nothing asserts `shoal.yml` says what the page
  recommends. That is deliberate for now — the committed file is the baseline every historical
  capture was taken under, and retuning it invalidates all of them — but it means the page can
  recommend a value nobody ever adopts and no test will mind.
- **The results are a property of one machine and one device.** A buffer size is rounded up to the
  disk's O_DIRECT alignment and the shard curve is a curve in one box whose client shares its cores.
  Nothing here transfers to other hardware as a number. A second capture on different hardware would
  say which of the *shapes* transfer, and there is no second machine.
- **`ServerNeed::None` is still unused.** F20 configures servers rather than avoiding them, so the
  arm F8 added for a workload that drives engine internals with no server at all remains as empty
  as the entry above says.

### What F21 left undone

- **Nothing checks the groups cover the registry.** A workload in no group is reachable only by
  prefix, which is the state everything was in before groups existed — so a family added without a
  group silently reverts to it.
- **A group's summary can drift from its membership.** `every_group_selects_something` checks a
  group is non-empty. Nothing checks that `isolating` still describes what it holds, which is the
  same class of gap [F18](../features/results-pages.md) records for its page prose.
- **`FULL_MACRO_CAPTURE_SECS` is a hand-maintained constant.** Every `~capture` projection is
  proportionally wrong until somebody updates it, and nothing detects that it has gone stale. The
  honest fix is for a capture to record its own end-to-end duration in `CaptureMeta`, which nothing
  does today — the artifacts record what was measured and never what the measuring cost.

~~**A sorted table cannot have an integer sort key.** `RkyvSupport` is implemented for `String` and
for nothing else, so `#[shoal(sort)] at: u64` does not compile. The F8 workload schema works
around it with zero-padded decimal strings, which is what makes lexicographic order agree with
numeric order for a range scan. This is a missing impl rather than a design decision: nothing about
the sort path requires the key to be a string, and every sorted table in the wild will hit it.~~
**Built** ([Resolved #42, #207](resolved/sort-keys-of-any-type.md), 2026-11-05): a sort key is any
`SortKey`, the integers, `bool`, `char`, `String`, `Uuid`, `Option` and tuples of keys among them,
and a schema's own type opted in; and chrono's times, which no impl could admit, are
[F131](../features/time-types.md). It was a missing impl and one invariant beside it: an archived
partition is sought by its keys' archived order, so a type is admitted only where that order is its
own. The F8 schema keeps its padded strings so its captures stay comparable;
[O156](optimizations.md#o156-an-integer-sort-key-priced-beside-a-padded-string) prices the
difference.

**Rows sized without deepsize2.** Every table's row is `DeepSizeOf`, which is how a partition
charges its rows to a node's budget, and deepsize2 has no `uuid` impl and no attribute that skips a
field. A row holding a `Uuid`, as a sort key since
[Resolved #207](resolved/sort-keys-of-any-type.md) or anywhere else, writes its `DeepSizeOf` by hand
(`ByUuid` in `shoal/tests/partition_keys.rs`, `Minted` in `shoal/tests/sort_key_types.rs`), and a
hand-written impl that forgets a field undercounts, which is
[Resolved #196](resolved/row-charge-undercount.md)'s failure. The table derives could generate a
row's size from a trait of Shoal's own, implemented for std's types, `Uuid` and `shoal::time`'s, as
`SortKey::heap_bytes` already is for a key. Not built with Resolved #207 because it changes the
supertraits of every table, and any row holding a type of its own would need a new impl: a change
to every schema for a convenience to some.

### What F25 left undone

[F25](../features/read-buffers-are-filled-not-zeroed.md) stopped both ends of a round trip writing
zeroes over a buffer the read on the next line overwrites. Two things it deliberately did not do.

- **A `poll_read` over `MaybeUninit` on the glommio fork.** The client's half of that fix is sound
  by a *check*: tokio's `ReadBuf` counts what a reader initialized, so the `set_len` after it is
  discharged at runtime. The server's is sound by *construction* instead — `futures::io::AsyncRead`
  takes a `&mut [u8]` and reports nothing, so the argument has to be that `RequestBody::read_from`
  is the only way the value can be built. `glommio` is a path dependency at `../glommio` and its
  `NonBuffered` stream already reads straight into the caller's slice with `yolo_recv`, so a
  variant taking `&mut [MaybeUninit<u8>]` and returning how many bytes it wrote would let the
  server discharge the same runtime check the client does and retire the structural argument
  altogether. **Not taken because it is a change to another repository**, and because the
  structural argument is one type with a private field rather than something spread across call
  sites. Worth doing the next time that fork is touched for another reason.

- **No stage covers the body read.** `base`, the stamp every stage offset is measured from, is
  taken *after* `read_exact` returns, so the allocation and the read both fall in `net_in` —
  `base.since(client.written)` — beside real wire time, and nothing separates them. That is why
  `f24-routing`'s `decode` ×199 was read as locating O29 when it could not: there is no stage there
  to look at. A `body_read` stamp taken before the allocation, with `base` kept where it is, would
  make the read a stage of its own without moving the meaning of any existing offset. ~~It is the
  twentieth stage rather than a change to nineteen~~ ~~— it is the **twenty-first** now, since
  [F26](../features/archive-routed-requests.md) took the twentieth for `query_decode`.~~ It is the
  **twenty-second**: F26 took the twentieth for `query_decode` and the twenty-first went to
  `partition_wait`, the disk wait that splitting the decode out of `execute` left with no stage to
  belong to. It would
  need a family entry and a column on the stage tables. **Not taken here** because the entry it would have measured is now closed and
  the micro layer answers it directly; it is worth building the next time something on that read
  path is in question.

- **The error frame's `vec![0u8; msg_len + ..]`.** The same shape on the client, bounded at four
  kibibytes by the protocol's message bound, so it is not asymptotic in anything and not what
  either entry was about. Left alone on purpose.

### What F26 left undone

[F26](../features/archive-routed-requests.md) closed
[O1](optimizations.md#o1-queries-are-fully-deserialized-on-arrival) by making the coordinator route
a bundle without deserializing it. The query is still deserialized — once, on the shard that
executes it, instead of once plus a clone on the coordinator.

**Executing against the archive.** The full form of O1: the table layer reads filters, sort keys
and rows straight out of `&ArchivedQueryKinds` and a query is never deserialized at all. This is
where the rest of that entry's cost lives, and it is a different size of change — `XL` rather than
`L`. It reaches every table method, both partition kinds, and the derive's filter and update
codegen, because each of those names the owned type today.

Three things are worth knowing before anyone starts:

- **The ceiling is lower than it looks.** An insert needs an owned row to put in its partition map
  whatever the query layer does, so the write path's copy does not go away — it moves to the point
  of insertion. What this would buy is on the *read* path, where a get's filters and sort keys are
  read and discarded.
- **It wants [O2](optimizations.md) beside it.** O2 is the response half and is the larger entry;
  a design pass that makes the table layer archive-aware in one direction and not the other is
  doing the harder half of the work twice.
- **`narrow_to` becomes the awkward part.** Narrowing an archived query means either building an
  owned one after all — which is what this is trying to avoid — or carrying the shard's key set
  alongside the archive and having every scan filter against it. The second is probably right and
  is a change to how a get names its partitions, not just to where it is decoded.

Filed rather than kept on the optimizations page, because it is a missing capability with a design
attached rather than a defect: the code does what it means to do.

**The fan-out get is now deserialized once per shard.** Stated as a limitation on F26's page rather
than as work, because it is close to a wash — a filter-set clone and a filter-set deserialize are
the same allocations — and because measuring it needs a workload that fans one *wide-filtered* get
across many shards, which none does. If the capture shows fan-out arms regressing, this is the
first place to look.

### ~~Archive checksums~~

**Done**, by [F44](../features/repair.md): a format 2 archive begins with a header and every
record in it is `[size][gxhash64][payload]`, verified once at the one read path
(`ArchiveMap::read_record`), and the checkpoint file and the retry sidecar carry one too. What
is left of this entry is the format 1 tail - an archive written before F44 is read unverified
and counted until an archive compaction rewrites it - and the rebuild-by-scan path, which is
still not there. The rest of the entry is kept as it was, for the reasoning.

~~Intent log records and the map snapshot are checksummed; archive payloads are not. Corruption
there is caught only if rkyv validation happens to reject it.~~

One class of thing that used to arrive here is no longer corruption at all. An archive that was
not on disk was created empty and read short, so validation was where "this file is missing"
surfaced, wearing the costume of a bad payload. That now fails at the open with an error naming
the archive ([Resolved #57](resolved/missing-archive.md)), which is worth knowing before reading a
validation failure as evidence of on-disk damage.

~~and several call sites `.unwrap()` that result.~~ Not any more.
[F4](../features/validated-archives.md) moved that validation to the one place a partition arrives
from disk and made it a `Result` there, so the thirteen `.unwrap()`s it used to be spread across are
gone. **That makes this entry more valuable rather than less**, for two reasons. Validation now
happens exactly once per read, so it is the single point where a checksum would belong beside it;
and it is the only thing standing between a corrupt archive and an unchecked read, which is now a
statement about one function rather than about thirteen call sites. The `access_unchecked`-everywhere
form of [O3](optimizations.md), which F4 deliberately did not take, is still gated on this.

### The tables keep gxhash

Considered while [X5](../object-storage/checksums.md) chose the object store's checksum on
2026-10-03, and deliberately not done then. The user's call was to choose and record only, as X4
did.

X5 found gxhash's `Hasher` gives a different answer for the same bytes cut differently, and
chose CRC-64/NVME for chunk units for that and for its combine. Every gxhash the tables use
still hashes pieces its own format fixes, and does so identically wherever it is checked:

- WAL frames and the control store's frames, `gxhash32` of a whole frame;
- archive records, `[size][gxhash64][payload]`;
- the checkpoint file and the retry sidecar, `checksum_of`, one `write` of the whole;
- a partition's replication digest, a row's length and then its bytes;
- a snapshot stream's chunks.

So nothing is wrong today. What moving them onto CRC-64/NVME would buy:

- one checksum in the tree with a definition outside a crate, so a reader of Shoal's files in
  another language needs no port of gxhash 2.3.1;
- no copy in the snapshot stream: its `FileHasher` copies every byte into a fixed 64 KiB block
  so that gxhash's answer does not depend on how the lane delivered it
  (`shoal-core/src/server/replication/snapshot.rs:86-91`), and a CRC fed as the bytes come
  needs no buffer;
- a combine, where a digest is folded from many pieces, as the replication digest is.

What it would cost: a format change to every file a node writes, and the WAL's frame on the
wire. The partition key's gxhash is not part of this. It decides placement rather than
integrity, and moving it re-homes every row ([Resolved #65](resolved/gxhash-pin.md)).

Revisit when a file format is next changed for its own reasons, or when something outside Rust
has to read a node's files.

### Growing a pool's placement groups

Left by [X2](../object-storage/placement-simulation.md#what-x2-does-not-settle) on 2026-10-03.
A pool's placement groups a tablet is a power of two fixed when the pool is made, chosen so one
consumer puts about two thousand chunks on each device. A pool that grows from six devices to
six hundred outgrows its number: the fullest device drifts further over the mean as the chunks a
device fall, and exceptions take up the slack until they are many.

Growing it is a split. Doubling the number halves every group's sub-range of its tablet, and
rendezvous draws each half's set afresh, so a half keeps its parent's slices only where the new
draw happens to agree. What a split moves, how the two halves' positions are seeded from the
parent's, and whether a split can be done one tablet group at a time were not simulated. Until
they are, the number is fixed at the pool's creation, and a pool that outgrows it is a
migration to a new pool.

The number also bounds the tablet: a placement group's prefix is the tablet's twelve bits and
log2 of the number, so a tablet can split that many times under the pool before a split splits
placement groups ([S5](../object-storage/placement.md#a-placement-group-is-a-sub-range-of-a-tablet)).

### Quarantining a damaged intent log

A compaction now says when it deletes a log it could not read to the end
([item 44](resolved/compaction-tail-loss.md)), but it still deletes it, so an operator who reads
the warning has nothing left to look at. The obvious answer — keep the file — does not work as
stated: a log left in the intent directory is not inert, because `find_inactive_intent_logs`
matches on the name, so every subsequent startup replays it, hits the same damage, and re-drops
the same tail forever.

What is wanted is a rename out of that pattern — a `.corrupt` sideline the compactor moves the
file to instead of removing it — plus something that stops those accumulating without bound. Both
halves are small; the reason this is filed rather than done is that neither has a caller yet.
Nothing reads a quarantined log, and until a repair tool or an operator workflow exists, moving
files into a directory nothing ever looks at is worse than the warning alone.

The same argument applies on the recovery path, which discards a damaged tail with the same
finality ([Recovery](../storage/recovery.md#truncation-and-corruption)).

### Recovering a failed intent log without a restart

A table whose intent log fails a write or an fdatasync refuses writes until the server is
restarted ([Resolved #122](resolved/intent-log-failure.md)). That restart takes down every
other table on the node, just to reopen one file. What is wanted is an admin operation that
recovers one table's log in place:
1. seal the failed log at its durable watermark, so the hole and anything past it are never replayed
2. open a new log at the next generation
3. hand the sealed prefix to the compactor
4. clear the table's failed flag

Two things keep this filed rather than done:
- **Nothing can yet say the device is healthy again**, and the operation is only safe once it is.
- **Sealing needs the compactor to accept a log whose valid prefix ends before its last byte.**
  Today a log is read to its first empty record, which happens to be the hole, but nothing
  promises that.

### Storage engine abstraction

~~`StorageSupport` and `Loaders` are written as extension points but have exactly one
implementation. Until a second exists, treat the abstraction as unproven — a memory-backed engine
for tests would be the natural first user.~~ [F9](../features/ephemeral-tables.md) built that
second user, and it was indeed the natural one: `NoStorage` is a memory-backed engine, and adding
it needed one new `Loaders` variant and one guard in the generated loader spawn — the trait itself
did not have to move.

**What it did not prove.** `NoStorage` answers "nothing" to most of the trait. Every method that
describes how bytes reach a device — `commit`'s buffering, `read_intents`, `load_partition`,
`fill_durability` — still has exactly one real implementation, so a second *persisting* engine
would still be the first thing to exercise them.

The original note's warning stands and is worth repeating: the storage tests deliberately do *not*
want a memory-backed engine underneath them. They run against a real filesystem on purpose,
because glommio silently disables O_DIRECT on tmpfs, and running them on `NoStorage` would hide
exactly the alignment and `fdatasync` behaviour they exist to check.

### What F139 left undone

[F139](../features/io-workers-off-the-shards.md) moves the table shards' io_uring workers and blocking
threads where `resources.io_worker_cpus` says. Two pieces were left out on purpose:

- **The object executors' workers stay on their own cpus.** An object executor syncs too: an apply's
  shared flush and its journal's records. Its workers preempt its loop the same way a shard's did.
  But its cpu may be in the set itself (the lab's tmdb nodes run one on the control core's sibling),
  and nothing measured what moving them costs or buys an object read's tail. The builder option is
  there (`LocalExecutorBuilder::io_worker_cpus`, `server/objects/executor.rs`); a measurement of the
  bench's object arms would decide it.
- **Each shard's blocking thread on its own cpu under `own`.** Under `own` every shard's blocking
  thread stays on one shard's cpu
  ([O170](optimizations.md#o170-every-shards-blocking-thread-runs-on-the-first-shards-cpu)), since
  the glommio fork's pool builder places every executor's blocking threads alike. Placing each by its
  executor would need the fork to take a placement for each.
- **A remedy for O171**, the user's to choose: off the shards' cpus every shard's syncs went through
  fewer of the drive's queues, which lost the cell a quarter of its inserts, so `own` is the default
  ([O171](optimizations.md#o171-a-nodes-syncs-sent-from-fewer-cpus-go-through-fewer-of-its-drives-queues)
  lists the candidates).

### Counts for chains written before wire 27

[O203](optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot) keeps a sorted partition's live
rows in its index slot as each writer writes it, so a count reads none of its records. A chain written before the
wire, or by a standalone build before O203, has no count, and gains one only when a whole merge, an install or a
folding pass writes it. Two pieces were left out on purpose:

- **A piece merge over an uncounted chain counts nothing.** It rewrites only the pieces its batch lands in, and its
  count is the old one less and plus theirs, so with no old count it has none. Counting the kept pieces would read
  them all, which is what [O167](optimizations.md#o167-a-merge-rewrites-every-piece-of-a-large-partition-it-merges-whole)
  stopped. A large partition written to only a piece at a time stays read by a count.
- **A pass that moves an uncounted chain's records as they lie copies its none.** It reads every record it moves, so
  it could count them, at a validation a record (several GB a second in release), a pass's records once read off a
  sixteen-byte boundary copied to one first, as `fields_of_record` does. Nothing measured how many uncounted chains
  an upgraded cluster keeps, or what counting them would buy its counts.

### Overriding a nested configuration key from the environment

`Conf::from_file` overlays `config::Environment::with_prefix("shoal")` with no separator, so
`SHOAL_PORT`-style variables reach top level keys only. Nothing nested, such as
`storage.default.filesystem.latency_sensitive.path`, can be set without a file. That is why the
`tmdb_dataset` example grew a `--storage` flag
([Resolved #126](resolved/storage-directory-unusable.md)), since removed with the example
([F54](../features/tmdb-dataset-deployment.md)): a deployed node reads the `shoal.yml` rendered
for it. Adding `.separator("__")` would open
every key to the environment. The work is checking that no deployment already sets a `SHOAL_`
variable that a separator would reinterpret.

### Build and packaging

- No `rust-toolchain.toml` despite requiring nightly, so the failure mode is a confusing
  compile error ([Building](../getting-started/building.md)).
- The `../glommio` path dependency makes the build non-reproducible from this repository
  alone and blocks publishing.
- No CI configuration in the repository.
- **No cross-compiling in `shoaladm`.** A host of another architecture than the machine running
  it is refused by name ([F63](../features/shoaladm.md)). Building for it would need the target
  installed and a linker for it, and a `--target` on the node build; the wrapper crate and the
  per-class target directories are already shaped for it.
- **A `main.rs` schema is a module of the generated crate** ([F63](../features/shoaladm.md)):
  `crate::` paths in it do not resolve, the project's `build.rs` does not run, and a `#[path]` on
  a `mod` is not followed by the scan. A project that hits any of these keeps its schema in a
  library, which the wrapper depends on instead. Copying the file into the wrapper and rewriting
  `crate::` to `crate::schema::` would lift the first.
- The workspace is split across two editions — `shoal`, `shoal-core` and `shoal-derive` are 2021;
  `shoal-bench`, `shoalctl` and `shoaladm` are 2024. That is not a problem in itself, but
  [item 35](known-issues.md#35-a-refcell-borrow-is-held-across-three-awaits-in-the-compactor) turns
  correct for free under 2024's temporary scoping, so bumping `shoal-core` would silently change a
  latent defect into a non-defect. Whoever bumps it should read that item first and delete it
  deliberately rather than discover it was fixed.

### Documentation

Two things that no test, and no build, will ever notice.

**Nothing checks the links.** `docs/src/` holds about 1,175 internal links and anchors.
`mdbook build` verifies that a file exists — `create-missing = false` in `book.toml` — and says
nothing about a `#fragment` that names a heading which has since been reworded. The
[August 2026 review](review-2026-08.md) resolved all of them by hand and found four broken,
three of which were anchors. A `mdbook-linkcheck` backend, or thirty lines of script in CI, closes
this permanently; it is filed rather than done because there is no CI to put it in, which is the
item above.

**Nothing checks `CLAUDE.md`.** It names APIs it does not exercise and is read before every change,
which is the worst combination available; four of its claims had gone stale by the time anyone
looked ([Resolved #25](resolved/claude-md-drift.md)). The cheapest real improvement is not a
checker but a deletion: its usage sketch restates what `shoal/examples/tmdb.rs` already does
correctly and is compiled, so shrinking the sketch to a pointer removes the only part of the file
that can name a function.

### Tests

Covered and uncovered flows are catalogued in [Test Coverage](test-coverage.md), along with the
counts from an actual run. The short version: compaction and archive rotation, multi-log recovery,
the streaming client APIs, and concurrency are the gaps worth closing first — and the suite's test
binaries all bind the same ports, which
[item 38](resolved/pool-readiness.md) covers.

Multi-shard routing is no longer on that list; it gained coverage with
[item 7](resolved/sorted-limit.md).

## Dead code

| Location | Status |
| --- | --- |
| `server/cursor.rs`, `server/response.rs` | Not in the module tree; reference removed APIs. |
| `shoal-core/src/client.rs:549-603`, `:1048-1114` | Large commented-out blocks. |
| ~~`.../fs.rs:74-98`~~ | ~~The previous intent-log writer, commented out.~~ **Gone** — the block is no longer in the file. |
| `shoalctl/src/components/tab.rs:851`, `:861` | `next`/`prev`, never called — the compiler warns about them on every build. |
| ~~`EphemeralTable`~~ | ~~Cannot be used in a `#[db]` database.~~ Deleted by [F9](../features/ephemeral-tables.md), which replaced it with aliases over the persistent tables. |
| `shoal/examples/basic.rs.bak` | A `.bak` file in the source tree. |

## A single-key archived get sits above a control that should be flat

`partition_sorted/maybe_loaded/get_key/*` is 11% over the trailing capture in
`f27-grouped-responses` and still 11% over it in `f27-row-sink`, which was taken to remove the one
structural reason it could have been — see [F27](../features/grouped-responses.md#performance). At
1024 rows it went *further* out between the two, 124.89 ns to 139.79 ns, across a change that
touches its path only by removing a write.

**What makes it worth a look rather than a shrug** is that `partition_sorted/archived/walk_all/16`
reports +9.3% and +9.4% in the same two captures while using a plain `Vec` and calling nothing F27
changed. So there is a floor of roughly nine points here that belongs to the machine or the
binary's layout rather than to any commit, and `get_key` sits a couple of points above even that,
inconsistently.

Three things would separate them, in increasing order of effort:

- **Repeat a capture at one commit.** Two micro captures of the same tree bound how much of this
  band is run-to-run. Nothing in the corpus does this — every capture is of a different commit —
  so the noise band on the results pages is a *declared* constant (±9% under a microsecond) that
  has never been checked against a repeat. That is a gap worth closing on its own account, and it
  is cheap: one label, one layer, twenty minutes.

  **`f28-rearchive` raised the price of not having done it.** That capture reports
  `wire_codec/width/request/encode/serialize/65536` at **+71.5%** and its response twin at
  **+42.6%**, on arms that serialize an owned request bundle and touch nothing
  [F28](../features/rearchived-rows.md) changed. Run on their own, back to back against the parent
  commit, the same arm measures **7.50 µs at F28 against 7.80 µs before it** — *faster* — against
  the **17.7 µs** the capture recorded. So that arm costs more than twice as much two hundred
  benchmarks into a capture than it does alone, and no amount of reading the diff would have found
  that. Only the widest arms show it; the neighbouring `body/*`, `decode/*` and `access/*` arms at
  the same width are flat to within 3%. **A repeat capture is now the only way to tell which of the
  numbers on the micro page are about the code**, and the fact that a committed capture contains a
  +71.5% that is not real is the argument for taking it.
- **Bisect it.** The path is `MaybeLoaded::get` → `seek_archived` → `collect_archived`, and F27
  touched all three signatures without changing what any of them does per row beyond a branch.
  [F28](../features/rearchived-rows.md) then touched the last of the three again, so `f28-rearchive`
  is the third capture over this band and the control is `archived/walk_all` in every one of them.
- **Look at the sink's size.** `RowSink` carries `groups` and `run_started_at`, which only the
  sealed path uses, so every per-partition scan on the owned path constructs and drops a `Vec` it
  will never write to. Moving those into the caller is a simplification whether or not it is this.

Filed rather than chased, because the absolute figure is fifteen nanoseconds on a benchmark that
returns one row, and the resident scans it sits beside moved by 96%.

## The field shapes the mirror does not cover

[F28](../features/rearchived-rows.md) writes an archived row back out field by field, and the
classifier that decides how each field is written has three outcomes: copied as a block, written
out of the archive through that type's own mirror, or materialized on its own. What it recognizes
is scalars, `String`, and `Vec`/`Option` of something it recognizes. Everything else falls back,
correctly and silently.

Three of those fallbacks are worth closing, and none of them was in scope:

- **`HashMap` and `BTreeMap`.** rkyv archives both, and both expose enough to be resolved from
  outside — `ArchivedHashMap` has `serialize_from_iter`. A map field is a plausible thing for a
  schema to hold and it currently materializes whole.
- **`Option<Tag>` and `Vec<Tag>` for an opaque `Tag`.** The classifier looks one level in and gives
  up if the inner type is unknown, so the whole field falls back. If `Tag` is `#[shoal(rearchive)]`
  it should compose, and the machinery already does — `ArchivedRef` substitutes into rkyv's generic
  impls. It is the classifier that stops, not the runtime.
- **`#[shoal(rearchive)]` cannot be applied to a type the schema does not own.** The opt-in emits
  `<Ty as Rearchive>::…`, so `Ty` needs an impl, so the schema has to be able to write one. A
  blanket impl for anything that is `Archive + Serialize + Deserialize` would collide with the
  specific ones; a derive macro exported for the purpose would not, and is the shape to reach for.

The reason none of these was taken is that each one costs a field shape's worth of code and testing
for a schema nobody has yet written, while the fallback is already correct. What makes them cheap
now is that the hard part — the trait, `ArchivedRef`, and the resolver that keeps a materialized
value alive — is built and tested.

## A row holding a `Uuid` sizes itself by hand

Found by [Resolved #93](resolved/archived-partition-hash.md), which made a `Uuid` partition key
compile and froze one in the golden key set. Every row derives `deepsize2::DeepSizeOf`, which the
tables use to account memory. deepsize2 0.1 has no `uuid` feature, and its derive cannot skip a
field, so a row with a `Uuid` field anywhere fails to compile unless it implements `DeepSizeOf`
by hand. The orphan rule forbids an impl for `Uuid` itself in a schema crate. The test's `ByUuid`
writes the impl by hand: a uuid is sixteen inline bytes with no children, so the row counts its
other fields.

It matters for [M12](../object-storage/milestones.md#m12-tables-what-the-metadata-needs): an
object's id is minted as a UUID v7 ([S3](../object-storage/objects.md#object-id)), and the
spikes keyed it as `u128` (X8, X10), which derives. Whichever type the generated rows use is a
persisted key, since a `Uuid` and the `u128` of the same bits hash to different partitions. Two
ways to close it: a `#[deepsize(skip)]`-style attribute in deepsize2's derive, which is a change
to a crate Shoal does not own, or a `DeepSizeOf` the table derives emit for a row themselves, which would also let a row count what deepsize2 cannot see. Not built, since
a `u128` key works today ~~and M12 has not chosen the type~~ and M12 chose it: the generated rows
key an object by a `u128` ([F79](../features/bucket-schema.md#design-choices)), so no object
store row needs this. A schema of its own with a `Uuid` field still does.

## Position-keyed intent frames

Filed by [Resolved #148](resolved/stale-intent-log-tail.md). A map intent frame is
`[size][gxhash64][payload]` and says nothing about where it belongs. A whole frame found past a
log's end, in bytes a partial flush left there, passes its checksum wherever it came from: an
archive record, or an older intent of the same log, which decodes and would be replayed. The
glommio fork now zeroes those bytes, so a log written since cannot hold one. A log written before
cannot be told apart. Keying each frame's checksum by its offset (or giving it a sequence number)
would make a frame valid only where it was written, at the cost of a format change the reader has
to accept both sides of.

## ~~A node's memory on `Stats`~~

**Done in round 11** of the [cluster testing](../cluster-testing/performance.md#who-leads-the-busiest-groups): `NodeStats` carries the shards' row bytes, their eviction budgets and the process's resident memory, and `shoaladm stats` prints them. On the lab under the bench: about 340 MiB of rows against 2.9 GiB resident a node. What follows is the todo as it was filed.


Filed by [Resolved #149](resolved/node-memory-budget.md). The eviction budget counts table data
alone. The archive maps (an entry per partition), the WAL's index and caches, openraft's state and
every I/O buffer sit outside it, and nothing reports them. A deployment sizes the budget against
the host's memory by guessing the headroom. Each shard's `memory_usage` and budget, and the
process's resident memory, on the node's `Stats`, would let an operator read it instead.

## ~~Per-group write rates in `Stats`~~

**Done in round 11** of the [cluster testing](../cluster-testing/performance.md#who-leads-the-busiest-groups): `NodeStats::hot_groups` names the eight busiest groups a node leads, by writes a second over the last interval, and `shoaladm stats` prints the cluster's ten busiest with their leaders. It did not support O64's hypothesis. Weighing leadership balance by it is not done: see [weighted leadership](#leadership-is-spread-evenly-whatever-each-member-can-do). What follows is the todo as it was filed.


Filed by [O64](optimizations.md#o64-a-shorter-failover-base-halves-write-throughput-on-the-lab).
`Stats` reports each member's applied rates, and every member applies every row, so nothing shows
which leader is doing the work. The lab's load is bimodal across restarts with the leads evenly
counted, and the hypothesis is that the keyword table's hottest partitions' groups decide it by
where they are led. A leader's proposal rate per group would test it, and would let leadership
balancing weigh groups by load rather than count them.

## ~~The WAL group commit delay per inventory group~~

**Done as part of [F57](../features/cluster-reconfigure.md)**: `wal_commit_delay` at the deployment, group and node levels, rendered as `cluster.replication.wal_commit_delay`. The lab's inventory sets 3 ms on europa's group. The wizard carries it but has no form field for it yet. What follows is the todo as it was filed.


Filed by [O61](optimizations.md#o61-a-fast-device-syncs-the-wal-in-batches-too-small-to-fill-a-page).
`cluster.replication.wal_commit_delay` belongs to a device, and an inventory's groups are where a
deployment says which nodes have which storage. A deployment cannot set it at all yet: the lab's
experiment edited europa's `shoal.yml` by hand. A group-level key the renderer writes would let a
mixed cluster set it on its fast nodes alone.

## What a row's allocations take

Filed by [Resolved #196](resolved/row-charge-undercount.md), which charged a sorted row with its
key and its share of a B-tree node, made the two bases agree and reported the eviction list, and
left this. A row's charge is `deep_size_of`: the bytes its fields ask for, with every String and
Vec block counted at its capacity. The allocator rounds each block up to a size class, and a
Movie row holds about thirty of them - eleven Strings and five `Vec<String>`s of a few short
strings each - so what the heap holds for a row is more than what the row asked for. What it
needs: either a walk over a row's heap blocks that rounds each to the allocator's class (a size
trait of shoal's own, since deepsize2 sums capacities and offers no hook per block), or a
counting allocator whose per-thread live counter is read before and after a row is deserialized
and inserted, which counts the rounding exactly and costs an increment on every allocation the
node makes. Round 16 measured the gap that is left on the lab
([cluster testing](../cluster-testing/correctness.md#what-a-row-is-charged)): titan counted
1,319 MiB of rows where the profile held 1,549, so about 230 MiB, 15% of the rows and about 200
bytes a Movie row, is the number this entry is judged against.

## ~~A node's archive map is bounded by nothing~~

**Done as [F76](../features/paged-archive-map.md)**, a paged index: a delta of recent changes, immutable
runs of 4 KiB pages on disk with each run's directory and filter in memory, and a page cache,
under a manifest. What a map holds in memory is bounded by its settings apart from its filters,
about a byte and a quarter a partition, where it was about fifty. Of the two sketches, the paged
index was taken and the footers of the archives rejected: an archive does not know which of its
records are live. What follows is the todo as it was filed.

Filed by [Resolved #150](resolved/inline-partition-buckets.md). The archive map holds an entry per
partition the shard has ever archived, about 49 bytes each, and nothing evicts it: 2.5 GB of a lab
node at 31 million partitions. [#149](resolved/node-memory-budget.md) bounds the process, so a map
that outgrows the budget now empties the row cache instead of killing the node. Keeping the
index on disk, or paging it, would make the budget the rows' again.

Round 15 of the cluster testing measured it at ten copies of the lab's dataset
([memory at ten times the dataset](../cluster-testing/performance.md#memory-at-ten-times-the-dataset)):
~~1.2 GiB a node for 11.8 million Movie partitions, 2.3 GiB for 23 million, about 100 bytes a
partition with the table's growth~~ 615 MiB a node for 11.8 million Movie partitions since
[O83](optimizations.md#o83-the-partition-index-held-forty-eight-bytes-a-partition) halved an
entry, about 50 bytes a partition with the table's growth, and `Stats` reports it as
`archive_map_bytes`. It was not
what squeezed the rows out that round: that was openraft's channels
([#191](resolved/raft-channels-preallocated.md)). With them fixed a Zen1 node at 23 million
partitions keeps 1.2 GiB of rows under an 8 GiB budget. At a terabyte a node of this dataset,
about 75 times the 13 GB those nodes held, the map would be about 45 GiB even at O83's size: the
map, not the rows, is what an in-memory index cannot keep up with.

It is also the ceiling on how many objects a bucket could hold, since an object is a row and a
stripe written in place is another: ~~about twenty million of them a GiB of memory a replica~~
27 million of them a GiB a replica, measured by
[X10](../object-storage/stripe-row-costs.md#2-bytes-a-row) at 39.4 bytes a row with four million
rows on a node ([S3](../object-storage/objects.md#what-it-costs)). The object storage plan lists paging the map
as optional, because lifting the ceiling later changes no object format
([S1](../object-storage/prerequisites.md#optional)).

## ~~Re-render a deployment's node files~~

**Done as [F57](../features/cluster-reconfigure.md)**, `shoaladm reconfigure`. The credential it was thought to need is the one bootstrap keeps in the deployment's state directory. What follows is the todo as it was filed.


Filed by [Resolved #149](resolved/node-memory-budget.md). `shoaladm upgrade` swaps a node's program
and never rewrites its `shoal.yml`, so a change to what the renderer writes reaches no deployed
node. The lab's nodes had `node_memory` added by hand. Re-rendering needs the admin's credential,
which the tool deliberately does not keep, so a `shoaladm reconfigure` would ask for it.

## ~~Rebuild a node from its peers~~

**Done as [F56](../features/cluster-rebuild.md)**, `shoaladm rebuild <node>`, under a new identity
with a `Remove` and a replacement, as the sketch below wanted. The same-identity rebuild stays
unoffered for the reason given. What follows is the todo as it was filed.

Filed by [Resolved #151](resolved/purge-ahead-of-its-marker.md). A node whose disk cannot start
it, like titan with a hole in its WAL, has to be wiped and fed by its peers. The only path today
is `shoaladm destroy` of the whole deployment or a hand-made removal and re-add. A `shoaladm rebuild
<node>`, meaning stop, wipe and rejoin under a new identity with a `Replace`, would make it an
operation.

**Tried on the lab, 2026-09-26, under the same identity.** hyperion was stopped, its table
directories and `wal/` were removed, and `shoal-meta.json`, `control/` and the lock were kept. It
started, was up within 12 s, and its 36 groups were fed by their leaders (#99's path for a
durable member that lost its log): 2.8 GB in about four minutes, idle apart from that. Read
through hyperion alone at `One`, every movie and keyword partition equalled the csv, and all
3,644,280 inserts acknowledged in the SIGKILL run before it were there
([cluster testing](../cluster-testing/correctness.md#rebuilding-a-node-from-its-peers)).

**It is not safe as a general operation, and that is why the sketch above wants a new identity.**
A wiped voter that keeps its identity has an empty log, so it grants its vote to any candidate.
Take an entry committed with its acknowledgement and held by one other member only. If that
member fails, a candidate without the entry can win with the wiped node's vote, and a committed
write is gone. The same-identity rebuild is safe when, for every group the node votes in, the
other voters have already matched the leader's committed index before the wipe, as on an idle
cluster. So a `shoaladm rebuild` built on it has to check that first, per group, and refuse
otherwise. The `Replace` path has no such condition.


## Rebuild and move at terabyte scale

Filed by [F56](../features/cluster-rebuild.md). A move's step is a whole replica set, cut to a
snapshot file on the source, streamed, written as a partial on the destination and installed into
its archives, one stage after another, one set onto a node at a time. At the lab's size the fixed
costs of a step dominate (about 35 s a step) and at a few hundred MB a set the per-record work does:
3.4 MiB/s under the bench whether one step ran at a time or six. At a terabyte a node a step is about
55 GB. Extrapolated from the lab's rates, that is ten hours a terabyte idle and days under that load,
and two defaults would likely keep a step from finishing under writes: `snapshot_timeout` (5 minutes a transfer) and the log retention
(`retained_entries` 100,000 and `retained_bytes` 1 GiB a group, seconds of a busy group), past which
the leader purges below the snapshot being installed. What it needs: retention that outlasts a
step, or a catch-up that tolerates a purge by re-cutting only what moved; a cut streamed from the
archives instead of written to a file first; and several steps in flight onto a node. Proving it
needs hosts with the disk for it, or retention shrunk on the lab until a step outlasts it.

Round 13 did the second
([cluster testing](../cluster-testing/correctness.md#a-step-that-outlasts-the-log)), with the
inventory's new `replication:` block. At 2,000 retained entries a step that outlasted the log did
not fail. It looped: the leader went on purging while the member installed, and one group was sent
46 snapshots. That was [#185](resolved/snapshot-outrun-by-purge.md), and since its fix a member
taking a snapshot holds the leader's unforced purges, so ~~retention that outlasts a step~~ the
entry retention no longer has to outlast a step. The byte retention still does: a forced purge at
~~`retained_bytes` is not held, and at a terabyte a node a step's transfer can outlast a shard's
retained WAL.~~ Round 14 reproduced that with the streams throttled and fixed it as
[#188](resolved/forced-purge-outruns-snapshot.md): a held group is passed over for up to
`hold_bytes` past the budget. A step that outlasts both still loses its log, and a step is bounded
by `migration.timeout` as a whole. Of the other two needs, the cut's reads were made cheaper
([O78](optimizations.md#o78-a-snapshot-cut-read-one-record-at-a-time-in-key-order)) and a cut
streamed from the archives was priced and left
([O52](optimizations.md#o52-a-snapshot-copies-every-record-of-the-archives-into-one-file)); several
steps in flight onto a node is unchanged.

Round 16 named the design that would finish a step outlasting both retentions, and deferred it
with the user as a multi-day feature: **the WAL fold**. What pins a shard's segments during a slow
step is not the held group's own entries but every group's, since the shared segment goes only
once every group purged past it. The fold would copy the held group's live entries out of the
segments it pins into the active segment - the copy [F47](../features/local-rehome.md)'s rehome
already does for a moving group through `GroupStore`, done live, with the WAL's entry index and
sidecars moved with them - and let the old segments go. A step's transfer would then be bounded
by its own group's write volume, and the forced purge that ends a step today would have nothing
left to force. It touches the WAL, the compactor's hand-off of sealed segments and the retention
sweep, and wants the throttled-stream staging of
[round 15](../cluster-testing/correctness.md#a-step-that-outlasts-both-retentions) to prove it.

## Feed a new copy a snapshot when its log is larger

Filed by [Resolved #170](resolved/uncached-log-reads.md). openraft feeds a new copy from the log
whenever the leader still holds the entries it needs, which after a load is up to
`retained_bytes` (1 GiB) of a group's log from index one. On the lab that was ten times the size
of the set's snapshot (a 50 MB cut against a gigabyte of entries), and replaying it re-applies
every write the set ever took, including every overwrite. #170's fix made the replay fast enough
to finish, but not cheap. What it needs: when a move adds its destination, the leader compares the
log the destination would be fed with the bytes its set holds, and if the log is the larger it
purges through its last checkpoint, which every voter has already matched, so that openraft sends
a snapshot. The purge has to wait for the other voters, never pass them.

## Fewer WAL syncs per device

Filed by [O64](optimizations.md#o64-a-shorter-failover-base-halves-write-throughput-on-the-lab)
in round 13 of the cluster testing. Every shard has its own WAL and its own writer, so a node of
six shards on one disk issues six streams of `fdatasync`. On a device that flushes its cache on
every sync (the Zen1 hosts' 970 EVOs), a sync costs 7 to 11 ms whether it carries 16 KiB or
256 KiB. The six writers saturate the device at 450 to 630 syncs a second in every whole load, and
a longer commit delay only trades syncs for appends a sync, for a net loss (5 ms against 2 ms:
45,600 rows a second against 52,500). What would move a write-only load is fewer syncs for the same
appends: shards sharing a writer per device, or one WAL a node with a sync per batch across its
shards. Both undo part of the thread-per-core split, where a shard's WAL is its own: a shared
writer is a cross-core queue on the write path, and a crash matrix and a rehome that move a
shard's WAL whole ([F47](../features/local-rehome.md)) would need rethinking. It pays only on
devices whose sync is a cache flush. An Optane or a drive with power-loss protection syncs in a
fraction of a millisecond, and six writers are what keep it busy.

**Round 14 built the cheaper half and removed it.** Sharing the flush and writing segments
directly into blocks written ahead doubled the syncs an idle titan could do, and under a load made
no difference and the write p99 worse ([F60](../features/shared-wal-flush.md)): the device was
busy with the compactor's archive writes, not the WAL's syncs
([O79](optimizations.md#o79-a-merge-rewrites-every-partition-it-touches-whole)). ~~This entry is not
worth building until the archives' write volume is down.~~ Round 15 halved the archives' write
volume ([F61](../features/fragmented-partitions.md)) and the loads did not move, so neither the
syncs nor the archive bytes have been shown to pace them. Nothing here is worth building until
something names what does.

**Item 351 named it, and the cheaper half is back as an opt-in** (2026-11-08,
[F138](../features/wal-segments-written-ahead.md)): under M23's cell alone the 970 EVO's flushes bound
the WAL once the drive was loaded ([O151](optimizations.md#o151-a-zen1-nodes-wal-syncs-are-bound-by-its-970-evos-flushes-once-the-drive-is-loaded)),
and a probe there found direct writes into blocks written ahead committing 2.2 times what buffered
appends did, a shared flush the same at 2.4 times fewer flushes. `cluster.replication.wal_mode: direct
| shared`, buffered unless named. On the lab (2026-11-09) shared doubled the cell's inserts, and both modes
lost the mixed bench's write tail, so buffered stays the default. A writer shared by a device's shards, the dearer half, is not built.

[X10](../object-storage/stripe-row-costs.md#1-rows-a-second-a-group) saw the same from the object
store's side, without a merge in the way: thirty-two writers spread over every group of a table
committed 3,430 small rows a second and wrote 6.3 to 7.3 KB of device bytes a row, where thirty-two
in one group committed 4,900 and wrote 1.9 to 3.9 KB. Spread out, each shard syncs its own small
batch. That is a fact for how many groups a bucket's tables should have
([S2](../object-storage/buckets.md#what-it-costs)), and still not a load this entry would move.

## ~~A large sorted partition written as fragments~~

**Built in round 15 as [F61](../features/fragmented-partitions.md).** What this entry said a chain
would need held: every consumer of a map entry learned it, through one fold the map is given. It
kept chains in a side map rather than in the entry, and the archive pass consolidates a chain it
meets rather than copying its records. What it did not foresee is that removing the amplification
would not make a load faster; see [O64](optimizations.md#o64-a-shorter-failover-base-halves-write-throughput-on-the-lab).
The entry as filed:

Filed by [O79](optimizations.md#o79-a-merge-rewrites-every-partition-it-touches-whole) in round
14 of the cluster testing. A segment merge writes every partition it touches whole, so a
partition that grows by a few rows a segment is rewritten in full every few seconds. On the lab
that is sixty archive bytes for each keyword byte inserted. The shape that removes it: a merge
writes only a partition's new rows as a fragment, the map entry names a chain of fragments rather
than one record, a read folds the chain, and an archive pass consolidates a chain once it is long
or its fragments are a small share of the whole. Every consumer of a map entry would have to learn
the chain: the loader, a snapshot cut, the scrub's canonical digest, the rehome and the archive
pass. It is the storage format's largest change since checksummed records, and it pays only for
partitions that grow by small amounts, which on this schema is the keyword table.

## A node's build on `Stats`

Filed by [item 199](resolved/bench-unfigured-members.md). `NodeStats` carries no build identity,
so neither `shoaladm stats` nor `shoaladm bench` can say that a member runs another build than
the tool's. Missing F65 figures are caught only because `QueryStats::is_empty` happens to be
detectable. The next figure an older build leaves out will have no such test. The shape: the node
puts its crate version and commit, plus the sha256 of its own executable, into `NodeStats`, with
`#[serde(default)]`. Then the bench's attach mode records that per node where it now writes
`program_sha256: null`, and warns when a member's commit is not the tool's.

## Credentials for a bench run by `--addr`

Filed by [item 200](resolved/bench-addr-reads-no-figures.md). `--addr` drives and reads a node
with no credentials, so a node started by hand with `auth.required` refuses both. A
`--user`/`--password-file` pair, used by the driver's clients and the stats reader alike, would
close it. Nobody has asked for it yet.

## Write object frames under kTLS in pieces

Filed by [X11](../object-storage/streamed-bodies.md#3-a-small-request-beside-a-stream). Under kTLS
the kernel encrypts a send inside the syscall, so one `write` of a 1 MiB frame holds the executor's
core about a millisecond on Zen1, twice the high queue's 500 µs goal ([S13](../object-storage/isolation.md#shared-executors-or-dedicated-ones)).
A small request on another connection to the same executor waited 2.7 ms at its p99 beside a 1 MiB
stream on titan, against 0.36 ms beside 64 KiB frames and 0.16 ms on another executor. The frame
stays 1 MiB on the wire; what changes is the write: an executor writing object frames under kTLS
hands the socket at most a few hundred kilobytes a call, yielding between them.

F73's reply writer already pays this: a streamed answer's data frames are 1 MiB, each written in
one call, so under kTLS a shard writing a long answer holds its core about a millisecond a frame
([F73](../features/bodies-across-frames.md#limitations)). Splitting the write there is the same
change, made in `Outbox`'s caller in `write_replies`.

## Object work on the table shards

Filed by [X9](../object-storage/table-latency.md#recommendation), which recommended executors of
their own for object work and no shared mode at M14. A node with no core to give up could still run
object work on its table shards, in a third task queue below the two a shard has, if every object
loop held to what X9 found sharing needs: steps of at most 64 KiB of input, a queue with a latency
goal of 100 µs, and a rate the node holds below about 100 MiB/s where a unit is 1 MiB. With those,
the reference cell's read p99 stayed within 1.25 times its p99 alone on titan at 64 KiB units to
500 MiB/s and at 1 MiB units to 100 MiB/s; at 500 MiB/s of 1 MiB units it rose 1.51 times with holds
of 150 µs, for a reason X9 did not trace. Not built, because the unit is not chosen (Q20's
geometry), because a rate the node does not control would have to be enforced, and because it is a
second way to place every object loop. Optional: adding it changes no format.

## A workload with small queries beside a streamed answer

Filed by [F73](../features/bodies-across-frames.md#performance). F73 writes small answers between
a long answer's data frames, and sets connections apart for long streams, but no workload sends a
small query on a connection carrying a long answer, so its before and after could show only that
the change costs nothing. X11 measured the effect on its own harness, not on Shoal. The workload
would be the reference get at depth one, paced, beside a stream of 16 MiB answers on the same
client, once with the long sends marked `SendOptions::bulk` and once without, read for the small
get's p99.

## Time a parked apply

Filed by [X10](../object-storage/stripe-row-costs.md#what-it-found-in-the-engine). A write whose
row is not in memory parks its group's apply until the row is read, and nothing times the wait.
`stage-profile`'s `set_loaded_from_disk` is never called, the loader's spans start traces of their
own, and the shard loop has no span for the apply. So a write's trace cannot show its read, and
X10 had to infer the stall from latencies of cold rows against resident ones. The shape: a counter
and a histogram of parked time on `ShardReplication`, folded into `Stats`, and the write's span
passed to the load it waits on.


## Several nodes of one deployment on one host

Filed by [X3](../object-storage/bytes-through-groups.md#the-harness). An inventory's ports, unit
name and remote directory belong to a deployment, so `shoaladm bootstrap` cannot place three
nodes on one host, and neither can `shoaladm bench`, which deploys through it. X3 stood in for a
fast network with three nodes over loopback on europa and had to write `x3 local up` to start
them: shoaladm's own render of each node, given a loopback address of its own for every
listener, a control core of its own and a directory of its own for its leaf, claimed and run in a
transient unit. The shape in shoaladm: a node entry may carry `interface`, `control_core` and a
unit suffix, every path on the host is taken under the node's name, and the checks that refuse
two nodes on one host refuse instead two that share a listener address, a core or a root. It is
the only way the lab measures a protocol above 1 GbE, and nobody but a spike has needed it yet.

## Settle a bench step before reading its device counters

Filed by [X3](../object-storage/bytes-through-groups.md#the-harness). `shoaladm bench` reads a
run's device counters when its last answer is in
([F71](../features/bench-device-memory.md#limitations)), before the merges the run caused, so a
capture's device bytes a byte undercount a write arm by whatever is still merging and charge it to
the next arm. X3 counted from before a step until every shard had drained its compactors, every
group's copies had applied alike and the WAL's segments had stopped falling for 10 s, which was 6
to 16 s after an arm on three nodes and up to 18 s more on a single fast one. The shape in the
bench: an optional settle after each write arm with those three conditions read from every
member's `Replication`, its time recorded beside the arm, and the device counters read after it.

## An erasure coded small write in its commit

Filed by [F90](../features/erasure-coded-pools.md) (M18), deliberately not built, with the user. A
replicated stripe's write under its pool's `small_writes` rides its commit as the row's pending
bytes and is folded later ([F86](../features/replicated-pools.md#the-small-write-in-its-commit)); an
erasure coded one is always staged, so a 4 KiB write to a 4+2 pool reads its old range, stages one
data chunk and two parity chunks, and confirms three. To ride a commit, the pending bytes would have
to carry the parity's change beside the data's, every holder fold its own, and the clear wait for
`k + f` positions that hold the result; X1's model draws the path for a replicated stripe alone, so it
is extended first, searched on the lab's hosts as the replicated path was, and then built. Its
cost is the read round F90 measured beside a staged write's.

## ~~A short chunk in a file of its own length~~

~~Filed by [F90](../features/erasure-coded-pools.md#limitations). A whole chunk is written into a file
of its slice's pool, written ahead at the chunk's full size, so a stripe of 20,000 bytes at 4+2 stores
three files of 1 MiB and a block, and a replicated one of the same bytes three of 4 MiB. Its length
and checksums are its share, so nothing reads the padding, but the device spends it. The shape: a
pool of files a length class, the chunk written into the smallest that holds its share and moved to
a larger one when a write extends it, as a whole chunk is staged beside the old. Worth it where
small objects past the inline threshold are many.~~ ✅ Done by
[F96](../features/chunk-file-classes.md): a chunk's file is the class of units it holds, the fewest a
power of two, and a write that takes it past its class stages it whole into a file of the new class,
as the shape here had it. The file is made for the chunk rather than taken from a pool of its class,
which [X15](../object-storage/short-chunk-files.md) measured as faster and at half the device bytes.

## Rebuild every stale position of a stripe in one decode

Filed by [F90](../features/erasure-coded-pools.md#limitations). A rebuild of an erasure coded position
decodes it alone from `k` sources, so a stripe two of whose positions were missed - a node of two
devices down under a device failure domain - is read `k` times over for each. One decode can make
every target from one read of `k` sources; the shape is a rebuild driven by stripe rather than by
position, committing every target it made in one commit.

## A cache that grows back after it gave units back

**Filed by [F107](../features/cache-default-share.md) (2026-10-23).** A node past its memory has
its caches of read units give units back before rows, by lowering each cache's bound, and a bound
is never raised again. So a node that passed its memory once, under a spike of object buffers or
a burst of rows, keeps a smaller cache until it restarts. A bound that rose again while the node is
well under its memory would need a margin it rises within, or it refills to the size that took the
node past its memory and gives it back again, round and round. Not built: a node that names its
memory with room never lowers it.

## A client's connections take a minimum RTO

**Filed by [Resolved #304](resolved/lone-frame-loss-probe.md) (2026-10-23).** A node's replication
and control lanes set `TCP_RTO_MIN_US`, and a client's connection holds it until it carries an
object, so a round's frame or a table's answer a full link drops is probed after a few
milliseconds, not the kernel's 200 ms. A connection that carries objects keeps the kernel's at the
node, and `shoal-client` sets none on its own end, so an object's answer or a request a full link
drops still waits about 200 ms. A floor on them was
built and measured: a pooled connection idles a few milliseconds between gets, a connection idle
past its timeout restarts its congestion window, and the gets at one in flight across hosts ran 0.61
to 0.89 times as fast. It would need the window kept across an idle: the host's
`net.ipv4.tcp_slow_start_after_idle` off, or a congestion control that keeps its own, as BBR does,
which an unprivileged node may only choose where the host allows it.

The same restart turned out to be [O131](optimizations.md#o131-a-puts-tail-at-one-in-flight-across-hosts-is-twice-as-long-under-tls)'s
whole tail (lab 3a, 2026-10-24). For it the user chose BBR on these very sockets, which ~~F112 builds~~
[F112](../features/object-congestion.md) built (2026-10-25): the object lanes and a client's
connection once it carries an object. ~~Once BBR keeps their windows
across an idle~~ Lab 3b measured BBR resending many times the segments where gets met at one link,
and [F113](../features/slow-start-after-idle.md) keeps every window through an idle with each node's
host's own setting instead. Now that the windows hold across an idle (lab 3c's lanes of bytes kept a median
window of 66 to 167 segments through them, where they had restarted at 10), a floor on them can be
measured again, and this entry is that measurement: on a node's host, and on a client's where it shares one.

## ~~A plan step's stale-version retries in time~~

~~A plan step proposes its move against the topology version it read, and proposes again on a stale
version eight times, `LEASE_POLL` (50 ms) apart (`PLAN_MOVE_RETRIES`). A version that moves faster
than that under churn - an expired member's removal and a spare's promotion landing beside the
moves - spends them, and the step is recorded `Failed` and its set planned again, which moves it
([Resolved #234](resolved/fixture-order-under-load.md)). The plan completes, so nothing is wrong,
but a set's move is begun twice. A budget measured in time, the plan's own interval say, would ride
the churn out with one step. Not built: the replan is the planner's design, and it costs only when a
step's first try fails. It wants a reason the version moves that fast first.~~

Done another way, as [Resolved #331](resolved/plan-move-lost-to-the-version.md) (2026-10-28). The
reason came first: every entry ahead of the move in the log that moves the version makes it stale,
and the moves in flight commit their phases a version each. Something was wrong after all: a failed
step counts against its set, and two block it by name. A move whose every try lost now leaves its
step pending, and the next pass issues it again with eight more tries, so the budget is in passes
rather than time.

## A plan's move judged at apply

A plan's move is versioned like an operator's, and the leader's retries take whatever version is
current, so the version guards nothing for it. `apply_move` checks what the move depends on against
the state it applies to. Judging the leader's own moves there, with no version, would close the race
[Resolved #331](resolved/plan-move-lost-to-the-version.md) rides out. The leader's other orders
already skip the check by a nil op. A move cannot: its op is its identity, which the plan's step
records to follow the move. Not built: any other mark changes what a committed entry means, and a
node on an older build would refuse an entry its newer peers apply, so it needs a wire version of
its own. It wants a cluster whose plans the pending step does not ride out first.

## A capture keeps the replication report's newer counts

Two counts on a node's `Replication` report are not kept by a capture:
- **a strong read's barriers by lease and by round.** Since
  [Resolved #302](resolved/lease-read-rounds-counted.md) a leader counts each one by how it obtained
  it (`RoundStats::by_lease`, `by_round`). A lab A/B of lease reads
  ([F100](../features/lease-reads.md#performance)) still infers its rounds from the appends sent
  less the heartbeats.
- **a committed write's wait for its coordinator's copy.** Since
  [Resolved #291](resolved/write-apply-wait-judged.md) a shard counts each one by bucket and by how it
  ended (`ApplyWaits`). A write's tail on the lab still cannot be told from its commit.

`shoaladm bench` reads the members' barriers, waits and lists into `MemberRounds`
(`bench/rounds.rs`) and leaves both out. Fields on `MemberRounds` (or a sibling for the writes), their
difference over a run, and columns in `stores-ab-report.py --rounds` would say both directly. Not
built with either item, which needed the counts in the fixture alone.

## Inbound replication ahead of a burst

Since [Resolved #284](resolved/a-burst-starves-its-replication.md) a shard's loop yields between
messages and a replication link's answers reach the network without it, but an inbound replication
request still waits in the loop's queue behind every client query queued before it: a hop, another
leader's append, a vote. In the burst row a hop was answered 2.4 s late, and a follower's answers to
other leaders' appends wait the same way, so their commits lean on the rest of their quorum. A queue
of its own for replication messages, taken ahead of client queries, would answer them within a
slice. Not built: it changes the order the loop judges admission in, which the gates and the
read-your-writes waits are judged by, and the row did not need it. Since
[Resolved #547](resolved/log-io-held-by-a-burst.md) the loop also polls its rings within `storage.loop_poll_budget`, so
a link's sends and reads move in a burst; a request still waits its turn among the messages before it.

## The shard loop's yield measured on the lab

[Resolved #284](resolved/a-burst-starves-its-replication.md) added a yield between every two of a
shard loop's messages, a check when the slice is not spent, and took a link's answers off the loop's
queue. Both are on every query's path, and the repository's rule is a before and after on the lab for
any change that adds work there. Not taken with the fix, which the fixture's burst row proves
correct; the A/B is the table and object arms of the store comparison's SSD leg, before and after.

**The yield's budget was measured on the lab** with [Resolved #547](resolved/log-io-held-by-a-burst.md#performance)
(2026-12-29): one build, `storage.loop_poll_budget` `null` (#284's yield at the timer alone) against `100us`, on
hyperion's inserts, a mixed grid arm, resident gets and a cluster of one. Only inserts moved, 1.50 times as fast; a
resident get's p99 was higher in 13 of 16 pairs, its ranges within ([O259](optimizations.md#o259-a-resident-gets-p99-at-the-loops-100-µs-poll-budget-higher-in-13-of-16-paired-rounds-on-a-zen1)). #284's yield itself, against none, is still
unmeasured.

[Resolved #249](resolved/an-executor-parked-with-work.md)'s fix in the glommio fork belongs in the
same session. It takes nothing off a path, but an executor that went to sleep with work waited for
its next event, so its effect on a deployment's tails is unmeasured. The stress that showed it ran
eight executors on one cpu, where a round took a third of the time with the fix. Its before and
after is the same arms on a build of the fork at `9dc4717` against one at `7d68624`. The disk leg's
gets at sixteen in flight say whether [item 326](known-issues.md#326-every-get-one-node-coordinated-stopped-held-on-a-read-of-its-own-disk-and-nothing-was-logged)
comes again.

## A paced scan page that ends short at a time bound

✅ Done by [F128](../features/device-time-pace.md) (2026-10-31), M23's sixth step: a page that has
waited a second for its device, holding a partition, ends short before its next wave, a read alone
or an encode; a wave holds at most a second of its device's pace; and a page's waiter gives it up
only after a whole deadline without progress. The device-time share made it pressing, since on a
disk the default gives a node's scans about 0.6 MiB a second. What was filed:

~~A scan's page waits for its device's idle time or its trickle before each archived record
([F119](../features/scan-pacing.md)), and every page waiting on one device shares that trickle,
while the page's answer has the admin read's deadline, 11 s. Twelve pages on one busy device at the
default 2 MiB a second give a page of a mebibyte about six seconds, and one of four mebibytes more
than the deadline, which answers it `Timeout` and has it asked again from the start. A page that
ends short once it has waited a bound, handing out what it holds as a page past the budget does
(F118), would keep every page inside its deadline whatever the device's load. Left for M23's page
rebuild ([W5](../future-work/scans/tablet-reader.md)), which owns a page's steps and their bounds,
and whose pace [X18](../future-work/scans/spikes.md#x18-table-reads-paced-by-idle-time) sets.~~

## A deployed node's scan budget from its inventory

An inventory's `scans:` reaches every node it deploys since 2026-10-30
([the shoaladm page](../operations/shoaladm.md#scan-settings)), but `resources.scan_memory`, the
buffers a node's scan pages may hold ([F118](../features/scan-budget.md)), is a `resources` key, and
an inventory's resources render only the cores, the memory, the object cpus, the object memory and
the object cache. A deployed node takes ~~four~~ eight mebibytes a shard (F125), and since
[F135](../features/scan-budget-floor.md) never less than the largest row it admits and a row's slack, about
64 MiB at the defaults, so an inventory that named a smaller budget would see it raised. Left out because nothing measures a
budget's size yet: X18 moves the pace, not the budget. When it is wanted it is one more key on the
inventory's resources, rendered beside `object_cache` and kept by the wizard as that is.

## The scan queue's steps timed

Left out of [F130](../features/loop-steps-by-kind.md) (2026-11-01), which counts the two steps a walk
page holds its shard's loop for, its capture and its encode steps, each with its own cpu beside its
wall. A page's merge and [F127](../features/folds-in-steps.md)'s folds run in the scan queue between
yields of 64 KiB, on the same executor, and hold its cpu as long as a unit takes. They are not
timed: a unit awaits archive reads between its yields, so a clock across it would count an I/O wait
as its wall, and one that restarted at every await would touch every await of the merge. W7 judges
them by the cell's p99, and its step clause names steps on the loop
([W5](../future-work/scans/tablet-reader.md#what-it-costs)). Worth doing if a run shows the cell's
tail moving beside a scan while no loop step passes its bound: `Steps::take` would time the work
between its offers, restarting at each await of `PendingWalk::finish`, and carry the figures back
with the page's outcome to be counted on the loop, as F123's counts are.

**In part since [F157](../features/scan-cpu-by-part.md)** (2026-11-18): a page's merge, its wave readers and a scan
page's task are each timed by their own cpu across their polls alone (`PolledCpu`, `CountedCpu`), so an await is
never counted, and their sums are a class's `merge_cpu_ns` and `task_cpu_ns`. A poll is the work between two
yields, so what is left is counting each poll as a step, its length beside the step clause's bound, which the sums
do not say. Since [O212](optimizations.md#o212-a-scan-pages-every-poll-reads-its-threads-cpu-clock-by-syscall-twice) (2026-12-17) their own cpu is each poll's wall, with no read of the thread's clock,
unless a test asks (`faults::exact_poll_cpu`): a poll counted as a step would need the thread's clock back, two system
calls a poll, or be judged by its wall.

**And for an ordered page's index since [item 450](resolved/ordered-index-steps-counted.md)** (2026-11-23): each step
of its index, its range read and, for a page of entries, its entries handed out, is one future each of whose polls is
a step (`StepPolls`), counted as the scan class's `indexes` kind. What is left is the same for a page's merge, its
folds and a page in rows' handling of its walks' rows: `StepPolls` around each unit between two offers, its figures
carried back with the page's outcome as an ordered page's are.

**And each poll's length since [Resolved #375](resolved/page-hold-was-a-shared-cpu.md)** (2026-11-29): `poll_timed`
says each poll's wall beside its cpu, and a class's `polls` counts, by part (`merges`, `readers`, `tasks`), the polls
past 100 µs, 1 ms and 10 ms and the longest. What is left is the polls as steps, their own cpu and kernel events beside
the wall as F130's steps have them, and what holds a merge's poll past 100 µs
([item 471](known-issues.md#471-a-pages-merge-polls-hold-their-shard-past-100-µs-about-forty-times-a-64-mib-page)).

## A node's huge pages, a deployment's choice

Left out of [O157](optimizations.md#o157-a-nodes-heap-on-transparent-huge-pages) (2026-11-06), whose A/B
kept mimalloc's huge pages as every node's default: without them a node's tails lose, a read beside the
cell's inserts 1.44 times slower at the p999 at 6 GiB a node. At a memory its floor binds they are most
of what a node holds past its budget, titan's node 1.62 GiB against 1 GiB with them and 1.0 without, and
the cell's reads beside its inserts were a quarter faster at the median without them. A small node's
operator may want that trade. It is an inventory key, false unless named, that renders
`Environment=MIMALLOC_ALLOW_LARGE_OS_PAGES=0` in the unit beside item 353's `MIMALLOC_PURGE_DELAY`
(`shoaladm/src/deploy/unit.rs`), with the wizard keeping it. Left out because O157's 1 GiB arm ran two
side-rounds a side; the trade is worth more rounds at the memories a small node runs at before an
operator is offered it. [O218](optimizations.md#o218-a-shards-poll-faults-in-huge-pages-for-tens-of-milliseconds)
(2026-12-19) found what huge pages cost a node's polls on a host whose page cache is full: a fault that finds no free
2 MiB block compacts inside the poll under the hosts' THP `defrag` at `madvise`, and the host's `defrag` at `defer`
ends it while keeping the huge pages, measured in process. Its measure on the lab is
[O240](optimizations.md#o240-the-hosts-thp-defrag-at-defer-beside-the-cells-tails), which, if taken, leaves this
choice the memory alone to trade.

## A client's own asked pace for its scans

Left out of [F147](../features/scan-link-pace.md) (2026-11-13), which paces a scan's answers to a share of the
link they leave their node by. A node sees its own link alone, so a client on a slower link than its node's is
not protected by it: a node on 2.5 GbE paces a scan at a share of 2.5 Gbit/s, which can fill a client's gigabit.
And at [M25](../future-work/scans/milestones.md#m25-scans-across-a-cluster) several nodes answer one client at a
share each, which add up on the client's own link. The client knows both: a scan could ask its pages at a pace of
its own, bytes a second across every node it reads, or a node could take the lower of its share and a pace a page
names in [`ScanPage`'s reserved bytes](../future-work/scans/cursor-and-pages.md). Left out because nothing
measures it yet. The lab can, once europa is on 2.5 GbE: titan's and hyperion's gigabit clients scanning a node on
europa with the cell beside them, which `m24-exit-lab.sh` runs with `NODE_HOST`.

**Measured in part by [X43](../future-work/scans/latency-levels-priced.md#leg-3-a-link-the-gate-against-f147s-share-and-fqs-bands)**
(2026-12-25), with no Shoal in it: europa is on 2.5 GbE, and a Bulk stream from it paced at F147's quarter of its
own link, 625 Mbit a second, beside one from titan at 250, answered hyperion's gigabit port. A Standard connection
to titan beside the two had a p99 of 1.18 ms, against 0.611 beside titan's alone.

Since [F177](../features/latency-levels-at-a-link.md) (2026-12-26) an operator can name the client's link as
`networking.link_speed`, which caps every link of the node, so a node on 2.5 GbE paces Bulk at a share of a gigabit.
It holds every client to the narrowest, and a client's own ask stays the way to hold each to its own.

## A link's speed learned from its connections

Left out of [F177](../features/latency-levels-at-a-link.md) (2026-12-26), which reads each link's speed from its
interface at the node's start and caps it by `networking.link_speed`. The user asked whether the speed could be
detected: the interface's is, but nothing beyond it, such as a client's gigabit port behind a node on 2.5 GbE. The
kernel estimates what each connection is delivered (`TCP_INFO`'s `tcpi_delivery_rate`, and BBR's bottleneck
bandwidth), so a node could learn a path's narrowest link from its connections and pace Bulk at a share of that.
Left out because a paced connection's delivery rate is its pace, not its path's, so learning it would mean probing
at the link's speed, which is the burst the pace exists to stop; and nothing measures the gain yet. Measured, it
would be the run the todo above names.

## An operator's walk and a driver's paced on the wire

Left out of F147 too. Only a client's scan answers are paced. A driver's walk crosses the peer lanes, and an
operator's walk crosses the admin verb on a client's connection, and both go as fast as their links take them.
Neither is a client's scan, and neither has shown a cost on the lab: the drivers' walks are read off the
foreground's devices by their own pace ([F129](../features/drivers-on-the-rebuilt-walk.md)). An admin walk would
take the same pace as a scan's answer, read where `write_replies` turns a long answer into a stream.

## An aggregate's grouping, distinct count and count of a field

**Built** by [F191](../features/grouped-aggregates.md) (2026-12-23), as below. What it left out follows.

Left out of [F156](../features/shard-aggregates.md) (2026-11-17), which answers a count and sums, leasts and
greatests of a scan's rows as one total. `GROUP BY` would answer a total a group, a page's partial a map of groups
that a client folds by key, bounded by the groups a page may carry before it ends; a distinct count needs a sketch a
page (HyperLogLog's registers fold by their greatest); and `COUNT(field)`, the rows that had a value for an optional
field, is already each term's `counted`, which SHQL has no spelling for. ~~None is asked for yet.~~

All three are planned for shoalctl (`group-counts` in reef's `shoalctl` plan), and the user decided their shape on 2026-12-23 (Q65).
Groups are folded on the shards as above. Only a page's map is bounded: the client holds every group, with no limit, so grouping a
large table by a unique field can exhaust its memory. A distinct count is offered both ways, `COUNT(DISTINCT f)` exact, its pages
answering their distinct values, and `APPROX_COUNT_DISTINCT(f)` estimated from the sketch.

## A filter on whether a field has a value

**Built** for a `SCAN`, its aggregates and its groups by [F196](../features/null-tests.md) (2026-12-25), on wire 38. **A `SELECT` takes none yet**, for rows
or totals, and says to `SCAN`: a get's filter has no place for one, so it needs a query variant and a wire of its own, and an A/B on the lab, since it is
on every get's path (`select-on-null` in reef's `shoalctl` plan).

~~`WHERE f IS NOT NULL` and `WHERE f IS NULL`, in SHQL and the typed filter.~~ A filter matches values, and only of fields marked
`#[shoal(filter)]`. Asked for on 2026-12-23: how many rows have both of two fields is `COUNT(*)` of the rows where neither is null, which
`COUNT(a, b)` does not answer ([F191](../features/grouped-aggregates.md)). The fields a caller counts are often not those it filters
on, so it is wanted on any field, as a write's [condition](../features/conditions-on-any-field.md) is.

## `GROUP BY` several fields

~~Left out of [F191](../features/grouped-aggregates.md), which refuses a second field by name. A key would be a run of values and the
ask would name each field. Its 80 bytes have no room for more than one, so it takes a wire of its own.~~ Built as
[F194](../features/group-by-several-fields.md) (2026-12-25), on wire 36. The ask's 80 bytes did have room, for six.

## What `SHOW LARGEST` and `SHOW BUSIEST PARTITIONS` leave out

Left out of [F193](../features/hot-partitions.md) (2026-12-25), none of it asked for yet:

- **Listed and stopped.** A pass or a count is not among [what a cluster is running](../features/running-operations.md), so another client cannot stop one, and one
  its own client gave up on goes on until its time is up.
- **History.** Queries are counted from the ask on. A count kept always would be paid for by every query, which the user chose against.
- **Scans.** A scan names no partition, so it is in no count. The tablets it reads are in the [figures](../features/cluster-stats.md).
- **Rows and records.** A partition's rows, and the records its chain is of, are in the map beside its bytes, and no column says them.
- **A key for its rows.** A watched `SHOW` matches whole rows, since a grid's key is also what an edit names.

## What shoalctl's screen leaves unsaid

Found by the user on 2026-12-30, editing the tmdb cluster's rows for the first time, and planned as `ctl-intuitive` in
reef's filesystem plan. Each piece works and is in [the book](../operations/shoalctl.md#editing-a-cell); what is missing is
the screen saying so where it is needed:

- **Nothing on the screen says `w` previews the staged edits.** With a cell staged, the rule over the status bar still
  names `i edit · v select · y copy · m menu · r whole row · s sort · space q query`
  ([`Context::hints`](code:shoalctl/src/keymap.rs::Context::hints)), and the line under the rows says nothing of them, so
  `w` is found in `?`, the palette or the book. Once edits are staged the rule should lead with the keys that preview and
  undo them, and the line under the rows count them.
- **A column that can be edited looks like every other.** Each header is drawn in `header`, so the cells that take `i`
  are found by pressing it: a locked cell says why only then, and `i edit` leaving the rule over it is easy to miss. Each
  header should say its column's role, an update field's as the one that can be edited, in a way `NO_COLOR` keeps.
- **The mode's name never changes colour in a session that can write.**
  [`StatusBar::badge`](code:shoalctl/src/components/status_bar.rs::StatusBar::badge) puts the writes accent behind
  `NORMAL` and `INSERT` alike, over `normal_mode` and `insert_mode`, and most sessions can write. Helix, with
  `color-modes` on, draws each mode's name in a colour of its own, a selection's too. The badge should take its mode's
  colour in every session, with a mode for a selection, while the rule over the status bar and the results' border keep
  the accent ([a session that may not write](../operations/shoalctl.md#a-session-that-may-not-write)).

A pass over the rest is planned beside them: a newcomer's tasks walked on the tmdb cluster with only what the screen says,
each gap it finds filed here and in the plan.

## A shoalctl key that groups by a column

A key on a grid's cell that writes `SCAN COUNT(*) FROM <table> GROUP BY <the cursor's field>` and runs it, as
[`f c`](../operations/shoalctl.md#from-a-value-to-a-query) writes a count. Left out of [F191](../features/grouped-aggregates.md).

## A partition's totals, folded on its shard

`SELECT COUNT(*) FROM t WHERE <partition key>`, and its sums, leasts and greatests. [F156](../features/shard-aggregates.md) folds
scans alone, so a partition's rows are counted only by reading them all to the client. shoalctl was to do that for its count of a
partition, and the user chose a statement the server answers instead (2026-12-23), so its
[`f c`](../operations/shoalctl.md#from-a-value-to-a-query) is offered on a filter field alone until then. A node of an older build
cannot answer one, so it probably needs a wire of its own.

## An aggregate's total in its token

Left out of F156. An aggregate's checkpoint covers exactly the pages folded, but its token carries no total, so a
caller that resumes keeps the total it folded beside the checkpoint and adds the rest to it. The token's flag byte
and reserved bytes could carry it, its terms already in the token's digest: a token version of its own, which a
client before it refuses by name. Left out because a caller that writes a checkpoint down can write a total beside
it, and a token would have to be judged against a total nobody signs.

## ~~shoalctl's running total, and SHQL's completion of `SCAN`~~

Left out of F156. ~~shoalctl folds an aggregate whole and draws its total once, so a long count shows only how
long it has run until it ends; a running total redrawn a page at a time would show it moving.~~ shoalctl draws
[a running total](../operations/shoalctl.md#an-aggregates-running-total) since 2026-12-23. ~~What is left is the query box's completion
(`parser/complete.rs`), which knows nothing of `SCAN`, its aggregates or their fields, as it knew nothing of `SCAN` before.~~
The query box [completes a `SCAN`, its aggregates, an ordered scan and a `LIST`](../operations/shoalctl.md#autocompletion) since 2026-12-25, so nothing of this is left.

## M27: the rest of the order index

Left by [F162](../features/order-index-storage.md), the order index's storage built as M27's first step, for the rest
of [M27](../future-work/scans/milestones.md#m27-ordered-scans-by-declared-order). ~~F162 is a module nothing calls yet:~~
F162 is kept at apply since F164 and read by every ordered scan since F166 to F169; what is left of it is below:

- ~~**The apply and the commit point.** A declared-order table's apply puts and removes its entries, encoded into a
  buffer kept, never allocated, and each compaction job commits `Through::Generation(g)` once, after
  `write_partition` or in its empty branch and before `send_mark_evictables`, a failure there fatal to the job; a fold
  of intent logs commits `Through::All`, since its generations are positions. Merges run after the job, never inside
  its settle. X21's lab branch places it so; the product does not yet.~~ Built as [F164](../features/order-index-at-apply.md)
  (2026-11-22): every job commits through its generation, retried in place before it fails; merges run on a task of their
  own; a fold of logs commits nothing, since its map keeps no index.
- ~~**An install clears its tablet's entries before it applies its log again.** A repair's install applies a group's
  log again under its frames' old generations, and an entry it puts under an old generation takes precedence over a
  run a later generation's entry was committed to until the install's apply reaches that generation.~~ Built as
  [F165](../features/order-index-carried.md) (2026-11-22): an install makes its tablets' entries what it installed,
  committed as the newest run before its log is applied again, so what the log puts outranks it.
- ~~**A volatile group's entries.** A volatile group's rows never reach archives, and its entries would reach runs
  under every design: either its tables keep no index, or its runs are dropped with its rows.~~ An ephemeral table may
  not declare an order ([F163](../features/declared-order.md)), so its groups keep no index.
- ~~**The standalone path's generations**, which its intent logs number from one at every start.~~ Each intent log's
  job commits through its own generation, and since [Resolved #435](resolved/replayed-intent-logs-compacted.md) a start
  replays each leftover log at its own ([F164](../features/order-index-at-apply.md)).
- ~~**Carried wherever a tablet's data goes**: an install, a restore, a move, a rehome and a scrub, as W8 requires.~~
  Built as [F165](../features/order-index-carried.md) (2026-11-22). Left of it:
  - **A scrub's mismatch mended online.** A scrub marks the tablets it found disagreeing and the copy's next start
    makes them again, since a reconcile must hold its tablets' writes back and a scrub runs beside its group's applies;
    a mending that holds them, or a repair of the copy, would close it.
  - **A whole index's rebuild paced**: an index lost or unreadable is made again as its table opens, every archived
    record read once before the shard serves.
- **A budget for the delta**, which F162 counts and does not bound; F164 charges it to its shard's memory.
- ~~**The step's tail, before the index is wired**
  ([O196](optimizations.md#o196-an-order-indexs-step-runs-on-past-its-20-µs-where-its-host-stalls-it)). A commit's or
  a merge's poll runs past its 20 µs, and on the lab's europa a stall of the host's made 104 to 114 µs of six of them.
  That missed the step clause on one arm by 10 µs ([the record](../future-work/scans/m27-index-lab.md)), so its tail is
  found and bounded first, as decided with the user on 2026-11-21.~~ Bounded by O196 on 2026-11-21: a step plans its
  units by their learned costs.
- ~~**The stalls inside a unit, before M27's exit**
  ([item 434](resolved/memory-wide-stalls.md)).
  With O196's steps the step clause missed on europa's `insert256` by 12 µs, every poll past 100 µs a stall of about
  100 µs inside a walk of entries, a page's write or a drain, met seven times as often as the control meets one
  ([the record](../future-work/scans/m27-index-lab.md#o196-on-the-lab)). It is traced before the exit judges the clause
  again.~~ Traced on 2026-11-22 to europa's memory system, not the index
  ([Resolved #434](resolved/memory-wide-stalls.md)).
- **A declared order on a sorted or an ephemeral table**, refused by name since F163 (decided 2026-11-22). A sorted
  partition's last row is not known at apply, since a delete of an archived row is a fragment written without its
  base, so its entry's removal would be compaction's; an ephemeral table's index would never be committed.
- **A reverse ordered scan**, a scan read descending: F162's index reads forward only, its delta's leaves linked one
  way. A schema reverses a field with `order = desc` instead (decided 2026-11-22).
- **An ordered scan bounded by a prefix of its order fields**, the first of two: F163's bounds name every order field.
- **A projection of a declared table** hashes its whole key, as every projection's identity does; nothing reads one
  today.
- **A second capability byte in the hello.** M27 spends bit 7, the last of the first byte, on ordered scans.
  [F191](../features/grouped-aggregates.md) did without one, its page being one an older node already refuses by name.
- **A memory control in M27's exit's harness.** The exit judges the step clause against both controls, the ALU
  control's and a memory control's longest stretch ([Resolved #434](resolved/memory-wide-stalls.md)). The memory control
  lives on the lab branch `m27-index-lab-i434` alone (`spike::mem_control`), so whatever harness the exit runs carries
  it, 160 dependent loads through a 64 MiB ring every millisecond, about 20 µs on europa.
- **The allocator's long polls at M27's exit.** The exit judges W12's line on a node, which runs mimalloc's periodic
  ~~collection and its purge at their defaults~~ purge at its default and, since
  [O194](optimizations.md#o194-a-shards-allocator-walks-its-whole-heap-every-10000-slow-allocations) was applied on
  2026-12-09, its periodic collection at its ceiling. In M27's first step those held polls 0.6 to 3.7 ms, in whatever
  poll allocated or freed. ~~Unless O194 and O195 are taken first, the exit's step clause meets them, the index's or
  not.~~ Unless [O195](optimizations.md#o195-a-shard-returns-what-it-freed-to-the-kernel-in-bursts-of-milliseconds)
  is taken first, the exit's step clause meets the purge's bursts, the index's polls or not; a collection still comes
  once every few seconds a shard.

## An in-process A/B built with one codegen unit

Found by [O176](optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet)'s A/B
(2026-12-03, [the record](../../../shoal-spike-scan/results/o176/README.md)). The workspace sets no release profile, so
an A/B's two release builds take 16 codegen units and no LTO each, and a change to one module of `shoal-core`
repartitions the crate's units: inlining moves across code the change never touches.

- **What it cost the record.** O176's side B spent 1.020 times side A's shard cpu on a way where it does strictly
  less work. The miss sat in the loop's capture and encode steps, which O176 does not change. A profile found
  `UnsortedPartition::serialize_unsized` out of line on one side only, and glommio's `yield_if_needed` inlined into
  fewer callers.
- **Built with one codegen unit a side** (`CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1`, no repository change), the miss
  went away: 1.000 times, the ranges overlapping. Every result the change was for held as before.
- **The question.** Should the in-process A/B recipe, and the lab's before and after, build both sides with one
  codegen unit, so a difference of a few percent is the change's and not the build's? [Item
  66](known-issues.md#66-the-release-profile-nothing-has-been-reading) asks the same of every release build, since the
  workspace has no release profile and `shoalctl`'s is ignored.
  - It costs each side's build several minutes more.
  - Its figures stop being the default build's, which is the one deployed (`target/deploy` is built with the
    workspace's profile too).
  - ~~Left for the user to decide. Until then an A/B that misses by a few percent on code its change does not touch
    is rebuilt so before it is judged.~~
- **Three more A/Bs ran at both builds.** At sixteen units each moved a way its change does no more work in,
  disjoint: O203's archived sorted gets 1.008 times, O204's resident tick sum 0.980 and O205's archived idle sparse
  scan 1.036. At one unit each overlapped (0.993, 0.997 and 1.010). But O203's resident count of a filter over the
  unsorted sales, 1.021 and overlapping at sixteen, went 1.029 and disjoint at one: one unit moves a layout's miss
  rather than ending it.
- **Decided** (2026-12-14, with the user). Every A/B builds both sides as one codegen unit and judges its rule there,
  in process and in the lab's before and after
  ([Before and after in process](../performance/benchmarking.md#one-codegen-unit-a-side)).
  - A disjoint miss of a few percent in a way the change does no more work in is rebuilt at the workspace's sixteen
    units, both sides, before it is called the change's.
  - A lab script that builds at the workspace's profile (`m23-lab.sh`'s `build` and `build-drivers`) takes the
    variable when it is next used for an A/B.
  - The workspace's own profile is still [item 66](known-issues.md#66-the-release-profile-nothing-has-been-reading)'s
    to decide.

## A listing of recently read rows beside the cell

**Done** (2026-12-17, [the record](../../../shoal-spike-scan/results/o190/README.md)): W7 held after O190 at the
medians beside 50 listings of `Inline` whose every copy was got after the restart, the read p99 at 0.916 of its
budget and the insert p99 at 0.845, against 1.01 and 0.977 with the row shared whole, the ranges overlapping. Found on
the way: [O236](optimizations.md#o236-a-listing-of-recently-read-rows-lists-about-29-slower-beside-the-cell-since-o190),
the listing 29% slower beside the cell with O190, and
[item 495](known-issues.md#495-a-listing-of-recently-read-rows-holds-a-capture-step-past-1-ms-on-its-own-cpu-a-few-times-an-arm-since-o190),
three capture steps past 1 ms on their own cpu.

Left by [O190](optimizations.md#o190-a-listing-shares-a-recently-read-row-whole-its-inline-bytes-counted-against-its-page)
(2026-12-06), as decided with the user. A listing's page now captures a row a get left resident as its archive's bytes
as its fields on its shard's loop, about 320 bytes deserialized and serialized a row, where it shared the row before and
copied it whole off the loop, on the same thread. O190 was measured in process alone, the loop's encode steps' cpu and
their steps past 100 µs beside its entries a second, since its encode steps stay bounded by their deadline either way.

No lab run has put a listing that captures resident rows on the loop beside the reference cell: [M26's
exit](../future-work/scans/m26-exit.md) listed `Inline` beside the cell after a restart, reading its fields records from
its devices, and its listings of resident rows ran in the load's short arm, judged by nothing.

- **The check.** M26's exit's harness (`m26-exit-lab.sh`) with an arm that gets every object of `Inline` after the
  restart and then lists it beside the cell, judged by W7's budget as M26's rounds were, before and after O190 on the
  side cluster.
- **Its flags** (2026-12-17, [F171](../features/bench-get-pass-and-event-repeat.md)). A default get leaves only its
  leader's copy resident, and a listing's pages are dealt to followers first, so `--get-buckets Inline` gets every
  object once through each member at `One`. Every copy of 262,144 rows of 16 KiB counts about 4 GiB a node, past what
  a 6 GiB node gives its rows, so the side cluster's nodes run at 10 GiB. And a listing of resident rows ends in a
  second or two, too few of the cell's reads for a p99, so `--event-repeat` lists it whole several times inside one
  window. Decided with the user: side A is the same build with `faults::capture_resident_whole` armed at the node's
  start by an environment variable.
- ~~**Why not yet.** The loop's added cost a row is a loaded row's under F158, and the shard thread's whole cost a row
  falls. Nothing waits on it.~~

## A node's scan figures a device at a time

Left by [Resolved #467](resolved/scan-cost-taught-by-device-wakes.md) (2026-12-11). A node's scan figures sum every
device's busy time and waits, and carry only its dearest device's learned cost (`ScanFigures::cost_ps`). On a node
whose index and maps lie on an SSD and its archives on a disk, that is the disk's, so the SSD's cost, which item 467
found learned forty times too high, was in no record. It took a lab branch counting every device's pace to see it.

- **What it would be.** Each device's pace in a node's figures, by its number or root: its learned cost, its scans'
  busy time, its reads and takes that waited, and the reads taken for wakes (`TablePace::wake_reads`). Since
  [Resolved #488](resolved/scan-cost-unlearned-past-a-wake.md) a node's figures carry the reads taken for wakes and
  those of them that taught, every device's summed (`ScanFigures::wake_reads`, `wake_reads_taught`).
- **Why not yet.** `ScanFigures` is one flat record every shard reports alike, merged by sum and maximum, and a list of
  devices is a new shape for it, the stats TUI and the bench's reports. Nothing judged by a node's own figures waits
  on it.

## A shard's remaining messages by level

Left by [F174](../features/latency-levels-in-the-shard.md) (2026-12-25). A shard's loop and its tasks honour a
request's level, but some of a request's steps still wait or run where they did:

- **A scan's calls between shards** (`Scan`, `Scanned`, `ScanServed`, a scan's `Walk`, `Walked` and
  `EncodeStep`) wait as Standard; only the page's `ScanFrame` takes its level. Each would carry the page's level, as
  `QueryMetadata` carries a query's.
- **A large partition's decode** (the loader's `Decode`) runs at Standard whatever its read's level.
- **A get parked on a load already in flight** waits at the level the load began at; a Critical get behind a Bulk
  load would want the load raised.
- **A Critical write's replication and apply** run in their groups' tasks, at System, as every write's do.
- **A forward's answers** come back to its origin as peer frames, at System.
- **A revoked `critical` grant** leaves an open connection's relays in Critical's queue until it closes.

None was measured to matter: X43's leg 1 is a get of a resident or a small archived row. Each is worth its change once
a lab A/B shows a Critical request waiting on it.

## Scan places by level, a setting of their own

Left by [F178](../features/latency-levels-places-and-budget.md) (2026-12-26). Each latency level keeps
`scans.pages_in_flight` places on a shard, so a shard reads up to three times that many pages while every level is
busy, and Critical has as many places as Bulk.

- **What it would be.** `scans.pages_in_flight` as a level's map (`{critical: 1, standard: 2, bulk: 2}`), or a
  setting under `levels.<level>`, each level's places and queue bound taken from it.
- **Why not yet.** Nothing measures a shard reading three levels' pages at once, and no level has asked for more or
  fewer places than another. ~~M40's exit (`m40-exit`) is the run that would show it.~~ [M40's exit](../future-work/scans/m40-exit.md) ran no scan at Critical or Standard beside a Bulk one, so it did not show it.

## Scan place figures by level

**Done by [F180](../features/bench-latency-levels.md)** (2026-12-26): a node's `NodeStats::levels` counts each level's
pages, queued pages, waits and sheds apart, and the scan budget's forced draws a level (`budget_forced`), beside the
`ScanPageFigures` that still sum them. A list of them was a new record of its own (`LevelsFigures`), not a change to
`ScanFigures`. What follows is the todo as it was filed.

Left by [F178](../features/latency-levels-places-and-budget.md) (2026-12-26). A node's `ScanPageFigures` sum every
level's pages, queued pages and sheds, and `queue_peak` is the largest any one level's queue held. How often the scan
budget served a passed-over draw (`Budget::forced`) is counted, but not in a node's figures.

- **What it would be.** A node's scan figures a level, as F174's inbox counts its messages a level, and the budget's
  forced draws beside its sheds.
- **Why not yet.** `ScanFigures` is one flat record every shard reports alike, as for [a device's
  figures](#a-nodes-scan-figures-a-device-at-a-time), and nothing judged by a node's own figures waits on it.

## `At::exists` at a latency level

Left by [F173](../features/latency-levels-on-the-wire.md) (2026-12-25). `client.at(level)` borrows the client and sends
at a level through `send`, `exec`, `send_one` and `stream`, but has no `exists`, since `Shoal::exists` takes no
`SendOptions` to carry one.

- **What it would be.** An `exists_with(key, &options)` on the client, and `At::exists` through it.
- **Why not yet.** `at(level).send_one(..)` of the table's `Exists` query reads the same, and ~~nothing honours a
  level until M40's later steps~~ since [F174](../features/latency-levels-in-the-shard.md) a shard honours it, so an
  `exists` at Critical is worth its own entry point now.

## The object lane's queue by level

Left by [F179](../features/latency-levels-in-the-object-store.md) (2026-12-26). An object request names its level in
its head and its holder serves it at that level, but the lane itself is still first in, first out on both ends. A
Critical request sent to a holder whose link's queue is at `transport.object_queue_bytes` waits for the requests ahead
of it to be written. A served lane reads its requests in the order they came, up to `MAX_SERVED` ahead of its answers,
so a Critical one read after a full room of Bulk ones waits for that room.

- **What it would be.** A link keeping a queue a level, written Critical first with a Bulk queue's head forced after
  F174's `FORCED_EVERY`, as a shard's inbox is. A served lane's room kept apart by level.
- **Why not yet.** A Bulk request on a lane is a rebuild's or a move's piece, sent one at a time by its driver, or a
  client's Bulk read, so a lane's queue rarely holds more than a few Bulk requests. No test or lab run has shown a
  Critical object request waiting on one. ~~M40's exit (`m40-exit`) is the run that would show it.~~ [M40's exit](../future-work/scans/m40-exit.md) sent its object gets at Standard beside Bulk's rebuild and scrub, and none at Critical, so it did not show it.

## Levels in the stats view

Left by [F180](../features/bench-latency-levels.md) (2026-12-26). A node reports its requests and waits by latency level
(`NodeStats::levels`) and a capture keeps them, but `shoaladm stats` shows none of them.

- **What it would be.** A panel, or a column of the queries tab, of each level's answers a second, p50 and p99, held and
  forced takes, pages queued and shed, and Bulk's gate takes, for the node and each member.
- **Why not yet.** Decided with the user on 2026-12-26 while planning F180: M40's exit read a capture, and nothing
  judged live waited on it.

## Latency levels in the bench wizard

Left by [F180](../features/bench-latency-levels.md) (2026-12-26). `shoaladm bench run` takes `--levels`,
`--event-level` and `--paced-level`, and a spec file their fields, but the bench's wizard asks for none.

- **What it would be.** A field for each in the wizard's run form, written to the spec it saves.
- **Why not yet.** A spec file or the flags name them, and M40's exit ran from a lab script.

## A device's figures by level with scans off

Left by [F180](../features/bench-latency-levels.md) (2026-12-26). A node's `device_ios`, `gate_open` and `gate_shut`
a level are read from its scan resources' paces, which hold the object store's devices too. With `scans.enabled:
false` a node keeps no table pace and the object store's paces are its own, so all three read zero.

- **What it would be.** The object store's paces handed to the shard's figures whether scans are on or off.
- **Why not yet.** Every lab node runs with scans on, as [M40's exit](../future-work/scans/m40-exit.md) did.

## A shard's admission of bundles by level

Left by [F174](../features/latency-levels-in-the-shard.md), found on 2026-12-27. A shard takes its inbox's messages
and runs its tasks by level, but the bounds that shed a client's query before it is queued or parked read no level.
Each answers `Shedding` whatever level the query resolved to:

- **The shard mesh's bound** ([Resolved #15](resolved/shard-mesh-admission.md)). A query routed to another shard of
  its node whose queue already holds `networking.max_queued_queries` messages (65,536 unless set) is shed at once
  (`shoal-core/src/server/shard.rs`). Since F174 that queue is the shard's channel and its inbox together, every
  level's messages counted alike (`Comms::queued`).
- **A table's parked queries** ([the remainder](resolved/backlog-bounds.md)). A query that would park on a partition
  read while its table on that shard already holds `networking.max_parked_queries` (65,536 unless set) is shed
  before it parks.
- **A table's pending writes** (the same). On a standalone node a write arriving while its table holds
  `networking.max_pending_writes` (65,536 unless set) waiting to be made durable is shed.

So once Standard or Bulk queries have filled one of these bounds, a Critical query meets the same `Shedding` they do,
and is not queued ahead of them.

- **What it would be.** Each bound kept by level, or a part of it held back for Critical, so that what a lower level
  fills never sheds a higher one, as [F178](../features/latency-levels-places-and-budget.md) keeps a shard's scan
  places by level.
- **Why not yet.** No test or lab run has shown a Critical query shed by one of them. ~~M40's exit (`m40-exit`) is the
  run that would show it.~~ [M40's exit](../future-work/scans/m40-exit.md)'s Critical row, one shard in process beside Standard gets at
  saturation, had every one of its Critical gets answered, but whether its Standard load reached any of these bounds was not read.
## Groups and distinct counts of a partition

Left out of [F195](../features/partition-totals.md), whose `SELECT` refuses `GROUP BY`, `COUNT(f)`, `COUNT(DISTINCT f)` and `APPROX_COUNT_DISTINCT(f)` by name. A
`SCAN` takes each ([F191](../features/grouped-aggregates.md)), but of filter fields, so none can be asked of one partition without reading its table.

- **What it would be.** `Groups` folded by `fold_by` as a `Partial` is, and an answer that carries them.
- **Why not yet.** The groups of a partition may be as many as its rows, so the answer needs a bound or a body in pages, where a response is one
  archive. Nothing waits on it.
