# Object Storage

~~**Nothing in this part is built.**~~ **No object can be stored yet.** The first gate,
[M11](milestones.md#m11-step-0-the-harness-and-the-facts), is delivered
([F78](../features/object-harness.md)): the model, the faults, the byte ledger and the driver
every later gate is judged by, and none of the store itself. These pages plan an object store inside Shoal: buckets
declared beside tables in the `#[shoal::db]` struct, objects of any size reached by a path,
their metadata in unsorted tables and their bytes replicated or erasure coded over named
storage pools of devices. The `S` pages are design records. [S1](prerequisites.md) is what has to exist
before any of it is written; the [spikes](spikes.md) are the exploratory work that has to
report before a milestone plan can be trusted; the [milestones](milestones.md) page is a
draft order until they do; and [What's left to do](whats-left-todo.md) draws the order of all
of it, with what is done. The contract that ~~would gate~~ gates the first milestone ~~is drafted
as P7–P19 on [S18](contract.md#the-contract) and is agreed by nobody yet~~ is P7–P19 on
[S18](contract.md#the-contract), agreed on 2026-10-09 at the gate before M11
([the record](contract.md#before-m11-the-contract-agreed-and-q27s-path-modelled-2026-10-09)). What is
settled besides is the set of decisions [below](#decisions-taken-on-2026-10-02) and the record of
every spike.

Ceph is the model throughout, and [S17](prior-art.md) says what is taken from it and what is
not. Compatibility with S3 is not asked for and not offered. (The bench speaks S3 since
[F94](../features/bench-object-endpoints.md), as a client of other stores, so they can be
[measured beside Shoal](store-comparison.md); no Shoal node answers it.)

```mermaid
flowchart LR
    client[client]
    subgraph n0["node 0 (any node coordinates)"]
        co["coordinating shard"]
        g0["tablet group<br/>the stripe's metadata row"]
        d0["device a, hdd<br/>a slice: chunks"]
    end
    subgraph n1["node 1"]
        g1["tablet group<br/>(replica)"]
        d1["device b, hdd<br/>a slice: chunks"]
    end
    subgraph n2["node 2"]
        g2["tablet group<br/>(replica)"]
        d2["device c, hdd<br/>a slice: chunks"]
    end
    client -- "ranged frames" --> co
    co -- "first: stage a chunk" --> d0
    co -- "first: stage a chunk" --> d1
    co -- "first: stage a chunk" --> d2
    co -- "second: conditional commit" --> g0
    g0 -- "Raft: the row, never the bytes" --> g1
    g0 -- "Raft" --> g2
    g0 -. "third: apply" .-> d0
```

One stripe of one object being written under the preferred direction of
[S7](write-path.md): the bytes go to slices of a storage pool's devices, the decision that makes
them current is one conditional commit of a metadata row through the tablet group that already
replicates that row, and the devices fold the staged bytes in afterwards.

## What is being asked for

| # | Requirement | Where it is met |
| --- | --- | --- |
| R8 | A bucket is declared statically in the `#[shoal::db]` struct, as a table is | [S2](buckets.md) |
| R9 | An object in a bucket is reached by its path | [S3](objects.md), [S12](wire-and-client.md) |
| R10 | Object metadata lives in a Shoal unsorted table | [S3](objects.md) |
| R11 | Object data is erasure coded or replicated; metadata is not erasure coded | [S7](write-path.md), [S8](erasure-coding.md) |
| R12 | Objects are seekable, and by the decision below writable at any offset | [S7](write-path.md), [S9](read-path.md), [S12](wire-and-client.md) |
| R13 | An object may be arbitrarily large | [S3](objects.md), [S5](placement.md), [S12](wire-and-client.md) |
| R14 | Performance matters | [S15](performance.md), and "How it would be measured" on every page |
| R15 | Object storage is benchmarkable with `shoaladm bench` | [S15](performance.md) |
| R16 | HDD and SSD devices are both supported | [S4](pools-and-devices.md), [S6](device-store.md) |
| R17 | Named pools of storage: an SSD pool beside an HDD pool, or two pools of chosen devices | [S4](pools-and-devices.md), [S5](placement.md) |
| R18 | Objects are scrubbed, so that bitrot is found | [S11](scrub.md) |

`R` numbers continue [Distributed Shoal's](../distributed/overview.md#what-is-asked-of-it)
R1–R7, and R7 is inherited whole: nothing outside the Shoal processes coordinates anything
here either. No performance target weakens a clause of the contract; a faster path with a
weaker promise is a named setting, never the default under another name.

## Decisions taken on 2026-10-02

Taken with the user while this part was planned. They are the only things on these pages that
are decided rather than preferred.

| Decision | Taken | Where it lands |
| --- | --- | --- |
| Writes | **Objects are mutable in place**: random-offset writes and truncate, as a RADOS object allows. An atomic whole-object replace stays available beside it | [S7](write-path.md) |
| Listing | Exact path only at first. An ordered listing is a later gate, and nothing may preclude it. An unordered listing of every live object since [M26](../future-work/scans/milestones.md#m26-listing-a-buckets-objects) ([F159](../features/client-listing.md)) | [S3](objects.md#what-an-unsorted-table-cannot-do) |
| Metadata tables | Hidden and generated by the bucket field: `<Bucket>ObjectMeta` keyed by path and `<Bucket>StripeMeta` keyed by object id and stripe. The author writes a marker type and `pub posters: Bucket<Posters>` | [S2](buckets.md) |
| Vocabulary | A stripe is cut into stripe chunks, one a holder, of chunk units; the unit at one offset of every chunk is a unit row, and "codeword" is dropped. A device is the disk and the smallest failure domain; the part of it one executor owns is a slice. A storage pool is `ShoalStoragePool`, never `ShoalPool` | [The hierarchy](#the-hierarchy) |
| Consumers | One storage pool serves several consumers at once and of mixed kinds: buckets now, and a file system or block volumes later. Nothing in the pool layer may assume its consumer is a bucket. *Planned on 2026-10-26 to hold within a write protocol: a pool's is its policy, `committed` for buckets and `attached` for volumes and a file tree's files, and drivers ask the pool, never the consumer* ([Block volumes](../future-work/volumes/overview.md#decisions-taken-on-2026-10-26)). ✅ *Since [F198](../features/pool-write-policy.md) a pool says its `writes`, committed with it, and a binding its kind, a bucket only to a committed pool and a volume set or a file tree only to an attached one* | [S4](pools-and-devices.md#pools-and-bindings-are-policy), [todos](../appendix/todos.md#storage-pools-for-a-file-system-and-block-volumes) |
| Pools and redundancy | Bound in the deployment. The schema declares only the bucket; configuration and the inventory define the storage pools and bind each bucket to one | [S4](pools-and-devices.md) |
| Write shape | Large streaming writes and many small random writes are both in scope. The spikes say what each costs before either is preferred | [Q27](contract.md#questions-to-answer) |
| Erasure coding | A spike compares code families and the crates that implement them, `rlnc` among them, on performance and on tradeoffs. It ran on 2026-10-03 and chose Reed-Solomon on ISA-L's Cauchy matrix through `rusty_erasure`, with XOR at one parity chunk | [X4](spikes.md#x4-erasure-coding-crates-performance-and-tradeoffs), [its record](erasure-coding-crates.md) |
| Prerequisites | A page of their own, first, each labelled required or optional with its reason. Nothing required is skipped to reach a gate sooner | [S1](prerequisites.md) |
| The lab | The spikes run on europa, titan and hyperion, the hosts of `tmdb_cluster.yaml`, ~~and rotational disks can be fitted to them~~ each with a rotational disk fitted since 2026-10-06 | [Spikes](spikes.md#where-a-spike-runs) |

## Vocabulary

Chosen against the words this book already uses. `shard`, `fragment`, `manifest` and `cell`
are taken, so none of them names anything here; a bare `chunk` is a snapshot stream's, so a
part of a stripe is always a *stripe chunk*; a bare row is a table's, so the units encoded
together are a *unit row*; and a bucket is never a token bucket.

A storage pool is always `ShoalStoragePool` in code and "storage pool" in prose. `ShoalPool`
is the server, the client holds a connection pool, and a runtime has a thread pool or a
blocking pool, so a bare "pool" on these pages is a storage pool only where nothing else
could be meant.

Where a page describes Ceph it uses Ceph's words, and says so: its *shard* is a chunk's holder
here, its erasure coding *chunk* is a stripe chunk, its `stripe_unit` is a chunk unit, its
erasure coding *stripe* is a unit row, and an OSD is closest to a slice.

| Term | Meaning |
| --- | --- |
| Bucket | A named container of objects, declared as a field of the `#[shoal::db]` struct. The first kind of consumer |
| Consumer | Anything bound to a storage pool that stores stripes in it: a bucket now, a file system or a block volume later. One pool serves several at once, of mixed kinds |
| Object | Bytes of any length at a path in a bucket, with a little metadata. Mutable in place |
| Path | An object's name in its bucket: opaque UTF-8, with no hierarchy the store knows of |
| Object id | An identity minted when an object is created and never reused, which its stripes are keyed by |
| Stripe | A fixed-size run of an object's bytes, cut into one chunk for each holder and combined by the pool's code: the bounded, mutable unit, placed on its own. What RADOS calls an object |
| Stripe chunk | One holder's part of a stripe: a whole copy under replication, a data chunk or a parity chunk under k+m. Together they make up the stripe |
| Chunk unit | The fixed granule inside a stripe chunk: what one checksum covers, and what is encoded |
| Unit row | The same chunk unit of every chunk of an erasure coded stripe, encoded together; a decode needs any k of them. What coding theory calls a codeword and Ceph's erasure coding a stripe |
| Label | What says which write a chunk holds: the row's sequence and the tag of the write that made it |
| Holder | The slice holding a chunk |
| Device | The physical thing bytes are stored on: a disk mounted at a path, and perhaps later a raw block device. It has an id, a class, a size and one or more slices, and it is the smallest failure domain |
| Slice | The part of a device one executor owns: a directory on its filesystem today, a range of a raw device later. What placement chooses and a peer names |
| Device class | `hdd`, `ssd`, or a name an operator gives |
| Storage pool | `ShoalStoragePool`: a named set of slices on devices of one class, with one redundancy and one failure domain rule, serving its consumers |
| Redundancy | `replicas: r`, or `erasure: {data: k, parity: m}` |
| Failure domain | A device or a host, or since [F83](../features/rack-and-zone-domains.md) a rack or a zone: no two chunks of a stripe share one. Never a slice |
| Placement group | A sub-range of one tablet's stripes of one consumer, mapped to ~~an ordered list of slices~~ a set of slices whose positions its tablet group records ([X2](placement-simulation.md#positions)); the unit of recovery, scrub and movement |
| Pool map | The committed record of storage pools, devices, slices and their states, with a generation: where chunks should be |
| Stage, commit, apply | The three steps of a stripe write under [S7](write-path.md)'s preferred direction |
| Light scrub, deep scrub | A check of what a slice holds against what the rows say; a read and verification of every chunk unit |

## The hierarchy

What the bytes are cut into, on the left, and where each part lands, on the right. They meet
at the slice that holds a chunk. Europa's two slices hold chunks of different stripes; they
could never hold two chunks of one, since they are one device and fail together.

```
WHAT IS CUT                              WHERE IT LANDS (failure domain: host)

ShoalStoragePool "bulk", 4+2             host europa
├── consumer: bucket Posters             └── device hdd0, class hdd
│   └── object "a/b.jpg"                     ├── slice 0, executor 2 ─ chunk 0 of stripe 0
│       ├── stripe 0                         └── slice 1, executor 3 ─ chunk 3 of stripe 1
│       │   ├── stripe chunk 0  data     host titan
│       │   ├── stripe chunk 1  data     └── device hdd0, class hdd
│       │   ├── stripe chunk 2  data         └── slice 0, executor 1 ─ chunk 1 of stripe 0
│       │   ├── stripe chunk 3  data     four more hosts
│       │   ├── stripe chunk 4  parity   └── ...                     ─ chunks 2 to 5 of stripe 0
│       │   └── stripe chunk 5  parity
│       └── stripe 1 ...
├── consumer: bucket Thumbnails
└── consumer: a file system (later)
```

```
one stripe, 4+2: six stripe chunks, each a run of chunk units

               unit 0   unit 1   unit 2  ...  unit N-1
chunk 0 data  │  u   │   u    │   u    │ ... │   u    │   bytes [0, S/4) of the stripe
chunk 1 data  │  u   │   u    │   u    │ ... │   u    │   bytes [S/4, S/2)
chunk 2 data  │  u   │   u    │   u    │ ... │   u    │
chunk 3 data  │  u   │   u    │   u    │ ... │   u    │
chunk 4 parity│  p   │   p    │   p    │ ... │   p    │
chunk 5 parity│  p   │   p    │   p    │ ... │   p    │
                 ▲
                 └── unit row 0: unit 0 of every chunk, encoded together; any 4 of the 6 decode it

replicated, replicas: 3: three stripe chunks, each a whole copy of the stripe, and no unit rows
```

Four rules every page agrees with:

- **An object has many stripes, a stripe has `k + m` chunks** (or `r` copies), **a chunk has
  many chunk units**, and a unit row is one chunk unit from every chunk of a stripe.
- **Each chunk of a stripe is on a slice of its own**, and those slices are on different
  devices, or on different hosts when that is the pool's failure domain.
- **A device has one or more slices, and a slice has one executor.** A device one core cannot
  drive is given more slices; it is still one device, and one failure.
- **A storage pool serves many consumers at once, of mixed kinds.** A stripe's key and a
  chunk's identity name the consumer, so nothing below the binding asks what kind it is.

This is md RAID's arrangement (*recalled*, [S17](prior-art.md#other-stores)), a stripe being one
chunk a disk combined by parity, with a stripe large enough to be the unit of placement. [S8](erasure-coding.md#geometry) says how the
chunks' bytes are laid out; [S17](prior-art.md#ceph) says what each word is in Ceph.

## The constraint every page inherits

**Thread ownership stays.** A slice is owned by one executor, and no file is shared between
two. A peer names a slice, as it names a slot today, and never an executor
([F47](../features/local-rehome.md)).

**Tables keep their latency.** Object bytes are not rows: they are never serialized by rkyv,
never held in a shard's row cache and never written to its WAL, with two named exceptions that
are rows by design (an object small enough to live inline, and ~~whatever
[Q27](contract.md#questions-to-answer) decides for small writes~~ a write in place below 64 KiB
on a device whose sync flushes its cache, which [Q27](contract.md#q27-and-q14-in-part-one-small-write-three-ways-2026-10-08) decided
from [X8](small-writes.md)). A failing device stops no
tablet group. What object work may cost a table's tail is a budget on
[S15](performance.md), measured by [X9](table-latency.md): object work on executors of its own
held the reference cell's p99 within it at every rate and unit, and on the table shards did not
with a step of a 1 MiB unit, so object work runs on executors of its own ([the record](contract.md#q24-and-q15-in-part-table-latency-beside-object-work-2026-10-09)).
[X3](bytes-through-groups.md) measured what breaking this rule costs: object bytes as rows moved
a small table's read p99 126 to 165 times over loopback, and wrote each byte about twice to reach
a fifth to a quarter of a replicated pool's device.

**The bytes are touched as few times as they can be**: checksummed once on the way in,
verified once on the way out. [Row size and what it costs](../tables/row-size.md) counts about
six walks of a row's payload a round trip, which is the cost this part exists to avoid.

**The maps stay small.** Nothing for an object, a stripe or a chunk rides a pushed map. The
tablet map is pushed whole to every shard and every subscribed client on every committed
change ([C4](../distributed/tablet-map.md#how-a-map-reaches-a-shard-and-a-client)), and the
pool map is held to the same rule: a rule and its exceptions, never a record for each thing
placed.

**Redo, never undo; committed facts, never clocks.** A write that reached some holders and not
others is finished or abandoned by a committed fact, and nothing is discarded on a timer
alone. [P1](../distributed/protocol.md#the-contract) already forbids a correctness property
that needs a clock; these pages add none.

**A claim is checked where it can be.** A statement about Shoal cites a file and a line read
on the day it was written. A statement about Ceph or a crate is read from its source at a
named release, and one that could not be is marked as recalled. A preferred direction is a
hypothesis until its spike reports.

## The chapter

| # | Page | Purpose |
| --- | --- | --- |
| S1 | [What has to exist first](prerequisites.md) | The gaps in Shoal today, each labelled required or optional |
| S2 | [Buckets in the schema](buckets.md) | The bucket as a field kind, the generated tables, the fingerprint |
| S3 | [Objects, stripes and their metadata](objects.md) | Paths, identity, the two rows, size and truncate, small objects |
| S4 | [Storage pools, devices and slices](pools-and-devices.md) | Pools as policy serving consumers, devices and their slices as node facts, classes, capacity |
| S5 | [Placement and the pool map](placement.md) | Placement groups, the placement function, failure domains, generations |
| S6 | [The device store](device-store.md) | How chunks lie on a slice and how an update reaches them |
| S7 | [The write path](write-path.md) | What orders a stripe's writes; stage, commit and apply |
| S8 | [Erasure coding](erasure-coding.md) | Geometry, the code, a partial overwrite, the write hole |
| S9 | [The read path](read-path.md) | Seeks, ranges, which state a read sees, degraded reads |
| S10 | [Failure, recovery and rebalancing](recovery.md) | A device down and back, backfill, moves, reclamation |
| S11 | [Scrubbing and repair](scrub.md) | Verification on read, light and deep scrub, repair |
| S12 | [The wire and the client](wire-and-client.md) | Ranged frames and the client's handle |
| S13 | [Sharing a node with tables](isolation.md) | Executors and the slices they own, the lane, memory and I/O budgets |
| S14 | [Operating buckets and pools](operations.md) | Admin operations, readiness, what a restore means |
| S15 | [Performance](performance.md) | The object arms of `shoaladm bench` and the budgets |
| S16 | [Testing](testing.md) | The protocol model, device faults, the acceptance index |
| S17 | [Prior art](prior-art.md) | Ceph and the other stores, each claim marked read, observed or recalled |
| S18 | [The contract and the questions](contract.md) | P7–P19, Q14–Q32, the decision record |
| — | [Exploratory spikes](spikes.md) | X1–X14: what has to be learnt before the milestones are real |
| — | [Milestones](milestones.md) | M11–M21, ~~provisional~~ a plan since the contract was agreed; ✅ M11 delivered as [F78](../features/object-harness.md) |

## The dependency graph

A table rather than a graph, as [Direction](../direction/overview.md#the-dependency-graph)
draws its own. Hard edges only.

| Edge | Why |
| --- | --- |
| S18 + S16 → everything | A contract and an executable model precede a format or a protocol |
| S1 → S2, S3 | The metadata rows need a conditional write before they can decide anything (delivered, [F68](../features/conditional-writes.md)) |
| S2 → S3 → S7, S9 | The bucket generates the rows; the rows are what a write commits and a read consults |
| S4 → S5 → S7, S10 | Devices and pools precede placement; placement precedes any chunk being written or moved |
| S6 → S7, S8, S9, S11 | Staging, applying, reading and verifying are all the device store's |
| S7 → S8 → S10, S11 | Erasure coding is the write path with more than one kind of chunk; recovery and repair rebuild what it wrote |
| S7, S9 → S12 → S15 | The client's operations are the write and read paths; the benchmark drives the client |
| S6, S7 → S13 → S15 | What object work costs a table depends on where it runs |
| S4, S10, S11 → S14 | Operating a storage pool is adding, draining, scrubbing and repairing its devices and slices |
| Spikes → S18's questions → Milestones | A question is settled by evidence, and a gate is set only on settled questions |

## How an S page is written

[S1](prerequisites.md) is a list and has its own shape. Every page after it keeps the sections
the Distributed chapter's design pages had before anything was built: **Context**, **What
exists today**, **The design**, **Alternatives rejected**, **What it costs**, **What it
breaks**, **Invariants to uphold**, **Prerequisites**, **How it would be measured**,
**Acceptance tests** and **Related**. Where a question is open, *The design* gives the options
and names a preferred direction, and the question carries its gate on
[S18](contract.md#questions-to-answer). *Prerequisites* names the page's own rows of S1.

An acceptance table names tests that do not exist yet, each against a provisional gate. The
check that holds the Distributed chapter's tables to its milestones and to functions in the
workspace (`shoal-bench/tests/acceptance_tables.rs`) ~~reads `docs/src/distributed/` alone;
these tables join it at [M11](milestones.md#m11-step-0-the-harness-and-the-facts), not before~~
holds these tables too since [M11](milestones.md#m11-step-0-the-harness-and-the-facts)
([F78](../features/object-harness.md)): a name once across both parts, a gate whose section names
the row's page, and every test of a delivered gate a function in the workspace.

`S` and `X` identifiers are never reused. `P`, `Q`, `M` and `R` continue the Distributed
chapter's sequences from P7, Q14, M11 and R8, so a number names one thing in this book. When
work ships, an `F` page describes what was built and what it cost; the `S` page stays the
design record.

## What this part is not

It is not compatible with S3, and it is not a file system: there are no directories, no
rename, no links and no locks. It is not a block device service, though a stripe behaves much
as a RADOS object does. Both are expected later, and **on the same storage pools as buckets**:
one pool is to serve a bucket, a file system and a block volume at once, ~~as one RADOS pool
can serve RGW, CephFS and RBD~~ which a RADOS pool does not: RGW, CephFS and RBD share a Ceph
cluster, each in pools of its own
([X14](ceph-and-s3-sources.md#9-how-osds-are-deployed-whom-a-pool-serves-and-crimson)). So the
storage pool layer is designed for them now, with a
consumer named in every key and nothing below a binding that knows what an object is, and
~~nothing above it is designed~~ what stands above it is planned in Future Work since 2026-10-26,
[Block volumes](../future-work/volumes/overview.md) and [A network filesystem](../future-work/filesystem/overview.md)
([todos](../appendix/todos.md#storage-pools-for-a-file-system-and-block-volumes)). It promises no listing at first (an unordered one since [M26](../future-work/scans/milestones.md#m26-listing-a-buckets-objects), under the scans plan), no versions of an object, no
lifecycle rules or tiering between pools, no compression, no encryption at rest and no
deduplication. It promises nothing across objects, and across the stripes of one object only
what [P19](contract.md#the-contract) says. It is not a dated roadmap, and it is not yet a
milestone plan.

## Related

[S1](prerequisites.md) and [S18](contract.md) first. [Storage Overview](../storage/overview.md)
and [Row size and what it costs](../tables/row-size.md) for why a large value is not a row;
[Distributed Shoal](../distributed/overview.md) for the cluster this is built on, and
[C13](../distributed/protocol.md) for the contract this one extends;
[Direction](../direction/overview.md) for the other forward-looking part of the book;
[F66](../features/dataset-benchmarks.md) for the benchmark [S15](performance.md) extends.
