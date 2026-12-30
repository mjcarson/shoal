# F48. Rolling compatibility and activation

## Context

Since [F38](inter-node-transport.md) the peer hello has carried three things the Q10 contract
([C13](../distributed/protocol.md#q10-and-q11-at-m2)) asked to be compared apart - a schema
id, a wire version *range* and a capability set - and compared each of them exactly.
`speaks_our_version` required the peer's range to contain `PROTOCOL_VERSION` and nothing else;
the range and the bit set were fields to negotiate over one day, with the codec that would make
an n−1 acceptance mean something left to M10. [C2](../distributed/transport.md#compatibility-and-the-wire-version)
said what that codec had to be: a negotiated version that is *actually encoded and decoded*, a
cluster-wide activated version persisted in control state, a rollback limit stated once a
storage format past it is written, and old and new binaries exchanging queries, replication,
snapshots and elections rather than one successful hello.
[M10](../distributed/milestones.md#m10-operations-and-the-real-cluster) is that gate, and this
page is its first third, M10a: the upgrade itself. Backup, restore and recovery are
[F49](backup-and-recovery.md); rotation, the cluster tab, runbooks and the physical capture are
[F50](cluster-operations.md).

Decided with the user on 2026-09-14: the protocol version moves 4 → 5 *keeping the version 4
codec*, so there is a real older version to speak; a node pinned at 4 by
`cluster.transport.wire_version` stands in for an unupgraded build in the suite; and a second
test takes an actual previous build of the test binary when one is named, which is the run
that was made before the page was written.

## What it does

### The wire is negotiated, not matched

~~`PROTOCOL_VERSION` is 5~~ ~~`PROTOCOL_VERSION` is 6 since [#155](../appendix/resolved/restore-retry.md)~~
~~`PROTOCOL_VERSION` is 7 since~~ ~~`PROTOCOL_VERSION` is 15 since~~ ~~`PROTOCOL_VERSION` is 16 since~~
~~`PROTOCOL_VERSION` is 17 since~~ ~~`PROTOCOL_VERSION` is 18 since~~ ~~`PROTOCOL_VERSION` is 19 since~~
~~`PROTOCOL_VERSION` is 23 since~~ ~~`PROTOCOL_VERSION` is 24 since~~ ~~`PROTOCOL_VERSION` is 25 since~~
~~`PROTOCOL_VERSION` is 26 since [Resolved #453](../appendix/resolved/key-named-for-every-table.md), below~~
~~`PROTOCOL_VERSION` is 27 since O203, below~~ ~~`PROTOCOL_VERSION` is 28 since O214, below~~
~~`PROTOCOL_VERSION` is 29 since F172, below~~ ~~`PROTOCOL_VERSION` is 30 since F173, below~~ ~~`PROTOCOL_VERSION` is 31 since item 537, below~~
`PROTOCOL_VERSION` is 39 since [F185](conditions-on-a-nan.md), whose cluster nodes propose a write held to a `NaN` only once 39
is activated (`NAN_HELD_WIRE_VERSION`), for the reason they wait for 32. No frame moved, and every other condition keeps its bytes and its wire. 33 to 38 are each on
their feature's page and in the table in `CLAUDE.md`.
~~`PROTOCOL_VERSION` is 32 since~~ 32 came with [F190](conditions-on-any-field.md), whose cluster nodes propose a write held to any field
of its row only once 32 is activated (`HELD_WIRE_VERSION`): every copy judges a condition at apply, and a build before it
cannot read one of that kind. No frame moved at 32, and a write held by its table's filter keeps its bytes, so a cluster on
31 rolls onto it and can roll back until it activates. 31 came with [Resolved #537](../appendix/resolved/standard-scans-granted.md), whose cluster nodes commit
a grant naming `standard` only once 31 is activated (`STANDARD_GRANT_WIRE_VERSION`), at the proposer and at every
replica, and hold it out of a bootstrap's seeded grants, for the reason 30 gave `critical` below. No frame moved at 31
and no file, so a cluster on 30 rolls onto it and can roll back until it activates, and after it as far as its files go.
30 came with [F173](latency-levels-on-the-wire.md), whose cluster nodes commit a grant naming
`critical` only once 30 is activated (`LEVELS_WIRE_VERSION`), at the proposer and at every replica, and hold it out of a
bootstrap's seeded grants: a build before it refuses a privilege's name it does not know, and could not read the
cluster's state, as one built before scans refused `scan` ([F151](scan-wire-version.md)). No frame moved at 30 and no file. A request's latency level rides
two header flags a build before it keeps and never reads on a bundle; on a scan page or an object operation, which such a
build refuses a flag on, it rides only once that connection's ack said it reads levels. So a cluster on 29 rolls onto
it and can roll back until it activates, and after it as far as its files go. 29 came with [F172](scrub-shortfall.md), whose cluster nodes put a scrub step that says what its
placement group was judged without (tag 9) in a stripe group's log only once 29 is activated
(`SCRUB_SHORTFALL_WIRE_VERSION`): a build before it decodes no such command and refuses it, while every copy of 29
applies it, which would split the copies' cursors. No frame moved at 29, and no file: the count of placement groups
judged short rides the retry sidecar past its payload and a snapshot's trailer section 2, which a build before it reads
past. So a cluster on 28 rolls onto it and can roll back until it activates, and after, as far as its files go. 28 came
with [O214](../appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll), whose cluster nodes
write an archive map's runs paged, the directory and the filter sections of their own behind a `SHOALRN2` trailer,
only once 28 is activated (`PAGED_FOOTER_WIRE_VERSION`): a build before it reads that trailer as no run's and refuses
the map at its next start. No frame moved at 28, so a cluster on 27 rolls onto it and can roll back until it
activates. 27 came with
[O203](../appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot), whose cluster nodes keep
a sorted partition's live rows in its archive map, a `Counted` intent in its log and a counted slot in its pages, only
once 27 is activated (`ROW_COUNTS_WIRE_VERSION`): a build before it ends its map's log at a counted chain's intent and
strides a counted page's slots wrong. No frame moved at 27, so a cluster on 26 rolls onto it and can roll back until it
activates. 26 came with [Resolved #453](../appendix/resolved/key-named-for-every-table.md), as said below. 25 came with
[Resolved #378](../appendix/resolved/update-row-bound.md), whose cluster nodes put an update in a tablet group's log
carrying the largest row its proposer holds, a bounded intent every copy refuses alike when the update would grow its
row past it, only once 25 is activated (`ROW_BOUND_WIRE_VERSION`): a build before it reads no bounded intent. No frame
moved at 25, so a cluster on 24 rolls onto it and can roll back until it activates. 24 came with [O166](../appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record), whose cluster nodes cut a snapshot, a
backup's among them, carrying a partition in pieces as its records, file format 4, only once 24 is activated
(`SNAPSHOT_PIECES_WIRE_VERSION`): a build before it would install each later record of a partition over the one
before it. No frame moved at 24, so a cluster on 23 rolls onto it and can roll back until it activates. 23 came with
[O164](../appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones), whose cluster
nodes cut a sorted partition into more than 128 records, its pieces packed in its index slot, only once 23 is activated
(`PACKED_PIECES_WIRE_VERSION`): a build before it reads a packed slot as an index past its page. No frame moved at 23,
so a cluster on 22 rolls onto it and can roll back until it activates. 20, 21 and 22 came with
[F156](shard-aggregates.md), [F158](bucket-listing-on-the-shard.md) and [F166](ordered-pages.md), each a scan's answer
a build before it ends a connection for, granted or answered only once activated. 19 came with
[F155](listing-fields-apart.md), whose cluster nodes write a bucket's fields records beside its `ObjectMeta` rows
only once 19 is activated (`FIELDS_WIRE_VERSION`). No frame moved at 19: what moved is each node's own archives,
which a build before it cannot read, so a build of 19 speaks 18 and a cluster on 18 rolls onto it and can still roll
back until it activates. 18 came with [F151](scan-wire-version.md), whose
cluster nodes grant a client's connection scans, and whose control log commits the `scan` privilege, only
once 18 is activated (`SCAN_WIRE_VERSION`). No frame moved at 18, so a build of 18 speaks 17 and a cluster
on 17 rolls onto it. 17 came with [Resolved #336](../appendix/resolved/restore-drives-fenced.md), whose
control log fences a restore's drives one from another only once 17 is activated
(`RESTORE_FENCE_WIRE_VERSION`). No frame moved at 17, so a build of 17 speaks 16 and a cluster on 16
rolls onto it. 16 came with [F96](chunk-file-classes.md), whose holders size a chunk's file by its
class only once 16 is activated (`CLASS_WIRE_VERSION`). No frame moved at 16 either, so a build of 16
speaks 15 and a cluster on 15 rolls onto it. 15 came with [F93](operations-and-the-real-cluster.md), whose `ExtendSchema` is refused
until 15 is activated (`SCHEMA_WIRE_VERSION`); each version between is the feature's that moved it. 7 came with
[F68](conditional-writes.md), whose conditional write is refused
until 7 is activated (`CONDITIONAL_WIRE_VERSION`): a body at 7 is encoded as at 6, but a replica at
6 does not know the conditional intent and would refuse a command its peers applied. 6 came with
[#155](../appendix/resolved/restore-retry.md), and `MIN_PEER_VERSION` is 4 (`shoal-proto/src/shared/protocol.rs`). Version 6 moved no frame's
encoding: a body at 6 is encoded as at 5. It exists because the control log gained
`RetryRestore` and a group's restore record gained `failed_in` and `generation`, which a replica
at 5 would refuse to decode or drop, so the command is refused until 6 is activated
(`RESTORE_RETRY_FROM_WIRE`). A stalled copy's `DigestAnswer::Stalled`
([#160](../appendix/resolved/unreadable-partition-stalls-one-copy.md)) is new at the same build
and is not gated: a leader at 5 that cannot decode it counts the member as not reporting, which is
what it did before.
Every peer hello advertises `wire_min..=wire_max` - the floor, and the build's newest unless a
pin holds it lower - and the two ends speak the highest version both ranges hold
(`PeerHello::negotiate`); ranges that share nothing are refused `NoCommonVersion`, from both
ends, since the dialler judges the ack by the rules the acceptor judged its hello by. The
hello frame itself is written at the floor so that any peer in the range reads it. What was
agreed is a [`Negotiated`](../../../shoal-core/src/server/peer/handshake.rs) - the version, the
intersected capability word, the peer's frame bound and the peer's own newest version - kept
on every link and every accepted connection.

**Every frame after the hello names the version its body is encoded at, and a receiver
decodes by the header.** The link's writer stamps its negotiated version over a frame built
with no version of its own (`Frame::new`), and leaves alone one built at a version of its own
(`Frame::at`), which a body that differs between versions is: encoded at what the link speaks
when it is built, or at the floor when the link is not up yet, so a frame queued across a
reconnect is still readable whatever version the reconnect settles on. A listener's relay
answers at the version it accepted. A frame *above* the negotiated version is refused by
version (`RawHeader::validate_at`) rather than misread, on both ends.

**One body differs between 4 and 5: the snapshot manifest.** At 5 a
[`SnapshotManifest`](../../../shoal-core/src/server/replication/snapshot.rs) carries the
cluster it was cut in, the node that cut it and when - what a backup file needs to identify
itself. At 4 it is the record every build before this read, `ManifestV4`, and since the
manifest sits in the middle of a postcard-encoded `SnapshotRpc::Begin` the older shape is a
type of its own rather than a default: `SnapshotRpc::encode_at(version)` and `decode_at(bytes,
version)` are the codec, the begin and the end are encoded afresh at the link's version on every
attempt (`snapshot_rpc_until`), and a receiver reading a v4 manifest fills the three fields
with its own cluster and the sender it heard from (`SnapshotManifest::filled`). A snapshot
crosses a mixed link in both directions in the tests below.

**The file format follows the activation.** A snapshot file gains a version 2 header - the
version 1 header plus the cluster, ~~the schema id~~ the table's own fingerprint since
[F93](operations-and-the-real-cluster.md#a-schemas-lineage), and the cut's time
(`SNAPSHOT_HEADER_LEN_V2`) - written only once the cluster has activated wire version 5
(`SnapshotProvenance::at`) and read by this build at either version; a build that meets a
version it does not read refuses it by name. Nothing is ever written that a member which
could still roll back would meet.

**Capabilities are intersected and load-bearing.** `Negotiated::capabilities` is `ours &
theirs`; ~~every bit this build defines is in `REQUIRED_CAPABILITIES`~~ every bit this build
defines but `CAP_PRE_VOTE_V1` and `CAP_CANCEL_V1` is in `REQUIRED_CAPABILITIES`, since each is what some
version in the range acts on, and a peer without one is refused `CapabilityMissing` rather
than half served. A capability a later build adds as optional is left out of that set and
gated by `Negotiated::has` at the one place it is acted on, the way `CLIENT_CAP_READ_OPTIONS`
gates a client. The first was `CAP_PRE_VOTE_V1`
([Resolved #144](../appendix/resolved/post-heal-elections.md)): a pre-vote goes only to a peer
that granted it, and one to an older peer is granted locally. The second was `CAP_CANCEL_V1`
([F75](client-cancel.md)): a peer cancel goes only down a data lane that granted it, since a data
lane's reader built before it ends the lane on any frame but a forward, and an older peer's shares
simply run.

**The client lane is exact at `CLIENT_WIRE_VERSION`, which stayed at 4**, until
[F93](operations-and-the-real-cluster.md#bundles-across-builds) moved it to 5, boxing every query
variant's payload and ordering the response enum a table then its projections, so that an append
changes no bundle's bytes; a client of 4 is not admitted by a server of 5. Since F93 a client is
admitted when its fingerprint is in the server's `FINGERPRINT_LINEAGE`, so a client of an older
build of one schema is served that build's tables. The client lane took
no part in the change, so a client writes every frame at 4, a server answers a client at 4
whatever its peers speak, and the schema fingerprint the two compare folds `CLIENT_WIRE_VERSION`
rather than `PROTOCOL_VERSION` (`shoal-derive/src/traits/fingerprint.rs`). A client built
before this and one built after both talk to a server built before this and one built after: a
server reads a client's frame from 4 up to its own newest. The version moves when the framing
between a client and a server moves, and only then. It moved to 6 with
[Resolved #453](../appendix/resolved/key-named-for-every-table.md), which named every query's key beside its
identity: a client of 5 and a server of 6 refuse each other by name. Wire 26 came with it and moved no peer frame:
past its activation a cluster proposes a write of a table that declares no order as a named intent, which a build
before it cannot read, and every intent before it keeps its bytes. A forward, which carries a client's bundle
whole, crosses only between nodes granting the optional peer capability `CAP_NAMED_BUNDLES_V1`, so a rolling
upgrade's mixed window forwards nothing across builds rather than a bundle the other side would misread.

### The activation

The control state carries `activated: u8` (`ControlState::activated_wire`, the floor until an
operator moves it), pushed to every shard on the map and to every judge of a hello. `Activate {
wire }` is an admin mutation - versioned, remembered by operation, refused for a stale version,
answered `Applied` or `Refused` by name - and what it is judged by is the point of the design:

- **A member below the activated version is refused at every door**: the hello
  (`PeerRefusal::BelowActivatedWire`, from a shard's map and from the control thread's state),
  `ObserveMember` and `Admit`, and a node's own start, which reads its log and stops with
  `WireBelowActivated` before it serves anything if the version its cluster activated is one
  it cannot speak. The refusal names the activated version and the offered one.
- **It never lowers.** The boundary is what nobody rolls back past; an `Activate` at or below
  the current version is applied without moving anything or refused, and the floor is always
  activated.
- **It is judged by what the members' running builds say, carried in the command.** The
  leader reads every member's newest version from two live sources - the hellos its own
  control links completed (`PeerNetwork::wires`) and the status reports it receives
  (`StatusReport::wire_max`) - and writes them into the command as `members`; apply refuses
  unless every member in any phase but `Removed` is named at or above the version, and a
  member the leader has not heard from is refused by name before anything is proposed. The
  committed records are *not* what is judged, for a reason the previous-binary run found: a
  build from before the field persists its applied state without it, so a replica restored on
  such a build holds a record at the floor for a member that speaks more, and an apply that
  read the records would commit on one replica and refuse on another. The command's claim is
  the same on every replica, and applying it writes the versions into the records, which heals
  them. `Members.wire` reports the activated version, the floor and the newest this build
  speaks, and the lowest and highest a member speaks, from the records and what this node has
  heard, whichever says more.

Before the activation any node may be restarted on the previous build or pinned back at the
previous version; after it, none. The pin is the operator's rollback knob for the window
between: a node upgraded with `cluster.transport.wire_version` at the version the cluster runs
speaks nothing its unupgraded peers cannot, the pins are lifted one at a time, and the
activation is asked for once `Members.wire.min_member` is the new version. A pin outside the
build's range is refused at validation; a pin below the cluster's activated version refuses to
start.

### Clusters activated before the branches met

Until 2026-12-30 ScanSupport and ShoalCtlImprovements each numbered the wire versions past 27 for
themselves. ScanSupport's 28 to 31 are [O214](../appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)'s
paged runs, [F172](scrub-shortfall.md)'s scrub steps, [F173](latency-levels-on-the-wire.md)'s `critical` grant and
[Resolved #537](../appendix/resolved/standard-scans-granted.md)'s `standard` grant. ShoalCtlImprovements' 28 to 35 were
what are now 32 to 39: [F190](conditions-on-any-field.md), [F191](grouped-aggregates.md),
[F192](running-operations.md), [F193](hot-partitions.md), [F194](group-by-several-fields.md),
[F195](partition-totals.md), [F196](null-tests.md) and [F185](conditions-on-a-nan.md). FileSystemSupport, the
branch they met on, keeps ScanSupport's numbers and moves ShoalCtlImprovements' up by four, so `PROTOCOL_VERSION`
is 39 there. An activated version is a number in the control log, and a build reads it by its own numbering, so what
a cluster does on FileSystemSupport depends on the branch that activated it:

- **A cluster built on ScanSupport, such as tmdb, upgrades in place**, at any version it activated: each means on
  FileSystemSupport what it meant when it was activated. It rolls onto FileSystemSupport as onto any later build of
  its own, and activates 32 to 39 once every member runs it.
- **A cluster built on ShoalCtlImprovements and activated at 28 or above is destroyed and bootstrapped again**, and
  its rows loaded or restored by table ([F49](backup-and-recovery.md)). The versions it activated named
  ShoalCtlImprovements' features, and FileSystemSupport reads them as ScanSupport's: at 28 it would take the cluster
  for one whose archive maps are paged, and at 32 for one that activated F190 when it had activated F194. Nothing in
  the log says which branch moved it, so no build can tell the two apart. None such was kept when the branches met
  (decided with the user on 2026-12-30).
- **A cluster at 27 or below on either branch upgrades in place**: the branches parted at `86a58ca8`, at 27, so
  every version to 27 means the same on both.

ShoalCtlImprovements keeps its own numbers, so a cluster that stays on it is unaffected: only its move to
FileSystemSupport is not rolling past 27. `every_wire_version_gates_one_thing` holds every gate to a version of its
own and the newest to `PROTOCOL_VERSION`, so a number given twice fails a unit test rather than a cluster.

### The rollback matrix

What is written by a build at 5 before and after the activation, and what a build at 4 does
with it:

| Where | Before the activation | After the activation |
| --- | --- | --- |
| Peer frames | Every link to a 4 speaks 4; a 4 reads everything it is sent | A 4 is refused at the hello (`BelowActivatedWire`) and refuses to start from its own log |
| Snapshot manifest on the wire | v4 shape on a 4 link, v5 on a 5 link | v5 only, since no 4 is spoken to |
| Snapshot file header | Version 1, which a 4 reads | Version 2, which a 4 refuses by name |
| Control log | `ObserveMember` records with the wire fields, which a 4 reads and drops on its own persisted state | Carries `Activate`, a command a 4 cannot decode; the log is the boundary too |
| Control log, 5 to 6 | Nothing a 5 cannot read: `RetryRestore` is refused before it is committed | May carry `RetryRestore`, which a 5 cannot decode |
| Control log, 14 to 15 | None: a build of 15 keeps no older reader, as 11, 12 and 14 did - its hellos carry the schema's lineage and its client wire is 5, so a cluster on 14 is bootstrapped again rather than rolled ([F93](operations-and-the-real-cluster.md)) | May carry `ExtendSchema`; once it commits, a build that does not hold the committed schema stops at its start ([F93](operations-and-the-real-cluster.md#the-committed-schema-and-extendschema)) |
| Chunk files, 15 to 16 | None a 15 cannot serve: no frame moved, and a holder sizes a chunk's file by its class only once 16 is activated, so every file is a whole chunk's. A coordinator of 16 stages a write that takes a chunk past its class whole either way ([F96](chunk-file-classes.md)) | A chunk's file may be shorter than its chunk. A coordinator of 15 would stage units past it, which its holder refuses by name, but a build below 16 is refused at the hello |
| Control log, 16 to 17 | None a 16 applies otherwise: no frame moved, a progress's term is a field a 16 drops, and until 17 is activated a 17 sets the term aside as a 16 does and takes any member's progress ([Resolved #336](../appendix/resolved/restore-drives-fenced.md)) | A restore's group refuses a drive under an older lead or of a try retried since, never moves its phase back, and answers a drive behind it with the record (`RestoreAhead`); a build below 17 is refused at the hello |
| Control log and client lane, 17 to 18 | None a 17 applies otherwise: no frame moved, and until 18 is activated an 18 grants no connection scans and commits no grant naming `scan`, its bootstrap's seed held to the same ([F151](scan-wire-version.md), [Resolved #404](../appendix/resolved/seeded-scan-grants.md)) | A cluster's node grants a client's connection `CLIENT_CAP_SCANS` and its control log commits `scan`; a build below 18 is refused at the hello |
| Control log, 30 to 31 | None a 30 cannot read: no frame moved, and until 31 is activated a 31 commits no grant naming `standard`, its bootstrap's seed held to the same ([Resolved #537](../appendix/resolved/standard-scans-granted.md)). A 31 refuses a whole scan, a listing or an aggregate at Standard without `standard` or `critical` whatever is activated, where a 30 served it | The control log may commit `standard`, whose name a 30 refuses; a build below 31 is refused at the hello. `shoaladm upgrade --activate` grants the inventory's `standard` again |
| Control log, 29 to 30 | None a 29 cannot read: no frame moved, and until 30 is activated a 30 commits no grant naming `critical`, its bootstrap's seed held to the same. A 30's client names a bundle's level in flags a 29 never reads, and a page's or an operation's only to a node whose ack said it reads levels ([F173](latency-levels-on-the-wire.md)) | The control log may commit `critical`, whose name a 29 refuses; a build below 30 is refused at the hello. `shoaladm upgrade --activate` grants the inventory's `critical` again |
| Scrub steps, 28 to 29 | None a 28 cannot read: no frame moved, and until 29 is activated a 29's scrub steps are the tag 6 a 28 applies, its files the bytes a 28 reads, with the count of groups judged short past the sidecar's payload and in a snapshot's section 2, which a 28 reads past ([F172](scrub-shortfall.md)) | A stripe group's log may carry a step of tag 9, which a 28 refuses while every 29 applies it; a build below 29 is refused at the hello. A 28 started on a 29's files reads every group's shortfall as not known, so the pass after reads uncounted |
| Archive maps, 27 to 28 | None a 27 cannot read: no frame moved, and until 28 is activated a 28 writes every run of its archive maps with its footer whole, the `SHOALRUN` bytes a 27 reads ([O214](../appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)) | A node's commits write paged runs: a `SHOALRN2` trailer is no run a 27 reads, so a 27 started on that map refuses it, and a node is never rolled back past 28 once it has flushed; a build below 28 is refused at the hello. A standalone node pages from its start, and is never rolled back past 28 once it has flushed a map |
| Archive maps, 26 to 27 | None a 26 cannot read: no frame moved, and until 27 is activated a 27 counts no chain's rows, so its archive maps hold no `Counted` intent and every index page keeps the plain slots and the format word a 26 never reads ([O203](../appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)) | A node's merges keep a sorted partition's live rows: a `Counted` intent ends a 26's read of its intent log, and a page of counted slots is one a 26 strides wrong, so a node is never rolled back past it; a build below 27 is refused at the hello. A standalone node counts from its start, and is never rolled back past 27 once it has merged a sorted partition |
| Archive maps, 18 to 19 | None an 18 cannot read: no frame moved, and until 19 is activated a 19 writes no fields record, so its archive maps hold no `Fields` intent and no index slot's fields bit ([F155](listing-fields-apart.md)) | A node's merges write fields records beside a bucket's rows: a `Fields` intent ends an 18's read of its intent log, and its index pages carry a bit an 18 cannot follow, so a node is never rolled back past it; a build below 19 is refused at the hello. A standalone node writes them from its start, and is never rolled back past 19 once it has merged a bucket's row |
| Checkpoint and control files | Unchanged at 5 | Unchanged at 5 |
| Storage marker | Format 3, unchanged | Format 3, unchanged |
| Client lane | 4, unchanged | 4, unchanged |

What is *not* covered: ~~a schema change.~~ a schema change other than an append. ~~A join with another `schema_id` stays refused, and a
schema change as a rolling operation is **explicitly unsupported**~~ Since
[F93](operations-and-the-real-cluster.md) an append of tables or buckets is rolling: a hello, a
join and a client are judged by the schema's lineage, and the cluster's committed schema moves by
`ExtendSchema` once every member's build holds the append. A join whose lineage is not
`compatible`, a table removed, renamed, reordered or retyped, stays refused, and such a change is
**explicitly unsupported** as a rolling operation - the supported path is a new
cluster and a restore or an import ([F49](backup-and-recovery.md)), the restore judging each
table by its own fingerprint ([Resolved #255](../appendix/resolved/restore-judged-by-table.md)). A marker format this build
does not read is the same: never migrated in place, served by the build that wrote it or brought
into a new directory. The refusals say so now rather than naming a milestone.

## Design choices

- **A real older version, not a mock.** The version moved to 5 with the manifest as the one
  changed body so that the v4 codec is exercised by every snapshot between a pinned and an
  unpinned node, in both directions, rather than by a test that pretends. A negotiation nothing
  ever encodes differently is a negotiation nothing tests.
- **The frame names the codec, not the connection.** Stamping the negotiated version at write
  time and decoding by the header lets one connection carry a frame at the floor beside one at
  the negotiated version, which is what a body encoded before the link came up needs; the
  alternative - re-encoding queued frames on every reconnect - would have put the codec in the
  link rather than at the one place the body is built.
- **The activation is a committed fact, judged by live builds.** A persisted activation is
  what C2 asked for, and every door reads it from committed state. The judgment behind it is
  by the reports and hellos and not the records, for the divergence the previous-binary run
  showed; the command carries the claim so that apply stays pure and every replica writes the
  same thing.
- **Doors before data.** A member below the activated version is refused before it can send
  anything, and stops itself before it serves anything, so a rolled-back node after an
  activation is a node that does not run rather than one that half runs.
- **The client lane opts out.** Folding `CLIENT_WIRE_VERSION` into the fingerprint costs one
  constant and keeps every existing client working; folding `PROTOCOL_VERSION` would have
  orphaned every client on a change that never touched it.
- **Required capabilities, not optional ones.** Every bit that exists is required, because
  every version in the range acts on all of them; making the set intersect and gate now is what
  lets a later build add an optional bit without a version bump.
- **The pin is a config knob and a fixture axis at once.** One field does what an operator
  needs during the window and what a test needs to make one binary stand in for two.

## Alternatives rejected

- **Accepting n−1 at the hello and speaking n.** The rule C2 wrote and the one rejected at M2
  for the same reason: a compatible handshake has to imply working payloads at the selected
  version.
- **Judging the activation by the committed records alone.** Pure and simple, and wrong once a
  replica's persisted state was written by a build without the field - the run from the real
  previous binary refused the activation on one follower and applied it on the leader. The
  records are healed by the activation instead of trusted for it.
- **Having every member re-observe itself when the leader changes**, to heal the records
  before an activation. The leader cannot see a follower's stale record, so it cannot know when
  the healing is done; the command-carried claim needs no healing to be right.
- **Keeping `Header::new` at `PROTOCOL_VERSION` and stamping the client lane.** Every client
  frame goes through a dozen encode paths; one constant the client lane writes at is one place.
- **A `#[serde(default)]` on the manifest's new fields as the codec.** Enough for the JSON
  pending marker, which it is used for, and nothing for postcard, which has no way to say a
  field is missing from the middle of an enum variant. The explicit v4 shape is the codec.
- **Writing version 2 snapshot files from the first 5 build.** A member that rolled back to 4
  before the activation would meet a file it cannot read on the next install; the file format
  follows the activation so that the rollback matrix has one boundary rather than two.

## Limitations

- **The suite's mixed cluster is one binary pinned two ways.** A pinned node speaks 4 and is
  refused past an activation exactly as an old build is, but it still *knows* every command and
  field a 5 does; what an old build drops on its own persisted state is exercised only by the
  previous-binary test, which runs when `SHOAL_PREVIOUS_TEST_BINARY` names one and prints a
  skip otherwise. It was run once against the fixture binary of the commit before this
  feature, and passed; it is not part of the count.
- **`min_member` can read the floor on a node that has not heard a member.** The records may
  be stale for the reason above until the activation heals them; the view folds in what this
  node heard on its own links and, on the leader, the reports, and the leader is what an
  operator asks. The activation itself never relies on the view.
- **A down member blocks the activation.** Not a defect: its version is unknown, and the
  refusal names it. Remove it or bring it back.
- **The control log is the boundary for a 4 too.** A build at 4 that reads a log carrying
  `Activate` fails to decode it, which is the intended stop, but it is a decode error rather
  than the `WireBelowActivated` a 5 build refuses with; a 4 build was never taught the
  refusal.
- **Schema changes and marker format migrations are unsupported**, stated rather than built.
  Since [F93](operations-and-the-real-cluster.md) a schema change that appends tables or buckets
  is built, as a rolling one; every other is still unsupported.
- **No capability is optional yet.** The gate exists (`Negotiated::has`) and nothing uses it.
- **The version 2 file header is written and read and identifies a file; nothing consumes it
  until [F49](backup-and-recovery.md).**

## Invariants to uphold

- **A frame's body is encoded at the version its header names, and that version is at or
  below the connection's negotiated one.** A body that differs between versions is built with
  `Frame::at` at the version it was encoded at; a body that does not is built with `Frame::new`
  and stamped. Building a versioned body with `Frame::new` is the bug this page exists to
  prevent.
- **The hello is written at `MIN_PEER_VERSION`.** A hello at the newest version is one a peer
  at the floor refuses before it can negotiate.
- **The client lane writes at `CLIENT_WIRE_VERSION` and the fingerprint folds it.** Moving one
  without the other orphans every client.
- **A declared table's queries and intents are its own bytes, versioned by `DECLARED_LAYOUT_VERSION`**, which a
  declared row's fingerprint folds after its spread: moving it moves every declared table's fingerprint and no
  other, so a change to those bytes refuses a client, a peer or a committed schema of the other layout by name
  ([Resolved #441](../appendix/resolved/key-named-beside-its-identity.md)). ~~An undeclared table's names are zero-sized, and its bytes are frozen.~~
- **Every intent a node logged before [Resolved #453](../appendix/resolved/key-named-for-every-table.md) keeps its
  bytes**, of every table, held by `queries_and_intents_archive_to_frozen_bytes`: a key's name rides only the
  appended *named intent*, which a cluster proposes only once wire 26 is activated and every copy applies by the form
  it was logged in, and a standalone node logs the plain intent it judged. A query's bytes move with
  `CLIENT_WIRE_VERSION`, which went to 6 with it.
- **A forward crosses only between nodes whose data lane grants `CAP_NAMED_BUNDLES_V1`**, since it carries a client's
  bundle whole and a bundle's bytes moved with the client wire (Resolved #453).
- **No grant naming `standard` commits before wire 31 is activated** (`STANDARD_GRANT_WIRE_VERSION`), as for `critical`
  below, the apply judging every row of `Privileges::GATED` ([Resolved #537](../appendix/resolved/standard-scans-granted.md)).
- **No grant naming `critical` commits before wire 30 is activated** (`LEVELS_WIRE_VERSION`), at the proposer, at
  every replica from committed state alone, and in a bootstrap's seeded grants (`Privileges::held_below`), since a build
  before it refuses a privilege's name it does not know and could not read the cluster's state. **A client names a scan page's or an object operation's level
  only down a connection whose ack set `READS_LATENCY_LEVELS`**, since a build before it ends the connection on any flag
  there ([F173](latency-levels-on-the-wire.md)). **A client's Critical connection asks for itself in a hello flag
  (`CRITICAL_CONNECTION`, bit 10)**, which a build before levels keeps and ignores, as it does every hello flag it
  does not know: such a node serves the connection as any other, its Critical bundles at their default, and echoes no
  bit ([F174](latency-levels-in-the-shard.md), held by `a_node_before_levels_runs_a_named_one_at_its_default`).
- **No scrub driver proposes a step of tag 9 before wire 29 is activated** (`SCRUB_SHORTFALL_WIRE_VERSION`, read at
  each step), since a build before it refuses a placement command it cannot decode while every other copy applies it.
  The cursor's serde never writes its shortfall: the sidecar's trailer and a snapshot's section 2 carry it, so every
  file a 29 writes is one a 28 reads ([F172](scrub-shortfall.md)).
- **No cluster node writes a paged run before wire 28 is activated** (`ArchiveMap::pages_footers`), since a build
  before it reads a `SHOALRN2` trailer as no run's and refuses the map; a rehome and a map no shard gated write whole
  runs, and every build since reads both
  ([O214](../appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)).
- **No cluster node counts a chain's rows before wire 27 is activated** (`ArchiveMap::counts_rows`), since a build
  before it reads a `Counted` intent as the end of its map's log and never reads a page's format word, so it would
  stride a counted page's slots wrong. A writer that only copies a chain carries the count it had, which only an open
  gate ever wrote ([O203](../appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)).
- **`MIN_PEER_VERSION <= CLIENT_WIRE_VERSION <= PROTOCOL_VERSION`**, asserted at compile time.
- **`apply_activate` reads the command's `members` and the members' phases, never the records'
  wire fields.** The records are not the same on every replica; the command is.
- **The activated version never lowers**, and every door reads it from committed state: the
  map on a shard, the applied state on the control thread, the recovered state at a node's
  own start.
- **A file format past version 1 is written only when `activated_wire >=
  SNAPSHOT_V2_FROM_WIRE`**, version 3 past `SNAPSHOT_V3_FROM_WIRE` and version 4 past `SNAPSHOT_V4_FROM_WIRE`
  ([O166](../appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record)). The activation is the rollback boundary for disk because of this and nothing else, so **a restore file
  is never written past the format its cluster has activated**: a backup carrying a partition in pieces is refused
  by name by a cluster below wire 24, since every member installs the file the restore writes.
- **A bounded intent is proposed only when `activated_wire >= ROW_BOUND_WIRE_VERSION`**, and judged at apply and at
  every fold against the bound it carries, never a node's own setting
  ([Resolved #378](../appendix/resolved/update-row-bound.md)).
- **Every capability this build defines is in `REQUIRED_CAPABILITIES`** until one is made
  optional on purpose, with a gate at the place it is acted on. ~~`CAP_PRE_VOTE_V1` is the one
  made optional so far~~ Two are optional: `CAP_PRE_VOTE_V1`, gated in `GroupPeer::pre_vote` and `ControlPeer::pre_vote`
  ([Resolved #144](../appendix/resolved/post-heal-elections.md)), and `CAP_CANCEL_V1`, gated in
  `Shard::forward_cancel` on the sender and `peer_rx_relay` on the receiver
  ([F75](client-cancel.md)).
- **A member's reported `wire_max` is its running build's, from `Local`, never copied from a
  record.**

## Performance

Nothing on the hot path changed in cost: the negotiation is one comparison at the hello, the
stamp is one byte written where the header already was, and the version check on read is the
same range check `validate` always made with a different ceiling. The snapshot begin encodes
its manifest afresh per attempt, which is a few hundred bytes per transfer. No capture was
taken and none is claimed; a change that touched the transport's bytes per frame would be
`--group cluster`'s to show.

## Tests

| Test | Where | What breaks if this is reverted |
| --- | --- | --- |
| `mixed_versions_exchange_real_cluster_operations` | `shoal/tests/cluster_fixture.rs` | A pinned member is not spoken to at the floor, a forward or a quorum write across the versions fails, a barrier read misses a write, a snapshot over a version 4 link does not install, an election among the members after the newest one dies does not commit, or the activation is not refused naming the pinned members |
| `rolling_upgrade_survives_operations_and_failure` | `shoal/tests/cluster_fixture.rs` | A node restarted at the newest under writers is not spoken to, a member killed inside the mixed window does not come back at the old version, the activation does not commit once every member reports the newest or is not seen by every node, a restart pinned below it starts, or the writers' history is not sequential |
| `rolling_upgrade_from_previous_binary` | `shoal/tests/cluster_fixture.rs` | With `SHOAL_PREVIOUS_TEST_BINARY` set: a previous build's node refuses the new build's hello, a snapshot or a write across the two builds fails, or the activation is refused on a replica restored on the previous build. Unset, it says so and passes |
| `a_version_range_negotiates_to_the_highest_shared` | `shoal-proto/src/shared/protocol/peer/tests.rs` | Two ranges negotiate to something other than the highest both hold, disjoint ranges negotiate, the capability words do not intersect, or a pin does not bound the advertised range |
| `a_header_below_the_floor_is_refused_and_one_in_range_is_kept` | `shoal-proto/src/shared/protocol/tests.rs` | A header in the range is refused or not kept as read, one below the floor is accepted, or one above a negotiated ceiling is accepted |
| `a_v4_manifest_round_trips_with_defaults` | `shoal-core/src/server/replication/snapshot.rs` | The v4 shape does not round trip or lift with defaults, a v5 begin encoded at 4 is the wrong shape, a pending marker from before this does not load, or a version 2 file header does not carry its cluster |
| `peer_rejects_wrong_cluster_identity_and_malformed_payload` | `shoal-core/src/server/peer/tests.rs` | Disjoint ranges are accepted, a missing required capability is accepted, a peer at the floor is refused before an activation or accepted after one |
| `activation_needs_every_member_at_the_wire` | `shoal-core/src/server/control/types.rs` | An activation applies with a member reported below it or not reported, lowers, re-judges a removed member, does not heal a record, or a member below the activated version is observed or admitted |
| `the_transport_block_refuses_a_pin_outside_the_range` | `shoal-core/src/server/conf/cluster.rs` | A pin outside the build's range validates |
| `an_unknown_format_is_refused` | `shoal-core/src/server/meta.rs` | A marker in another format is refused without saying it is never migrated in place and where the way out is |
| `every_wire_version_gates_one_thing` | `shoal-proto/src/shared/protocol/tests.rs` | Two gates share a wire version, as ScanSupport's and ShoalCtlImprovements' did past 27 before they met, or a gate is past `PROTOCOL_VERSION` |

## Related

[C2](../distributed/transport.md#compatibility-and-the-wire-version),
[C13 Q10](../distributed/protocol.md#q10-at-m10a), [M10](../distributed/milestones.md#m10-operations-and-the-real-cluster),
[F38](inter-node-transport.md), [F39](membership.md), [F43](node-recovery.md),
[F49](backup-and-recovery.md), [F50](cluster-operations.md),
[runbook 7](../operations/runbooks.md#7-rolling-upgrade).
