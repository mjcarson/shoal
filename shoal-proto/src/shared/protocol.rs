//! The wire framing shared between the client and the server in Shoal
//!
//! Every frame in either direction starts with the same 8 byte header:
//!
//! ```text
//!  ┌─────────┬─────────┬──────────┬────────────────────┐
//!  │ version │  type   │  flags   │   length (u32 LE)  │
//!  │  (1 B)  │  (1 B)  │  (2 B)   │       (4 B)        │
//!  └─────────┴─────────┴──────────┴────────────────────┘
//!  request  : [header][trace context 26 B]?[read options 16 B + tokens]?[rkyv Queries]
//!  response : [header][query id 16 B][session token 48 B]?[rkyv ResponseKinds]
//! ```
//!
//! A request frame's trace context is present only when [`Flags::TRACE_CONTEXT`] is set, which is
//! what makes the request preamble the one variable length preamble here
//! ([F35](../../../docs/src/features/wire-trace-context.md)). A read options section follows it
//! under [`Flags::READ_OPTIONS`], and a response frame carries a session token under
//! [`Flags::SESSION_TOKEN`] - both only between peers that negotiated them, since a section a
//! peer cannot size is not a section it can skip
//! ([F41](../../../docs/src/features/read-consistency.md)).
//!
//! # Invariants
//!
//! **The eight header bytes are fixed for all protocol versions.** The version byte is at offset
//! 0 and the length is a little endian `u32` at offsets 4..8, and neither ever moves. That is what
//! lets a peer read a frame of a version it does not speak, say which version it saw, and drain
//! exactly the right number of body bytes before replying. Without it the version byte is
//! decorative, because a peer that cannot parse the rest of the header cannot resynchronize.
//!
//! **`length` counts every byte after the header**, including a response frame's 16 byte query id
//! and a request frame's trace context. It is not the payload length. That is what lets a peer
//! skip a frame whose type it does not know, which is the only reason a type byte is worth
//! carrying.
//!
//! **Anything ahead of a payload is read separately from it.** A request frame's trace context and
//! a response frame's query id are read into their own buffers rather than into the front of the
//! payload's, because the payload is an rkyv archive accessed in place: a reader whose archive
//! starts 26 bytes into its allocation has every pointer in it misaligned. That is why
//! [`decode_request`] hands back a header and stops, and the trace context is a second read.
//!
//! **This module knows nothing about any async runtime.** The server reads with glommio and the
//! client reads with tokio, and the two share every decision here and none of the I/O, because
//! there is no I/O left to share — each call site is a `read_exact` of a fixed size array, one
//! pure call into this module, and a `read_exact` of the body. Its whole dependency list is
//! `core` and `uuid`, so it can move into a client only crate later without changing.

use uuid::Uuid;

pub mod admin;
pub mod auth;
pub mod cancel;
pub mod error;
pub mod fingerprint;
pub mod handshake;
pub mod object;
pub mod partitions;
pub mod peer;
pub mod read;
pub mod running;
pub mod scan;
pub mod stats;
pub mod stream;
pub mod trace;

#[cfg(test)]
mod tests;

use super::levels::LatencyLevel;
use handshake::RefusalReason;
use trace::{TraceContext, TRACE_CONTEXT_LEN};

/// The version of the wire protocol this build speaks
///
/// Went to 2 when a get's answer started carrying the index of the partitions its rows came
/// from ([F27](../../../docs/src/features/grouped-responses.md)). That is a change to the
/// payload of one response variant rather than to any header field, so nothing about framing
/// moved — but a peer built before it reads `ArchivedGetRows` as `ArchivedVec`, which is a
/// pointer into the wrong place rather than an error, so the two must never speak. The version
/// byte is refused in [`RawHeader::validate`] before a frame is read, and this constant was then
/// also mixed into every schema fingerprint, so a mismatch was a refused connection naming both
/// sides twice over. Since 5 ([F48](../../../docs/src/features/rolling-compatibility.md)) a
/// fingerprint folds in [`CLIENT_WIRE_VERSION`] in its place, so a version the peer lanes move
/// to without the client lane orphans no client.
///
/// Went to 3 when a request frame started being able to carry a W3C trace context between its
/// header and its payload ([F35](../../../docs/src/features/wire-trace-context.md)). Unlike the
/// 1 → 2 bump this *is* a framing change: a peer built before it reads the 26 context bytes as
/// the first 26 bytes of an rkyv archive. The flag bit is what makes every change **after** this
/// one cheaper - a peer that does not know a bit still round trips it - but the bit itself had to
/// be introduced to a peer that would understand a frame carrying it.
///
/// Went to 4 when a tablet group's log gained the scrub entry and the replication lane the
/// digest request ([F44](../../../docs/src/features/repair.md)). Neither is a framing change -
/// a scrub is a command whose tablet is the one no tablet can be, and a digest is a new
/// request kind - but a peer built before it would apply the entry as a write with no payload
/// and refuse the request as unknown, and the hello's exact match is what keeps such a peer
/// out of a group rather than in it, half understanding what it is sent.
///
/// Went to 5 when the peer lanes started negotiating a version rather than matching one
/// ([F48](../../../docs/src/features/rolling-compatibility.md)). Two peers speak the highest
/// version both read, never below [`MIN_PEER_VERSION`], and every frame after the hello says
/// which version its body is encoded at; a snapshot's manifest is the one body whose encoding
/// differs between 4 and 5. The client lane took no part in the change, which is why
/// [`CLIENT_WIRE_VERSION`] stayed at 4: a client built at 4 is served by a build at 5, and one
/// built at 5 is served by a build at 4, because neither writes a frame the other cannot read.
///
/// Went to 6 when a finished restore's failed groups could be driven again
/// ([Resolved #155](../../../docs/src/appendix/resolved/restore-retry.md)). No frame's framing
/// or body encoding moved - a body at 6 is encoded as at 5 - but the control log gained a
/// command and a group's restore record two fields, which a replica built before them would
/// apply differently or refuse to decode, so the command is refused until 6 is activated.
///
/// Went to 7 when a tablet group's log gained the conditional write
/// ([F68](../../../docs/src/features/conditional-writes.md)). No frame's framing or body encoding
/// moved - a body at 7 is encoded as at 6 - but a replica built before it does not know the
/// conditional intent and would refuse a command its peers applied, so a conditional write is
/// refused at the coordinator until [`CONDITIONAL_WIRE_VERSION`] is activated. The client lane
/// took no part: the query is a new variant appended to a table's query enum, which a server
/// from before it refuses as a query it cannot validate, never as one it misreads.
///
/// Went to 8 when the control log gained the pool map's commands - a node's devices observed and
/// reported, a pool's fitted weights and exceptions
/// ([F85](../../../docs/src/features/devices-and-pools.md)). No frame's framing or body encoding
/// moved - a body at 8 is encoded as at 7 - but a follower built before them could not decode the
/// entries, so nothing proposes one until [`POOL_MAP_WIRE_VERSION`] is activated.
///
/// Went to 9 when the peers gained the object lane and the control log a pool's pin
/// ([F86](../../../docs/src/features/replicated-pools.md)). No frame's framing or body encoding
/// moved on any lane that was there - a body at 9 is encoded as at 8 - but a follower built before
/// it could not decode a pin, and a peer built before it does not serve the lane a stripe's bytes
/// travel on, so no pool is pinned and no stripe written until [`OBJECT_WIRE_VERSION`] is
/// activated.
///
/// Went to 10 when a placement group could move and a stale chunk be rebuilt
/// ([F88](../../../docs/src/features/recovery-and-moves.md)). No frame's framing or body encoding
/// moved on a lane that was there - a body at 10 is encoded as at 9 - but the control log gained a
/// pool's target, a device's retirement and a move's admission and end, a tablet group's log a
/// placement command, the replication lane a placement read, the object lane a listing and a
/// background flag, and a snapshot file its tagged trailer, none of which a build before it reads,
/// so nothing proposes, sends or writes one until [`RECOVERY_WIRE_VERSION`] is activated.
///
/// Went to 11 when a pool's placement groups were scrubbed
/// ([F89](../../../docs/src/features/scrub-and-repair.md)): the object lane gained a verification,
/// its two verdicts, a scrub's flag and a listing's quarantined chunks, a tablet group's log a
/// scrub's cursor, the control log an operator's request for a scrub, and the admin wire its
/// `scrub`. A listing's entries and a placement state's bytes changed with no older reader kept,
/// since nothing older is: a cluster on 10 is bootstrapped again, and nothing scrubs until
/// [`SCRUB_WIRE_VERSION`] is activated.
///
/// Went to 12 when a pool could be erasure coded
/// ([F90](../../../docs/src/features/erasure-coded-pools.md)): the object lane gained a parity
/// holder's stage of a change and a verification that answers its units' summary, and a chunk's
/// pieces and listings the length of the stripe it is part of, in bytes that were reserved. No
/// older reader is kept: a cluster on 11 is upgraded where it can be and bootstrapped again where
/// it cannot, and no erasure coded pool takes a write until [`ERASURE_WIRE_VERSION`] is
/// activated.
///
/// Went to 13 when a rotational device could journal on another device of its node
/// ([F91](../../../docs/src/features/rotational-devices.md)): the control log's device facts gained
/// the journal a device stages in, which makes devices that share one a single `device` failure
/// domain, and whether the kernel calls the device rotational. No frame's framing or body encoding
/// moved, but a follower built before it ignores the journal and would place a `device` pool's
/// chunks otherwise, so no node proposes a journal until [`ROTATIONAL_WIRE_VERSION`] is activated.
///
/// Went to 14 when bytes nothing refers to could be reclaimed and a device drained, removed and
/// reweighted ([F92](../../../docs/src/features/reclamation-and-device-lifecycle.md)): the object
/// lane gained a seal, an unseal, a reclamation under a seal and a discard through a sequence, a
/// chunk's pieces, headers and listings the key its owner is recorded under, a placement group's
/// state the slices it left, and the pool map a device's drain, retirement, tombstone and weight.
/// No older reader is kept: a cluster on 13 is bootstrapped again, and nothing is reclaimed or
/// drained until [`RECLAIM_WIRE_VERSION`] is activated.
///
/// Went to 15 when a schema that only appends tables or buckets could be rolled onto a running
/// cluster ([F93](../../../docs/src/features/operations-and-the-real-cluster.md)): a peer's hello
/// and its answer carry the lineage of the sender's schema, a join the joiner's, a member's record
/// its build's, a snapshot's header and manifest and a scrub's digest the table's own fingerprint in
/// place of the schema's id, the control log the cluster's committed schema and `ExtendSchema`, a
/// backup a bucket's objects in an archive of their own, a stripe row whether an operator declared
/// it lost, and a snapshot's install a refusal its sender waits out. The client lane moved too, to
/// [`CLIENT_WIRE_VERSION`] 5: every query is archived behind a box. No older reader is kept: a
/// cluster on 14 is bootstrapped again, and no schema is extended until [`SCHEMA_WIRE_VERSION`] is
/// activated.
///
/// Went to 16 when a holder sized a stripe chunk's file to the class of units it holds rather than
/// to its pool's whole chunk ([F96](../../../docs/src/features/chunk-file-classes.md)). No frame's
/// framing or body encoding moved, so the older reader is kept and a cluster upgrades in place: a
/// coordinator built before it stages units past a class-sized file, which a holder refuses, so no
/// holder sizes a file by its class until [`CLASS_WIRE_VERSION`] is activated.
///
/// Went to 17 when a restore's group came to be driven by one drive at a time (item 336): a
/// drive's progress carries the term of the lead it drives under, and the control log refuses a
/// drive an older lead's, never moves a group's phase back, and answers a drive that started behind
/// with the record it goes on from. No frame moved, so the older reader is kept and a cluster
/// upgrades in place: a replica built before it takes any member's progress, so no record is fenced
/// until [`RESTORE_FENCE_WIRE_VERSION`] is activated.
///
/// Went to 18 when a cluster came to answer a client's scan
/// ([F151](../../../docs/src/features/scan-wire-version.md)): its nodes grant `CLIENT_CAP_SCANS` and
/// its control log commits the `scan` privilege, a name a build before scans cannot read. No frame
/// moved, so the older reader is kept and a cluster upgrades in place: no node grants a connection
/// scans, and no grant or bootstrap commits `scan`, until [`SCAN_WIRE_VERSION`] is activated.
///
/// Went to 19 when a merge came to write a fields record beside a bucket's `ObjectMeta` partition
/// ([F155](../../../docs/src/features/listing-fields-apart.md)): the partition with its inline bytes
/// left out, in an archive map intent and an index slot's bit a build before it cannot read. No frame
/// moved, so the older reader is kept and a cluster upgrades in place; what changes is each node's
/// own archive, so no node of a cluster writes a fields record until [`FIELDS_WIRE_VERSION`] is
/// activated, and a node rolled back before then meets none.
///
/// Went to 20 when a scan's page came to be answered as an aggregate's partial
/// ([F156](../../../docs/src/features/shard-aggregates.md)): a body, a section of terms and a section of
/// values a build before it ends a connection for. No peer frame moved, so the older reader is kept and a
/// cluster upgrades in place: no node of a cluster grants a connection aggregates until
/// [`AGGREGATE_WIRE_VERSION`] is activated, so no member that would end the connection is ever sent one.
///
/// Went to 21 when a scan's page came to list a bucket's objects
/// ([F158](../../../docs/src/features/bucket-listing-on-the-shard.md)): a page of kind 2 naming the bucket,
/// answered in chunks of entries. No frame moved and a build before it refuses such a page by name and keeps
/// its connection, so the older reader is kept and a cluster upgrades in place; no node of a cluster answers
/// a listing until [`LISTING_WIRE_VERSION`] is activated, so no listing meets a member that refuses it.
///
/// Went to 22 when a scan's page came to read a declared order's range of one tablet
/// ([F166](../../../docs/src/features/ordered-pages.md)): a page of kind 3, which a build before it ends a
/// connection for, answered in chunks of kind 5. No peer frame moved, so the older reader is kept and a
/// cluster upgrades in place: no node of a cluster grants a connection `CLIENT_CAP_ORDERED_SCANS` until
/// [`ORDERED_WIRE_VERSION`] is activated, so no client sends such a page to a member that would end it.
///
/// Went to 23 when an index page came to pack a large partition's pieces in runs, so a merge cuts it into
/// up to 945 records within its bound where 128 was the most a slot named
/// ([O164](../../../docs/src/appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones)).
/// No frame moved: no node of a cluster packs a partition's pieces until [`PACKED_PIECES_WIRE_VERSION`] is
/// activated, so a member rolled back to a build before it never reads a packed slot.
///
/// Went to 24 when a snapshot file came to carry a partition in pieces as its records, several of one key in sort
/// order, where it held one a partition
/// ([O166](../../../docs/src/appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record)).
/// No frame moved: no node of a cluster cuts a snapshot in that format, version 4, until
/// [`SNAPSHOT_PIECES_WIRE_VERSION`] is activated, since a build before it would install each piece over the one before.
///
/// Went to 25 when a tablet group's update came to carry the largest row its proposer holds, so every copy refuses an
/// update that would grow its row past it alike
/// ([item 378](../../../docs/src/appendix/resolved/update-row-bound.md)). No frame moved: no node of a cluster
/// proposes a bounded update until [`ROW_BOUND_WIRE_VERSION`] is activated, since a build before it cannot read one.
///
/// Went to 26 when every table's write came to name its key beside its identity in a tablet group's log, so every
/// copy refuses alike a write of a key whose identity another key's partition has
/// ([item 453](../../../docs/src/appendix/resolved/key-named-for-every-table.md)). No peer frame moved: no node of
/// a cluster proposes a named intent until [`KEY_NAMED_WIRE_VERSION`] is activated, since a build before it cannot
/// read one, and every intent a build before it logged keeps its bytes. A bundle a client wrote crosses a forward
/// only between nodes that grant [`peer::CAP_NAMED_BUNDLES_V1`], since its queries' bytes moved with
/// [`CLIENT_WIRE_VERSION`].
///
/// Went to 27 when a sorted partition's chain came to keep the live rows of its records in its archive map's slot, so
/// a count takes it from the map and reads none of them
/// ([O203](../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)).
/// No frame moved: what moved is each node's own archive maps, their intent logs and their pages, which a build
/// before it cannot read, so no node of a cluster counts a chain's rows until [`ROW_COUNTS_WIRE_VERSION`] is
/// activated.
///
/// Went to 28 when an archive map's run came to keep its directory and filter as sections of their own, written and
/// read a 64 KiB block a step, behind a small footer and a trailer of a magic of their own
/// ([O214](../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)).
/// No frame moved: what moved is each node's own archive maps' runs, which a build before it refuses at its next
/// start, so no node of a cluster writes a paged run until [`PAGED_FOOTER_WIRE_VERSION`] is activated.
///
/// Went to 29 when a scrub's step came to say how many holders its placement group was judged without, so every
/// copy counts what a pass passed over ([F172](../../../docs/src/features/scrub-shortfall.md)). No frame moved: what
/// moved is a placement command's bytes in a tablet group's log, a step of a tag of its own, which a build before it
/// reads as no command and refuses while every other copy applies it, so no driver proposes one until
/// [`SCRUB_SHORTFALL_WIRE_VERSION`] is activated.
///
/// Went to 30 when a principal could be granted `critical`, the privilege a request naming the Critical latency level
/// needs ([F173](../../../docs/src/features/latency-levels-on-the-wire.md)). No frame moved: a request's level rides
/// two header flag bits a build before it never reads on a bundle, and a scan page or an object operation names one
/// only to a node whose hello ack said it reads them. What moved is a committed grant's names, which a build before it
/// refuses to read, so no grant commits `critical` until [`LEVELS_WIRE_VERSION`] is activated.
///
/// Went to 31 when a principal could be granted `standard`, the privilege naming Standard on a whole scan, a listing
/// or an aggregate needs, since each one's default is Bulk
/// ([Resolved #537](../../../docs/src/appendix/resolved/standard-scans-granted.md)). No frame moved: what moved is a
/// committed grant's names again, so no grant commits `standard` until [`STANDARD_GRANT_WIRE_VERSION`] is activated.
///
/// Went to 32 when a write's condition came to name any field of its row
/// ([F190](../../../docs/src/features/conditions-on-any-field.md)). No frame moved, and a write held by its table's
/// filter keeps its bytes: no node of a cluster proposes the new kind of condition until [`HELD_WIRE_VERSION`] is
/// activated, since a build before it cannot read one.
///
/// Went to 33 when a scan's aggregate came to be grouped by a field, and to count a field's rows and its distinct
/// values ([F191](../../../docs/src/features/grouped-aggregates.md)). No peer frame moved: a client asks such a
/// page of a node directly, and no node of a cluster answers one until [`GROUP_WIRE_VERSION`] is activated, since a
/// build before it refuses the page by name.
///
/// Went to 34 when a node came to say what it is running for its clients, and to stop one of them
/// ([F192](../../../docs/src/features/running-operations.md)). No peer frame moved: a client asks each member
/// itself, and asks none until [`RUNNING_WIRE_VERSION`] is activated, since a build before it ends the connection
/// of an admin request it cannot read.
///
/// Went to 35 when a node came to name a table's largest partitions and those taking the most queries
/// ([F193](../../../docs/src/features/hot-partitions.md)). No peer frame moved: a client asks each member itself,
/// and asks none until [`PARTITIONS_WIRE_VERSION`] is activated, for the reason it waits for 34.
///
/// Went to 36 when a scan's aggregate came to be grouped by several fields together
/// ([F194](../../../docs/src/features/group-by-several-fields.md)). No peer frame moved, and an ask by one field
/// keeps its bytes: no node of a cluster answers one by several until [`GROUP_FIELDS_WIRE_VERSION`] is activated,
/// since a build before it refuses the page by name.
///
/// Went to 37 when a partition's totals came to be asked of the shard that holds it
/// ([F195](../../../docs/src/features/partition-totals.md)). The query and its answer are appended to enums a
/// build before it cannot read, so no client sends one, and no node forwards one, until
/// [`TOTALS_WIRE_VERSION`] is activated.
///
/// Went to 38 when a scan came to ask whether a field has a value
/// ([F196](../../../docs/src/features/null-tests.md)). No peer frame moved, and a scan that asks nothing of the kind
/// keeps its bytes: no node of a cluster answers one that does until [`NULL_TESTS_WIRE_VERSION`] is activated, since a
/// build before it refuses the page by name.
///
/// Went to 39 when a write came to be held to a `NaN`
/// ([F185](../../../docs/src/features/conditions-on-a-nan.md)). No frame moved, and a write held to no `NaN` keeps its
/// bytes and its wire: no node of a cluster proposes the new kind of condition until [`NAN_HELD_WIRE_VERSION`] is
/// activated, since a build before it cannot read one.
pub const PROTOCOL_VERSION: u8 = 39;

/// The wire version a cluster has to have activated before it accepts a conditional write
///
/// Every replica judges a conditional write at apply, so every replica has to know one
/// ([F68](../../../docs/src/features/conditional-writes.md)).
pub const CONDITIONAL_WIRE_VERSION: u8 = 7;

/// The wire version a cluster commits its pool map at: below it no node proposes a device and no
/// leader a fitted weight or an exception ([F85](../../../docs/src/features/devices-and-pools.md))
pub const POOL_MAP_WIRE_VERSION: u8 = 8;

/// The wire version a cluster pins a pool and writes a stripe at: below it no pool is pinned, no
/// object lane is dialled and every object stays in its row
/// ([F86](../../../docs/src/features/replicated-pools.md))
pub const OBJECT_WIRE_VERSION: u8 = 9;

/// The wire version a cluster moves a placement group and rebuilds a stale chunk at: below it no
/// pool has a target, no device is retired, no move admitted and no rebuild sent
/// ([F88](../../../docs/src/features/recovery-and-moves.md))
pub const RECOVERY_WIRE_VERSION: u8 = 10;

/// The wire version a cluster scrubs its pools at: below it no scrub is scheduled or asked for, no
/// verification is sent and no cursor committed ([F89](../../../docs/src/features/scrub-and-repair.md))
pub const SCRUB_WIRE_VERSION: u8 = 11;

/// The wire version a cluster writes an erasure coded pool at: below it such a pool is not ready,
/// and says why, and no parity stage or summarised verification is sent
/// ([F90](../../../docs/src/features/erasure-coded-pools.md))
pub const ERASURE_WIRE_VERSION: u8 = 12;

/// The wire version a cluster commits a device's journal at: below it a node observes its devices
/// with no journal, so every one is a `device` failure domain of its own, as a build before it
/// places them ([F91](../../../docs/src/features/rotational-devices.md))
pub const ROTATIONAL_WIRE_VERSION: u8 = 13;

/// The wire version a cluster reclaims and runs a device's life at: below it no holder is sealed,
/// nothing is reclaimed or released, no device is drained, removed or reweighted, and no placement
/// group names the slices it left ([F92](../../../docs/src/features/reclamation-and-device-lifecycle.md))
pub const RECLAIM_WIRE_VERSION: u8 = 14;

/// The wire version a cluster extends its committed schema at: below it no `ExtendSchema` is
/// proposed, so the tables and buckets the cluster serves are the ones it was initialized with
/// ([F93](../../../docs/src/features/operations-and-the-real-cluster.md))
pub const SCHEMA_WIRE_VERSION: u8 = 15;

/// The wire version a cluster's holders size a stripe chunk's file to the class of units it holds
/// at: below it every file is its pool's whole chunk, so a coordinator built before it, which stages
/// units past a chunk's class, never meets a file too short for them
/// ([F96](../../../docs/src/features/chunk-file-classes.md))
pub const CLASS_WIRE_VERSION: u8 = 16;

/// The wire version a cluster fences a restore's drives at: below it a group's record takes any
/// member's progress, so a drive that started behind it, or one whose lead was taken over, can move
/// it back and fail the group for good (item 336)
pub const RESTORE_FENCE_WIRE_VERSION: u8 = 17;

/// The wire version a cluster answers a client's scan at: below it no node grants a connection
/// `CLIENT_CAP_SCANS`, every page is refused by name, and no grant commits the `scan` privilege, which
/// a member built before scans cannot read ([F151](../../../docs/src/features/scan-wire-version.md))
pub const SCAN_WIRE_VERSION: u8 = 18;

/// The wire version a cluster's nodes write a bucket's fields records at: below it a merge writes a
/// partition's whole record alone, as a build before fields records reads it, since a `Fields` map
/// intent ends such a build's log and an index slot's fields bit is an index it cannot follow
/// ([F155](../../../docs/src/features/listing-fields-apart.md)). A standalone node, which no build
/// shares an archive with, writes them from its start.
pub const FIELDS_WIRE_VERSION: u8 = 19;

/// The wire version a cluster answers a scan's page as an aggregate's partial at: below it no node grants a
/// connection `CLIENT_CAP_SCAN_AGGREGATES`, so no client sends such a page to a member built before it, which
/// would end the connection ([F156](../../../docs/src/features/shard-aggregates.md)). A standalone node
/// grants it from its start.
pub const AGGREGATE_WIRE_VERSION: u8 = 20;

/// The wire version a cluster lists a bucket's objects at: below it every node refuses a listing's page by
/// name, so no listing reads some members and is refused by others in a rolling upgrade
/// ([F158](../../../docs/src/features/bucket-listing-on-the-shard.md)). A standalone node lists from its start.
pub const LISTING_WIRE_VERSION: u8 = 21;

/// The wire version a cluster answers an ordered page at: below it no node grants a connection
/// `CLIENT_CAP_ORDERED_SCANS`, so no client sends a page of kind 3 to a member built before it, which ends
/// the connection that names one ([F166](../../../docs/src/features/ordered-pages.md)). A standalone node
/// answers them from its start.
pub const ORDERED_WIRE_VERSION: u8 = 22;

/// The wire version a cluster's nodes pack a large partition's pieces in its index page at: below it a merge
/// cuts a partition into at most 128 records, as many as a slot names a cell each, since a build before it
/// reads a packed slot's runs as an index past its page and panics
/// ([O164](../../../docs/src/appendix/optimizations.md#o164-a-partition-past-128-bounded-records-is-cut-into-128-larger-ones)).
/// A standalone node, which no build shares an archive with, packs them from its start.
pub const PACKED_PIECES_WIRE_VERSION: u8 = 23;

/// The wire version a cluster's nodes cut a snapshot carrying a partition in pieces at: below it a cut folds such a
/// partition into one record, as a build before it reads a snapshot, since that build would install each later record
/// of a key over the one before it and keep the last piece alone
/// ([O166](../../../docs/src/appendix/optimizations.md#o166-a-snapshot-cut-and-an-export-fold-a-partition-in-pieces-into-one-record)).
/// A backup is cut by the same rule, and a standalone node's export carries pieces from its start.
pub const SNAPSHOT_PIECES_WIRE_VERSION: u8 = 24;

/// The wire version a cluster's nodes bound an update at: below it a tablet group's update carries no bound and is
/// applied whatever row it leaves, since a build before it reads no bounded intent; past it each update carries its
/// proposer's row bound, and every copy refuses alike an update that would grow its row past it
/// ([item 378](../../../docs/src/appendix/resolved/update-row-bound.md)). A standalone node bounds every update from
/// its start.
pub const ROW_BOUND_WIRE_VERSION: u8 = 25;

/// The wire version a cluster's nodes name a write's key in its tablet group's log at: below it a write of a table
/// that declares no order is proposed as the plain intent a build before it reads, its key named in none and
/// applied unjudged; past it each is proposed as a named intent, carrying its update's row bound too, and every copy
/// refuses alike a write of a key whose identity another key's live partition has
/// ([item 453](../../../docs/src/appendix/resolved/key-named-for-every-table.md)). A read is held to its key's name
/// on every build, and a standalone node judges every write before it logs it.
pub const KEY_NAMED_WIRE_VERSION: u8 = 26;

/// The wire version a cluster's nodes keep a sorted partition's live rows in its archive map at: below it every chain
/// a merge, a pass or an install writes is logged and paged as a build before it reads them, since that build ends its
/// map's intent log at a counted chain's intent and strides a page of counted slots wrong; past it each sorted chain
/// is logged with its rows and paged in a slot that names them, which a count takes in place of its records
/// ([O203](../../../docs/src/appendix/optimizations.md#o203-a-sorted-partitions-live-rows-kept-in-its-index-slot)).
/// A standalone node counts every chain it writes from its start.
pub const ROW_COUNTS_WIRE_VERSION: u8 = 27;

/// The wire version a cluster's nodes write their archive maps' runs paged at: below it every run is written with
/// its footer whole, the directory, the filter and the archives in one rkyv archive serialized and read back in one
/// poll, since a build before it reads a paged run's trailer as no run's and refuses the map at its next start; past
/// it each run's directory and filter are sections of their own, written and read a 64 KiB block a step
/// ([O214](../../../docs/src/appendix/optimizations.md#o214-a-map-commit-writes-and-opens-a-large-runs-footer-in-one-poll)).
/// A standalone node pages every run it writes from its start.
pub const PAGED_FOOTER_WIRE_VERSION: u8 = 28;

/// The wire version a cluster's scrub drivers say what each placement group was judged without at: below it a step
/// is the tag 6 a build before it reads, and its pass's count of groups judged short is unknown; past it each step
/// is tag 9, carrying the holders its group was passed over or unlisted by, so every copy counts the groups a pass
/// judged short and a pool's figures say a scrub was served short of a holder
/// ([F172](../../../docs/src/features/scrub-shortfall.md)). A build before it reads tag 9 as no command and refuses
/// it while every other copy applies it, so a driver reads the activated version at every step.
pub const SCRUB_SHORTFALL_WIRE_VERSION: u8 = 29;

/// The wire version a cluster commits a grant of `critical` at: below it no grant names it, the proposer and every
/// replica refusing it by name and a bootstrap holding it out of its seed, since a member built before levels cannot
/// read the name; past it a principal may be granted the Critical latency level on a table or a bucket
/// ([F173](../../../docs/src/features/latency-levels-on-the-wire.md)). A request's level needs no version: a build
/// before it runs a request naming one at its kind's default. A standalone node grants `critical` from its file at
/// its start.
pub const LEVELS_WIRE_VERSION: u8 = 30;

/// The wire version a cluster commits a grant of `standard` at: below it no grant names it, the proposer and every
/// replica refusing it by name and a bootstrap holding it out of its seed, since a member built before it cannot read
/// the name; past it a principal may be granted Standard on a whole scan, a listing or an aggregate of a table or a
/// bucket, whose kind's default is Bulk ([Resolved #537](../../../docs/src/appendix/resolved/standard-scans-granted.md),
/// Q67). A page naming Standard needs no version: every build since levels judges it against the grants, and a
/// principal holding `critical` is admitted at Standard before it too. A standalone node grants `standard` from its
/// file at its start.
pub const STANDARD_GRANT_WIRE_VERSION: u8 = 31;
/// The wire version a cluster takes a write held to any field of its row at: below it such a write is refused by name
/// before it is proposed, since every replica judges a condition at apply and a build before it reads no such
/// condition ([F190](../../../docs/src/features/conditions-on-any-field.md)). A write held by its table's filter
/// alone needs [`CONDITIONAL_WIRE_VERSION`]. A standalone node takes either from its start.
pub const HELD_WIRE_VERSION: u8 = 32;

/// The wire version a cluster answers an aggregate by group at: below it a grouped page is refused by name, so no
/// scan by group is answered by some of its nodes and refused by others
/// ([F191](../../../docs/src/features/grouped-aggregates.md)). A standalone node answers one from its start.
pub const GROUP_WIRE_VERSION: u8 = 33;

/// The wire version a client asks a cluster's members what they are running at, and to stop one of it: below it
/// nothing is asked, since a build before it ends the connection of an admin request it cannot read
/// ([F192](../../../docs/src/features/running-operations.md)). A standalone node answers from its start.
pub const RUNNING_WIRE_VERSION: u8 = 34;

/// The wire version a client asks a cluster's members for a table's largest and busiest partitions at: below it
/// nothing is asked, since a build before it ends the connection of an admin request it cannot read
/// ([F193](../../../docs/src/features/hot-partitions.md)). A standalone node answers from its start.
pub const PARTITIONS_WIRE_VERSION: u8 = 35;

/// The wire version a cluster answers an aggregate grouped by several fields at: below it such a page is refused by
/// name, so no scan is answered by some of its nodes and refused by others
/// ([F194](../../../docs/src/features/group-by-several-fields.md)). One by a single field needs
/// [`GROUP_WIRE_VERSION`] alone. A standalone node answers either from its start.
pub const GROUP_FIELDS_WIRE_VERSION: u8 = 36;

/// The wire version a cluster answers a partition's totals at: below it a client sends none, and a node that is sent
/// one anyway refuses it by name before any of it is forwarded, since a build before it ends the connection of a query
/// it cannot read ([F195](../../../docs/src/features/partition-totals.md)). A standalone node answers from its start.
pub const TOTALS_WIRE_VERSION: u8 = 37;

/// The wire version a cluster answers a scan that asks whether a field has a value at: below it such a page is
/// refused by name, so no scan is answered by some of its nodes and refused by others
/// ([F196](../../../docs/src/features/null-tests.md)). A standalone node answers one from its start.
pub const NULL_TESTS_WIRE_VERSION: u8 = 38;

/// The wire version a cluster takes a write held to a `NaN` at: below it such a write is refused by name before it is
/// proposed, since every replica judges a condition at apply and a build before it cannot read this kind
/// ([F185](../../../docs/src/features/conditions-on-a-nan.md))
pub const NAN_HELD_WIRE_VERSION: u8 = 39;

/// The oldest wire version a peer of this build is spoken to
///
/// The floor of the range two nodes negotiate over ([F48](../../../docs/src/features/rolling-compatibility.md)):
/// a peer whose newest version is below it shares no version with this build and is refused
/// at the hello, which is itself written at this version so that any peer in the range reads
/// it. A build that drops a codec raises this, and the floor is what an operator's
/// `cluster.transport.wire_version` pin can never go under.
pub const MIN_PEER_VERSION: u8 = 4;

/// The version every frame on the client lane is written at
///
/// The client lane is exact, not negotiated: a client writes every frame at this version, a
/// server answers a client at this version whatever the client wrote, and the schema
/// fingerprint the two compare folds this in rather than [`PROTOCOL_VERSION`]. It moves when
/// the framing between a client and a server moves and never when only the peer lanes do, so
/// a version bump the client lane took no part in does not orphan every client
/// ([F48](../../../docs/src/features/rolling-compatibility.md)). A server reads a client's
/// frame at any version from this one up to [`PROTOCOL_VERSION`], which is what lets a client
/// built when the two were equal keep working.
///
/// Went to 5 when every query of a bundle was archived behind a box, so the archived query enum
/// has one size whatever tables a schema appends
/// ([F93](../../../docs/src/features/operations-and-the-real-cluster.md)).
///
/// Went to 6 when every table's query came to name its key beside its identity, so every query but an insert
/// archives to other bytes ([item 453](../../../docs/src/appendix/resolved/key-named-for-every-table.md)). A
/// client of 5 and a server of 6 refuse each other by name, at the frame's version and the fingerprint.
pub const CLIENT_WIRE_VERSION: u8 = 6;

// the floor sits at or below the client lane, which sits at or below the newest version
const _: () =
    assert!(MIN_PEER_VERSION <= CLIENT_WIRE_VERSION && CLIENT_WIRE_VERSION <= PROTOCOL_VERSION);

/// The size of the frame header in bytes
pub const HEADER_LEN: usize = 8;

/// The size of the query id a response frame carries after its header
pub const QUERY_ID_LEN: usize = 16;

/// The number of bytes a server reads before it knows what else a request frame carries
///
/// This is the header alone, and it is deliberately *not* the whole preamble any more: a frame
/// with [`Flags::TRACE_CONTEXT`] set carries [`TRACE_CONTEXT_LEN`] more bytes after it, which are
/// read once the flags say they are there.
pub const REQUEST_PREAMBLE_LEN: usize = HEADER_LEN;

/// The largest a request preamble can be, with a trace context on it
pub const MAX_REQUEST_PREAMBLE_LEN: usize = HEADER_LEN + TRACE_CONTEXT_LEN;

/// The number of bytes a client reads before the payload of a response frame
pub const RESPONSE_PREAMBLE_LEN: usize = HEADER_LEN + QUERY_ID_LEN;

/// The largest frame either peer will accept unless it is told otherwise
///
/// This bound exists to be enforced before a length is used as an allocation size. A bundle of
/// 100 queries is a few kibibytes, so 64 mebibytes is several orders of magnitude of headroom
/// while still closing the hole where a peer could ask for a `u32::MAX` sized allocation.
pub const DEFAULT_MAX_FRAME_BYTES: u32 = 64 * 1024 * 1024;

/// The kind of message a frame carries
///
/// The discriminants are explicit and start at 1. Two reasons, both of which a future change has
/// to keep: a zeroed buffer must never decode as a valid message type, and inserting a variant
/// must never silently renumber the wire. `every_message_type_round_trips_through_its_discriminant`
/// is the test that turns an insertion into a failure instead of a compatibility break.
///
/// `Hello`, `HelloAck`, `Auth`, `AuthResponse`, `Queries`, `Response` and `Error` are what a client
/// and a server exchange. Types 13 and above are the peer protocol
/// ([F38](../../../docs/src/features/inter-node-transport.md)), spoken only between nodes of one
/// cluster, and `Ping`/`Pong` gained a body there. `Topology` and the two `Admin` types are the
/// membership milestone's ([F39](../../../docs/src/features/membership.md)); `Replicate` and its
/// response are the replication milestone's ([F40](../../../docs/src/features/replication.md));
/// `GoAway` and `StatusReport` stay reserved so that the features that need them are a call site
/// rather than another flag day, as `Cancel` was until
/// [F75](../../../docs/src/features/client-cancel.md) wired it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum MessageType {
    /// A client opening a connection, naming its version and its schema
    Hello = 1,
    /// A server accepting or refusing a `Hello`
    HelloAck = 2,
    /// A client proving who it is - reserved for authentication
    Auth = 3,
    /// A server's half of an authentication exchange - reserved
    AuthResponse = 4,
    /// A bundle of queries from a client
    Queries = 5,
    /// A single response to one query in a bundle
    Response = 6,
    /// A liveness check - reserved for the connection pool's health check
    Ping = 7,
    /// The answer to a `Ping` - reserved
    Pong = 8,
    /// The cluster's members, placement and policy
    ///
    /// From a client it is a subscription: an empty body under a query id, answered with the
    /// current topology under that id and followed by every later version under the nil id
    /// ([F39](../../../docs/src/features/membership.md)).
    Topology = 9,
    /// A failure with no query to attach it to - reserved for the error channel
    Error = 10,
    /// A server draining a connection before it closes it - reserved
    GoAway = 11,
    /// A client abandoning a bundle it will never read
    ///
    /// Reserved from F10 and wired at [F75](../../../docs/src/features/client-cancel.md): on the
    /// client lane, sent only on a connection granted
    /// [`cancel::CLIENT_CAP_CANCEL`]; on a data lane, between nodes that negotiated
    /// [`peer::CAP_CANCEL_V1`], naming the forwarded attempts it covers.
    Cancel = 12,
    /// A node opening a peer connection, naming its cluster, its identity and the lane
    PeerHello = 13,
    /// A node accepting or refusing a `PeerHello`
    PeerHelloAck = 14,
    /// A bundle of queries forwarded to the node that owns some of its partitions
    Forward = 15,
    /// One query's answer, or one shard's share of it, going back to the node that forwarded it
    Forwarded = 16,
    /// A control plane request - a consensus RPC or a ping - with a correlation id
    ControlRequest = 17,
    /// The answer to a `ControlRequest`, under the same correlation id
    ControlResponse = 18,
    /// A node's bounded status report - reserved for the failure detector
    StatusReport = 19,
    /// The start of a snapshot stream on the bulk lane
    SnapshotBegin = 20,
    /// One checksummed chunk of a snapshot stream
    SnapshotChunk = 21,
    /// The end of a snapshot stream, with what the whole of it hashed to
    SnapshotEnd = 22,
    /// A client's administrative request - a topology read or a versioned cluster mutation
    Admin = 23,
    /// The answer to an `Admin` request, under the same id
    AdminResponse = 24,
    /// A data-plane consensus RPC or a proposal, on the replication lane, with a correlation id
    ///
    /// The frames a tablet group's members exchange
    /// ([F40](../../../docs/src/features/replication.md)): an append, a vote, a proposal to
    /// the group's leader, each under a group identity and the shard on the peer that hosts it.
    Replicate = 25,
    /// The answer to a `Replicate` request, under the same correlation id
    ReplicateResponse = 26,
    /// Bytes of a stream an opener began: an id, an offset, and bytes that are never an archive
    ///
    /// Both ways on the client lane, between peers that granted
    /// [`stream::CLIENT_CAP_STREAMS`]; [`Flags::LAST`] marks a stream's final one
    /// ([F73](../../../docs/src/features/bodies-across-frames.md)). An object's bytes travel in
    /// these too, after an [`MessageType::ObjectOp`] or an [`MessageType::ObjectAnswer`] that
    /// opens their stream ([F80](../../../docs/src/features/object-wire.md)).
    Data = 27,
    /// An operation on an object of a bucket: a fixed head, the path, and for a put its
    /// attributes; a put's bytes follow in [`MessageType::Data`] frames
    ///
    /// Client to server, sent only on a connection granted [`object::CLIENT_CAP_OBJECTS`]
    /// ([F80](../../../docs/src/features/object-wire.md)).
    ObjectOp = 28,
    /// The answer to an [`MessageType::ObjectOp`]: what the object is, or why the operation was
    /// refused; a read's bytes follow in [`MessageType::Data`] frames
    ///
    /// Server to client, under the operation's id ([F80](../../../docs/src/features/object-wire.md)).
    ObjectAnswer = 29,
    /// A request on the object lane: a stripe chunk staged, written, applied, discarded,
    /// confirmed, folded or read, with a correlation id
    ///
    /// Node to node, on a [`peer::Lane::Object`] connection whose hello named the slice every
    /// request on it is for ([F86](../../../docs/src/features/replicated-pools.md)).
    ChunkRequest = 30,
    /// The answer to a [`MessageType::ChunkRequest`], under the same correlation id
    ChunkResponse = 31,
    /// One page of a scan: the tablets of one hosting shard still to read, a cursor for each left
    /// part way, the scan's floors and its spec
    ///
    /// Client to server, sent only on a connection granted [`scan::CLIENT_CAP_SCANS`]; a fixed
    /// little-endian head and its sections, never an archive
    /// ([F140](../../../docs/src/features/scan-frames.md)).
    ScanPage = 32,
    /// The answer to a [`MessageType::ScanPage`]: how far the page got and why it ended; its rows
    /// follow in [`MessageType::Data`] frames
    ///
    /// Server to client, under the page's id ([F140](../../../docs/src/features/scan-frames.md)).
    ScanAnswer = 33,
}

impl MessageType {
    /// Get the byte this message type is written as
    #[inline]
    pub const fn as_byte(self) -> u8 {
        self as u8
    }

    /// Parse a message type from the byte it was written as
    ///
    /// # Arguments
    ///
    /// * `raw` - The byte to parse a message type from
    #[inline]
    pub const fn from_byte(raw: u8) -> Result<Self, ProtocolError> {
        // map each known discriminant back to its variant
        match raw {
            1 => Ok(MessageType::Hello),
            2 => Ok(MessageType::HelloAck),
            3 => Ok(MessageType::Auth),
            4 => Ok(MessageType::AuthResponse),
            5 => Ok(MessageType::Queries),
            6 => Ok(MessageType::Response),
            7 => Ok(MessageType::Ping),
            8 => Ok(MessageType::Pong),
            9 => Ok(MessageType::Topology),
            10 => Ok(MessageType::Error),
            11 => Ok(MessageType::GoAway),
            12 => Ok(MessageType::Cancel),
            13 => Ok(MessageType::PeerHello),
            14 => Ok(MessageType::PeerHelloAck),
            15 => Ok(MessageType::Forward),
            16 => Ok(MessageType::Forwarded),
            17 => Ok(MessageType::ControlRequest),
            18 => Ok(MessageType::ControlResponse),
            19 => Ok(MessageType::StatusReport),
            20 => Ok(MessageType::SnapshotBegin),
            21 => Ok(MessageType::SnapshotChunk),
            22 => Ok(MessageType::SnapshotEnd),
            23 => Ok(MessageType::Admin),
            24 => Ok(MessageType::AdminResponse),
            25 => Ok(MessageType::Replicate),
            26 => Ok(MessageType::ReplicateResponse),
            27 => Ok(MessageType::Data),
            28 => Ok(MessageType::ObjectOp),
            29 => Ok(MessageType::ObjectAnswer),
            30 => Ok(MessageType::ChunkRequest),
            31 => Ok(MessageType::ChunkResponse),
            32 => Ok(MessageType::ScanPage),
            33 => Ok(MessageType::ScanAnswer),
            // anything else was written by a peer we do not understand, including a zeroed buffer
            unknown => Err(ProtocolError::UnknownMessageType(unknown)),
        }
    }

    /// Get the name of this message type
    #[inline]
    pub const fn name(self) -> &'static str {
        match self {
            MessageType::Hello => "Hello",
            MessageType::HelloAck => "HelloAck",
            MessageType::Auth => "Auth",
            MessageType::AuthResponse => "AuthResponse",
            MessageType::Queries => "Queries",
            MessageType::Response => "Response",
            MessageType::Ping => "Ping",
            MessageType::Pong => "Pong",
            MessageType::Topology => "Topology",
            MessageType::Error => "Error",
            MessageType::GoAway => "GoAway",
            MessageType::Cancel => "Cancel",
            MessageType::PeerHello => "PeerHello",
            MessageType::PeerHelloAck => "PeerHelloAck",
            MessageType::Forward => "Forward",
            MessageType::Forwarded => "Forwarded",
            MessageType::ControlRequest => "ControlRequest",
            MessageType::ControlResponse => "ControlResponse",
            MessageType::StatusReport => "StatusReport",
            MessageType::SnapshotBegin => "SnapshotBegin",
            MessageType::SnapshotChunk => "SnapshotChunk",
            MessageType::SnapshotEnd => "SnapshotEnd",
            MessageType::Admin => "Admin",
            MessageType::AdminResponse => "AdminResponse",
            MessageType::Replicate => "Replicate",
            MessageType::ReplicateResponse => "ReplicateResponse",
            MessageType::Data => "Data",
            MessageType::ObjectOp => "ObjectOp",
            MessageType::ObjectAnswer => "ObjectAnswer",
            MessageType::ChunkRequest => "ChunkRequest",
            MessageType::ChunkResponse => "ChunkResponse",
            MessageType::ScanPage => "ScanPage",
            MessageType::ScanAnswer => "ScanAnswer",
        }
    }
}

impl std::fmt::Display for MessageType {
    /// Write this message type's name
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write too
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.name())
    }
}

/// The two flag bytes a frame header carries
///
/// # Invariants
///
/// **Unknown bits are preserved, never rejected.** A peer that does not know what a bit means
/// must still round trip it, because that is the entire mechanism by which a bit can be spent
/// without bumping the version byte. A decoder that masked unknown bits off would turn the first
/// use of bit 4 into a compatibility break.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct Flags(u16);

impl Flags {
    /// No flags are set
    pub const NONE: Flags = Flags(0);

    /// This frame's payload is an error rather than a result - reserved for the error channel
    pub const IS_ERROR: Flags = Flags(1 << 0);

    /// The client's view of the cluster topology is stale - reserved for shard aware routing
    pub const STALE_TOPOLOGY: Flags = Flags(1 << 1);

    /// This data frame is the last of its stream
    ///
    /// Reserved from F10 until [F73](../../../docs/src/features/bodies-across-frames.md) spent it:
    /// it is meaningful on a [`MessageType::Data`] frame alone and ignored on any other.
    pub const LAST: Flags = Flags(1 << 2);

    /// This frame refuses what the peer asked for, and the body says why
    pub const REFUSED: Flags = Flags(1 << 3);

    /// A W3C trace context sits between this request frame's header and its payload
    ///
    /// The first of the twelve free bits to be spent, and the reason the other eleven are worth
    /// having: a peer that does not know a bit round trips it rather than refusing it, so the
    /// *next* optional block costs no version byte.
    pub const TRACE_CONTEXT: Flags = Flags(1 << 4);

    /// A read options section sits between this request frame's trace context and its payload
    ///
    /// Unlike the trace context this section is not fixed length, so a peer that round trips
    /// the bit still cannot skip the bytes behind it. That is why it is sent only to a server
    /// whose hello ack granted [`read::CLIENT_CAP_READ_OPTIONS`]
    /// ([F41](../../../docs/src/features/read-consistency.md)).
    pub const READ_OPTIONS: Flags = Flags(1 << 5);

    /// A session token sits between this response frame's query id and its payload
    ///
    /// Written only to a connection whose hello asked for it, for the same reason.
    pub const SESSION_TOKEN: Flags = Flags(1 << 6);

    /// This frame opens a stream: its payload follows in data frames under its id
    ///
    /// On a `Queries` frame the body is its trace context and read options, then the bundle's id
    /// and the archive's length, and no archive; on a `Response` it is the query id and any token,
    /// then the answer's length. Sent only between peers that granted
    /// [`stream::CLIENT_CAP_STREAMS`] ([F73](../../../docs/src/features/bodies-across-frames.md)).
    pub const STREAMED: Flags = Flags(1 << 7);

    /// A leader hint follows this response frame's session token: the node leading the group
    /// the token names, which the write was proposed through from the node the client reached
    ///
    /// Sent only with a token, and only to a client whose hello asked for
    /// [`read::CLIENT_CAP_LEADER_HINTS`]; a client routing by topology sends that group's next
    /// writes there ([F74](../../../docs/src/features/client-routing.md)).
    pub const LEADER_HINT: Flags = Flags(1 << 8);

    /// The two bits a request frame names its latency level in: `01` Critical, `10` Standard, `11` Bulk, and `00`
    /// its kind's default ([F173](../../../docs/src/features/latency-levels-on-the-wire.md))
    ///
    /// Read through [`LatencyLevel::of_flags`](super::levels::LatencyLevel::of_flags), on a `Queries` frame, a
    /// `ScanPage` and an `ObjectOp`. A build before levels round trips them on a bundle and never reads them, so a
    /// bundle carries its level to any node; a scan page and an object operation carry one only to a node whose ack
    /// set [`Flags::READS_LATENCY_LEVELS`], since a build before levels ends the connection on any flag they carry.
    pub const LATENCY_LEVEL: Flags = Flags(0b11 << 9);

    /// On a `Hello`, the client names a latency level on a scan page and an object operation to a node that reads
    /// one; on a `HelloAck`, the node does ([F173](../../../docs/src/features/latency-levels-on-the-wire.md))
    ///
    /// Meaningful on a hello and its ack alone, as [`Flags::LAST`] is on a data frame alone, so it shares bit 9
    /// with [`Flags::LATENCY_LEVEL`] and spends no bit of its own. The hello's capability byte is full and no
    /// reserved byte is left in it, and a build before levels reads a hello's header without judging its flags and
    /// writes none on its ack, so a node that sets it back is one that reads a level wherever a request names one.
    pub const READS_LATENCY_LEVELS: Flags = Flags(1 << 9);

    /// On a `Hello`, the client opens this connection for its Critical bundles alone; on a `HelloAck`, the node
    /// reads that, and reads and writes the connection in its shard's Critical task queue once its principal is
    /// judged one that holds `critical` somewhere ([F174](../../../docs/src/features/latency-levels-in-the-shard.md))
    ///
    /// Meaningful on a hello and its ack alone, as [`Flags::READS_LATENCY_LEVELS`] is, so it shares bit 10 with
    /// [`Flags::LATENCY_LEVEL`]. The ack goes before the client proves who it is, so it says only that the node
    /// reads the flag: whether the connection is taken as Critical is judged after the proof, by whether its
    /// principal holds `critical` on any table or bucket, or is an admin, or the node asks no authentication. A
    /// build before it reads a hello's header without judging its flags and sets none back, so it answers such a
    /// connection as any other.
    ///
    /// A connection taken as Critical carries `Queries` frames that name Critical, whole or as a stream's opener,
    /// their `Data` frames and `Cancel`s, and nothing else: any other frame ends it, as a frame that cannot be right
    /// does, and so does its next frame once its principal holds `critical` nowhere. Whether each bundle waits as
    /// Critical is judged where its shard drains it, against its own tables' grants
    /// ([item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md)).
    pub const CRITICAL_CONNECTION: Flags = Flags(1 << 10);

    /// Build a flag set from its raw bits
    ///
    /// Unknown bits are kept as they are, since a bit this build does not know about is a bit a
    /// newer peer is using.
    ///
    /// # Arguments
    ///
    /// * `raw` - The raw bits to build a flag set from
    #[inline]
    pub const fn from_bits(raw: u16) -> Self {
        Flags(raw)
    }

    /// Get the raw bits of this flag set
    #[inline]
    pub const fn bits(self) -> u16 {
        self.0
    }

    /// Check if every bit in another flag set is set in this one
    ///
    /// # Arguments
    ///
    /// * `other` - The flags to check for
    #[inline]
    pub const fn contains(self, other: Flags) -> bool {
        self.0 & other.0 == other.0
    }

    /// Combine two flag sets
    ///
    /// # Arguments
    ///
    /// * `other` - The flags to add to this set
    #[inline]
    pub const fn union(self, other: Flags) -> Self {
        Flags(self.0 | other.0)
    }
}

/// The things that can be wrong with a frame
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProtocolError {
    /// The peer speaks a version of the protocol this build does not
    ///
    /// Since [F48](../../../docs/src/features/rolling-compatibility.md) `ours` is the newest
    /// version this end reads on the connection: [`PROTOCOL_VERSION`] before a hello, and the
    /// version the two ends negotiated after one.
    UnsupportedVersion {
        /// The version the peer sent
        got: u8,
        /// The newest version this end reads here
        ours: u8,
    },
    /// The peer sent a message type this build does not know
    UnknownMessageType(u8),
    /// The peer named an authentication mechanism this build does not know
    UnknownAuthMechanism(u8),
    /// The peer named an authentication status this build does not know
    UnknownAuthStatus(u8),
    /// The peer wrote a trace context in a version this build does not read
    UnknownTraceContextVersion(u8),
    /// The peer said a trace context followed and then wrote one that names no parent
    InvalidTraceContext,
    /// The peer wrote a read options section in a version this build does not read
    UnknownReadOptionsVersion(u8),
    /// The peer named a read level this build does not know
    UnknownReadLevel(u8),
    /// The peer wrote a session token in a version this build does not read
    UnknownSessionTokenVersion(u8),
    /// The peer put more tokens in one bundle than a section may carry
    TooManySessionTokens(usize),
    /// A read options section's fixed fields do not describe its bytes
    MalformedReadOptions(&'static str),
    /// The peer sent a valid message type, but not the one this frame had to be
    UnexpectedMessageType {
        /// The message type that had to be here
        expected: MessageType,
        /// The message type that was actually here
        got: MessageType,
    },
    /// The peer claimed a frame larger than we are willing to allocate for
    FrameTooLarge {
        /// The length the peer claimed
        len: u32,
        /// The largest frame we will accept
        max: u32,
    },
    /// A response frame claimed fewer bytes than its own query id takes
    BodyTooShort {
        /// The number of bytes this frame kind has to carry at a minimum
        need: usize,
        /// The number of bytes the peer claimed
        got: u32,
    },
    /// We tried to write a payload that will not fit in a frame
    PayloadTooLarge {
        /// The number of bytes we tried to write
        len: usize,
        /// The largest frame the peer will accept
        max: u32,
    },
    /// The peer was built from a different schema than this build
    SchemaMismatch {
        /// This build's schema fingerprint
        ours: u64,
        /// The peer's schema fingerprint
        theirs: u64,
    },
    /// The peer refused our handshake
    Refused {
        /// The reason the peer gave
        reason: RefusalReason,
    },
    /// A node refused our peer handshake
    PeerRefused {
        /// The reason it gave
        reason: peer::PeerRefusal,
    },
    /// A peer named a lane this build does not know
    UnknownLane(u8),
    /// A peer named a control request kind this build does not know
    UnknownControlKind(u8),
    /// A peer named a forwarded answer kind this build does not know
    UnknownForwardedKind(u8),
    /// A peer named a replication request kind this build does not know
    UnknownReplicateKind(u8),
    /// A replicated command's fixed fields do not describe its bytes
    ///
    /// Like [`ProtocolError::MalformedForward`], a sentence for a person: a command that does
    /// not decode is refused at the group and logged once.
    MalformedCommand(&'static str),
    /// A forwarded bundle's fixed fields do not describe its bytes
    ///
    /// Carries what was wrong in a sentence rather than a code, because every one of these ends
    /// the connection it arrived on and is logged once, and a person is the only reader.
    MalformedForward(&'static str),
    /// A stream's frames broke its rules ([F73](../../../docs/src/features/bodies-across-frames.md))
    Stream(stream::StreamFault),
    /// A cancel's header does not describe a cancel this build reads
    /// ([F75](../../../docs/src/features/client-cancel.md))
    ///
    /// A sentence for a person, like [`ProtocolError::MalformedForward`]: it ends the connection
    /// it arrived on and is logged once.
    MalformedCancel(&'static str),
    /// An object operation or answer does not describe one this build reads
    /// ([F80](../../../docs/src/features/object-wire.md))
    ///
    /// A sentence for a person, like [`ProtocolError::MalformedCancel`]: it ends the connection it
    /// arrived on and is logged once.
    MalformedObject(&'static str),
    /// A scan's page or its answer does not describe one this build reads
    /// ([F140](../../../docs/src/features/scan-frames.md))
    ///
    /// A sentence for a person, like [`ProtocolError::MalformedObject`]: it ends the connection it
    /// arrived on and is logged once.
    MalformedScan(&'static str),
    /// A stream or a body is longer than the bound the peer advertised
    BodyTooLarge {
        /// The length it would have been
        len: u64,
        /// The bound
        max: u64,
    },
    /// A get's answer names rows its index does not describe, or partitions its get did not ask for
    /// ([F149](../../../docs/src/features/key-steps.md))
    ///
    /// A sentence for a person, like [`ProtocolError::MalformedScan`]: a client that hands each key
    /// its own rows refuses an answer it cannot divide between them.
    MalformedGet(&'static str),
    /// A snapshot chunk's bytes do not hash to what its header says
    SnapshotChecksum {
        /// What the chunk said it hashed to
        claimed: u32,
        /// What it hashed to
        computed: u32,
    },
}

impl std::fmt::Display for ProtocolError {
    /// Write a legible description of this protocol error
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write too
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProtocolError::UnsupportedVersion { got, ours } => write!(
                f,
                "the peer speaks protocol version {got} but this build speaks {ours}"
            ),
            ProtocolError::UnknownMessageType(raw) => {
                write!(f, "the peer sent an unknown message type: {raw}")
            }
            ProtocolError::UnknownAuthMechanism(raw) => {
                write!(f, "the peer named an unknown authentication mechanism: {raw}")
            }
            ProtocolError::UnknownAuthStatus(raw) => {
                write!(f, "the peer named an unknown authentication status: {raw}")
            }
            ProtocolError::UnknownTraceContextVersion(raw) => {
                write!(f, "the peer wrote an unknown trace context version: {raw}")
            }
            ProtocolError::InvalidTraceContext => {
                write!(f, "the peer sent a trace context that names no parent")
            }
            ProtocolError::UnknownReadOptionsVersion(raw) => {
                write!(f, "the peer wrote an unknown read options version: {raw}")
            }
            ProtocolError::UnknownReadLevel(raw) => {
                write!(f, "the peer named an unknown read level: {raw}")
            }
            ProtocolError::UnknownSessionTokenVersion(raw) => {
                write!(f, "the peer wrote an unknown session token version: {raw}")
            }
            ProtocolError::TooManySessionTokens(count) => write!(
                f,
                "the peer put {count} session tokens in one bundle; at most {} are carried",
                read::MAX_SESSION_TOKENS
            ),
            ProtocolError::MalformedReadOptions(what) => {
                write!(f, "the peer sent a malformed read options section: {what}")
            }
            ProtocolError::UnexpectedMessageType { expected, got } => {
                write!(f, "expected a {expected} frame but got a {got} frame")
            }
            ProtocolError::FrameTooLarge { len, max } => write!(
                f,
                "the peer claimed a frame of {len} bytes but the largest we accept is {max}"
            ),
            ProtocolError::BodyTooShort { need, got } => write!(
                f,
                "this frame kind carries at least {need} bytes but the peer claimed {got}"
            ),
            ProtocolError::PayloadTooLarge { len, max } => write!(
                f,
                "tried to write {len} bytes but the peer accepts at most {max} per frame"
            ),
            ProtocolError::SchemaMismatch { ours, theirs } => write!(
                f,
                "the peer was built from a different schema: ours is {ours:#018x} and theirs is {theirs:#018x}"
            ),
            ProtocolError::Refused { reason } => {
                write!(f, "the peer refused our handshake: {reason}")
            }
            ProtocolError::PeerRefused { reason } => {
                write!(f, "the node refused our peer handshake: {reason}")
            }
            ProtocolError::UnknownLane(raw) => write!(f, "the peer named an unknown lane: {raw}"),
            ProtocolError::UnknownControlKind(raw) => {
                write!(f, "the peer named an unknown control request kind: {raw}")
            }
            ProtocolError::UnknownForwardedKind(raw) => {
                write!(f, "the peer named an unknown forwarded answer kind: {raw}")
            }
            ProtocolError::UnknownReplicateKind(raw) => {
                write!(f, "the peer named an unknown replication request kind: {raw}")
            }
            ProtocolError::MalformedCommand(what) => {
                write!(f, "a replicated command is malformed: {what}")
            }
            ProtocolError::MalformedForward(what) => {
                write!(f, "the peer sent a malformed forward: {what}")
            }
            ProtocolError::SnapshotChecksum { claimed, computed } => write!(
                f,
                "a snapshot chunk claimed checksum {claimed:#010x} but hashed to {computed:#010x}"
            ),
            ProtocolError::Stream(fault) => write!(f, "a stream broke its frames' rules: {fault}"),
            ProtocolError::MalformedCancel(what) => {
                write!(f, "the peer sent a malformed cancel: {what}")
            }
            ProtocolError::MalformedObject(what) => {
                write!(f, "the peer sent a malformed object frame: {what}")
            }
            ProtocolError::MalformedScan(what) => {
                write!(f, "the peer sent a malformed scan frame: {what}")
            }
            ProtocolError::BodyTooLarge { len, max } => write!(
                f,
                "a body of {len} bytes is past the {max} bytes the peer assembles"
            ),
            ProtocolError::MalformedGet(what) => {
                write!(f, "the peer sent a malformed get answer: {what}")
            }
        }
    }
}

impl std::error::Error for ProtocolError {}

/// A frame header exactly as it came off the wire, before any of it is judged
///
/// This exists so that a version we do not speak is still a header we can read. The layout of
/// these eight bytes is fixed for every protocol version, so a peer can always learn which
/// version it is talking to and how many body bytes to drain before it replies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawHeader {
    /// The protocol version the peer wrote this frame with
    pub version: u8,
    /// The message type byte, which may not name a type this build knows
    pub kind: u8,
    /// The flags on this frame
    pub flags: Flags,
    /// The number of bytes after the header, which may be larger than we will accept
    pub len: u32,
}

impl RawHeader {
    /// Read the eight header bytes without judging any of them
    ///
    /// # Arguments
    ///
    /// * `raw` - The eight header bytes to read
    #[inline]
    pub const fn decode(raw: &[u8; HEADER_LEN]) -> Self {
        RawHeader {
            version: raw[0],
            kind: raw[1],
            flags: Flags::from_bits(u16::from_le_bytes([raw[2], raw[3]])),
            len: u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]),
        }
    }

    /// Check that this header is one we can act on
    ///
    /// # Arguments
    ///
    /// * `max_frame_bytes` - The largest frame we are willing to allocate for
    #[inline]
    pub const fn validate(self, max_frame_bytes: u32) -> Result<Header, ProtocolError> {
        self.validate_at(PROTOCOL_VERSION, max_frame_bytes)
    }

    /// Check that this header is one we can act on, reading no version past `newest`
    ///
    /// A version is read from [`MIN_PEER_VERSION`] up to `newest`: [`PROTOCOL_VERSION`] before
    /// a connection has negotiated one, and the negotiated version after, so a peer writing a
    /// frame above what it agreed to is refused by version rather than misread
    /// ([F48](../../../docs/src/features/rolling-compatibility.md)).
    ///
    /// # Arguments
    ///
    /// * `newest` - The newest version this connection reads
    /// * `max_frame_bytes` - The largest frame we are willing to allocate for
    #[inline]
    pub const fn validate_at(
        self,
        newest: u8,
        max_frame_bytes: u32,
    ) -> Result<Header, ProtocolError> {
        // refuse a version we do not speak before we try to make sense of anything else
        if self.version < MIN_PEER_VERSION || self.version > newest {
            return Err(ProtocolError::UnsupportedVersion {
                got: self.version,
                ours: newest,
            });
        }
        // refuse a length we would not be willing to allocate for, before anything allocates
        if self.len > max_frame_bytes {
            return Err(ProtocolError::FrameTooLarge {
                len: self.len,
                max: max_frame_bytes,
            });
        }
        // parse the message type, which is the last thing that can be wrong with a header
        match MessageType::from_byte(self.kind) {
            Ok(kind) => Ok(Header {
                version: self.version,
                kind,
                flags: self.flags,
                len: self.len,
            }),
            Err(error) => Err(error),
        }
    }
}

/// A frame header that this build knows how to act on
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header {
    /// The protocol version this frame was written with
    ///
    /// Kept as read, since [F48](../../../docs/src/features/rolling-compatibility.md): a body
    /// is decoded at the version its own header names, which is how one connection carries
    /// a frame at the floor beside one at the negotiated version.
    pub version: u8,
    /// The kind of message this frame carries
    pub kind: MessageType,
    /// The flags on this frame
    pub flags: Flags,
    /// The number of bytes after this header, including a response frame's query id
    pub len: u32,
}

impl Header {
    /// Build a header for a frame we are about to write on the client lane
    ///
    /// This is fallible because a body length is a `usize` and the length field is a `u32`, so an
    /// unchecked cast would silently truncate on a 64 bit target and write a frame whose header
    /// disagrees with its own bytes. Every encode path has to go through here or through
    /// [`Header::at`]. The version written is [`CLIENT_WIRE_VERSION`], which is the one every
    /// frame between a client and a server carries; a peer lane names its own through
    /// [`Header::at`] ([F48](../../../docs/src/features/rolling-compatibility.md)).
    ///
    /// # Arguments
    ///
    /// * `kind` - The kind of message this frame carries
    /// * `flags` - The flags to set on this frame
    /// * `body_len` - The number of bytes that will follow this header
    /// * `max_frame_bytes` - The largest frame the peer will accept
    #[inline]
    pub const fn new(
        kind: MessageType,
        flags: Flags,
        body_len: usize,
        max_frame_bytes: u32,
    ) -> Result<Self, ProtocolError> {
        Self::at(CLIENT_WIRE_VERSION, kind, flags, body_len, max_frame_bytes)
    }

    /// Build a header for a frame we are about to write at a named version
    ///
    /// The peer lanes' constructor: a hello is written at [`MIN_PEER_VERSION`] so any peer in
    /// the range reads it, and every frame after one at the version the two ends negotiated,
    /// or below it when the body was encoded before the link came up
    /// ([F48](../../../docs/src/features/rolling-compatibility.md)).
    ///
    /// # Arguments
    ///
    /// * `version` - The version the body is encoded at
    /// * `kind` - The kind of message this frame carries
    /// * `flags` - The flags to set on this frame
    /// * `body_len` - The number of bytes that will follow this header
    /// * `max_frame_bytes` - The largest frame the peer will accept
    #[allow(clippy::cast_possible_truncation)]
    #[inline]
    pub const fn at(
        version: u8,
        kind: MessageType,
        flags: Flags,
        body_len: usize,
        max_frame_bytes: u32,
    ) -> Result<Self, ProtocolError> {
        // refuse a body the peer would not accept, which also catches anything past a u32
        if body_len > max_frame_bytes as usize {
            return Err(ProtocolError::PayloadTooLarge {
                len: body_len,
                max: max_frame_bytes,
            });
        }
        // the bound above is a u32, so a body that passed it cannot truncate here
        let len = body_len as u32;
        Ok(Header {
            version,
            kind,
            flags,
            len,
        })
    }

    /// Write this header out as the eight bytes that go on the wire
    #[inline]
    pub const fn encode(&self) -> [u8; HEADER_LEN] {
        // split our two multi byte fields into their little endian bytes
        let flags = self.flags.bits().to_le_bytes();
        let len = self.len.to_le_bytes();
        [
            self.version,
            self.kind.as_byte(),
            flags[0],
            flags[1],
            len[0],
            len[1],
            len[2],
            len[3],
        ]
    }

    /// Read and check a header in one step
    ///
    /// # Arguments
    ///
    /// * `raw` - The eight header bytes to read
    /// * `max_frame_bytes` - The largest frame we are willing to allocate for
    #[inline]
    pub const fn decode(
        raw: &[u8; HEADER_LEN],
        max_frame_bytes: u32,
    ) -> Result<Self, ProtocolError> {
        RawHeader::decode(raw).validate(max_frame_bytes)
    }

    /// Check that this frame is the kind of message we were expecting
    ///
    /// # Arguments
    ///
    /// * `expected` - The message type this frame had to be
    #[inline]
    pub const fn expect(self, expected: MessageType) -> Result<Self, ProtocolError> {
        // a frame of the wrong type is a peer that is out of step with us, not a corrupt frame
        if self.kind as u8 != expected as u8 {
            return Err(ProtocolError::UnexpectedMessageType {
                expected,
                got: self.kind,
            });
        }
        Ok(self)
    }

    /// Get the number of bytes that follow this header
    #[inline]
    pub const fn body_len(&self) -> usize {
        self.len as usize
    }

    /// Get the number of bytes of this request frame's body that are a trace context
    ///
    /// Zero unless [`Flags::TRACE_CONTEXT`] is set, which is the only thing that puts anything
    /// between a request frame's header and its payload.
    #[inline]
    pub const fn trace_len(&self) -> usize {
        // the flag is the only thing that says a context is there
        if self.flags.contains(Flags::TRACE_CONTEXT) {
            TRACE_CONTEXT_LEN
        } else {
            0
        }
    }

    /// Whether a read options section follows this request frame's trace context
    ///
    /// The section is not fixed length, so unlike [`Header::trace_len`] this can only say that
    /// one is there: its head says how long it is, and is read separately
    /// ([F41](../../../docs/src/features/read-consistency.md)).
    #[inline]
    pub const fn has_read_options(&self) -> bool {
        self.flags.contains(Flags::READ_OPTIONS)
    }

    /// Get the number of payload bytes this request frame carries after its trace context
    ///
    /// This is only meaningful for a request frame, since it is the one frame kind whose preamble
    /// is variable length. A response frame's fixed fields are subtracted by
    /// [`decode_server_frame`] instead. A frame carrying a read options section has that taken
    /// off too, by [`Header::payload_len_after`], once its head has said how long it is.
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::BodyTooShort`] when the peer set the trace flag and then claimed a
    /// body that cannot hold a trace context. This check is only possible because the length
    /// counts everything after the header rather than just the payload.
    #[inline]
    pub const fn request_payload_len(&self) -> Result<usize, ProtocolError> {
        self.payload_len_after(0)
    }

    /// Get the number of payload bytes after the trace context and this many more bytes
    ///
    /// # Arguments
    ///
    /// * `ahead` - How many bytes sit between the trace context and the payload
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::BodyTooShort`] when the body cannot hold what sits ahead of the
    /// payload.
    #[inline]
    pub const fn payload_len_after(&self, ahead: usize) -> Result<usize, ProtocolError> {
        // take off whatever sits between the header and the payload
        let ahead = self.trace_len() + ahead;
        match self.body_len().checked_sub(ahead) {
            Some(payload_len) => Ok(payload_len),
            None => Err(ProtocolError::BodyTooShort {
                need: ahead,
                got: self.len,
            }),
        }
    }
}

/// The routing fields every frame a server sends a client carries, whatever its type
///
/// A server writes two kinds of frame down a connection — a response and an error — and both put
/// their query id in the same place, so a client can read one fixed size preamble and only then
/// decide which it is holding. This is what that read decodes to, before its type is judged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerFrame {
    /// The header of this frame
    pub header: Header,
    /// The query this frame belongs to, or nil if it is about the connection itself
    pub query_id: Uuid,
    /// The number of body bytes after the query id
    pub rest_len: usize,
}

impl ServerFrame {
    /// How many of the bytes after the query id are a session token
    ///
    /// Zero unless [`Flags::SESSION_TOKEN`] is set, which only a response frame carries. The
    /// token is read into its own buffer ahead of the payload, for the reason the query id is
    /// ([F41](../../../docs/src/features/read-consistency.md)).
    #[inline]
    #[must_use]
    pub const fn token_len(&self) -> usize {
        if self.header.flags.contains(Flags::SESSION_TOKEN) {
            read::SESSION_TOKEN_LEN
        } else {
            0
        }
    }

    /// How many of the bytes after the token are a leader hint
    ///
    /// Zero unless [`Flags::LEADER_HINT`] is set beside [`Flags::SESSION_TOKEN`]
    /// ([F74](../../../docs/src/features/client-routing.md)).
    #[inline]
    #[must_use]
    pub const fn hint_len(&self) -> usize {
        if self.header.flags.contains(Flags::LEADER_HINT)
            && self.header.flags.contains(Flags::SESSION_TOKEN)
        {
            read::LEADER_HINT_LEN
        } else {
            0
        }
    }

    /// How many payload bytes follow the token, if there is one
    ///
    /// # Errors
    ///
    /// Returns [`ProtocolError::BodyTooShort`] when the flag is set on a frame too short to hold
    /// a token.
    #[inline]
    pub const fn payload_len(&self) -> Result<usize, ProtocolError> {
        match self
            .rest_len
            .checked_sub(self.token_len() + self.hint_len())
        {
            Some(payload_len) => Ok(payload_len),
            None => Err(ProtocolError::BodyTooShort {
                need: QUERY_ID_LEN + self.token_len() + self.hint_len(),
                got: self.header.len,
            }),
        }
    }
}

/// A response frame's header and the routing fields that follow it
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResponseFrame {
    /// The header of this frame
    pub header: Header,
    /// The query this response belongs to
    pub query_id: Uuid,
    /// The number of payload bytes after the query id
    pub payload_len: usize,
}

/// Build the bytes that go ahead of a bundle of queries
///
/// The preamble is returned as a stack array rather than joined onto the payload so that the
/// header and the payload stay two separate buffers. That is what keeps the write vectored and
/// the peer's read of the payload landing at the start of its own allocation.
///
/// # Arguments
///
/// * `payload_len` - The number of archived bytes that will follow this preamble
/// * `max_frame_bytes` - The largest frame the server will accept
#[inline]
pub const fn request_preamble(
    payload_len: usize,
    max_frame_bytes: u32,
) -> Result<[u8; REQUEST_PREAMBLE_LEN], ProtocolError> {
    // a request frame carries nothing between its header and its payload
    match Header::new(
        MessageType::Queries,
        Flags::NONE,
        payload_len,
        max_frame_bytes,
    ) {
        Ok(header) => Ok(header.encode()),
        Err(error) => Err(error),
    }
}

/// Build the bytes that go ahead of a single response payload
///
/// # Arguments
///
/// * `query_id` - The query this response belongs to
/// * `payload_len` - The number of archived bytes that will follow this preamble
/// * `max_frame_bytes` - The largest frame the client will accept
#[inline]
pub fn response_preamble(
    query_id: &Uuid,
    payload_len: usize,
    max_frame_bytes: u32,
) -> Result<[u8; RESPONSE_PREAMBLE_LEN], ProtocolError> {
    server_preamble(
        MessageType::Response,
        Flags::NONE,
        query_id,
        payload_len,
        max_frame_bytes,
    )
}

/// Build the header and query id that go ahead of any frame a server writes under a query id
///
/// A response, a topology push and an admin answer share one shape on the wire: the header,
/// sixteen bytes of id, then the payload. Only the kind differs, so the three are one function
/// ([F39](../../../../docs/src/features/membership.md)).
///
/// # Arguments
///
/// * `kind` - What kind of frame this is
/// * `flags` - The flags to set, which say what sits between the id and the payload
/// * `query_id` - The query this frame answers, or the nil id for a push nobody asked for
/// * `payload_len` - How many bytes follow the id, any session token included
/// * `max_frame_bytes` - The largest frame the receiver will accept
///
/// # Errors
///
/// Fails if the frame would be larger than the receiver accepts.
pub fn server_preamble(
    kind: MessageType,
    flags: Flags,
    query_id: &Uuid,
    payload_len: usize,
    max_frame_bytes: u32,
) -> Result<[u8; RESPONSE_PREAMBLE_LEN], ProtocolError> {
    // the query id is part of the frame body, so it counts towards the length
    let body_len = QUERY_ID_LEN.saturating_add(payload_len);
    let header = Header::new(kind, flags, body_len, max_frame_bytes)?;
    // lay the header down first and the query id after it
    let mut preamble = [0u8; RESPONSE_PREAMBLE_LEN];
    preamble[..HEADER_LEN].copy_from_slice(&header.encode());
    preamble[HEADER_LEN..].copy_from_slice(query_id.as_bytes());
    Ok(preamble)
}

/// Build the header that goes ahead of a client's topology subscription or admin request
///
/// The body it announces is a query id followed by the request's JSON, which
/// [`admin::encode_body`] produces.
///
/// # Arguments
///
/// * `kind` - `Topology` for a subscription, `Admin` for an operation
/// * `body_len` - How many bytes follow the header, id included
/// * `max_frame_bytes` - The largest frame the server will accept
///
/// # Errors
///
/// Fails if the frame would be larger than the server accepts.
pub const fn client_preamble(
    kind: MessageType,
    body_len: usize,
    max_frame_bytes: u32,
) -> Result<[u8; REQUEST_PREAMBLE_LEN], ProtocolError> {
    match Header::new(kind, Flags::NONE, body_len, max_frame_bytes) {
        Ok(header) => Ok(header.encode()),
        Err(error) => Err(error),
    }
}

/// The bytes that go ahead of a bundle of queries, however many of them there are
///
/// A request preamble is either eight bytes or thirty four, and this is one buffer rather than two
/// so that a caller's write stays two `IoSlice`s: the preamble, and the payload in an allocation
/// of its own. Building it as a stack array with a length rather than a `Vec` keeps the framing of
/// a bundle allocation free, which is what it has always been.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestPreamble {
    /// The preamble bytes, of which only the first `len` are written
    bytes: [u8; MAX_REQUEST_PREAMBLE_LEN],
    /// How many of those bytes this preamble actually is
    len: usize,
}

impl RequestPreamble {
    /// Get the bytes to write ahead of this bundle's payload
    #[inline]
    #[must_use]
    pub const fn as_bytes(&self) -> &[u8] {
        // only the front of the buffer was filled, and the rest is never written
        self.bytes.split_at(self.len).0
    }

    /// Get the number of bytes this preamble is
    #[inline]
    #[must_use]
    pub const fn len(&self) -> usize {
        self.len
    }

    /// Returns true if this preamble carries no bytes, which it never does
    ///
    /// Here because clippy asks for it beside a `len`. A preamble always carries at least a
    /// header, so this is always false.
    #[inline]
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// This preamble with a latency level named in its header's flags, or as it is for none
    ///
    /// The level is two bits of the header a build before levels never reads, so a bundle names its level to
    /// any node and costs no byte ([F173](../../../docs/src/features/latency-levels-on-the-wire.md)).
    ///
    /// # Arguments
    ///
    /// * `level` - The level the bundle names, if any
    #[must_use]
    pub const fn with_latency(mut self, level: Option<LatencyLevel>) -> Self {
        // the level's bits beside whatever the header already carries
        let bits = LatencyLevel::flags(level).bits().to_le_bytes();
        self.bytes[2] |= bits[0];
        self.bytes[3] |= bits[1];
        self
    }
}

/// Build the bytes that go ahead of a bundle of queries, with a trace context on them
///
/// The context is what joins the caller's spans to the ones the server opens answering this
/// bundle. Passing `None` writes exactly the eight bytes [`request_preamble`] writes, which is the
/// case for every caller that is not tracing - so a build that could set the flag and has nothing
/// to put in it costs nothing on the wire.
///
/// # Arguments
///
/// * `trace` - The trace context to carry, if this caller is in a trace
/// * `payload_len` - The number of archived bytes that will follow this preamble
/// * `max_frame_bytes` - The largest frame the server will accept
#[inline]
pub const fn request_preamble_traced(
    trace: Option<&TraceContext>,
    payload_len: usize,
    max_frame_bytes: u32,
) -> Result<RequestPreamble, ProtocolError> {
    // a bundle with no context to carry is framed exactly as it was before this existed
    let Some(trace) = trace else {
        return match request_preamble(payload_len, max_frame_bytes) {
            Ok(header) => Ok(RequestPreamble {
                bytes: pad_preamble(header),
                len: HEADER_LEN,
            }),
            Err(error) => Err(error),
        };
    };
    // the context is part of the frame body, so it counts towards the length
    let Some(body_len) = payload_len.checked_add(TRACE_CONTEXT_LEN) else {
        return Err(ProtocolError::PayloadTooLarge {
            len: payload_len,
            max: max_frame_bytes,
        });
    };
    // build the header, saying that a context follows it
    let header = match Header::new(
        MessageType::Queries,
        Flags::TRACE_CONTEXT,
        body_len,
        max_frame_bytes,
    ) {
        Ok(header) => header,
        Err(error) => return Err(error),
    };
    // lay the header down first and the context after it
    let mut bytes = pad_preamble(header.encode());
    let context = trace.encode();
    let mut index = 0;
    while index < TRACE_CONTEXT_LEN {
        bytes[HEADER_LEN + index] = context[index];
        index += 1;
    }
    Ok(RequestPreamble {
        bytes,
        len: MAX_REQUEST_PREAMBLE_LEN,
    })
}

/// The bytes ahead of a bundle's payload, with or without a read options section
///
/// A bundle with nothing to say about its reads is framed by [`RequestPreamble`] exactly as it
/// was before options existed, allocation free. One that carries a level, a deadline or tokens
/// has a section of variable length behind its header, which is what the second shape holds
/// ([F41](../../../docs/src/features/read-consistency.md)).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RequestHead {
    /// The fixed preamble alone
    Fixed(RequestPreamble),
    /// The preamble with a read options section after it
    Extended(Vec<u8>),
}

impl RequestHead {
    /// Get the bytes to write ahead of this bundle's payload
    #[inline]
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        match self {
            RequestHead::Fixed(preamble) => preamble.as_bytes(),
            RequestHead::Extended(bytes) => bytes,
        }
    }

    /// This head with a latency level named in its header's flags, or as it is for none
    ///
    /// Whatever sections follow the header, its flags are its third and fourth bytes, so the level is laid over a
    /// head already built, the whole frame's and a streamed opener's alike
    /// ([F173](../../../docs/src/features/latency-levels-on-the-wire.md)).
    ///
    /// # Arguments
    ///
    /// * `level` - The level the bundle names, if any
    #[must_use]
    pub fn with_latency(self, level: Option<LatencyLevel>) -> Self {
        match self {
            // the fixed preamble sets its own bits
            RequestHead::Fixed(preamble) => RequestHead::Fixed(preamble.with_latency(level)),
            // and an extended head's header is its first eight bytes
            RequestHead::Extended(mut bytes) => {
                let bits = LatencyLevel::flags(level).bits().to_le_bytes();
                bytes[2] |= bits[0];
                bytes[3] |= bits[1];
                RequestHead::Extended(bytes)
            }
        }
    }
}

/// Build the bytes that go ahead of a bundle of queries, with a trace context and read options
///
/// Passing no options, or empty ones, writes exactly what [`request_preamble_traced`] writes -
/// so a caller that has nothing to say about its reads pays nothing on the wire, and a peer
/// that never negotiated the section is never sent one.
///
/// # Arguments
///
/// * `trace` - The trace context to carry, if this caller is in a trace
/// * `options` - What the bundle says about its reads, if anything
/// * `payload_len` - The number of archived bytes that will follow this preamble
/// * `max_frame_bytes` - The largest frame the server will accept
///
/// # Errors
///
/// Fails if the frame would be larger than the server accepts, or the options carry more
/// tokens than a section may.
pub fn request_preamble_with(
    trace: Option<&TraceContext>,
    options: Option<&read::ReadOptions>,
    payload_len: usize,
    max_frame_bytes: u32,
) -> Result<RequestHead, ProtocolError> {
    // a bundle with no options is framed exactly as it was before they existed
    let Some(options) = options.filter(|options| !options.is_empty()) else {
        return request_preamble_traced(trace, payload_len, max_frame_bytes)
            .map(RequestHead::Fixed);
    };
    // the section and the context are both part of the body, so both count towards the length
    let section = options.encode()?;
    let trace_len = if trace.is_some() {
        TRACE_CONTEXT_LEN
    } else {
        0
    };
    let body_len = payload_len
        .checked_add(trace_len)
        .and_then(|len| len.checked_add(section.len()))
        .ok_or(ProtocolError::PayloadTooLarge {
            len: payload_len,
            max: max_frame_bytes,
        })?;
    // build the header, saying what follows it
    let mut flags = Flags::READ_OPTIONS;
    if trace.is_some() {
        flags = flags.union(Flags::TRACE_CONTEXT);
    }
    let header = Header::new(MessageType::Queries, flags, body_len, max_frame_bytes)?;
    // lay the header down, then the context, then the section, in flag bit order
    let mut bytes = Vec::with_capacity(HEADER_LEN + trace_len + section.len());
    bytes.extend_from_slice(&header.encode());
    if let Some(trace) = trace {
        bytes.extend_from_slice(&trace.encode());
    }
    bytes.extend_from_slice(&section);
    Ok(RequestHead::Extended(bytes))
}

/// Widen an encoded header into the buffer a request preamble is held in
///
/// `RequestPreamble` is one fixed size array whichever shape it holds, so an untraced preamble is
/// a header followed by bytes that are never written. This exists because neither `copy_from_slice`
/// nor array concatenation is const.
///
/// # Arguments
///
/// * `header` - The encoded header to widen
#[inline]
const fn pad_preamble(header: [u8; HEADER_LEN]) -> [u8; MAX_REQUEST_PREAMBLE_LEN] {
    // copy the header into the front and leave the rest alone
    let mut bytes = [0u8; MAX_REQUEST_PREAMBLE_LEN];
    let mut index = 0;
    while index < HEADER_LEN {
        bytes[index] = header[index];
        index += 1;
    }
    bytes
}

/// Read the preamble of a bundle of queries
///
/// This stops at the header rather than going on to decode a trace context, because the two are
/// separate reads: the header is what says whether a context is there at all, and the payload
/// after it has to land at the start of its own allocation to be accessed in place. A caller reads
/// this, checks [`Header::trace_len`], and reads a [`TraceContext`] if there is one.
///
/// # Arguments
///
/// * `raw` - The preamble bytes to read
/// * `max_frame_bytes` - The largest frame we are willing to allocate for
#[inline]
pub const fn decode_request(
    raw: &[u8; REQUEST_PREAMBLE_LEN],
    max_frame_bytes: u32,
) -> Result<Header, ProtocolError> {
    // check the header, then check that this frame is a bundle of queries and not something else
    match Header::decode(raw, max_frame_bytes) {
        Ok(header) => header.expect(MessageType::Queries),
        Err(error) => Err(error),
    }
}

/// Decode the header of any frame a client may send once it is connected
///
/// A bundle of queries, a topology subscription, an admin request, a stream's data frame, a
/// cancel, or an object operation; anything else is refused naming `Queries`, since that is what
/// a connection is for ([F39](../../../../docs/src/features/membership.md),
/// [F73](../../../../docs/src/features/bodies-across-frames.md),
/// [F75](../../../../docs/src/features/client-cancel.md),
/// [F80](../../../../docs/src/features/object-wire.md)). Whether a data frame, a cancel or an
/// object operation was allowed on this connection is the reader's to judge, from what the hello
/// granted.
///
/// # Arguments
///
/// * `raw` - The header bytes
/// * `max_frame_bytes` - The largest frame this server accepts
///
/// # Errors
///
/// Fails if the header is malformed, the frame too large, or the kind not one a client sends.
pub const fn decode_client_request(
    raw: &[u8; REQUEST_PREAMBLE_LEN],
    max_frame_bytes: u32,
) -> Result<Header, ProtocolError> {
    // check the header, then that the kind is one a client sends
    match Header::decode(raw, max_frame_bytes) {
        Ok(header) => match header.kind {
            MessageType::Queries
            | MessageType::Topology
            | MessageType::Admin
            | MessageType::Data
            | MessageType::Cancel
            | MessageType::ObjectOp
            | MessageType::ScanPage => Ok(header),
            _ => header.expect(MessageType::Queries),
        },
        Err(error) => Err(error),
    }
}

/// Read the preamble of any frame a server sends a client, without judging its type
///
/// A client reads the same fixed preamble for every frame that arrives and dispatches on the type
/// afterwards, so this stops one byte short of deciding what the frame is. Everything that is
/// wrong with a *header* is still an error here — a version we do not speak, a length past our
/// bound, a type byte that names nothing — because none of those depend on which type it turned
/// out to be.
///
/// # Arguments
///
/// * `raw` - The preamble bytes to read
/// * `max_frame_bytes` - The largest frame we are willing to allocate for
#[inline]
pub fn decode_server_frame(
    raw: &[u8; RESPONSE_PREAMBLE_LEN],
    max_frame_bytes: u32,
) -> Result<ServerFrame, ProtocolError> {
    // pull the header out of the front of the preamble and check it
    let mut header_bytes = [0u8; HEADER_LEN];
    header_bytes.copy_from_slice(&raw[..HEADER_LEN]);
    let header = Header::decode(&header_bytes, max_frame_bytes)?;
    // every frame a server sends carries a query id, so a shorter one cannot be one
    //
    // this check is only possible because the length counts everything after the header rather
    // than just the payload
    let rest_len = match header.body_len().checked_sub(QUERY_ID_LEN) {
        Some(rest_len) => rest_len,
        None => {
            return Err(ProtocolError::BodyTooShort {
                need: QUERY_ID_LEN,
                got: header.len,
            })
        }
    };
    // the query id sits between the header and whatever the rest of the body is
    let mut id_bytes = [0u8; QUERY_ID_LEN];
    id_bytes.copy_from_slice(&raw[HEADER_LEN..]);
    Ok(ServerFrame {
        header,
        query_id: Uuid::from_bytes(id_bytes),
        rest_len,
    })
}

/// Read the preamble of a single response
///
/// # Arguments
///
/// * `raw` - The preamble bytes to read
/// * `max_frame_bytes` - The largest frame we are willing to allocate for
#[inline]
pub fn decode_response(
    raw: &[u8; RESPONSE_PREAMBLE_LEN],
    max_frame_bytes: u32,
) -> Result<ResponseFrame, ProtocolError> {
    // read the fields every server frame has, then check that this one is a response
    let frame = decode_server_frame(raw, max_frame_bytes)?;
    let header = frame.header.expect(MessageType::Response)?;
    Ok(ResponseFrame {
        header,
        query_id: frame.query_id,
        // everything after a response frame's query id is its payload
        payload_len: frame.rest_len,
    })
}
