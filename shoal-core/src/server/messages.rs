//! The different messages that can be sent in shoal

use bytes::Bytes;
use kanal::AsyncSender;
use rkyv::util::AlignedVec;
use tracing::Span;
use uuid::Uuid;

use std::sync::Arc;

use super::request_body::RequestBody;
use super::shard::ShardContact;
use super::stage_profile::{StageStamps, Stamp};
use super::shard::inbox::{LoadLevel, Placement, QueueLevel};
use crate::server::database::ShoalDatabase;
use crate::shared::levels::{LatencyLevel, RequestKind};
use crate::shared::protocol::read::{ReadLevel, SessionToken};
use crate::shared::responses::{Response, ResponseError};
use crate::shared::row_ref::RowRef;
use crate::shared::traits::QuerySupport;

/// How one query, or one share of it, is to be served as a read
///
/// Resolved once on the coordinator and carried unchanged to the shard that executes the
/// query, whether over the mesh or over a forward
/// ([F41](../../../docs/src/features/read-consistency.md)). A write carries one too, since the
/// deadline, the attempt and the slot are the bundle's and not the read's; its level and tokens
/// are ignored.
#[derive(Debug, Clone)]
pub struct ReadPlan {
    /// The level this read is served at
    pub level: ReadLevel,
    /// When the bundle stops waiting for an answer
    pub deadline: Stamp,
    /// The committed lower bounds this read has to be served past, on the tablets it names
    ///
    /// Shared rather than cloned: every share of a bundle's query holds the same tokens. An
    /// `Arc` and never an `Rc`: a share's plan is cloned on the coordinator and dropped on the
    /// shard that ran it, so the count is touched from two threads
    /// ([Resolved #133](../../../docs/src/appendix/resolved/read-plan-rc-across-shards.md)).
    pub tokens: Arc<[SessionToken]>,
    /// Which slot of the coordinator's gather this share fills, if the query was split
    pub slot: u16,
    /// Which attempt at the bundle this is, so a late share is told apart by identity
    pub attempt: u64,
    /// Whether the barrier and the token waits have already been served for this read
    ///
    /// Set once the wait task has posted its outcome, so a read parked on a disk load after
    /// its barrier never waits twice.
    pub ready: bool,
}

impl ReadPlan {
    /// A plan that waits on nothing: a `One` read with no tokens, at a deadline
    ///
    /// # Arguments
    ///
    /// * `deadline` - When the bundle stops waiting
    #[must_use]
    pub fn one(deadline: Stamp) -> Self {
        ReadPlan {
            level: ReadLevel::One,
            deadline,
            tokens: Arc::from(Vec::new()),
            slot: 0,
            attempt: 0,
            ready: false,
        }
    }

    /// Whether this read has a barrier or a token wait ahead of it
    #[must_use]
    pub fn needs_wait(&self) -> bool {
        self.level == ReadLevel::Quorum || !self.tokens.is_empty()
    }
}

/// The level a landed read's marking waits behind: the lowest of the queries it released, Standard if none is lower,
/// so the marking is taken after every one of them replays and no partition is evicted under them
/// ([Resolved #546](../../../docs/src/appendix/resolved/waits-raised-to-their-waiters.md))
///
/// # Arguments
///
/// * `released` - The queries the read released, each with its metadata
#[must_use]
pub fn released_behind<Q>(released: &[(QueryMetadata, Q)]) -> LatencyLevel {
    // Standard, where the marking always waited, or a lower level a released query waits at
    released
        .iter()
        .map(|(meta, _)| meta.latency)
        .fold(LatencyLevel::Standard, |lowest, level| if level.index() > lowest.index() { level } else { lowest })
}

/// The metadata about a query from a client
#[derive(Debug, Clone)]
pub struct QueryMetadata {
    /// The id of the client this query came from
    pub client: Uuid,
    /// The id for this query
    pub id: Uuid,
    /// This queries index in the queries vec
    pub index: usize,
    /// Whether this is the last query in a query bundle
    pub end: bool,
    /// The shard collecting this queries responses if it was split across shards
    ///
    /// A query naming partitions on several shards is answered in pieces, and the
    /// client is owed exactly one response for it, so those pieces go back to the
    /// shard that split it instead of straight to the client. `None` means this query
    /// is answered by one shard alone and needs no collecting.
    pub gather: Option<ShardContact>,
    /// The span this query and everything it causes hangs off
    ///
    /// **This must never be an empty span.** `#[instrument(parent = &meta.span, ...)]` with an
    /// empty parent does not produce an orphan - `tracing` turns a `None` parent into
    /// `Attributes::new_root`, so every span downstream of it silently starts a *new trace*
    /// ([Resolved #89](../../../docs/src/appendix/resolved/fragmented-query-traces.md)). It is
    /// opened per query in `Coordinator::send_to_shard`, under the request span the socket read
    /// opened, and carried unchanged across every channel hop from there.
    pub span: Span,
    /// When this query reached each stage of its journey through shoal
    ///
    /// A zero sized type unless the `stage-profile` feature is on, which is what lets this
    /// ride along in the response tuples without a `#[cfg]` at every site that builds one.
    pub stamps: StageStamps,
    /// A partition this execution must answer without reading from disk
    ///
    /// Set only when a load for that partition failed, so the replay that failure releases
    /// answers from what is resident instead of asking for the same read that just failed.
    /// It has to travel with the query rather than sit on the table, because a failed load
    /// releases several queries at once and each of them consumes the exemption separately.
    ///
    /// This is server side state on a server side struct - it never reaches a client.
    pub skip_disk: Option<u64>,
    /// The failure this query must answer with instead of the rows it could not read
    ///
    /// Set when a read this query was parked on gave up. It travels with the query rather than
    /// being answered on the spot because the query may still be parked on *another* partition:
    /// answering here would put a second response at an index that already has one. It is
    /// applied where this query finally produces a response, which happens exactly once.
    pub failed: Option<ResponseError>,
    /// How this query is served as a read, and which attempt and slot it answers under
    pub read: ReadPlan,
    /// Whether a peer forwarded this query, so its answer is owed on a peer connection
    ///
    /// What lets a refusal by name go back as a frame of its own for the origin to act on,
    /// rather than as a response only a client could read
    /// ([F45](../../../docs/src/features/replica-migration.md)).
    pub from_peer: bool,
    /// The latency level this query runs at: the one its bundle named, or a bundle's default
    ///
    /// Resolved on the coordinator, or from a forward's preamble, and carried to every shard and task the query
    /// reaches, so its messages wait in their inbox at its level and its partition reads and read barrier run in its
    /// level's task queue ([F174](../../../docs/src/features/latency-levels-in-the-shard.md)).
    pub latency: LatencyLevel,
    /// When this server received the query, in milliseconds since the epoch
    ///
    /// A write whose identity its group has forgotten but that reached a server within
    /// seconds of being minted cannot be a late retry, so it is refused retriably rather than
    /// as expired ([#180](../../../docs/src/appendix/resolved/first-write-past-identity-memory.md)).
    pub received_ms: u64,
    /// When this metadata was made, which is when its query was routed: what the shard that takes it
    /// counts its wait from, in a `loop-profile` build alone (O140)
    #[cfg(feature = "loop-profile")]
    pub queued: std::time::Instant,
}

impl QueryMetadata {
    /// Create a new query metadata object
    ///
    /// # Arguments
    ///
    /// * `client` - The id for this client
    /// * `id` - The id of this query
    /// * `index` - The index for this query in a bundle of queries
    /// * `end` - Whether this is the last query in a bundle or not
    /// * `gather` - The shard collecting this queries responses if it was split
    /// * `span` - The span this query and everything it causes hangs off
    /// * `stamps` - The stage timings for the bundle this query arrived in
    pub fn new(
        client: Uuid,
        id: Uuid,
        index: usize,
        end: bool,
        gather: Option<ShardContact>,
        span: Span,
        stamps: StageStamps,
    ) -> Self {
        QueryMetadata {
            client,
            id,
            index,
            end,
            gather,
            span,
            stamps,
            // a query starts out with no reason to skip a read, since only a load that has
            // already failed can give it one
            skip_disk: None,
            // and with nothing to report, since nothing has failed yet
            failed: None,
            // a plan that waits on nothing and never expires, until the coordinator sets one
            read: ReadPlan::one(Stamp::now().plus_nanos(u64::MAX / 4)),
            // a bundle's default, until the coordinator resolves the level its bundle named (F174)
            latency: LatencyLevel::Standard,
            from_peer: false,
            // metadata is made where a query is received, so now is when it arrived
            received_ms: crate::server::control::stats::now_ms(),
            #[cfg(feature = "loop-profile")]
            queued: std::time::Instant::now(),
        }
    }

    /// Create query metadata that is not being profiled
    ///
    /// Every query the server routes carries the stamps of the bundle it arrived in, so this
    /// is only for callers that build metadata outside that path — tests, and the replay of a
    /// query that was parked before the profile existed. The stamps it makes are based at
    /// now, so a record built from them measures from here rather than from the socket read.
    ///
    /// # Arguments
    ///
    /// * `client` - The id for this client
    /// * `id` - The id of this query
    /// * `index` - The index for this query in a bundle of queries
    /// * `end` - Whether this is the last query in a bundle or not
    /// * `gather` - The shard collecting this queries responses if it was split
    /// * `span` - The span this query and everything it causes hangs off
    pub fn untimed(
        client: Uuid,
        id: Uuid,
        index: usize,
        end: bool,
        gather: Option<ShardContact>,
        span: Span,
    ) -> Self {
        QueryMetadata::new(
            client,
            id,
            index,
            end,
            gather,
            span,
            StageStamps::new(Stamp::now()),
        )
    }
}

/// What a strong or session read waited on, for the shard's counters and the read's stamps
#[derive(Debug, Clone, Copy, Default)]
pub struct ReadWaits {
    /// How many barriers were obtained, one per group the read touched
    pub barriers: u64,
    /// How many of them were asked of a leader elsewhere
    pub barrier_hops: u64,
    /// Nanoseconds spent obtaining barriers
    pub barrier_ns: u64,
    /// Nanoseconds spent waiting for this replica to apply through them, or past a token
    pub apply_ns: u64,
    /// Whether a token's lower bound was waited past
    pub session: bool,
}

/// How to turn a borrowed reply into the bytes a client is sent
///
/// A reply built out of rows the table is still holding has to be serialized before that borrow
/// ends, and only the generated response enum knows which variant the rows belong in. So the
/// derive hands one of these down into the table, which calls it while the rows are still where
/// it found them.
/// The lifetime is universal on purpose: the rows a reply borrows live only as long as the scan
/// that found them, and a sealer bound to one particular borrow could not be called with the one
/// the scan actually produces.
pub type SealReply<P> =
    for<'row> fn(Response<RowRef<'row, P>>) -> Result<AlignedVec<16>, rkyv::rancor::Error>;

/// What a query produced, and whether it is still a value or already bytes
///
/// A get whose partitions are all resident is answered out of the rows the shard already holds
/// rather than out of copies of them ([O2](../../../docs/src/appendix/optimizations.md)). Those
/// rows cannot outlive the scan that found them, so the table serializes the reply itself and
/// hands back the bytes. Every other answer is still a value, because it has somewhere else to
/// be first: a share has to be merged, and a parked get has to be picked back up.
#[derive(Debug)]
pub enum Answer<R> {
    /// Serialized where the rows lay, and never copied out of it
    ///
    /// The stamps that come with this already carry `exec_done` and `replied`, because the
    /// serialize those bracket happened inside the table rather than in `Shard::reply`.
    Sealed(AlignedVec<16>),
    /// An answer that is still a value, for a share to merge or a client to be answered with
    Open(R),
}

/// Whether an answer is whole or one shard's share of a split query
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyKind {
    /// A whole answer, which a client relay frames as a response
    Whole,
    /// One shard's share of a query another node split, which a peer relay frames as a share
    Share,
    /// A topology frame for a subscribed client, at this map version
    ///
    /// The bytes are the frame's JSON and the id is nil, since a push answers no query. A client
    /// relay writes only the newest of the ones queued to it, since an older topology is worth
    /// nothing once a newer one exists ([F39](../../../docs/src/features/membership.md)).
    Topology {
        /// The map version the frame carries
        version: u64,
    },
    /// The answer to an admin request, under the id the client sent it with
    ///
    /// The bytes are the response's JSON.
    Admin,
    /// A refusal of a forwarded query by a node that no longer serves its tablet
    ///
    /// The bytes are the error payload, which a peer relay frames as a forwarded error so the
    /// origin can send the query to another holder; never queued to a client relay
    /// ([F45](../../../docs/src/features/replica-migration.md)). Since
    /// [Resolved #362](../../../docs/src/appendix/resolved/unreadable-bundle-ends-its-connection.md)
    /// also a forward whose body this node cannot read, its payload's code `InvalidRequest`, which
    /// the origin answers its client with by name rather than sending elsewhere.
    Stale,
    /// A refusal of a client's stream by the connection that read its opener
    ///
    /// The bytes are the message and the id is the stream's; a client relay writes it as an error
    /// frame naming that id, and it is never queued to a peer relay
    /// ([F73](../../../docs/src/features/bodies-across-frames.md)).
    Refused {
        /// What class of refusal it is
        code: crate::shared::protocol::error::ErrorCode,
    },
    /// A refusal of the connection itself, which ends it
    ///
    /// The bytes are the message and the id is nil, since what is refused names no query: a bundle
    /// whose body does not validate. A client relay writes it as an error frame and then ends the
    /// connection; it is never queued to a peer relay
    /// ([Resolved #362](../../../docs/src/appendix/resolved/unreadable-bundle-ends-its-connection.md)).
    Fail {
        /// What class of refusal it is
        code: crate::shared::protocol::error::ErrorCode,
    },
    /// The client cancelled the bundle this reply's id names: no bytes, an instruction
    ///
    /// Sent by the shard coordinating the connection once it has recorded the cancel. A client
    /// relay takes every unwritten answer of the bundle's arrivals below `before` out of what it
    /// owes, cuts a streamed one it has begun, and writes the one `Cancelled` error frame the
    /// cancel is answered with; it is never queued to a peer relay
    /// ([F75](../../../docs/src/features/client-cancel.md)).
    Cancel {
        /// Every answer of the bundle at an attempt below this is cancelled
        before: u64,
    },
    /// The answer to a page of a scan, under the page's id
    ///
    /// The bytes are the answer's head and sections after its id, which a client relay frames as
    /// a `ScanAnswer`; its body rides beside them as its parts ([`Reply::range`]), each root where
    /// its page left it and holding the page's draw, which the relay writes as the data frames
    /// that follow. Never queued to a peer relay
    /// ([F144](../../../docs/src/features/scan-pages-on-the-wire.md)).
    Scan {
        /// The latency level its page was read at, which decides whether its frames are paced to Bulk's share of
        /// their link ([F177](../../../docs/src/features/latency-levels-at-a-link.md))
        latency: LatencyLevel,
    },
    /// The answer to an object operation, under the operation's id
    ///
    /// The bytes are the answer's body after its id, its head and its tail, which a client relay
    /// frames as an `ObjectAnswer`; ~~then a read's range, the bytes after the first `head`~~ a
    /// read's range rides beside them as its parts ([`Reply::range`]), which the relay writes as
    /// the data frames that follow
    /// ([F109](../../../docs/src/features/reads-from-stripe-buffers.md)).
    /// Never queued to a peer relay ([F80](../../../docs/src/features/object-wire.md)).
    Object,
}

impl ReplyKind {
    /// Whether this is a Bulk scan's answer, the one answer whose frames are paced to its link's share: a
    /// Standard or Critical scan's, an object's and a long answer's go at the link's speed
    /// ([F147](../../../docs/src/features/scan-link-pace.md),
    /// [F177](../../../docs/src/features/latency-levels-at-a-link.md))
    #[must_use]
    pub const fn is_bulk_scan(&self) -> bool {
        matches!(
            self,
            ReplyKind::Scan {
                latency: LatencyLevel::Bulk
            }
        )
    }
}

/// An answer on its way to the relay that writes it
///
/// Every shard holds a channel of these to every connection's write relay, and whichever shard
/// answers a query hands its bytes down that channel. The index and the end flag travel beside
/// the bytes rather than inside them: a client relay never needs them, since a response frame
/// carries only the query id, but a peer relay frames an answer by bundle and index and cannot
/// read the index out of an archive it did not write without validating it
/// ([F38](../../../docs/src/features/inter-node-transport.md)).
#[derive(Debug)]
pub struct Reply {
    /// The bundle the answered query arrived in
    pub id: Uuid,
    /// The index the answer is owed under
    pub index: usize,
    /// Whether the answered query was the last of its stream
    pub end: bool,
    /// Whether this is a whole answer or a share
    pub kind: ReplyKind,
    /// The span the answer is written under
    pub span: Span,
    /// When the query reached each stage, and its index
    pub stamps: StageStamps,
    /// The answer, sealed
    pub archived: AlignedVec,
    /// A read's range of an object, as the parts its stripes were read in, which a client relay
    /// writes as data frames after the answer; empty for every other reply
    /// ([F109](../../../docs/src/features/reads-from-stripe-buffers.md))
    pub range: crate::server::objects::RangeParts,
    /// The attempt at the bundle this answers, which a peer relay echoes on the answer head
    pub attempt: u64,
    /// The slot of the origin's gather a share fills, echoed the same way
    pub slot: u16,
    /// The session token a committed write minted, for a client that asked for one
    ///
    /// Written ahead of the payload by a relay whose connection negotiated the section, and
    /// dropped by one that did not ([F41](../../../docs/src/features/read-consistency.md)).
    pub token: Option<crate::shared::protocol::read::SessionToken>,
    /// The node leading the group the token names, when the write was proposed through it from
    /// this one: written after the token to a client that asked for leader hints, so it sends
    /// that group's next writes there ([F74](../../../docs/src/features/client-routing.md))
    pub leader: Option<crate::shared::identity::NodeId>,
    /// The kind of query this answers, as an index into the node's query figures, when the
    /// answer's own bytes are not this node's to read
    ///
    /// Set only for a forwarded query's whole answer, which is a peer's bytes passed to the
    /// client unvalidated; every other answer was sealed here and its kind is read off it
    /// ([F65](../../../docs/src/features/query-figures-home-tab.md)).
    pub op: Option<u8>,
}

impl Reply {
    /// How many bytes the reply is: its archive and a read's range
    #[must_use]
    pub fn size(&self) -> u64 {
        self.archived.len() as u64 + self.range.len()
    }
}

/// What a peer link learned, delivered into the shard that owns it
///
/// Built by the link task on the shard's own executor and sent over the shard's own channel,
/// so the shard handles it between two of its other messages like anything else.
#[derive(Debug)]
pub enum PeerEvent {
    /// A link event: up, down, or a frame the peer sent back
    Link(crate::server::peer::LinkEvent),
    /// The deadline sweep, run by a timer task on the shard
    Tick,
}

/// The messages that can be sent over of node local mesh
///
/// # Safety
///
/// The Partition variant must never be sent across threads. In order to
/// prevent that only loaders should ever create Partition variant. Loaders
/// should also refrain from have any channel other then to their local shard.
///
/// The same holds for every variant a tablet group sends its own shard - `Apply`, `Proposed`,
/// `Replication`, `GroupUp`, `GroupsDown`, `WalSealed`, `SegmentCompacted`,
/// `CheckpointWritten`, `ReplicationView` and `ReplicationVerb`: they carry responders, oneshots
/// and `Raft` handles that belong to one executor, and only a task on that shard's executor
/// ever builds one ([F40](../../../docs/src/features/replication.md)). `Comms::broadcast`
/// never sees them.
pub enum ServerMsg<D: ShoalDatabase>
where
    <D::ClientType as QuerySupport>::QueryKinds: Clone,
{
    /// Install a newer tablet map, pushed whole by the control plane
    ///
    /// A shard swaps its map and rebuilds its ring between two messages, so nothing ever routes
    /// against half a map; a version at or below the installed one is ignored
    /// ([F39](../../../docs/src/features/membership.md)).
    Map(std::sync::Arc<crate::server::map::TabletMap>),
    /// Tell this shard about a new client
    NewClient {
        /// This clients id
        client: Uuid,
        /// The channel to send responses for this client on
        client_tx: AsyncSender<Reply>,
        /// Who the connection authenticated as, if it did, which the shard coordinating it holds
        /// to the grants in force ([F77](../../../docs/src/features/authorization.md)), and judges each message it
        /// names Critical by where it drains it
        /// ([item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md))
        principal: Option<String>,
    },
    /// A client cancelled a bundle it sent on this connection
    ///
    /// Sent by a client relay to the shard coordinating its connection, on the same channel as
    /// the bundles it read, so it is drained behind every arrival of the bundle it came after; a
    /// peer relay sends one for a peer's cancel, naming the forwarded attempts it covers. The
    /// shard records it on the node's board, passes it to every node it forwarded shares of the
    /// bundle to, and tells the connection's write relay to stop
    /// ([F75](../../../docs/src/features/client-cancel.md)).
    Cancel {
        /// The connection the cancelled bundle arrived on
        client: Uuid,
        /// The bundle
        bundle: Uuid,
        /// The attempt bound a peer named, or none for a client's cancel, which takes as its bound every attempt
        /// the shard minted before it drained it
        /// ([Resolved #511](../../../docs/src/appendix/resolved/cancel-bounded-at-arrival.md))
        before: Option<u64>,
    },
    /// Tell this shard a client has gone away, so its channel can be dropped
    ///
    /// Broadcast by the acceptor once a connection's read relay has ended, whether the client
    /// closed cleanly or sent something the relay refused. Before this existed every shard held
    /// every connection's channel for as long as the process ran
    /// ([Resolved #32](../../../docs/src/appendix/resolved/disconnected-client-cleanup.md)).
    ///
    /// Fenced in its inbox behind the lowest level its connection relayed, so it follows every bundle the connection
    /// sent: a bundle judged after its principal is forgotten would be judged by no grant
    /// ([F174](../../../docs/src/features/latency-levels-in-the-shard.md)).
    ClientGone {
        /// The connection
        client: Uuid,
        /// The lowest level it relayed
        behind: LatencyLevel,
    },
    /// A client asked for the topology and every change to it
    ///
    /// Sent to the shard that accepted the connection alone, which answers with the current map's
    /// frame and pushes every newer one it installs. A peer relay never sends this, so a peer
    /// connection is never subscribed ([F39](../../../docs/src/features/membership.md)).
    Subscribe {
        /// The client
        client: Uuid,
    },
    /// A client sent an admin request over its connection
    ///
    /// Sent to the shard that accepted the connection alone. A read is answered by the control
    /// thread's applied state; a mutation is refused here unless the principal is one the
    /// committed policy names, and proposed through the control thread otherwise
    /// ([F39](../../../docs/src/features/membership.md)).
    Admin {
        /// The client
        client: Uuid,
        /// The id the client sent it under, which its answer carries
        id: Uuid,
        /// Who the connection authenticated as, if it did
        principal: Option<String>,
        /// What is asked
        request: crate::shared::protocol::admin::AdminRequest,
    },
    /// A bundle forwarded by another node, still in the buffer it arrived in
    ///
    /// The peer listener read it in three pieces and judged every length; what it could not
    /// judge - offsets against the bundle, the bundle's own bytes - the shard that receives this
    /// validates before anything is routed, since a process boundary trusts nothing it did not
    /// check itself ([F38](../../../docs/src/features/inter-node-transport.md)).
    Forward {
        /// The peer connection this arrived on, which is the client every answer goes to
        conn: Uuid,
        /// The node that forwarded it
        origin: crate::shared::identity::NodeId,
        /// The bundle's fixed fields
        preamble: crate::shared::protocol::peer::ForwardPreamble,
        /// Which queries of it this node answers, and on which shards
        entries: Vec<crate::shared::protocol::peer::ForwardEntry>,
        /// The bundle's bytes
        data: RequestBody,
        /// When the last byte of it came off the socket
        base: Stamp,
        /// Whether its lane's hello granted [`CAP_NAMED_BUNDLES_V1`](crate::shared::protocol::peer::CAP_NAMED_BUNDLES_V1):
        /// a bundle of a build before item 453 is refused, never read as this build's
        named: bool,
    },
    /// Something a peer link owned by this shard learned
    Peer(PeerEvent),
    /// Drive a snapshot stream of this many bytes at a peer, for the bounded-bytes test
    BulkProbe {
        /// The peer to stream at
        node: crate::shared::identity::NodeId,
        /// How many payload bytes to stream
        bytes: u64,
    },
    /// Report what this shard's peer links look like
    Transport(std::sync::mpsc::Sender<crate::server::peer::ShardTransportView>),
    /// Hold this shard's loop for so many milliseconds, for a test of the admission bound
    ///
    /// The loop sleeps and its queue grows behind it, which is what a shard that has fallen
    /// behind looks like from the mesh
    /// ([Resolved #15](../../../docs/src/appendix/resolved/shard-mesh-admission.md)).
    Hold(u64),
    /// Keep this shard's queue from draining until this instant, for a test of what waits on one
    ///
    /// The shard pauses briefly on it, as though it were work, and sends it back behind whatever
    /// else is queued, so the queue always holds one more message and never grows past it: a
    /// shard under a load that never lets up
    /// ([Resolved #36](../../../docs/src/appendix/resolved/staged-tail-deadline.md)).
    Busy(std::time::Instant),
    /// A message from a client
    Client {
        /// This peers id
        peer: Uuid,
        /// The root span every span this bundle produces hangs off
        ///
        /// Opened by the relay when the last byte of the frame came off the socket, rather than
        /// here, so the trace starts where the request does. It is carried rather than entered:
        /// the relay task and the shard that handles this are different tasks on different
        /// threads, and `tracing`'s ambient span does not cross either boundary.
        span: Span,
        /// The raw data for our request
        ///
        /// This is a [`RequestBody`] rather than a bare buffer because the bytes in it are
        /// never written twice: the read that fills it is the only way one can be built, and
        /// that is what lets the relay hand a reader memory it has not zeroed first.
        data: RequestBody,
        /// When the last byte of this request came off the socket
        ///
        /// Every stage offset a query in this bundle records is measured from here, since
        /// this is the first moment the server knows the bundle exists.
        base: Stamp,
        /// What the bundle said about how its reads are served, if it said anything
        /// ([F41](../../../docs/src/features/read-consistency.md))
        options: Option<crate::shared::protocol::read::ReadOptions>,
        /// The latency level the bundle named in its header, if it named one
        /// ([F173](../../../docs/src/features/latency-levels-on-the-wire.md))
        latency: Option<crate::shared::levels::LatencyLevel>,
    },
    /// A bundle the object layer built on this shard, routed as a client's is but past the front
    /// door, its answers going to the shard's object lane
    ///
    /// The one way a bucket's generated tables are written: the bundle is built here, by the
    /// object task an operation started, and never read off a socket, so a client cannot name one
    /// ([F80](../../../docs/src/features/object-wire.md)). Never crosses a thread: it is sent to
    /// the shard whose task built it.
    Internal {
        /// The object lane the answers go to
        client: Uuid,
        /// The span of the object operation this query serves
        span: Span,
        /// The bundle's archive, aligned for in place access
        body: Bytes,
        /// The read level and deadline the query is served under
        options: Option<crate::shared::protocol::read::ReadOptions>,
        /// The latency level of the object operation it serves, judged where the operation's grant was,
        /// which it is placed and routed at ([F179](../../../docs/src/features/latency-levels-in-the-object-store.md))
        latency: LatencyLevel,
    },
    /// One page of a scan a client's connection read
    ///
    /// Handed to the shard coordinating the connection, which judges it, draws for it and asks
    /// the executor hosting its lowest tablet to read it
    /// ([F144](../../../docs/src/features/scan-pages-on-the-wire.md)).
    ScanFrame {
        /// The connection
        client: Uuid,
        /// The page's span
        span: Span,
        /// The page
        page: Box<crate::shared::protocol::scan::ScanPage>,
    },
    /// A page of a scan this shard coordinated was answered or given up, posted by its task (F144)
    ScanServed(Box<crate::server::shard::scan::Served>),
    /// What this shard's split reads are, or a stop of one, asked by the shard an admin request reached
    /// ([F192](../../../docs/src/features/running-operations.md))
    Running(Box<crate::server::shard::running::RunningCall>),
    /// What a table's largest or busiest partitions here are, asked by the shard an admin request reached or by
    /// this shard's own work for one ([F193](../../../docs/src/features/hot-partitions.md))
    Partitions(Box<crate::server::shard::partitions::PartitionsCall>),
    /// What this shard holds and counts, asked by the shard a read of a standalone node's figures reached
    /// ([F182](../../../docs/src/features/standalone-stats.md))
    Figures(kanal::Sender<crate::server::replication::ShardReplication>),
    /// An object operation a client's connection read, with a put's bytes once they are all in
    ///
    /// Handed to the shard coordinating the connection, which checks the bucket and its grant and
    /// starts the operation's task ([F80](../../../docs/src/features/object-wire.md)). Never
    /// crosses a thread: the reservation it carries belongs to this shard's assembly budget.
    Object {
        /// The connection
        client: Uuid,
        /// The operation's span
        span: Span,
        /// The operation
        op: Box<crate::shared::protocol::object::ObjectOp>,
        /// A put's bytes, a write's or an append's, assembled whole
        data: Option<Bytes>,
        /// The assembly budget a put's bytes still hold, given back when the operation is done
        hold: Option<crate::server::shard::Reservation>,
        /// A put past its pool's inline threshold: its bytes, as the client's frames bring them
        /// ([F86](../../../docs/src/features/replicated-pools.md))
        stream: Option<kanal::AsyncReceiver<Vec<u8>>>,
    },
    /// A query to execute, still in the buffer it arrived in
    ///
    /// This carries bytes rather than a query because the coordinator never builds one: it
    /// validates the bundle, routes every query in it by the scalars in its archive, and hands
    /// each shard the buffer plus enough to find its own query inside it
    /// ([F26](../../../docs/src/features/archive-routed-requests.md)). The shard that executes
    /// the query is the shard that pays for deserializing it, which is what keeps a bundle of
    /// wide rows from being copied twice on the one core every request passes through.
    Query {
        /// The metadata about a query
        meta: QueryMetadata,
        /// The bundle this query arrived in, shared with every shard it was routed to
        ///
        /// A [`Bytes`] rather than a [`crate::server::request_body::RequestBody`] because a
        /// bundle naming partitions on several shards is held by all of them at once, and
        /// cloning one of these is a refcount rather than a copy of the bundle.
        body: Bytes,
        /// Which query in that bundle this is
        offset: usize,
        /// The partition keys this shard owns, when the query was narrowed to a subset
        ///
        /// `None` means answer the query as it stands, which is what every write needs - a
        /// write names its partition in a field the narrowing does not reach, so narrowing one
        /// would be both wrong and unnecessary.
        keys: Option<Vec<u64>>,
    },
    /// A query being run again, after the partition it was parked on was read
    ///
    /// This is the other way a query reaches [`crate::server::shard::Shard::handle_query`], and
    /// it carries a query rather than bytes because there is no longer a bundle to read one out
    /// of: the query was decoded when it first arrived, narrowed to the partition it blocked
    /// on, and parked there. Decoding it a second time is neither possible nor wanted, which is
    /// why this is a variant of its own rather than an arm of [`ServerMsg::Query`] - the
    /// difference between the two is exactly which costs have already been paid.
    ///
    /// A released query never leaves the shard that parked it.
    Released {
        /// The metadata about the query being run again
        meta: QueryMetadata,
        /// The query, as it was when it was parked
        query: <D::ClientType as QuerySupport>::QueryKinds,
    },
    /// One shards share of a query that was split across several shards
    ///
    /// This travels from the shard that executed a piece of a query back to the shard
    /// that split it, which merges the pieces and answers the client once.
    Gathered {
        /// The metadata for the query this is part of the answer to
        meta: QueryMetadata,
        /// This shards share of the answer
        response: <D::ClientType as QuerySupport>::ResponseKinds,
        /// Whether the share is a failure, which fails its slot at once
        /// ([F41](../../../docs/src/features/read-consistency.md))
        failed: bool,
    },
    /// A partition loaded from disk. This can never be sent across threads!
    Partition(LoadedPartitionKinds<D>),
    /// A partition that could not be loaded from disk
    ///
    /// A load completing is the only thing that drains a tables `blocked` map, so a load that
    /// fails has to say so rather than simply not arriving - otherwise every query parked on
    /// that partition waits for a message that will never be sent, and so does its client.
    ///
    /// The failure it carries is what the *client* is told, which is deliberately less than
    /// what is logged: the loader is where the context is richest and it logs the path and the
    /// errno, while this carries only a class and a line naming the table and partition. A
    /// pruned partition carries no failure at all, because a partition that really is gone is
    /// answered correctly by finding nothing.
    PartitionLoadFailed {
        /// The span of the read that gave up
        ///
        /// The queries this releases are linked to it rather than parented to it: a read serves
        /// every query parked on its partition, so it belongs to none of them alone.
        span: Span,
        /// The table the partition that could not be read belongs to
        table: D::TableNames,
        /// The partition that could not be read
        partition_id: u64,
        /// What the queries parked on it should answer with, if this was a failure at all
        error: Option<ResponseError>,
        /// The level of the read that gave up, whose answer this waits in its inbox at: the highest of everything
        /// parked on it (F174, Resolved #513 and #514)
        level: LoadLevel,
    },
    /// Some data has been flushed to storage
    ///
    /// This carries no position. The writer tracks its own durable watermark in
    /// state shared with its detached IO tasks, which is correct the instant an IO
    /// completes rather than whenever the shard happens to drain its channel. This
    /// message exists purely to wake the shard up so it runs `handle_flushed`.
    ///
    /// Its *arrival* is load-bearing: the shard only sweeps its tables for newly
    /// durable responses when one of these has landed, so every advance of a durable
    /// watermark has to be followed by one of these. See the invariants on
    /// `docs/src/features/flushed-sweep-gate.md` before adding a path that moves a
    /// watermark.
    DataFlushed,
    /// Mark some partitions as evictable
    MarkEvictable {
        generation: u64,
        table: D::TableNames,
        partitions: Vec<u64>,
        /// The lowest level of the queries a landed read released before it, which it is taken after, so no partition
        /// is listed for eviction before its released queries replay
        /// ([Resolved #546](../../../docs/src/appendix/resolved/waits-raised-to-their-waiters.md))
        behind: LatencyLevel,
    },
    /// Make this shard fail, for a test of what the cluster does about a dead shard
    ///
    /// The shard's loop returns an error, which the pool and the control plane both hear of
    /// exactly as they would for any other death ([F39](../../../docs/src/features/membership.md)).
    Fail,
    /// A batch of committed entries a tablet group's state machine hands the loop to apply
    ///
    /// Sent by the group's `GroupMachine` from openraft's state machine worker and never by
    /// anything else; the loop applies every entry in order to the table it names, answers its
    /// responder, and fires `done` once the batch is through
    /// ([F40](../../../docs/src/features/replication.md)). Never crosses a thread: it carries
    /// responders and a oneshot that belong to this shard's executor.
    Apply {
        /// The group
        group: crate::shared::identity::GroupId,
        /// The entries, each with the responder a proposer is waiting on, if one is
        entries: Vec<openraft::storage::EntryResponder<crate::server::replication::DataConfig>>,
        /// Fired once the batch is through, or with why it was let go unapplied (item 288)
        done: futures_channel::oneshot::Sender<Result<(), String>>,
    },
    /// A proposal this shard made resolved, and this is what the group answered
    ///
    /// Posted by the task that awaited the group's `client_write`, so the loop answers the
    /// client between two of its other messages ([F40](../../../docs/src/features/replication.md)).
    Proposed {
        /// The metadata of the write
        meta: QueryMetadata,
        /// The table it named
        table: D::TableNames,
        /// The tablet its key hashed to, which its token names
        tablet: u16,
        /// The group it went through, if admission let it that far
        group: Option<crate::shared::identity::GroupId>,
        /// What the group answered, or why it could not
        outcome: crate::server::replication::proposal::ProposalOutcome,
        /// How many bytes were held pending for it
        bytes: usize,
        /// The leader on another member it was proposed through, if it hopped
        /// ([F74](../../../docs/src/features/client-routing.md))
        hop: Option<crate::shared::identity::ShardAddr>,
    },
    /// A replication request a peer sent this shard over the replication lane
    ///
    /// The listener read the frame and judged its lengths; the shard hands it to the group the
    /// head names, or runs the proposal it carries, and writes the answer back through `reply`
    /// ([F40](../../../docs/src/features/replication.md)).
    Replication {
        /// The peer that sent it
        origin: crate::shared::identity::NodeId,
        /// The request's fixed fields
        head: crate::shared::protocol::peer::ReplicateRequestHead,
        /// Its payload
        payload: Vec<u8>,
        /// The wire version the payload is encoded at, from the frame's header
        /// ([F48](../../../docs/src/features/rolling-compatibility.md))
        version: u8,
        /// Where the answer goes: the connection's write relay
        reply: AsyncSender<crate::server::peer::ReplicateReply>,
    },
    /// A replication lane another executor accepted, for a slot this shard hosts
    ///
    /// Its hello named the slot, and the shard that accepted it gave the connection up whole,
    /// before any request was read, so this shard reads and applies every append on it
    /// ([F84](../../../docs/src/features/replication-lane-handoff.md)). Sent to the one shard
    /// hosting the slot; dropped, it closes the connection and the peer dials again.
    AdoptLane(crate::server::peer::handoff::HandedLane),
    /// A tablet group's `Raft` was built, from the task that built it
    ///
    /// Building one re-applies the checkpoint up to the committed log id on the building task,
    /// which posts `Apply` batches to this loop; so it is built on a task of its own and handed
    /// over here rather than awaited on the loop ([F40](../../../docs/src/features/replication.md)).
    GroupUp {
        /// The group
        group: crate::shared::identity::GroupId,
        /// Its handle, or why it could not be built
        raft: Result<
            openraft::Raft<
                crate::server::replication::DataConfig,
                crate::server::replication::GroupMachine<D>,
            >,
            String,
        >,
    },
    /// A read's barrier and token waits are done, from the task that waited on them
    ///
    /// Posted by the task `await_read_barrier` spawned, so the loop runs the read between two
    /// of its other messages and never awaits a `Raft` method itself
    /// ([F41](../../../docs/src/features/read-consistency.md)). Never crosses a thread.
    ReadReady {
        /// The read's metadata, its plan now marked ready
        meta: QueryMetadata,
        /// The read
        query: <D::ClientType as QuerySupport>::QueryKinds,
        /// The span to reply under
        span: Span,
        /// The metadata to answer with, if this is a share of a split query
        gathered_meta: Option<QueryMetadata>,
        /// What the waits came to: how long they took, or why the read cannot be served
        outcome: Result<ReadWaits, ResponseError>,
    },
    /// Every tablet group this shard hosts has shut down, from the task that stopped them
    GroupsDown,
    /// A group the map stopped naming here has shut down, so its log can be forgotten
    /// ([Resolved #175](../../../docs/src/appendix/resolved/stopped-group-log.md))
    GroupStopped {
        /// The group
        group: crate::shared::identity::GroupId,
    },
    /// The groups this shard led have been handed to other members, or the wait ran out, and
    /// they can be stopped ([Resolved #139](../../../docs/src/appendix/resolved/leadership-handoff-on-stop.md))
    HandedOff,
    /// The WAL sealed a segment, so the loop can judge whether it is resolved
    WalSealed {
        /// The segment's generation
        generation: u64,
    },
    /// A table's compactor finished a WAL segment, so its groups' checkpoints can advance
    SegmentCompacted {
        /// The table
        table: D::TableNames,
        /// The segment's generation
        generation: u64,
    },
    /// A transfer wants a snapshot file of a group at or past a boundary
    ///
    /// Posted by a group's network from openraft's snapshot transmitter, which cannot touch the
    /// loop's state; the loop answers with the file it holds, or cuts one and answers once it
    /// is built ([F43](../../../docs/src/features/node-recovery.md)). Never crosses a thread.
    BuildSnapshot {
        /// The group
        group: crate::shared::identity::GroupId,
        /// The lowest boundary the asker can use, or zero for any
        at_least: u64,
        /// Where the file goes
        reply: futures_channel::oneshot::Sender<
            Result<std::rc::Rc<crate::server::replication::BuiltSnapshot>, String>,
        >,
    },
    /// A snapshot file was cut, by the compactor or by the loop's own task
    SnapshotBuilt {
        /// The group
        group: crate::shared::identity::GroupId,
        /// The file and its manifest, or why there is none
        outcome: Result<
            (
                std::path::PathBuf,
                crate::server::replication::SnapshotManifest,
            ),
            String,
        >,
    },
    /// A chunk of a snapshot stream, relayed from the bulk lane to the shard hosting the group
    ///
    /// The lane landed on whichever shard the kernel chose; the begin frame's route names the
    /// shard the chunks belong to, and the listener sends each one here
    /// ([F43](../../../docs/src/features/node-recovery.md)). Crosses a thread, carrying bytes
    /// and nothing executor-local.
    SnapshotBytes {
        /// The peer sending the stream
        node: crate::shared::identity::NodeId,
        /// The stream
        stream: [u8; 16],
        /// Where in the stream these bytes go
        offset: u64,
        /// The bytes
        bytes: Vec<u8>,
    },
    /// A bulk lane from a peer ended, so every stream it carried is broken
    ///
    /// Broadcast to every shard by the listener that served the lane: a partial being fed by
    /// it answers its end with a resume offset at once rather than waiting out the sender's
    /// deadline for bytes that are in nobody's buffer any more
    /// ([F43](../../../docs/src/features/node-recovery.md)).
    BulkLaneEnded {
        /// The peer the lane came from
        node: crate::shared::identity::NodeId,
    },
    /// A received snapshot is to be installed, from the group's state machine
    ///
    /// Posted by `GroupMachine::install_snapshot` on openraft's worker task, or on the task
    /// building the group at open when a pending marker is past the checkpoint, and answered
    /// through `done` once the install is durable ([F43](../../../docs/src/features/node-recovery.md)).
    /// Never crosses a thread.
    InstallSnapshot {
        /// The group
        group: crate::shared::identity::GroupId,
        /// The verified file
        path: std::path::PathBuf,
        /// What it is
        manifest: crate::server::replication::SnapshotManifest,
        /// What openraft was told the snapshot is
        meta: openraft::type_config::alias::SnapshotMetaOf<crate::server::replication::DataConfig>,
        /// Fired once the install is durable, or with why it is not
        done: futures_channel::oneshot::Sender<Result<(), String>>,
    },
    /// A table's compactor installed a snapshot's records into its archives, or could not
    ///
    /// Carries the file's trailer - the remembered requests and the placement state as of the
    /// boundary - which the loop re-seeds the group's retry table and placement state from
    /// ([F43](../../../docs/src/features/node-recovery.md), [F88](../../../docs/src/features/recovery-and-moves.md)).
    SnapshotInstalled {
        /// The table
        table: D::TableNames,
        /// The group
        group: crate::shared::identity::GroupId,
        /// The trailer, or why the install failed
        outcome: Result<crate::server::replication::snapshot::SnapshotTrailer, String>,
    },
    /// An object task asks for some placement groups' state as a linearizable read
    ///
    /// Answered through this shard's own copy of the group if it leads, else the group's leader
    /// over the replication lane ([F88](../../../docs/src/features/recovery-and-moves.md)). Never
    /// crosses a thread: an object task sends it to its own shard.
    PlacementRead {
        /// The bucket's stripe table
        table: crate::shared::identity::TableId,
        /// The tablet whose group holds the placement groups
        tablet: u16,
        /// The placement groups, all of that tablet
        keys: Vec<crate::shared::placement_state::PgKey>,
        /// Where the answer goes: the index read at and each group's state
        #[allow(clippy::type_complexity)]
        reply: futures_channel::oneshot::Sender<
            Result<
                (
                    u64,
                    Vec<(
                        crate::shared::placement_state::PgKey,
                        crate::shared::placement_state::PgView,
                    )>,
                ),
                String,
            >,
        >,
    },
    /// The recovery task asks for the work the missed record of every stripe group this shard
    /// leads holds: stale positions to rebuild, and overflowed ones to backfill (F88)
    RecoveryWork {
        /// Where the work goes
        reply: futures_channel::oneshot::Sender<Vec<crate::server::shard::RecoveryWork>>,
    },
    /// The move driver asks for every bucket stripe group this shard leads, with its tablets and
    /// the placement groups of it that moved or are moving (F88)
    LedStripes {
        /// Where they go
        reply: futures_channel::oneshot::Sender<Vec<crate::server::shard::LedStripes>>,
    },
    /// The scrub driver asks for every bucket stripe group this shard leads, with its scrub
    /// cursors and its placement groups that are moving (F89)
    ScrubGroups {
        /// Where they go
        reply: futures_channel::oneshot::Sender<Vec<crate::server::shard::ScrubGroup>>,
    },
    /// The reclamation driver asks for every bucket object tablet this shard leads, or on a
    /// standalone node hosts, whose entries it walks for what to reclaim (M20)
    ReclaimTargets {
        /// Where they go
        reply: futures_channel::oneshot::Sender<Vec<crate::server::shard::ReclaimTarget>>,
    },
    /// A task asks for a placement command to be proposed through the group that holds its
    /// placement group, which this shard has to lead, and told what applying it produced (F88)
    PlacementPropose {
        /// The bucket's stripe table
        table: crate::shared::identity::TableId,
        /// The command
        command: crate::shared::placement_state::PlacementCommand,
        /// Where the outcome goes: applied, or why not
        reply: futures_channel::oneshot::Sender<Result<(), String>>,
    },
    /// A volatile group's snapshot file was read, for the loop to put into its ephemeral table
    SnapshotRecords {
        /// The group
        group: crate::shared::identity::GroupId,
        /// The records and the trailer, or why the file could not be read
        #[allow(clippy::type_complexity)]
        outcome: Result<
            (
                Vec<(u64, Vec<u8>)>,
                crate::server::replication::snapshot::SnapshotTrailer,
            ),
            String,
        >,
    },
    /// A scrub's cut was read and hashed off the loop, or could not be
    /// ([F44](../../../docs/src/features/repair.md))
    Digested {
        /// The group
        group: crate::shared::identity::GroupId,
        /// The operation
        op: Uuid,
        /// The index the scrub was applied at, which the report is of
        index: u64,
        /// The report, or why there is none
        outcome: Result<crate::server::replication::DigestReport, String>,
    },
    /// What a probe of a shard's groups' cores found, from the task that asked them
    /// ([Resolved #352](../../../docs/src/appendix/resolved/core-probes-off-the-loop.md))
    CoresProbed {
        /// The groups whose cores answered `Fatal`, each with the start of the core asked
        dead: Vec<(crate::shared::identity::GroupId, Option<std::time::Instant>, String)>,
        /// How long the probe took from its first question to its last answer
        took: std::time::Duration,
    },
    /// An archive compaction met a record that failed its checksum and left it where it was
    ///
    /// The copy holding it is quarantined for its checksum, as a read that met it would have
    /// ([Resolved #165](../../../docs/src/appendix/resolved/corrupt-record-compaction-loop.md)).
    CorruptRecord {
        /// The table
        table: D::TableNames,
        /// The partition whose record failed
        partition: u64,
        /// Whether a merge of the log needed it, and cannot go on until the copy is repaired
        ///
        /// Quarantined as unreadable, which its leader repairs without an operator, rather than
        /// for its checksum ([Resolved #166](../../../docs/src/appendix/resolved/segment-compaction-corrupt-loop.md)).
        unreadable: bool,
    },
    /// A compaction met records whose archive's file is gone, and left them where they were
    ///
    /// Each partition's copy is quarantined as unreadable, which its group's leader repairs from a
    /// peer without an operator. One partition a tablet is enough, since the quarantine is the
    /// group's ([Resolved #363](../../../docs/src/appendix/resolved/lost-archive-repaired.md)).
    LostRecords {
        /// The table
        table: D::TableNames,
        /// A partition of each tablet whose records the lost archive held
        partitions: Vec<u64>,
    },
    /// Quarantine a copy this shard holds, or lift it, and answer once the marker is durable
    /// ([F44](../../../docs/src/features/repair.md))
    Quarantine {
        /// The group
        group: crate::shared::identity::GroupId,
        /// What to do
        action: crate::server::control::repair::QuarantineAction,
        /// Where to say it is done, if anybody waits
        reply: Option<futures_channel::oneshot::Sender<Result<(), String>>>,
    },
    /// A repair stream was received whole: restart the group from its checkpoint so it installs
    /// ([F44](../../../docs/src/features/repair.md))
    RepairInstall {
        /// The group
        group: crate::shared::identity::GroupId,
        /// The verified file
        path: std::path::PathBuf,
        /// What it is
        manifest: crate::server::replication::SnapshotManifest,
        /// Answered once the restart is under way, or with why it is not
        reply: futures_channel::oneshot::Sender<Result<(), String>>,
    },
    /// Rotate the WAL and sweep, so a group's checkpoint can move past its last entry
    RepairRotate {
        /// Answered once the sweep ran
        reply: futures_channel::oneshot::Sender<()>,
    },
    /// A repair driver finished with a group, for whatever reason
    RepairDone {
        /// The operation
        op: Uuid,
        /// The group
        group: crate::shared::identity::GroupId,
        /// The phase it committed last, which the map may not carry yet
        phase: crate::server::control::repair::RepairPhase,
    },
    /// The control plane answered a shard's ask for the repair of a group's stalled member
    /// ([Resolved #469](../../../docs/src/appendix/resolved/stalled-copies-asked-in-turn.md))
    StallRepairAnswered {
        /// The group
        group: crate::shared::identity::GroupId,
        /// The least version the cluster is at, by the answer: the next ask is written against no
        /// older one
        floor: u64,
        /// Whether it was refused for a version the cluster had moved past
        stale: bool,
    },
    /// A backup driver finished with a group, for whatever reason
    /// ([F49](../../../docs/src/features/backup-and-recovery.md))
    BackupDone {
        /// The operation
        op: Uuid,
        /// The group
        group: crate::shared::identity::GroupId,
        /// The phase it committed last, which the map may not carry yet
        phase: crate::server::control::backup::BackupPhase,
        /// Whether it met a refusal for now and is to be driven again once its pause is over
        /// (item 322)
        retry: bool,
    },
    /// A restore driver finished with a group, for whatever reason
    RestoreDone {
        /// The operation
        op: Uuid,
        /// The group
        group: crate::shared::identity::GroupId,
        /// The try of the operation's failed groups it drove
        generation: u32,
        /// The phase it committed last, which the map may not carry yet
        phase: crate::server::control::backup::RestorePhase,
        /// The drives of the group handed back for want of a member, as it committed them last,
        /// which the map may not carry yet either (item 297)
        attempts: u32,
        /// The file the group's install put on every member, as the drive or the record it was
        /// answered with names it, which the map may not carry yet either (item 336)
        installed: Option<crate::server::control::backup::InstalledFile>,
        /// The term of the lead the drive was taken over under, if a newer drive took the group
        /// over, which the shard drives the group under no more (item 336)
        taken_over: Option<u64>,
    },
    /// An archive's restore driver finished with it, for whatever reason (F93)
    ArchiveDone {
        /// The operation
        op: Uuid,
        /// The archive, by name
        archive: String,
        /// The try of the archive whose end the control plane applied, or none if it did not
        committed: Option<u32>,
    },
    /// A driver asking for a group's current handle and state, after a restart it caused
    GroupHandle {
        /// The group
        group: crate::shared::identity::GroupId,
        /// Where the handle and the shard's copy of the state go, or none while the group is starting
        #[allow(clippy::type_complexity)]
        reply: futures_channel::oneshot::Sender<
            Option<(
                openraft::Raft<
                    crate::server::replication::DataConfig,
                    crate::server::replication::GroupMachine<D>,
                >,
                std::rc::Rc<std::cell::RefCell<crate::server::replication::MachineState>>,
            )>,
        >,
    },
    /// A retired copy's archived partitions are gone, or why they are not
    /// ([F45](../../../docs/src/features/replica-migration.md))
    TabletsDropped {
        /// The table
        table: D::TableNames,
        /// The group whose copy retired
        group: crate::shared::identity::GroupId,
        /// Whether the drop landed
        outcome: Result<u64, String>,
    },
    /// A move driver finished with a group, for whatever reason
    /// ([F45](../../../docs/src/features/replica-migration.md))
    MoveDone {
        /// The operation
        op: Uuid,
        /// The group
        group: crate::shared::identity::GroupId,
        /// Where it left the group, which the map may not carry yet
        progress: crate::server::control::migrate::GroupMove,
    },
    /// A snapshot install's marker and file are gone, so the install is complete
    SnapshotCleaned {
        /// The group
        group: crate::shared::identity::GroupId,
        /// Whether the cleanup landed
        outcome: Result<(), String>,
    },
    /// The checkpoint file was written, so the groups it covers may snapshot at it
    CheckpointWritten {
        /// Which write this was, so a stale completion is ignored
        version: u64,
        /// Whether it landed
        outcome: Result<(), String>,
        /// How long each step of its capture and encoding held the shard's thread, for an
        /// attribution build's loop profile (O159)
        #[cfg(feature = "loop-profile")]
        steps: Vec<std::time::Duration>,
    },
    /// Report what this shard's tablet groups look like, for readiness and the fixture
    ReplicationView(std::sync::mpsc::Sender<crate::server::replication::report::ShardReplication>),
    /// Drive a replication verb, for the fixture
    /// One page of a walk of a tablet's rows, for the shard hosting the tablet
    /// ([F87](../../../docs/src/features/tablet-walk.md))
    Walk(Box<crate::server::shard::walk::WalkCall>),
    /// One page of a scan over some tablets of a table, for the shard hosting the lowest of them
    /// ([F141](../../../docs/src/features/scan-pages-over-tablets.md))
    Scan(Box<crate::server::shard::scan::ScanCall>),
    /// A page of a scan whose task has ended, posted by it to its own shard (F141)
    Scanned(Box<crate::server::shard::scan::Scanned>),
    /// A planned scan page's partition to encode in a step of the loop's second inbox (M23,
    /// [W5](../../../docs/src/future-work/scans/tablet-reader.md#4-encode-resident-partitions-in-steps-on-the-loop))
    EncodeStep(Box<crate::server::tables::walk::EncodeAsk>),
    /// A page of a walk whose reads have landed, posted by its task to its own shard
    Walked {
        /// The page's number on this shard
        call: u64,
        /// What its reads came to
        outcome: Result<crate::server::tables::walk::WalkRows, crate::server::ServerError>,
        /// How long they took
        read: std::time::Duration,
        /// The page's merge's polls: their own cpu, its readers' apart
        /// ([F157](../../../docs/src/features/scan-cpu-by-part.md)), and those past each bound by the
        /// wall with the longest ([Resolved #375](../../../docs/src/appendix/resolved/page-hold-was-a-shared-cpu.md))
        holds: crate::shared::protocol::stats::PollHolds,
    },
    ReplicationVerb {
        /// What to do
        verb: crate::server::replication::report::ReplicationVerb,
        /// Where the answer goes
        reply: std::sync::mpsc::Sender<Result<serde_json::Value, String>>,
    },
    /// Drive a read verb, for the fixture, on a standalone node or a cluster one
    /// ([F41](../../../docs/src/features/read-consistency.md))
    ReadVerb {
        /// What to do
        verb: crate::server::replication::report::ReadVerb,
        /// Where the answer goes
        reply: std::sync::mpsc::Sender<Result<serde_json::Value, String>>,
    },
    /// The hold on this shard's shares has run out, so send what it kept
    ReleaseHeld,
    /// Tell this shard to shutdown
    Shutdown,
}

impl<D: ShoalDatabase> ServerMsg<D> {
    /// Where this message waits in its shard's inbox
    ///
    /// Only what must never wait behind a request is System: the control plane, membership, replication and a peer
    /// link's events, none of which a client sends, so no client puts a message ahead of every request. A connection's
    /// opening is System too, though the loop handles one as it drains it and never holds it. A request's message
    /// takes its request's level, and everything else is Standard, in the order it came, beside today's foreground:
    /// a client's subscription and admin requests among it. A cancel, a client's or a peer's, is System: its bound is
    /// taken as it is drained, so where it waits changes nothing it covers
    /// ([Resolved #511](../../../docs/src/appendix/resolved/cancel-bounded-at-arrival.md)). A connection's end is a
    /// fence behind the lowest level the connection used, so it never passes a bundle it sent before it
    /// ([F174](../../../docs/src/features/latency-levels-in-the-shard.md)).
    ///
    /// # Arguments
    ///
    /// * `admits` - Whether this message may wait at the level it names, asked only of a client's bundle, scan page or
    ///   object operation that names a level above its kind's default, and only once: Critical on any of them
    ///   ([item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md)), or Standard on a scan's page
    ///   whose kind defaults to Bulk ([Resolved #537](../../../docs/src/appendix/resolved/standard-scans-granted.md)).
    ///   The shard judges it against the grant of the table or bucket it names, as the grants stand as it drains it,
    ///   and one it does not admit waits a level down, Critical as Standard and Standard as Bulk, to be refused by
    ///   name where it is handled; a connection's relay never admits one, so its fences wait behind it
    #[must_use]
    pub fn placement(&self, admits: impl FnOnce(LatencyLevel) -> bool) -> Placement {
        // a client's message at the level it named or its kind's default, above that default only where it is admitted
        let named = |level: Option<LatencyLevel>, kind: RequestKind| {
            // the level it named, or its kind's default
            let level = LatencyLevel::or_default(level, kind);
            // a level above its kind's default takes a grant, judged where the shard drains it
            let asks = !crate::shared::grants::Privileges::needed_for(kind, Some(level)).is_empty();
            if asks && !admits(level) {
                // not admitted: a level down, Critical as Standard and Standard as Bulk
                let lowered = match level {
                    LatencyLevel::Critical => QueueLevel::Standard,
                    LatencyLevel::Standard | LatencyLevel::Bulk => QueueLevel::Bulk,
                };
                return Placement::At(lowered);
            }
            Placement::At(QueueLevel::of(level))
        };
        match self {
            // what must never wait behind a request, in the order it came
            ServerMsg::Map(_)
            | ServerMsg::NewClient { .. }
            | ServerMsg::Peer(_)
            | ServerMsg::AdoptLane(_)
            | ServerMsg::Apply { .. }
            | ServerMsg::Replication { .. }
            | ServerMsg::GroupUp { .. }
            | ServerMsg::GroupsDown
            | ServerMsg::GroupStopped { .. }
            | ServerMsg::HandedOff
            | ServerMsg::ReplicationVerb { .. }
            | ServerMsg::ReadVerb { .. } => Placement::At(QueueLevel::System),
            // the log's completions, which a write's answer and a sealed segment's resolution wait on, and whose
            // handlers record a fact, so none waits behind the requests it answers
            // ([Resolved #515](../../../docs/src/appendix/resolved/waits-raised-to-their-waiters.md))
            ServerMsg::DataFlushed
            | ServerMsg::WalSealed { .. }
            | ServerMsg::SegmentCompacted { .. }
            | ServerMsg::CheckpointWritten { .. } => Placement::At(QueueLevel::System),
            // a cancel's bound is the attempts a peer named, or every one minted before a client's was drained, so
            // where it waits changes nothing it covers (Resolved #511)
            ServerMsg::Cancel { .. } => Placement::At(QueueLevel::System),
            // a connection's end follows every bundle the connection sent before it
            ServerMsg::ClientGone { behind, .. } => Placement::Fence(QueueLevel::of(*behind)),
            // a partition's marking follows every query its read released, so none is evicted before they replay
            // (Resolved #546)
            ServerMsg::MarkEvictable { behind, .. } => Placement::Fence(QueueLevel::of(*behind)),
            // a client's request at its level
            ServerMsg::Client { latency, .. } => named(*latency, RequestKind::Queries),
            ServerMsg::ScanFrame { page, .. } => named(page.latency, page.request_kind()),
            ServerMsg::Object { op, .. } => named(op.latency, RequestKind::Object),
            // an object operation's internal bundle at the level its operation was judged at (F179)
            ServerMsg::Internal { latency, .. } => Placement::At(QueueLevel::of(*latency)),
            // a peer's forward at the level its client named, which a member is trusted to have judged
            ServerMsg::Forward { preamble, .. } => {
                Placement::At(QueueLevel::of(LatencyLevel::or_default(preamble.level, RequestKind::Queries)))
            }
            // a routed query, and every step of it after, at the level its coordinator resolved
            ServerMsg::Query { meta, .. }
            | ServerMsg::Released { meta, .. }
            | ServerMsg::Gathered { meta, .. }
            | ServerMsg::Proposed { meta, .. }
            | ServerMsg::ReadReady { meta, .. } => Placement::At(QueueLevel::of(meta.latency)),
            // a partition read's answer at the highest level waiting on it (Resolved #513 and #514)
            ServerMsg::Partition(_) | ServerMsg::PartitionLoadFailed { .. } => {
                Placement::At(self.load_level().unwrap_or(QueueLevel::Standard))
            }
            // everything else beside today's foreground, in the order it came, counted at no request's level
            // ([Resolved #528](../../../docs/src/appendix/resolved/level-figures-attributed.md))
            _ => Placement::Beside(QueueLevel::Standard),
        }
    }

    /// The level a partition read's answer waits at now, which rises as requests park on the read; none for any
    /// other message, whose level never changes once it is held
    /// ([Resolved #513 and #514](../../../docs/src/appendix/resolved/waits-raised-to-their-waiters.md))
    #[must_use]
    pub fn load_level(&self) -> Option<QueueLevel> {
        match self {
            // the highest level anything parked on the read asked for so far
            ServerMsg::Partition(loaded) => Some(loaded.loaded.level.answer()),
            ServerMsg::PartitionLoadFailed { level, .. } => Some(level.answer()),
            _ => None,
        }
    }

    /// The name a shard's loop profile counts this message's handling under, the rest together
    /// as `message:other` ([O140](../../../docs/src/appendix/optimizations.md))
    #[cfg(feature = "loop-profile")]
    #[must_use]
    pub fn profile_kind(&self) -> &'static str {
        match self {
            ServerMsg::Map { .. } => "message:Map",
            ServerMsg::NewClient { .. } => "message:NewClient",
            ServerMsg::Cancel { .. } => "message:Cancel",
            ServerMsg::ClientGone { .. } => "message:ClientGone",
            ServerMsg::Admin { .. } => "message:Admin",
            ServerMsg::Forward { .. } => "message:Forward",
            // the loop's tick apart from its links' frames, since its parts are counted apart too
            // ([O160](../../../docs/src/appendix/optimizations.md#o160-a-shards-tick-and-a-sealed-segment-hold-a-zen1-shards-loop-for-up-to-two-milliseconds))
            ServerMsg::Peer(PeerEvent::Tick) => "message:Tick",
            ServerMsg::Peer { .. } => "message:Peer",
            ServerMsg::Transport { .. } => "message:Transport",
            ServerMsg::Client { .. } => "message:Client",
            ServerMsg::Internal { .. } => "message:Internal",
            ServerMsg::Object { .. } => "message:Object",
            ServerMsg::ScanFrame { .. } => "message:ScanFrame",
            ServerMsg::ScanServed(_) => "message:ScanServed",
            ServerMsg::Running(_) => "message:Running",
            ServerMsg::Partitions(_) => "message:Partitions",
            ServerMsg::Figures(_) => "message:Figures",
            ServerMsg::Query { .. } => "message:Query",
            ServerMsg::Released { .. } => "message:Released",
            ServerMsg::Gathered { .. } => "message:Gathered",
            ServerMsg::Partition { .. } => "message:Partition",
            ServerMsg::PartitionLoadFailed { .. } => "message:PartitionLoadFailed",
            ServerMsg::DataFlushed { .. } => "message:DataFlushed",
            ServerMsg::MarkEvictable { .. } => "message:MarkEvictable",
            ServerMsg::Apply { .. } => "message:Apply",
            ServerMsg::Proposed { .. } => "message:Proposed",
            ServerMsg::Replication { .. } => "message:Replication",
            ServerMsg::GroupUp { .. } => "message:GroupUp",
            ServerMsg::ReadReady { .. } => "message:ReadReady",
            ServerMsg::GroupsDown { .. } => "message:GroupsDown",
            ServerMsg::GroupStopped { .. } => "message:GroupStopped",
            ServerMsg::WalSealed { .. } => "message:WalSealed",
            ServerMsg::SegmentCompacted { .. } => "message:SegmentCompacted",
            ServerMsg::BuildSnapshot { .. } => "message:BuildSnapshot",
            ServerMsg::SnapshotBuilt { .. } => "message:SnapshotBuilt",
            ServerMsg::SnapshotBytes { .. } => "message:SnapshotBytes",
            ServerMsg::InstallSnapshot { .. } => "message:InstallSnapshot",
            ServerMsg::SnapshotInstalled { .. } => "message:SnapshotInstalled",
            ServerMsg::CoresProbed { .. } => "message:CoresProbed",
            ServerMsg::LostRecords { .. } => "message:LostRecords",
            ServerMsg::CheckpointWritten { .. } => "message:CheckpointWritten",
            ServerMsg::Walk { .. } => "message:Walk",
            ServerMsg::Scan { .. } => "message:Scan",
            ServerMsg::Scanned { .. } => "message:Scanned",
            ServerMsg::EncodeStep { .. } => "message:EncodeStep",
            ServerMsg::Walked { .. } => "message:Walked",
            _ => "message:other",
        }
    }

    /// Copy this message for another shard, if it is one a broadcast may send
    ///
    /// Not `Clone`: most variants belong to the one shard they are sent to, and a `Clone` that
    /// panicked on them made every broadcast a place a routing mistake could take the process
    /// down. A variant that cannot be copied says why instead, and [`Comms::broadcast`] refuses
    /// it before any shard is sent anything
    /// ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md)).
    ///
    /// [`Comms::broadcast`]: crate::server::comms::Comms::broadcast
    pub fn try_clone(&self) -> Result<Self, &'static str> {
        // copy the variants a broadcast may carry, and name why each of the others cannot be
        let copy = match self {
            ServerMsg::Map(map) => ServerMsg::Map(map.clone()),
            ServerMsg::Client {
                peer,
                span,
                data,
                base,
                options,
                latency,
            } => ServerMsg::Client {
                peer: *peer,
                span: span.clone(),
                data: data.clone(),
                base: *base,
                options: options.clone(),
                latency: *latency,
            },
            ServerMsg::NewClient {
                client,
                client_tx,
                principal,
            } => ServerMsg::NewClient {
                client: client.clone(),
                client_tx: client_tx.clone(),
                principal: principal.clone(),
            },
            ServerMsg::ClientGone { client, behind } => ServerMsg::ClientGone {
                client: *client,
                behind: *behind,
            },
            // a cancel is bounded by the counter of the shard coordinating its connection
            ServerMsg::Cancel { .. } => {
                return Err("A cancel is for the shard coordinating its connection")
            }
            // the object layer's bundles and operations belong to the shard that built them (F80)
            ServerMsg::Internal { .. } => {
                return Err("An internal bundle is only ever handed to the shard that built it")
            }
            ServerMsg::Object { .. } => {
                return Err("An object operation is for the shard coordinating its connection")
            }
            ServerMsg::ScanFrame { .. } | ServerMsg::ScanServed(_) => {
                return Err("A page of a scan is for the shard coordinating its connection")
            }
            // each shard is asked on a message of its own, so one that does not answer is known (F192)
            ServerMsg::Running(_) => return Err("What is running is asked of each shard by name"),
            ServerMsg::Partitions(_) => return Err("A table's partitions are asked of each shard by name"),
            ServerMsg::Figures(_) => return Err("A node's figures are asked of each shard by name"),
            // a forward is handed to the shard that accepted it and is never broadcast
            ServerMsg::Forward { .. } => {
                return Err("A forwarded bundle is only ever handed to the shard that accepted it")
            }
            // a link's events go to the shard that owns the link and nowhere else
            ServerMsg::Peer(_) => {
                return Err("A peer event is only ever sent to the shard that owns the link")
            }
            ServerMsg::BulkProbe { node, bytes } => ServerMsg::BulkProbe {
                node: *node,
                bytes: *bytes,
            },
            // a view is asked of one shard, on a channel that answers once
            ServerMsg::Transport(_) => return Err("A transport view is asked of one shard"),
            ServerMsg::Hold(ms) => ServerMsg::Hold(*ms),
            ServerMsg::Busy(until) => ServerMsg::Busy(*until),
            ServerMsg::Query {
                meta,
                body,
                offset,
                keys,
            } => ServerMsg::Query {
                meta: meta.clone(),
                // a refcount on the bundle rather than a copy of it
                body: body.clone(),
                offset: *offset,
                keys: keys.clone(),
            },
            // a released query is replayed on the shard that parked it and is never
            // broadcast, so there is nothing that would ever ask us to duplicate one
            ServerMsg::Released { .. } => {
                return Err("A released query is only ever replayed on the shard that parked it")
            }
            // a gathered response travels to exactly one shard and is never broadcast,
            // so there is nothing that would ever ask us to duplicate one
            ServerMsg::Gathered { .. } => {
                return Err("A gathered response is only ever sent to one shard")
            }
            // a read of bytes is copied as a refcount each, and a decoded one holds the only copy of what it
            // decoded, so it is never duplicated
            // ([O201](../../../docs/src/appendix/optimizations.md#o201-a-gets-merge-of-a-partition-in-pieces-under-its-resident-rows-deserializes-every-piece-in-one-call))
            ServerMsg::Partition(loaded) => ServerMsg::Partition(LoadedPartitionKinds {
                table: loaded.table,
                loaded: loaded
                    .loaded
                    .try_clone()
                    .ok_or("A decoded partition read holds the only copy of what it decoded")?,
            }),
            ServerMsg::PartitionLoadFailed {
                span,
                table,
                partition_id,
                error,
                level,
            } => ServerMsg::PartitionLoadFailed {
                span: span.clone(),
                error: error.clone(),
                table: *table,
                partition_id: *partition_id,
                level: level.clone(),
            },
            ServerMsg::DataFlushed => ServerMsg::DataFlushed,
            ServerMsg::MarkEvictable {
                generation,
                table,
                partitions,
                behind,
            } => ServerMsg::MarkEvictable {
                generation: *generation,
                table: *table,
                partitions: partitions.clone(),
                behind: *behind,
            },
            // a failure is asked of one shard
            ServerMsg::Fail => return Err("A failure is asked of one shard"),
            // everything a tablet group sends its own shard stays on that shard
            ServerMsg::Apply { .. } => {
                return Err("An apply batch is for the shard hosting the group")
            }
            ServerMsg::Proposed { .. } => {
                return Err("A proposal's outcome is for the shard that proposed it")
            }
            ServerMsg::Replication { .. } => {
                return Err("A replication request is for the shard the head names")
            }
            ServerMsg::AdoptLane(_) => {
                return Err("A handed lane is for the shard hosting its slot")
            }
            ServerMsg::GroupUp { .. } => {
                return Err("A group handle is for the shard that built it")
            }
            ServerMsg::ReadReady { .. } => {
                return Err("A ready read is for the shard that waited on it")
            }
            ServerMsg::GroupsDown => return Err("A groups-down notice is for one shard"),
            ServerMsg::GroupStopped { .. } => return Err("A stopped group is one shard's"),
            ServerMsg::HandedOff => return Err("A handed-off notice is for one shard"),
            ServerMsg::WalSealed { .. } => return Err("A sealed segment is the writing shard's"),
            ServerMsg::SegmentCompacted { .. } => {
                return Err("A compacted segment is the writing shard's")
            }
            ServerMsg::CheckpointWritten { .. } => {
                return Err("A checkpoint write is the writing shard's")
            }
            ServerMsg::BuildSnapshot { .. } => {
                return Err("A snapshot is built for the shard hosting the group")
            }
            ServerMsg::InstallSnapshot { .. } => {
                return Err("A snapshot is installed on the shard hosting the group")
            }
            ServerMsg::SnapshotBytes { .. } => {
                return Err("A snapshot chunk goes to the shard hosting its group")
            }
            ServerMsg::BulkLaneEnded { node } => ServerMsg::BulkLaneEnded { node: *node },
            ServerMsg::SnapshotInstalled { .. } => {
                return Err("An installed snapshot is the installing shard's")
            }
            ServerMsg::SnapshotRecords { .. } => {
                return Err("A snapshot's records are the installing shard's")
            }
            ServerMsg::PlacementRead { .. } => {
                return Err("A placement read is for the shard whose object task asked it")
            }
            ServerMsg::RecoveryWork { .. } => {
                return Err("Recovery work is for the shard whose task asked it")
            }
            ServerMsg::LedStripes { .. } => {
                return Err("A shard's led stripe groups are for the shard whose task asked")
            }
            ServerMsg::ScrubGroups { .. } => {
                return Err("A shard's scrub groups are for the shard whose task asked")
            }
            ServerMsg::ReclaimTargets { .. } => {
                return Err("A shard's reclamation targets are for the shard whose task asked")
            }
            ServerMsg::PlacementPropose { .. } => {
                return Err("A placement proposal is for the shard whose task asked it")
            }
            ServerMsg::SnapshotCleaned { .. } => {
                return Err("A cleaned install is the installing shard's")
            }
            ServerMsg::Digested { .. } => return Err("A digest is the scrubbing shard's"),
            ServerMsg::Quarantine { .. } => return Err("A quarantine is the holding shard's"),
            ServerMsg::CoresProbed { .. } => return Err("A probe's findings are the probing shard's"),
            ServerMsg::CorruptRecord { .. } => {
                return Err("A corrupt record is the compacting shard's")
            }
            ServerMsg::LostRecords { .. } => return Err("A lost record is the compacting shard's"),
            ServerMsg::RepairDone { .. } => return Err("A repair driver is one shard's"),
            ServerMsg::StallRepairAnswered { .. } => {
                return Err("An ask for a stalled member's repair is the asking shard's")
            }
            ServerMsg::BackupDone { .. } => return Err("A backup driver is one shard's"),
            ServerMsg::RestoreDone { .. } => return Err("A restore driver is one shard's"),
            ServerMsg::ArchiveDone { .. } => return Err("An archive's restore driver is one shard's"),
            ServerMsg::GroupHandle { .. } => return Err("A group handle is one shard's"),
            ServerMsg::MoveDone { .. } => return Err("A move driver is one shard's"),
            ServerMsg::TabletsDropped { .. } => {
                return Err("A dropped copy is the retiring shard's")
            }
            ServerMsg::RepairInstall { .. } => {
                return Err("A repair install is the holding shard's")
            }
            ServerMsg::RepairRotate { .. } => return Err("A rotation is one shard's"),
            ServerMsg::SnapshotBuilt { .. } => {
                return Err("A built snapshot is the cutting shard's")
            }
            ServerMsg::ReplicationView(_) => {
                return Err("A replication view is asked of one shard")
            }
            ServerMsg::ReplicationVerb { .. } => return Err("A replication verb is for one shard"),
            // a page of a walk is for the shard hosting its tablet, and its reads for the reader
            ServerMsg::Walk(_) => return Err("A page of a walk is for the shard hosting its tablet"),
            ServerMsg::Scan(_) => return Err("A page of a scan is for the shard hosting its lowest tablet"),
            ServerMsg::Scanned(_) => return Err("A scanned page is the reading shard's"),
            ServerMsg::Walked { .. } => return Err("A walked page is the reading shard's"),
            ServerMsg::EncodeStep(_) => return Err("An encode step is the reading shard's"),
            ServerMsg::ReadVerb { .. } => return Err("A read verb is for one shard"),
            ServerMsg::ReleaseHeld => return Err("A release is for the shard that held"),
            // a subscription and an admin request go to the accepting shard alone
            ServerMsg::Subscribe { .. } => return Err("A subscription is for one shard"),
            ServerMsg::Admin { .. } => return Err("An admin request is for one shard"),
            ServerMsg::Shutdown => ServerMsg::Shutdown,
        };
        Ok(copy)
    }
}

/// # Safety
///
/// The Partition variant should not be sent across threads ever, and neither should any of the
/// tablet group variants named above; every one of them is built on the shard it is sent to.
unsafe impl<D: ShoalDatabase> Send for ServerMsg<D>
where
    D: Send,
    D::TableNames: Send,
    <D::ClientType as QuerySupport>::QueryKinds: Send,
{
}

/// A partition a shard's loader read, cloned only by [`LoadedPartition::try_clone`] (O201)
pub struct LoadedPartition {
    /// The partition that is being read from disk
    pub partition_id: u64,
    /// The partition as read: its one record or its chain folded, or the records of a partition
    /// in pieces, each verified ([F133](../../../../docs/src/features/bounded-records.md))
    pub data: crate::server::tables::PartitionRead,
    /// The span of the read that produced this
    ///
    /// A load releases every query parked on its partition, so the queries it unblocks are
    /// *linked* to this rather than parented to it - only the query that asked for the read is
    /// its child. See `PersistentTable::load_partition`.
    pub span: Span,
    /// The level of the read, whose task queue it ran in, and the level its partition waits in the inbox at: the
    /// highest of everything parked on it ([F174](../../../../docs/src/features/latency-levels-in-the-shard.md),
    /// [Resolved #513 and #514](../../../../docs/src/appendix/resolved/waits-raised-to-their-waiters.md))
    pub level: LoadLevel,
}

impl LoadedPartition {
    /// A copy of a read that holds its bytes, or none for a decoded one, which holds the only copy of what
    /// it decoded (O201)
    #[must_use]
    pub fn try_clone(&self) -> Option<Self> {
        // the read copied as a refcount on its buffers, and its span
        Some(LoadedPartition {
            partition_id: self.partition_id,
            data: self.data.try_clone()?,
            span: self.span.clone(),
            level: self.level.clone(),
        })
    }
}

/// A partition a shard's loader read, and the table it belongs to
pub struct LoadedPartitionKinds<D: ShoalDatabase> {
    /// The table this partition is for
    pub table: D::TableNames,
    /// The partition that was loaded from storage
    pub loaded: LoadedPartition,
}

#[cfg(test)]
mod tests {
    use super::{QueryMetadata, ReadPlan};

    /// Everything a query carries from one shard to another is `Send` in its own right (item 133)
    ///
    /// `ServerMsg` asserts `Send` for the whole enum with an `unsafe impl`, so a field that is not
    /// `Send` compiles anyway. A query's metadata crosses shards on every split get: its plan was
    /// cloned on the coordinator and dropped on the shard that ran the share. When the plan held
    /// an `Rc`, two threads raced on its count and freed it twice, and a two key get crashed the
    /// node ([Resolved #133](../../../docs/src/appendix/resolved/read-plan-rc-across-shards.md)).
    /// This makes the compiler check what the `unsafe impl` does not.
    #[test]
    fn what_a_query_carries_between_shards_is_send() {
        /// Compiles only for a type that may be moved to another thread
        fn assert_send<T: Send>() {}
        assert_send::<ReadPlan>();
        assert_send::<QueryMetadata>();
        // and an answer, which reaches its connection's relay from whichever shard ran its query;
        // a read's range of an object rides one too (F109)
        assert_send::<super::Reply>();
        // and a lane handed to the executor hosting its slot, which crosses by design (F84)
        assert_send::<crate::server::peer::handoff::HandedLane>();
        // and a walk's page, whose answer reaches whoever asked from the executor hosting its tablet,
        // its records where their reads put them (F134): a glommio read's buffer, which never leaves
        // its executor, would compile here inside `ServerMsg::Walk` and fail this
        assert_send::<crate::server::shard::walk::WalkPage>();
        assert_send::<crate::server::tables::RecordBytes>();
    }

    /// Only a Bulk scan's answer is paced on its link: a Standard or Critical scan's, an object's and a whole
    /// answer's never are (F177)
    #[test]
    fn only_a_bulk_scans_answer_is_paced_on_its_link() {
        use super::ReplyKind;
        use crate::shared::levels::LatencyLevel;
        // a scan's answer by its level
        assert!(ReplyKind::Scan { latency: LatencyLevel::Bulk }.is_bulk_scan());
        for latency in [LatencyLevel::Critical, LatencyLevel::Standard] {
            assert!(!ReplyKind::Scan { latency }.is_bulk_scan(), "{latency}");
        }
        // and every other answer that may stream
        for kind in [ReplyKind::Whole, ReplyKind::Share, ReplyKind::Object, ReplyKind::Admin] {
            assert!(!kind.is_bulk_scan(), "{kind:?}");
        }
    }
}
