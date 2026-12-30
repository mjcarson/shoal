//! A single shard in Shoal

pub mod backup;
mod gather;
mod groups;
mod handoff;
mod idle;
pub(crate) mod inbox;
// a lower level's bound, which a resource kept by level takes too (F178)
pub(crate) use idle::FORCED_EVERY;
pub use groups::membership_as_of;
pub mod meter;
pub mod migrate;
mod objects;
mod outbox;
pub mod partitions;
mod placement;
pub use placement::{LedStripes, ReclaimTarget, RecoveryWork, ScrubGroup};
mod reads;
pub mod repair;
pub mod restore;
pub mod running;
mod snapshots;
mod stats;
pub mod scan;
pub mod walk;

use shoal_channel::KeptReceiver;
use bytes::Bytes;
use futures::{
    io::{ReadHalf, WriteHalf},
    AsyncReadExt, AsyncWriteExt,
};
use glommio::{
    enclose,
    net::{TcpListener, TcpStream},
    CpuSet, Latency, LocalExecutorPoolBuilder, PoolPlacement, PoolThreadHandles, Shares, Task,
    TaskQueueHandle,
};
use kanal::{AsyncReceiver, AsyncSender};
use rkyv::{
    bytecheck::CheckBytes,
    rancor::Strategy,
    util::AlignedVec,
    validation::{archive::ArchiveValidator, shared::SharedValidator, Validator},
    Archive, DeserializeUnsized,
};
use rustls::ServerConfig;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use std::{cell::Cell, cell::RefCell};
use std::{collections::HashMap, collections::HashSet, io::IoSlice};
use tracing::{event, info_span, instrument, Instrument, Level, Span};
use uuid::Uuid;

use super::authorize::{not_an_admin, Access, Authorizer, Positions, Reach};
use super::cancel::CancelBoard;
use super::control::{offer, AdminCall, ControlRequest, NotTaken};
use super::database::ShoalDatabase;
use super::hosting::Hosting;
use super::map::{MapCell, TabletMap};
use crate::shared::pools::ObjectPolicy;
use super::messages::{Answer, PeerEvent, QueryMetadata, ReadPlan, Reply, ReplyKind, ServerMsg};
use super::peer::{
    self, Frame, FrameKey, Lane, LinkEvent, ListenerContext, Local, PeerSetup, Peers, Pending,
    ShardTransportView,
};
use super::replication::ShardNetwork;
use super::request_body::{BodyAssembly, RequestBody};
use super::ring::Ring;
use super::routing::ArchivedShardRouting;
use super::stage_profile::{self, StageStamps, Stamp};
use meter::QueryMeter;
use outbox::{Next, OutStream, Outbox};
use super::tls;
use super::trace;
use super::{Comms, Conf, ServerError};
use crate::shared::grants::Privileges;
use crate::shared::identity::NodeId;
use crate::shared::levels::{LatencyLevel, RequestKind};
use crate::shared::traits::TableNameSupport;
use crate::{
    shared::{
        auth::{
            scram::{ScramServer, ServerStep},
            AuthError, CredentialStore, Principal,
        },
        protocol::{
            self,
            admin::{self as proto_admin, AdminError, AdminRequest, AdminResponse},
            auth::{self as proto_auth, AuthMechanism, AuthStatus},
            cancel,
            error::{self as proto_error, ErrorCode},
            handshake,
            object::{self, ObjectOp, ObjectOutcome},
            read::{
                self, ReadOptions, SessionToken, CLIENT_CAP_READ_OPTIONS, READ_OPTIONS_HEAD_LEN,
            },
            stats::query_op_index,
            stream::{self, Hold, Inbound, Step},
            trace::{TraceContext, TRACE_CONTEXT_LEN},
            Flags, Header, MessageType, ProtocolError, HELD_WIRE_VERSION, NAN_HELD_WIRE_VERSION, TOTALS_WIRE_VERSION,
        },
        queries::{ArchivedQueries, Queries},
        responses::ResponseActionNames,
        traits::{QuerySupport, ShoalResponseSupport},
    },
    storage::{FullArchiveMap, LoaderMsg, Loaders},
};

/// Read the trace context a request frame carries, if its header says it carries one
///
/// Split out of the relay so that the flag check, the read and the decode are one step there. A
/// frame with the flag clear reads nothing at all, which is every frame a client that is not
/// tracing sends.
///
/// # Arguments
///
/// * `tcp_rx` - The read half of the connection this frame is arriving on
/// * `header` - The already checked header of the frame being read
async fn read_trace_context(
    tcp_rx: &mut ReadHalf<TcpStream>,
    header: &protocol::Header,
) -> Result<Option<TraceContext>, ServerError> {
    // a frame with the flag clear carries no context, and reading one would eat its payload
    if header.trace_len() == 0 {
        return Ok(None);
    }
    // take exactly the bytes a context is, onto the stack
    let mut raw = [0u8; TRACE_CONTEXT_LEN];
    tcp_rx.read_exact(&mut raw).await?;
    // and turn them into the context the client sent
    Ok(Some(TraceContext::decode(&raw)?))
}

/// Read the read options section a request frame carries, if its header says it carries one
///
/// Two reads rather than one: the head says how many tokens follow, and the tokens are read
/// only once their count has been judged against the bound. Like the trace context this is a
/// buffer of its own, so the payload after it still lands at the start of its allocation
/// ([F41](../../../docs/src/features/read-consistency.md)).
///
/// # Arguments
///
/// * `tcp_rx` - The read half of the connection this frame is arriving on
/// * `header` - The already checked header of the frame being read
async fn read_read_options(
    tcp_rx: &mut ReadHalf<TcpStream>,
    header: &protocol::Header,
) -> Result<Option<(ReadOptions, usize)>, ServerError> {
    // a frame with the flag clear carries no section, and reading one would eat its payload
    if !header.has_read_options() {
        return Ok(None);
    }
    // the head first, which says how many token bytes follow
    let mut head = [0u8; READ_OPTIONS_HEAD_LEN];
    tcp_rx.read_exact(&mut head).await?;
    let (mut options, token_bytes) = ReadOptions::decode_head(&head)?;
    // then exactly the tokens the head named
    if token_bytes > 0 {
        let mut tokens = vec![0u8; token_bytes];
        tcp_rx.read_exact(&mut tokens).await?;
        options.decode_tokens(&tokens)?;
    }
    Ok(Some((options, READ_OPTIONS_HEAD_LEN + token_bytes)))
}

/// Write a trace id out the way a collector shows it
///
/// `TraceContext` holds bytes rather than an OpenTelemetry id, so that `shoal-proto` links no
/// tracing stack. This is the one place the server wants them as the 32 hex digits somebody would
/// paste into a collector's search box.
///
/// # Arguments
///
/// * `wire_trace` - The trace context to write the trace id of
fn hex_trace_id(wire_trace: &TraceContext) -> String {
    // two hex digits per byte, in the order they went on the wire
    wire_trace
        .trace_id()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// What one client connection's write relay owes and has not started writing
///
/// Shared by the connection's two relays, which run on the same executor, so it is cells rather
/// than atomics. The read relay stops reading bundles while the answers owed to this connection
/// are at `networking.max_queued_replies`, and the write relay wakes it as it drains them - the
/// model the peer lanes' in-flight bound already used
/// ([Resolved #15](../../../docs/src/appendix/resolved/backlog-bounds.md)). Since
/// [F73](../../../docs/src/features/bodies-across-frames.md) an answer the relay has begun to
/// stream is no longer counted: it is being written, a frame at a time. Since
/// [F114](../../../docs/src/features/early-cancel-cut.md) the read relay leaves here the bundles it
/// read a cancel of, so the write relay cuts a stream of theirs it has begun before its next frame,
/// rather than once the connection's shard hands the cancel on.
#[derive(Default)]
struct ReplyBacklog {
    /// Answers the write relay has taken off the channel and not yet started writing
    unwritten: Cell<usize>,
    /// Whether the write relay has ended, so nothing will ever drain this connection again
    closed: Cell<bool>,
    /// The read relay, if it is waiting for room
    waker: Cell<Option<Waker>>,
    /// The bundles the read relay read a cancel of that the write relay has not yet acted on, in
    /// the order they were read
    cancels: RefCell<Vec<Uuid>>,
}

impl ReplyBacklog {
    /// Leave a bundle the read relay read a cancel of for the write relay, before the cancel is
    /// handed to the connection's shard (F114)
    ///
    /// # Arguments
    ///
    /// * `bundle` - The bundle
    fn note_cancel(&self, bundle: Uuid) {
        self.cancels.borrow_mut().push(bundle);
    }

    /// Take every bundle the read relay read a cancel of since the write relay last looked (F114)
    fn take_cancels(&self) -> Vec<Uuid> {
        // nothing read is the usual case, and costs no allocation
        if self.cancels.borrow().is_empty() {
            return Vec::new();
        }
        std::mem::take(&mut *self.cancels.borrow_mut())
    }

    /// Note how many answers the write relay holds and has not started, waking the read relay
    /// when that fell
    ///
    /// # Arguments
    ///
    /// * `unstarted` - The answers it holds and has not started writing
    fn set_unstarted(&self, unstarted: usize) {
        let before = self.unwritten.replace(unstarted);
        // a read relay waiting for room may now have it
        if unstarted < before {
            if let Some(waker) = self.waker.take() {
                waker.wake();
            }
        }
    }

    /// Note that the write relay has ended, and wake the read relay so it ends too
    fn close(&self) {
        // nothing will drain this connection again
        self.closed.set(true);
        // so a read relay waiting for room has to hear it rather than wait forever
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }
}

/// The bytes one shard's client connections hold in bundles still being assembled
///
/// A stream takes its whole declared length at its opener and gives it back when its bundle is
/// routed or its connection ends, so the bytes a shard can be asked to hold for streams that are
/// not done are bounded however many connections send them
/// ([F73](../../../docs/src/features/bodies-across-frames.md)). Shard local, so cells.
struct AssemblyBudget {
    /// The bytes the shard's streams may hold at once
    limit: u64,
    /// The bytes they hold now
    used: Cell<u64>,
}

impl AssemblyBudget {
    /// A budget of so many bytes
    ///
    /// # Arguments
    ///
    /// * `limit` - The bytes this shard's streams may hold at once
    fn new(limit: u64) -> Rc<Self> {
        Rc::new(AssemblyBudget {
            limit,
            used: Cell::new(0),
        })
    }

    /// Take some bytes of the budget, if they are there to take
    ///
    /// # Arguments
    ///
    /// * `budget` - The budget
    /// * `bytes` - How many bytes
    fn reserve(budget: &Rc<Self>, bytes: u64) -> Option<Reservation> {
        let used = budget.used.get();
        if used.saturating_add(bytes) > budget.limit {
            return None;
        }
        budget.used.set(used + bytes);
        Some(Reservation {
            budget: budget.clone(),
            bytes,
        })
    }
}

/// Bytes taken from a shard's assembly budget, given back when this is dropped
pub struct Reservation {
    /// The budget they came from
    budget: Rc<AssemblyBudget>,
    /// How many
    bytes: u64,
}

impl Drop for Reservation {
    /// Give the bytes back
    fn drop(&mut self) {
        self.budget
            .used
            .set(self.budget.used.get().saturating_sub(self.bytes));
    }
}

/// What a connection that was granted streams needs to read them
/// ([F73](../../../docs/src/features/bodies-across-frames.md))
struct StreamLane {
    /// The longest bundle this server assembles, as it advertised at the hello
    bound: u64,
    /// The bytes this shard's connections may hold in bundles being assembled
    budget: Rc<AssemblyBudget>,
    /// Where a refusal of one of this connection's streams is queued for its write relay
    refusals: AsyncSender<Reply>,
}

/// A bundle being assembled from its stream, and what it is routed with once it is whole
struct Assembling {
    /// The bytes read so far, or where they go as they arrive
    assembly: Body,
    /// The bundle's root span, opened at its opener
    span: Span,
    /// What the opener said about the bundle's reads
    options: Option<ReadOptions>,
    /// The latency level the opener named, if it named one; an object's is on its operation (F173)
    latency: Option<LatencyLevel>,
    /// The shard's budget this bundle holds until it is routed; a piped put holds a window instead
    _reservation: Option<Reservation>,
    /// The object operation these bytes are a put's, when they are not a bundle's
    /// ([F80](../../../docs/src/features/object-wire.md))
    object: Option<Box<ObjectOp>>,
}

/// Where a stream's bytes go as they are read
enum Body {
    /// Into one buffer, routed whole once its last bytes are in
    Assembled(BodyAssembly),
    /// To an object task as each frame arrives, through a channel of a window's frames: a put
    /// past its pool's inline threshold ([F86](../../../docs/src/features/replicated-pools.md))
    Piped(AsyncSender<Vec<u8>>),
    /// Nowhere: the task the stream was piped to has gone, and its bytes are read and dropped
    Drained,
}

/// What a connection granted objects needs to judge a put before it reads the put's bytes
/// ([F80](../../../docs/src/features/object-wire.md))
#[derive(Clone)]
struct ObjectGate {
    /// The shard's map, whose committed pools and bindings name each bucket's inline threshold
    map: MapCell,
    /// The node's object store, once started: a node with one writes a pool's stripes (F86)
    store: Arc<std::sync::OnceLock<crate::server::objects::ObjectStore>>,
    /// Whether this node starts an object store once its shards answer, so a put past the
    /// threshold before it has is asked again rather than refused for good (item 237)
    store_starts: bool,
    /// The frames of a put's bytes a connection reads ahead of what its holders took
    window_frames: usize,
    /// How long a put's task may take none of its bytes before its connection's reader gives
    /// the put up and reads on: the node's query deadline (item 309)
    feed_stall: Duration,
}

impl ObjectGate {
    /// Whether a bucket serves a write of this many bytes, before any of them are read, and
    /// whether they are piped to its task as they arrive rather than assembled whole
    ///
    /// A put past its pool's inline threshold, on a node that writes stripes, is piped: it is
    /// any length, held a window at a time ([F86](../../../docs/src/features/replicated-pools.md)).
    /// On a node whose object store has not started yet it is refused `NotReady`, to be asked
    /// again ([Resolved #237](../../../docs/src/appendix/resolved/object-store-starts-after-the-shards.md)).
    ///
    /// # Arguments
    ///
    /// * `op` - The write
    ///
    /// # Errors
    ///
    /// The outcome to answer by name, and why.
    fn judge<S: ShoalDatabase>(&self, op: &ObjectOp) -> Result<bool, (ObjectOutcome, String)> {
        // a bucket the schema declares
        let Some(ops) = <S::ClientType as QuerySupport>::object_queries(op.bucket) else {
            return Err((
                ObjectOutcome::UnknownBucket,
                format!("the schema declares no bucket of id {:#018x}", op.bucket.0),
            ));
        };
        // bound to a pool
        let map = self.map.get();
        let Some((_, pool)) = map.objects.pool_of(ops.name()) else {
            return Err((ObjectOutcome::UnknownBucket, unbound_bucket(&map, ops.name())));
        };
        // and the operation within the bucket's bounds, judged as this node will be once its
        // object store runs
        let stripes = self.store.get().is_some();
        object::judge_op(op, pool.inline_threshold(), stripes || self.store_starts)?;
        // a put past the threshold before the store runs is asked again (item 237)
        let past = op.kind == object::ObjectOpKind::Put && op.length > pool.inline_threshold();
        if past && !stripes {
            return Err(objects::store_starting());
        }
        Ok(past)
    }
}

/// The capabilities a server grants a client that asked for some
///
/// Every one this build reads, but objects only beside streams: an object's bytes are a stream
/// ([F80](../../../docs/src/features/object-wire.md)).
///
/// # Arguments
///
/// * `asked` - The capability byte the client's hello carried
///
/// Scans are granted only by a node that answers them, a standalone one until a cluster activates
/// its scans' wire version, and only beside streams, since an answer's body is one, and cancels,
/// so a page its client dropped stops at its next step
/// ([F144](../../../docs/src/features/scan-pages-on-the-wire.md)).
///
/// A page answered as an aggregate's partial is granted only beside scans, and only by a node that answers
/// one: a standalone node, or a cluster's once it activated its aggregates' wire version
/// ([F156](../../../docs/src/features/shard-aggregates.md)).
///
/// # Arguments
///
/// * `asked` - The capability byte the client's hello carried
/// * `answers` - What of a scan this node answers now
const fn granted_caps(asked: u8, answers: ScanAnswers) -> u8 {
    let mut caps = asked & stream::CLIENT_CAPS;
    if caps & stream::CLIENT_CAP_STREAMS == 0 {
        caps &= !object::CLIENT_CAP_OBJECTS;
    }
    let needs = stream::CLIENT_CAP_STREAMS | cancel::CLIENT_CAP_CANCEL;
    if !answers.scans || caps & needs != needs {
        caps &= !crate::shared::protocol::scan::CLIENT_CAP_SCANS;
    }
    if !answers.aggregates || caps & crate::shared::protocol::scan::CLIENT_CAP_SCANS == 0 {
        caps &= !crate::shared::protocol::scan::CLIENT_CAP_SCAN_AGGREGATES;
    }
    // ordered pages beside scans alone, by a node that answers them (F166)
    if !answers.ordered || caps & crate::shared::protocol::scan::CLIENT_CAP_SCANS == 0 {
        caps &= !crate::shared::protocol::scan::CLIENT_CAP_ORDERED_SCANS;
    }
    caps
}

/// What of a client's scans a node answers, judged once for a connection's life at its accept
#[derive(Debug, Clone, Copy)]
struct ScanAnswers {
    /// It answers a scan's pages ([F151](../../../docs/src/features/scan-wire-version.md))
    scans: bool,
    /// It answers a page as an aggregate's partial ([F156](../../../docs/src/features/shard-aggregates.md))
    aggregates: bool,
    /// It answers an ordered page ([F166](../../../docs/src/features/ordered-pages.md))
    ordered: bool,
}

impl StreamSettings {
    /// Whether this node answers a scan's pages now, which a connection is granted scans by once,
    /// at its hello
    ///
    /// A standalone node answers them from its start. A cluster's node answers them once its map
    /// carries the scans' wire version activated, so no member that cannot read the frames, or the
    /// `scan` privilege, is ever asked to ([F151](../../../docs/src/features/scan-wire-version.md)).
    /// Activation never goes back, so a connection granted scans stays past it for its life, and
    /// one opened before it is granted none, and is ended by a scan's frame.
    ///
    /// A page answered as an aggregate's partial is answered the same way, from a standalone node's start
    /// and a cluster's activation of its aggregates' wire version (F156), and so is an ordered page, past its
    /// own wire version (F166).
    fn answers_scans(&self) -> ScanAnswers {
        let activated = self.objects.map.get().activated_wire;
        ScanAnswers {
            scans: self.standalone || activated >= crate::shared::protocol::SCAN_WIRE_VERSION,
            aggregates: self.standalone || activated >= crate::shared::protocol::AGGREGATE_WIRE_VERSION,
            ordered: self.standalone || activated >= crate::shared::protocol::ORDERED_WIRE_VERSION,
        }
    }
}

/// What a connection's write relay needs to stream answers to a client that asked for them
/// ([F73](../../../docs/src/features/bodies-across-frames.md))
#[derive(Debug, Clone, Copy)]
struct StreamOut {
    /// The payload bytes of each data frame, cut to the client's frame
    frame: usize,
    /// The longest answer the client assembles, as it said at the hello
    client_body: u64,
}

/// How many streamed answers one connection writes at once, taking turns
const STREAM_INTERLEAVE: usize = 4;

/// Who a bundle came in by, which decides whether the front door judges it
///
/// A client's bundle is judged by the front door that refuses a bucket's generated tables; one an
/// object task built on this shard is not, which is the one way those tables are written
/// ([F80](../../../docs/src/features/object-wire.md)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Front {
    /// Read off a client's connection
    Client,
    /// Built by an object task on this shard
    Internal,
}

/// How much longer than a query's own deadline an object task waits for its answer
///
/// A query is answered by its deadline - refused, or failed as unknown - so this is slack for the
/// answer's trip back, after which the task gives up on an answer that is not coming.
const OBJECT_QUERY_SLACK: Duration = Duration::from_secs(1);

/// Why a forward between this build and one before item 453 is refused: its bundles' bytes moved with the
/// client wire, so a build on either side would misread the other's
/// ([item 453](../../../docs/src/appendix/resolved/key-named-for-every-table.md))
const UNNAMED_FORWARD: &str =
    "a forward between this node and a peer of a build before item 453, which names no key beside its identity, is refused";

/// Pass one peer a cancel of a bundle down its data lane, behind every forward already queued there
///
/// Returns whether it was queued. A peer whose lane negotiated no [`CAP_CANCEL_V1`] is sent
/// none, since a build before F75 would end the lane on a frame it does not know, and a full
/// queue loses the cancel and nothing else: the shares run and their answers are dropped
/// ([F75](../../../docs/src/features/client-cancel.md)).
///
/// # Arguments
///
/// * `peers` - This shard's links to its peers
/// * `node` - The peer owed shares of the bundle
/// * `bundle` - The bundle
/// * `before` - Every forward of the bundle at an attempt below this is cancelled
/// * `max` - The largest frame this node writes
///
/// [`CAP_CANCEL_V1`]: crate::shared::protocol::peer::CAP_CANCEL_V1
fn send_peer_cancel<D: ShoalDatabase>(
    peers: &mut Peers<D>,
    node: NodeId,
    bundle: Uuid,
    before: u64,
    max: u32,
) -> bool {
    // a peer built before F75 would end the lane on a frame it does not know
    if !peers.grants(
        node,
        Lane::Data,
        crate::shared::protocol::peer::CAP_CANCEL_V1,
    ) {
        return false;
    }
    // the bound is this shard's own, which minted every attempt its lanes carry
    let body = crate::shared::protocol::peer::PeerCancel {
        bundle: *bundle.as_bytes(),
        before,
    }
    .encode();
    // frame it as a cancel of this bundle
    let frame = match Frame::new(
        MessageType::Cancel,
        vec![Bytes::copy_from_slice(&body)],
        FrameKey::Cancel(bundle),
        max,
    ) {
        Ok(frame) => frame,
        Err(error) => {
            event!(Level::WARN, msg = "could not frame a peer cancel", %node, ?error);
            return false;
        }
    };
    // a full queue loses the cancel and nothing else
    peers.enqueue(node, Lane::Data, frame).is_ok()
}

/// What a shard's client listener gives every connection that asks for streams
/// ([F73](../../../docs/src/features/bodies-across-frames.md))
#[derive(Clone)]
struct StreamSettings {
    /// The payload bytes of a streamed answer's data frames
    frame: u32,
    /// The longest bundle this server assembles from a stream
    bound: u64,
    /// The bytes this shard's connections may hold in bundles being assembled
    budget: Rc<AssemblyBudget>,
    /// What a connection granted objects judges a put by (F80)
    objects: ObjectGate,
    /// Whether this node is a standalone one, which answers a scan's pages from its start (F144);
    /// a cluster's answers them once its scans' wire version is activated
    /// ([F151](../../../docs/src/features/scan-wire-version.md))
    standalone: bool,
    /// The node's links, whose share a scan's answers leaving by each are paced to; none on a node
    /// with scans turned off ([F147](../../../docs/src/features/scan-link-pace.md))
    links: Option<Arc<crate::server::link_pace::Links>>,
    /// How long a scan's answer may wait with none of it taken before its connection is ended
    /// ([item 380](../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
    stall_after: Duration,
    /// Where this shard counts the connections it ended for it
    stalls: Rc<Cell<u64>>,
    /// What a connection opened for Critical bundles is judged and run by (F174)
    critical: CriticalGate,
}

/// The most bytes of a Critical bundle a shard reads at its drain to find the tables it names, when its principal holds
/// `critical` on some of the schema's tables and not others
///
/// A Critical bundle is a few gets, well within it. One past it waits as Standard unread, so no client can have the
/// drain validate large bundles ahead of every level; it is still served at Critical once its turn comes, if every
/// table it names holds `critical` for its principal then
/// ([item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md)).
pub(crate) const CRITICAL_JUDGED_BUNDLE_BYTES: usize = 4 * 1024;

/// Whether a Critical bundle may wait as Critical, judged at its shard's drain by what its principal holds
///
/// Unread when the principal holds `critical` on every table the schema declares or on none; read to find each query's
/// table when it holds it on some, up to [`CRITICAL_JUDGED_BUNDLE_BYTES`], and a bundle past it or unreadable waits as
/// Standard, an unreadable one to be refused when it is handled
/// ([item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md)).
///
/// # Arguments
///
/// * `access` - What the bundle's principal holds now
/// * `body` - The bundle's bytes, as its relay read them
fn critical_bundle<D: ShoalDatabase>(access: &Access, body: &[u8]) -> bool
where
    for<'b> <<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>>,
{
    match access.critical_on_tables() {
        // every declared table, or none: nothing of the bundle needs reading
        Reach::Every => true,
        Reach::None => false,
        // some: a bundle within the bound is read to find each query's table
        Reach::Some => {
            if body.len() > CRITICAL_JUDGED_BUNDLE_BYTES {
                return false;
            }
            Queries::<D::ClientType>::access(body).is_ok_and(|archived| bundle_holds_critical::<D>(access, archived))
        }
    }
}

/// Whether every table a bundle names holds `critical` for its principal
///
/// # Arguments
///
/// * `access` - What the bundle's principal holds now
/// * `archived` - The bundle, validated
fn bundle_holds_critical<D: ShoalDatabase>(access: &Access, archived: &ArchivedQueries<D::ClientType>) -> bool {
    match access.critical_on_tables() {
        // every declared table, or none, whatever the bundle names
        Reach::Every => true,
        Reach::None => false,
        // some: each query's table, by its position
        Reach::Some => archived
            .queries
            .iter()
            .all(|kind| access.critical_on(<D::ClientType as QuerySupport>::archived_query_table(kind).position())),
    }
}

/// Whether an object operation's bucket holds `critical` for its principal, none for a bucket the schema does not
/// declare (item 538)
///
/// # Arguments
///
/// * `access` - What the operation's principal holds now
/// * `op` - The operation
fn object_holds_critical<D: ShoalDatabase>(access: &Access, op: &ObjectOp) -> bool {
    // the bucket the operation names, by its place among the schema's buckets
    let Some(ops) = <D::ClientType as QuerySupport>::object_queries(op.bucket) else {
        return false;
    };
    <D::ClientType as QuerySupport>::bucket_names()
        .iter()
        .position(|name| *name == ops.name())
        .is_some_and(|position| access.critical_on_bucket(position))
}

/// What a shard's client listener judges a connection opened for Critical bundles by, and runs one in
/// ([F174](../../../docs/src/features/latency-levels-in-the-shard.md))
///
/// It judges only which queue the connection's relays run in, at its hello, and whether it stays open; whether each
/// message it sends waits as Critical is judged where the shard drains it, against that message's own table or bucket
/// ([item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md)).
#[derive(Clone)]
struct CriticalGate {
    /// The shard's compiled grants, which its loop recompiles with every map and this only reads, never across an
    /// await
    authorizer: Rc<RefCell<Authorizer>>,
    /// How many times the shard's loop has compiled its grants, bumped at each, which a Critical connection's relay
    /// compares before each frame to know when to judge its principal again
    compiled: Rc<Cell<u64>>,
    /// Critical's task queue, which a Critical connection's relays run in for as long as it stays open
    queue: TaskQueueHandle,
}

impl CriticalGate {
    /// Whether a connection's principal may have its connection read and written in Critical's queue: no principal,
    /// on a node that asks no authentication and holds nobody to its grants; an admin; or one granted `critical` on
    /// any table or bucket
    ///
    /// # Arguments
    ///
    /// * `principal` - Who the connection authenticated as, if it did
    fn admits(&self, principal: Option<&str>) -> bool {
        // a connection with no principal is held to nothing
        let Some(principal) = principal else {
            return true;
        };
        // what its grants hold, read and let go of at once
        self.authorizer.borrow().held_by(principal).names_critical()
    }
}

/// What a connection read and written in Critical's queue is held to, frame by frame
/// ([item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md))
///
/// It carries Critical bundles alone, their data frames and cancels, and only while its principal still holds
/// `critical` somewhere: a grant revoked since its hello ends it at its next frame, before the frame's body is read,
/// and its client opens an ordinary connection in its place. The server closes no connection on a timer, so a revoke
/// left to the client's recycling would leave a client that never recycles in Critical's queue for good.
struct CriticalWatch {
    /// The gate its principal was admitted by, whose counter of compiled grants says when to judge it again
    gate: CriticalGate,
    /// Who the connection authenticated as, if it did
    principal: Option<String>,
    /// The gate's counter as the principal was last judged
    seen: u64,
}

/// Why a connection read and written in Critical's queue was ended
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CriticalEnd {
    /// Its principal holds `critical` nowhere now, a grant revoked since it was judged
    Revoked,
    /// It sent a frame other than a Critical bundle, a bundle's data or a cancel
    NotCritical(MessageType),
}

impl CriticalWatch {
    /// A watch on a connection whose principal was just admitted to Critical's queue
    ///
    /// # Arguments
    ///
    /// * `gate` - The gate it was admitted by
    /// * `principal` - Who the connection authenticated as, if it did
    /// * `seen` - The gate's counter as it was admitted
    fn new(gate: CriticalGate, principal: Option<String>, seen: u64) -> Self {
        CriticalWatch { gate, principal, seen }
    }

    /// Whether the connection may carry the frame whose header was just read, before anything of its body is
    ///
    /// The counter is one load a frame; only when it has moved is the principal judged again, under a borrow of the
    /// shard's grants let go of at once, never held across an await.
    ///
    /// # Arguments
    ///
    /// * `header` - The frame's header
    ///
    /// # Errors
    ///
    /// Why the connection ends: its principal holds `critical` nowhere now, or the frame is none it carries.
    fn judge(&mut self, header: &Header) -> Result<(), CriticalEnd> {
        // the grants compiled again since the principal was last judged: judge it against them
        let compiled = self.gate.compiled.get();
        if compiled != self.seen {
            self.seen = compiled;
            if !self.gate.admits(self.principal.as_deref()) {
                return Err(CriticalEnd::Revoked);
            }
        }
        match header.kind {
            // a Critical bundle's data and a cancel of one
            MessageType::Data | MessageType::Cancel => Ok(()),
            // a bundle, whole or an opener, that names Critical in its header
            MessageType::Queries if LatencyLevel::of_flags(header.flags) == Some(LatencyLevel::Critical) => Ok(()),
            // anything else: a bundle at another level, a scan's page, an object operation, a control frame
            other => Err(CriticalEnd::NotCritical(other)),
        }
    }
}

/// A future that resolves once a client connection owes fewer answers than its bound
///
/// Resolves `true` when there is room to read another bundle and `false` when the write relay
/// has ended, in which case the connection is over. A bundle's answers are not counted until
/// they exist, so the answers owed can pass the bound by what was running when it closed - which
/// is bounded in turn by the mesh, the pending and the parked bounds.
struct ReplyRoom<'a> {
    /// What the write relay has taken off the channel and not yet written
    backlog: &'a ReplyBacklog,
    /// The channel the write relay drains, read only for its length
    client_rx: &'a AsyncReceiver<Reply>,
    /// The most answers this connection may owe before it stops being read
    bound: usize,
}

impl Future for ReplyRoom<'_> {
    type Output = bool;

    /// Resolve when the answers owed fall under the bound or the write relay ends
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // a connection nobody is writing to is over
        if self.backlog.closed.get() {
            return Poll::Ready(false);
        }
        // the answers owed are those on the channel and those taken off it but not yet written
        if self.backlog.unwritten.get() + self.client_rx.len() < self.bound {
            return Poll::Ready(true);
        }
        // otherwise wait for the write relay to start on another answer
        self.backlog.waker.set(Some(cx.waker().clone()));
        Poll::Pending
    }
}

/// Relay bundles of queries from one client into this node
///
/// Nothing in here panics. Every failure ends this one connection and leaves the shard and every
/// other client it is serving alone, which is what it means for a relay to be a per connection
/// task rather than a shared one.
///
/// Since [F73](../../../docs/src/features/bodies-across-frames.md) a bundle longer than a frame
/// arrives as an opener and data frames, on a connection that was granted streams. Its bytes are
/// assembled as they arrive and it is routed, once whole, exactly as a bundle read in one frame
/// is: the shards cannot tell the two apart. A stream this server will not take - longer than it
/// advertised, or past the shard's assembly budget - is answered by name and drained, and the
/// connection goes on; a stream whose frames break its rules ends the connection.
///
/// # Arguments
///
/// * `peer` - The client this relay is reading from
/// * `tcp_rx` - The read half of that client's connection
/// * `kanal_tx` - The channel to forward bundles into this node on, which keeps the lowest level they wait at, for
///   the connection's cancels and its end to wait behind (F174)
/// * `max_frame_bytes` - The largest frame this server will accept
/// * `principal` - Who this connection authenticated as, if it did, for its admin requests
/// * `backlog` - What this connection's write relay has taken and not yet written
/// * `client_rx` - The channel this connection's answers wait on, read only for its length
/// * `max_queued_replies` - The most answers this connection may owe before it stops being read
/// * `meter` - Where this shard counts what its clients sent and were answered
/// * `lane` - What reading streams needs, if this connection was granted them
/// * `cancel` - Whether this connection was granted cancels
/// * `objects` - What judging a put needs, if this connection was granted objects
/// * `scans` - Whether this connection was granted scans (F144)
/// * `scan_caps` - The scans' capability bits it was granted: pages answered as an aggregate's partial
///   (F156) and ordered pages (F166)
/// * `rto` - The floor this connection holds until it carries an object operation, if it holds one
/// * `congestion` - The congestion control it takes once it carries one, if one is named (F112)
/// * `watch` - What a connection read and written in Critical's queue is held to, frame by frame: Critical bundles
///   alone, and only while its principal holds `critical` somewhere
///   ([item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md))
#[allow(clippy::too_many_arguments)]
async fn client_rx_relay<S: ShoalDatabase>(
    peer: Uuid,
    mut tcp_rx: ReadHalf<TcpStream>,
    kanal_tx: &inbox::RelayTx<S>,
    max_frame_bytes: u32,
    principal: Option<String>,
    backlog: &ReplyBacklog,
    client_rx: &AsyncReceiver<Reply>,
    max_queued_replies: usize,
    meter: &QueryMeter,
    lane: Option<StreamLane>,
    cancel: bool,
    objects: Option<ObjectGate>,
    scans: bool,
    scan_caps: u8,
    mut rto: Option<ClientRto>,
    mut congestion: Option<ObjectCongestion>,
    mut watch: Option<CriticalWatch>,
) {
    // the bundles this connection is streaming, by their ids
    let mut inbound: Inbound<Assembling> = Inbound::new(lane.as_ref().map_or(0, |lane| lane.bound));
    // keep waiting for messages until  our tcp socket closes
    loop {
        // have a buffer for the header of the next frame
        let mut preamble = [0u8; protocol::REQUEST_PREAMBLE_LEN];
        // try to read the header of the next message from our tcp socket
        if let Err(error) = tcp_rx.read_exact(&mut preamble).await {
            // if this was an unexpected EOF error then assume the client died
            if error.kind() == std::io::ErrorKind::UnexpectedEof {
                break;
            }
            // any other read error ends this connection and only this connection
            event!(Level::ERROR, msg = "failed to read a frame header", %peer, ?error);
            break;
        }
        // check the header before its length is used for anything
        //
        // this is what closes the hole where a peer could name its own allocation size, and it
        // has to happen here rather than after the allocation below
        let header = match protocol::decode_client_request(&preamble, max_frame_bytes) {
            Ok(header) => header,
            Err(error) => {
                event!(Level::ERROR, msg = "refused a frame", %peer, %error);
                break;
            }
        };
        // a connection read in Critical's queue carries Critical bundles alone, and only while its principal holds
        // `critical` somewhere: anything else ends it here, before a byte of the frame's body is read (item 538)
        if let Some(watch) = &mut watch {
            match watch.judge(&header) {
                Ok(()) => {}
                // a revoke since its principal was judged: its client opens an ordinary connection in its place
                Err(CriticalEnd::Revoked) => {
                    event!(
                        Level::INFO,
                        msg = "ended a connection opened for Critical bundles: its principal holds critical nowhere now",
                        %peer,
                        principal = watch.principal.as_deref().unwrap_or_default(),
                    );
                    break;
                }
                // a frame it never carries, as a frame that cannot be right ends any connection
                Err(CriticalEnd::NotCritical(kind)) => {
                    event!(
                        Level::ERROR,
                        msg = "a frame other than a Critical bundle on a connection opened for Critical bundles",
                        %peer,
                        ?kind,
                        level = ?LatencyLevel::of_flags(header.flags),
                    );
                    break;
                }
            }
        }
        // a cancel is read whatever this connection owes, since what it owes is what a cancel
        // can take back; only a connection granted cancels may send one, and anything else ends
        // the connection as a cancel always did
        // ([F75](../../../docs/src/features/client-cancel.md))
        if header.kind == MessageType::Cancel {
            if !cancel {
                event!(Level::ERROR, msg = "a cancel on a connection not granted cancels", %peer);
                break;
            }
            // drained behind every message this connection sent before it, which bounds what it covers (Resolved #511)
            match read_cancel_frame::<S>(&mut tcp_rx, &header, peer).await {
                Ok(msg) => {
                    // the write relay cuts a stream of the bundle it has begun before its next
                    // frame, rather than once the shard gets to the cancel: a connection granted
                    // streams is the only one it can be streaming to (F114)
                    if let (Some(_), ServerMsg::Cancel { bundle, .. }) = (&lane, &msg) {
                        backlog.note_cancel(*bundle);
                    }
                    // behind every bundle read before it on the coordinator's own queue
                    if let Err(error) = kanal_tx.send(msg).await {
                        event!(Level::ERROR, msg = "failed to forward a cancel", %peer, ?error);
                        break;
                    }
                }
                Err(error) => {
                    event!(Level::ERROR, msg = "refused a cancel", %peer, %error);
                    break;
                }
            }
            continue;
        }
        // a client that is not reading its answers is not read either: wait until this
        // connection owes fewer than its bound, so TCP pushes back on the client rather than
        // this server holding every answer it will never read
        // ([Resolved #15](../../../docs/src/appendix/resolved/backlog-bounds.md)). Judged once
        // the header says what the frame is, so a cancel behind it is never kept waiting
        let room = ReplyRoom {
            backlog,
            client_rx,
            bound: max_queued_replies,
        };
        if !room.await {
            // the write relay has ended, so nothing this connection sends can be answered
            break;
        }
        // a data frame carries bytes of a bundle this connection opened a stream for, and only a
        // connection that was granted streams may send one
        // ([F73](../../../docs/src/features/bodies-across-frames.md))
        if header.kind == MessageType::Data {
            if lane.is_none() {
                event!(Level::ERROR, msg = "a data frame on a connection not granted streams", %peer);
                break;
            }
            let stall = objects.as_ref().map(|gate| gate.feed_stall);
            match read_data_frame(&mut tcp_rx, &header, &mut inbound, stall).await {
                // the bundle's last bytes: it is routed as a bundle read whole would be
                Ok(Some(pending)) => {
                    if !route_assembled(peer, pending, &kanal_tx, meter).await {
                        break;
                    }
                }
                Ok(None) => {}
                Err(error) => {
                    event!(Level::ERROR, msg = "refused a stream", %peer, %error);
                    break;
                }
            }
            continue;
        }
        // an object operation, on a connection granted objects, which is always one granted
        // streams too; anything else ends the connection as an unknown frame always did (F80)
        if header.kind == MessageType::ObjectOp {
            // an object's answer is bulk, so its connection keeps its window across an idle: the
            // kernel's minimum back, once
            if let Some(held) = rto.take() {
                held.give_back();
            }
            // and runs under the node's congestion control for objects, which keeps that window,
            // once (F112)
            if let Some(congestion) = congestion.take() {
                congestion.set();
            }
            let (Some(gate), Some(lane)) = (&objects, &lane) else {
                event!(Level::ERROR, msg = "an object operation on a connection not granted objects", %peer);
                break;
            };
            match read_object_frame::<S>(&mut tcp_rx, &header, peer, gate, lane, &mut inbound, &kanal_tx).await {
                Ok(true) => {}
                // this shard's channel is gone, so nothing this connection sends can be served
                Ok(false) => break,
                Err(error) => {
                    event!(Level::ERROR, msg = "refused an object frame", %peer, %error);
                    break;
                }
            }
            continue;
        }
        // a page of a scan, on a connection granted scans; anything else ends the connection as
        // an unknown frame always did (F144)
        if header.kind == MessageType::ScanPage {
            // a scan's answer is bulk, as an object's is: the kernel's minimum back and the
            // node's congestion control for bulk, once
            if let Some(held) = rto.take() {
                held.give_back();
            }
            if let Some(congestion) = congestion.take() {
                congestion.set();
            }
            if !scans {
                event!(Level::ERROR, msg = "a scan's page on a connection not granted scans", %peer);
                break;
            }
            match read_scan_frame::<S>(&mut tcp_rx, &header, peer, scan_caps).await {
                Ok(msg) => {
                    if kanal_tx.send(msg).await.is_err() {
                        break;
                    }
                }
                Err(error) => {
                    event!(Level::ERROR, msg = "refused a scan frame", %peer, %error);
                    break;
                }
            }
            continue;
        }
        // a topology subscription or an admin request is a query id and some json, handed to
        // the accepting shard rather than routed anywhere
        // ([F39](../../../../docs/src/features/membership.md))
        if header.kind != MessageType::Queries {
            let msg =
                match read_control_frame(&mut tcp_rx, &header, peer, principal.as_deref()).await {
                    Ok(msg) => msg,
                    Err(error) => {
                        event!(Level::ERROR, msg = "refused a control frame", %peer, %error);
                        break;
                    }
                };
            if let Err(error) = kanal_tx.send(msg).await {
                event!(Level::ERROR, msg = "failed to forward a control frame", %peer, ?error);
                break;
            }
            continue;
        }
        // read the trace context this frame carries, if its flags say it carries one
        //
        // this is a read of its own rather than the front of the body buffer below, because that
        // buffer is an rkyv archive accessed in place: an archive starting 26 bytes into its own
        // allocation has every pointer in it misaligned
        let wire_trace = match read_trace_context(&mut tcp_rx, &header).await {
            Ok(wire_trace) => wire_trace,
            Err(error) => {
                // a peer that said a context follows and wrote something else is a peer we cannot
                // stay in step with, so this ends the connection the way a bad header does. so
                // does a read that failed, since the socket is then part way through a frame
                event!(Level::ERROR, msg = "failed to read a trace context", %peer, ?error);
                break;
            }
        };
        // read the read options this frame carries, if its flags say it carries any
        //
        // a separate read for the reason the trace context is, and only ever sent by a client
        // whose hello asked for the section ([F41](../../../docs/src/features/read-consistency.md))
        let (options, options_len) = match read_read_options(&mut tcp_rx, &header).await {
            Ok(Some((options, len))) => (Some(options), len),
            Ok(None) => (None, 0),
            Err(error) => {
                event!(Level::ERROR, msg = "failed to read a read options section", %peer, ?error);
                break;
            }
        };
        // the latency level this frame names in two of its header's flag bits, if it names one: a
        // bundle always carries it, since a build before levels keeps the bits and never reads them
        // ([F173](../../../docs/src/features/latency-levels-on-the-wire.md))
        let latency = LatencyLevel::of_flags(header.flags);
        // work out how much of this frame is the bundle rather than what sits ahead of it
        let payload_len = match header.payload_len_after(options_len) {
            Ok(payload_len) => payload_len,
            Err(error) => {
                event!(Level::ERROR, msg = "refused a frame", %peer, %error);
                break;
            }
        };
        // an opener: the bundle's archive follows in data frames, so what is left of this frame
        // is its id and its length and nothing else
        if header.flags.contains(Flags::STREAMED) {
            let Some(lane) = &lane else {
                event!(Level::ERROR, msg = "an opener on a connection not granted streams", %peer);
                break;
            };
            if payload_len != stream::QUERIES_OPENER_LEN {
                event!(Level::ERROR, msg = "an opener carried more than its id and length", %peer, payload_len);
                break;
            }
            let mut raw = [0u8; stream::QUERIES_OPENER_LEN];
            if let Err(error) = tcp_rx.read_exact(&mut raw).await {
                event!(Level::ERROR, msg = "failed to read an opener", %peer, ?error);
                break;
            }
            let (id, declared) = stream::decode_queries_opener(&raw);
            // the bundle's root span opens now, since reading its frames is part of serving it
            let span = request_span(peer, declared as usize, wire_trace.as_ref(), latency);
            if let Err(error) = open_stream(lane, &mut inbound, id, declared, span, options, latency).await {
                event!(Level::ERROR, msg = "refused a stream", %peer, %error);
                break;
            }
            continue;
        }
        // open the root span every span this bundle produces hangs off
        //
        // here rather than after the body read, because this is the first instant the frame is
        // known to exist and the read of its body is part of serving it. the wait on the
        // preamble above is deliberately outside: that is idle time between requests, not time
        // this request spent anywhere
        let span = request_span(peer, payload_len, wire_trace.as_ref(), latency);
        // read this frame's body into a buffer that is exactly the right size
        //
        // the buffer is not zeroed first, because every byte of it is about to be overwritten.
        // that is what `RequestBody` is for: the read is its only constructor, so a body that
        // exists is a body a read filled
        //
        // instrumented rather than entered around: a guard held across an await would leave this
        // span current while another connection's task runs on this executor. `Instrumented`
        // enters on each poll and exits on each return, which is also what gives this span an end
        let data = match RequestBody::read_from(&mut tcp_rx, payload_len)
            .instrument(span.clone())
            .await
        {
            Ok(data) => data,
            Err(error) => {
                event!(Level::ERROR, msg = "failed to read a frame body", %peer, ?error);
                break;
            }
        };
        // count what this client sent, for the node's figures (F65)
        meter.read(payload_len);
        // start this bundles clock now that all of its bytes are here
        //
        // every stage offset a query in this bundle records is measured from here, since
        // this is the first moment we know the bundle exists
        let base = Stamp::now();
        // forward our clients message
        if let Err(error) = kanal_tx
            .send(ServerMsg::Client {
                peer,
                span,
                data,
                base,
                options,
                latency,
            })
            .await
        {
            // this shards channel is gone, so there is nowhere left to put this bundle
            event!(Level::ERROR, msg = "failed to forward a bundle", %peer, ?error);
            break;
        }
    }
}

/// Read a client's cancel: the bundle it names, for the shard coordinating the connection
/// ([F75](../../../docs/src/features/client-cancel.md))
///
/// # Arguments
///
/// * `tcp_rx` - The connection, positioned after the frame's header
/// * `header` - The frame's header
/// * `client` - The connection
///
/// # Errors
///
/// A cancel of another shape, or a read that failed: either ends the connection.
async fn read_cancel_frame<S: ShoalDatabase>(
    tcp_rx: &mut ReadHalf<TcpStream>,
    header: &Header,
    client: Uuid,
) -> Result<ServerMsg<S>, ServerError> {
    // a flag or a length this build does not read is never guessed at
    cancel::check_cancel(header)?;
    // the body is the bundle's id and nothing else
    let mut body = [0u8; cancel::CANCEL_BODY_LEN];
    tcp_rx.read_exact(&mut body).await?;
    Ok(ServerMsg::Cancel {
        client,
        bundle: cancel::decode_cancel(&body),
        // bounded where the shard drains it (Resolved #511)
        before: None,
    })
}

/// Open the root span of one bundle, joined to the trace its client sent if it sent one
///
/// `parent: None` is explicit rather than incidental. The relay's task inherits nothing today,
/// but a span opened contextually would silently join whatever the connection task happened to be
/// in the day somebody instruments it. It stays `parent: None` even when the client sent a trace
/// context: that context is an *OpenTelemetry* parent, set here and resolved by the OTLP layer,
/// and the two parenting mechanisms are independent - this one decides what the registry hangs
/// this span off, and the registry has never heard of the other process.
///
/// # Arguments
///
/// * `peer` - The client
/// * `bytes` - The bundle's length
/// * `wire_trace` - The trace context the client sent, if any
fn request_span(peer: Uuid, bytes: usize, wire_trace: Option<&TraceContext>, latency: Option<LatencyLevel>) -> Span {
    let span = info_span!(
        parent: None,
        "Shoal::request",
        peer = %peer,
        bytes = bytes,
        // the level the bundle is served at: the one it named, or a bundle's default (F173)
        level = LatencyLevel::or_default(latency, RequestKind::Queries).name(),
        trace = tracing::field::Empty,
    );
    // join this request to the trace the client opened, if it sent one
    if let Some(wire_trace) = wire_trace {
        // say on the span itself which trace it was joined to, so a run with no collector
        // attached can still be followed in the console
        span.record("trace", tracing::field::display(hex_trace_id(wire_trace)));
        trace::adopt_remote_parent(&span, wire_trace);
    }
    span
}

/// Open a stream for a bundle, or refuse it by name and drain it
///
/// A bundle longer than this server advertised is answered `RequestTooLarge`, one that would take
/// the shard past its assembly budget `Shedding`, each as an error frame naming the bundle's id,
/// and either way its data frames are read and dropped as they arrive.
///
/// # Arguments
///
/// * `lane` - What reading streams needs on this connection
/// * `inbound` - The connection's open streams
/// * `id` - The bundle's id
/// * `declared` - Its archive's length
/// * `span` - Its root span
/// * `options` - What it said about its reads
/// * `latency` - The latency level its opener named, if it named one (F173)
///
/// # Errors
///
/// A stream whose opener breaks the rules every stream follows - its id already open, too many
/// open, nothing declared - which ends the connection.
async fn open_stream(
    lane: &StreamLane,
    inbound: &mut Inbound<Assembling>,
    id: Uuid,
    declared: u64,
    span: Span,
    options: Option<ReadOptions>,
    latency: Option<LatencyLevel>,
) -> Result<(), ServerError> {
    // longer than this server said it takes: a client that read the bound would not send it
    if declared > lane.bound {
        inbound
            .refuse(id, declared)
            .map_err(ProtocolError::Stream)?;
        let told = format!(
            "this bundle is {declared} bytes, longer than the {} bytes this server assembles",
            lane.bound
        );
        refuse(lane, id, ErrorCode::RequestTooLarge, &told).await;
        return Ok(());
    }
    // the shard's budget for bundles being assembled, taken whole now
    match AssemblyBudget::reserve(&lane.budget, declared) {
        Some(reservation) => {
            let pending = Assembling {
                assembly: Body::Assembled(BodyAssembly::new(declared as usize)),
                span,
                options,
                latency,
                _reservation: Some(reservation),
                object: None,
            };
            inbound
                .open(id, declared, Hold::Reserved, pending)
                .map_err(ProtocolError::Stream)?;
        }
        None => {
            inbound
                .refuse(id, declared)
                .map_err(ProtocolError::Stream)?;
            let told = format!("this shard is assembling as many bundles as it holds, and this one is {declared} bytes");
            // counted and warned of as a bundle shed before it was read, whatever it held (item 357)
            crate::server::sheds::note(crate::shared::protocol::stats::WriteShedCause::Assembly, &told);
            refuse(lane, id, ErrorCode::Shedding, &told).await;
        }
    }
    Ok(())
}

/// Queue a refusal of a stream for this connection's write relay
///
/// # Arguments
///
/// * `lane` - What reading streams needs on this connection
/// * `id` - The stream's id
/// * `code` - What class of refusal
/// * `told` - What to say
async fn refuse(lane: &StreamLane, id: Uuid, code: ErrorCode, told: &str) {
    // the message's bytes, in the buffer every reply carries
    let mut archived = AlignedVec::new();
    archived.extend_from_slice(told.as_bytes());
    let reply = Reply {
        id,
        index: 0,
        end: true,
        kind: ReplyKind::Refused { code },
        span: Span::none(),
        stamps: StageStamps::new(Stamp::now()),
        archived,
        range: crate::server::objects::RangeParts::default(),
        attempt: 0,
        slot: 0,
        token: None,
        leader: None,
        op: None,
    };
    // a write relay that has gone ends the connection on its own
    let _ = lane.refusals.send(reply).await;
}

/// Read one data frame: its bytes onto the bundle it belongs to, or nowhere for a refused one
///
/// Returns the bundle once its last bytes are in.
///
/// # Arguments
///
/// * `tcp_rx` - The connection, positioned after the frame's header
/// * `header` - The frame's header
/// * `inbound` - The connection's open streams
/// * `stall` - How long a put's task may take none of its bytes before it is given up, if the
///   connection was granted objects
///
/// # Errors
///
/// A frame that breaks its stream, or a read that failed: either ends the connection.
async fn read_data_frame(
    tcp_rx: &mut ReadHalf<TcpStream>,
    header: &protocol::Header,
    inbound: &mut Inbound<Assembling>,
    stall: Option<Duration>,
) -> Result<Option<Assembling>, ServerError> {
    // the stream the frame names and where its bytes go in it
    let mut head = [0u8; stream::DATA_HEAD_LEN];
    tcp_rx.read_exact(&mut head).await?;
    let (id, offset) = stream::decode_data_head(&head);
    let len = stream::data_payload_len(header)?;
    let last = header.flags.contains(Flags::LAST);
    match inbound
        .data(id, offset, len as u64, last)
        .map_err(ProtocolError::Stream)?
    {
        // onto the bundle, under its span, which is where the time reading it belongs
        Step::Keep { sink, finished, .. } => {
            let span = sink.span.clone();
            let mut released = 0;
            match &mut sink.assembly {
                Body::Assembled(assembly) => {
                    assembly.read_next(tcp_rx, len).instrument(span).await?;
                }
                // to the put's task as it arrives: the channel's bound is the stream's window,
                // so a task whose holders take bytes slowly slows this reader too (F86); one that
                // takes none for the stall bound is given up, its later bytes dropped, and the
                // reader goes on to the connection's other operations, which waited for it with no
                // bound before (item 309)
                Body::Piped(feed) => {
                    let mut bytes = vec![0u8; len];
                    tcp_rx.read_exact(&mut bytes).await?;
                    let taken = match stall {
                        // a frame handed over as the bound passes may reach the task or not, which
                        // ends the put either way: its feed is dropped, so its stream ends short
                        // and the put fails by name
                        Some(stall) => {
                            let send = feed.send(bytes);
                            futures::pin_mut!(send);
                            let wait = glommio::timer::sleep(stall);
                            futures::pin_mut!(wait);
                            match futures::future::select(send, wait).await {
                                futures::future::Either::Left((sent, _)) => Some(sent.is_ok()),
                                futures::future::Either::Right(_) => None,
                            }
                        }
                        None => Some(feed.send(bytes).await.is_ok()),
                    };
                    match taken {
                        Some(true) => {}
                        // the task has gone, and what it was sent is read and dropped
                        Some(false) => sink.assembly = Body::Drained,
                        // the task took none of its bytes for the bound: given up and said so
                        None => {
                            /// The warnings that a put's task took none of its bytes for the bound,
                            /// one logged every `WARN_EVERY` with the count of the rest (item 309)
                            static CUT: crate::server::objects::inflight::Throttle =
                                crate::server::objects::inflight::Throttle::new();
                            if let Some(besides) =
                                CUT.pass(crate::server::objects::inflight::WARN_EVERY)
                            {
                                event!(
                                    Level::WARN,
                                    msg = "a put's task took none of its bytes within the query deadline, so the put is given up and its connection read on",
                                    stall = ?stall,
                                    cut_besides = besides,
                                );
                            }
                            sink.assembly = Body::Drained;
                        }
                    }
                    released = len as u64;
                }
                Body::Drained => {
                    drain(tcp_rx, len).await?;
                    released = len as u64;
                }
            }
            // what the task took is no longer held against the window
            if released > 0 {
                inbound.release(&id, released);
            }
            if finished {
                return Ok(inbound.finish(&id));
            }
        }
        // a refused stream's bytes are read and dropped, a piece at a time
        Step::Discard { .. } => drain(tcp_rx, len).await?,
    }
    Ok(None)
}

/// Read a frame's bytes and drop them, a piece at a time
///
/// # Arguments
///
/// * `tcp_rx` - The connection, positioned at the bytes
/// * `len` - How many
async fn drain(tcp_rx: &mut ReadHalf<TcpStream>, len: usize) -> Result<(), ServerError> {
    let mut scratch = vec![0u8; len.min(64 << 10)];
    let mut left = len;
    while left > 0 {
        let take = left.min(scratch.len());
        tcp_rx.read_exact(&mut scratch[..take]).await?;
        left -= take;
    }
    Ok(())
}

/// Read one page of a scan, judged as a frame before anything is allocated for it
/// ([F144](../../../docs/src/features/scan-pages-on-the-wire.md))
///
/// # Arguments
///
/// * `tcp_rx` - The connection, positioned after the frame's header
/// * `header` - The frame's header
/// * `peer` - The client
/// * `scan_caps` - The scans' capability bits the connection was granted: pages answered as an
///   aggregate's partial, and ordered pages
///
/// # Errors
///
/// A frame that cannot be right, or a read that failed: either ends the connection.
async fn read_scan_frame<S: ShoalDatabase>(
    tcp_rx: &mut ReadHalf<TcpStream>,
    header: &Header,
    peer: Uuid,
    scan_caps: u8,
) -> Result<ServerMsg<S>, ServerError> {
    // a body no page can be is refused before anything is allocated for it
    let body_len = header.body_len();
    if body_len > crate::shared::protocol::scan::MAX_SCAN_PAGE_FRAME {
        return Err(ProtocolError::MalformedScan("a page is longer than any can be").into());
    }
    let mut body = vec![0u8; body_len];
    tcp_rx.read_exact(&mut body).await?;
    // the page's spec a slice of the body read, which it holds, never a copy
    // ([O176](../../../docs/src/appendix/optimizations.md#o176-a-scans-spec-is-copied-for-every-page-and-read-again-for-every-tablet))
    let page = crate::shared::protocol::scan::ScanPage::decode_shared(header, bytes::Bytes::from(body))?;
    // a page answered as an aggregate on a connection not granted aggregates is one no client of a build
    // that reads them sends, and ends the connection as a scan's page not granted scans does (F156)
    if page.body == crate::shared::protocol::scan::ScanBody::Aggregate
        && scan_caps & crate::shared::protocol::scan::CLIENT_CAP_SCAN_AGGREGATES == 0
    {
        return Err(ProtocolError::MalformedScan("an aggregate's page on a connection not granted aggregates").into());
    }
    // and an ordered page on a connection not granted ordered pages, which a build before them ends too (F166)
    if page.kind == crate::shared::protocol::scan::ScanTarget::Ordered
        && scan_caps & crate::shared::protocol::scan::CLIENT_CAP_ORDERED_SCANS == 0
    {
        return Err(ProtocolError::MalformedScan("an ordered page on a connection not granted ordered pages").into());
    }
    // the page's span, which its reads hang off
    let span = info_span!("Scan::page", id = %page.page, scan = %page.scan, %peer);
    Ok(ServerMsg::ScanFrame {
        client: peer,
        span,
        page: Box::new(page),
    })
}

/// The longest body an object operation's frame can have: its head, the longest path a frame can
/// name, and the most attributes it may carry
const MAX_OBJECT_FRAME: usize =
    object::OP_HEAD_LEN + u16::MAX as usize + object::MAX_ATTRIBUTES_BYTES;

/// Read an object operation: hand it to the shard, or open the stream a put's bytes arrive in
///
/// A put is judged against its bucket before any of its bytes are read, so one past its pool's
/// inline threshold, longer than this server assembles, or past the shard's assembly budget is
/// answered by name and its bytes drained, and the connection goes on
/// ([F80](../../../docs/src/features/object-wire.md)).
///
/// Returns whether the shard took what it was handed; a shard whose channel is gone ends the
/// connection.
///
/// # Arguments
///
/// * `tcp_rx` - The connection, positioned after the frame's header
/// * `header` - The frame's header
/// * `peer` - The client
/// * `gate` - What judging a put needs
/// * `lane` - What reading streams needs on this connection
/// * `inbound` - The connection's open streams
/// * `kanal_tx` - The channel to hand operations to this shard on
///
/// # Errors
///
/// A frame that cannot be right, or a read that failed: either ends the connection.
#[allow(clippy::too_many_arguments)]
async fn read_object_frame<S: ShoalDatabase>(
    tcp_rx: &mut ReadHalf<TcpStream>,
    header: &Header,
    peer: Uuid,
    gate: &ObjectGate,
    lane: &StreamLane,
    inbound: &mut Inbound<Assembling>,
    kanal_tx: &inbox::RelayTx<S>,
) -> Result<bool, ServerError> {
    // a body no operation can be is refused before anything is allocated for it
    let body_len = header.body_len();
    if body_len > MAX_OBJECT_FRAME {
        return Err(ProtocolError::MalformedObject("an operation is longer than any can be").into());
    }
    let mut body = vec![0u8; body_len];
    tcp_rx.read_exact(&mut body).await?;
    let op = ObjectOp::decode(header, &body)?;
    // the operation's span, which every query it runs hangs off
    let span = info_span!("Object::op", kind = op.kind.name(), id = %op.id, %peer);
    // anything that carries no bytes goes to the shard now
    if !op.streams() {
        let msg = ServerMsg::Object {
            client: peer,
            span,
            op: Box::new(op),
            data: None,
            hold: None,
            stream: None,
        };
        return Ok(kanal_tx.send(msg).await.is_ok());
    }
    // a write its bucket does not serve is answered by name, and its bytes drained
    let piped = match gate.judge::<S>(&op) {
        Ok(piped) => piped,
        Err((outcome, why)) => {
            inbound
                .refuse(op.id, op.length)
                .map_err(ProtocolError::Stream)?;
            refuse_object(lane, &op, outcome, why).await;
            return Ok(true);
        }
    };
    // a put past its pool's inline threshold goes to its task now, and its bytes after it as they
    // arrive, a window of frames at a time (F86)
    if piped {
        let (feed, stream) = kanal::bounded_async(gate.window_frames.max(1));
        let (id, declared) = (op.id, op.length);
        let pending = Assembling {
            assembly: Body::Piped(feed),
            span: span.clone(),
            options: None,
            latency: None,
            _reservation: None,
            object: None,
        };
        inbound
            .open(id, declared, Hold::Windowed, pending)
            .map_err(ProtocolError::Stream)?;
        let msg = ServerMsg::Object {
            client: peer,
            span,
            op: Box::new(op),
            data: None,
            hold: None,
            stream: Some(stream),
        };
        return Ok(kanal_tx.send(msg).await.is_ok());
    }
    // longer than this server assembles: a client that read the bound would not send it
    if op.length > lane.bound {
        inbound
            .refuse(op.id, op.length)
            .map_err(ProtocolError::Stream)?;
        let told = format!(
            "this put is {} bytes, longer than the {} bytes this server assembles",
            op.length, lane.bound
        );
        refuse(lane, op.id, ErrorCode::RequestTooLarge, &told).await;
        return Ok(true);
    }
    // the shard's budget for bytes being assembled, taken whole now and held until the put is done
    match AssemblyBudget::reserve(&lane.budget, op.length) {
        Some(reservation) => {
            let (id, declared) = (op.id, op.length);
            let pending = Assembling {
                assembly: Body::Assembled(BodyAssembly::new(declared as usize)),
                span,
                options: None,
                latency: None,
                _reservation: Some(reservation),
                object: Some(Box::new(op)),
            };
            inbound
                .open(id, declared, Hold::Reserved, pending)
                .map_err(ProtocolError::Stream)?;
        }
        None => {
            inbound
                .refuse(op.id, op.length)
                .map_err(ProtocolError::Stream)?;
            let told = format!(
                "this shard is assembling as many bytes as it holds, and this put is {}",
                op.length
            );
            refuse(lane, op.id, ErrorCode::Shedding, &told).await;
        }
    }
    Ok(true)
}

/// Queue an object operation's refusal by name for this connection's write relay
///
/// # Arguments
///
/// * `lane` - What reading streams needs on this connection
/// * `op` - The operation
/// * `outcome` - Why it was refused
/// * `why` - What to say
async fn refuse_object(lane: &StreamLane, op: &ObjectOp, outcome: ObjectOutcome, why: String) {
    // the answer's body, which the write relay frames under its header and the id
    let answer = object::ObjectAnswer::refused(op.id, op.kind, outcome, why);
    let Ok((_, body)) = answer.encode_body() else {
        return;
    };
    let mut archived = AlignedVec::with_capacity(body.len());
    archived.extend_from_slice(&body);
    let reply = Reply {
        id: op.id,
        index: 0,
        end: true,
        kind: ReplyKind::Object,
        span: Span::none(),
        stamps: StageStamps::new(Stamp::now()),
        archived,
        range: crate::server::objects::RangeParts::default(),
        attempt: 0,
        slot: 0,
        token: None,
        leader: None,
        op: None,
    };
    // a write relay that has gone ends the connection on its own
    let _ = lane.refusals.send(reply).await;
}

/// Route a bundle a stream assembled, exactly as one read in a single frame is routed
///
/// Returns whether the shard took it; a shard whose channel is gone ends the connection.
///
/// # Arguments
///
/// * `peer` - The client
/// * `pending` - The assembled bundle
/// * `kanal_tx` - The channel to forward bundles into this node on
/// * `meter` - Where this shard counts what its clients sent
async fn route_assembled<S: ShoalDatabase>(
    peer: Uuid,
    pending: Assembling,
    kanal_tx: &inbox::RelayTx<S>,
    meter: &QueryMeter,
) -> bool {
    let Assembling {
        assembly,
        span,
        options,
        latency,
        _reservation,
        object,
    } = pending;
    // a piped put's bytes all went to its task; its feed closing here ends what the task reads
    let assembly = match assembly {
        Body::Assembled(assembly) => assembly,
        Body::Piped(_) | Body::Drained => return true,
    };
    // every declared byte is in, which is what the stream's last frame said
    let Ok(data) = assembly.finish() else {
        event!(Level::ERROR, msg = "a stream ended short of its length", %peer);
        return false;
    };
    // counted and clocked as a bundle read whole is, now that all of its bytes are here (F65)
    meter.read(data.len());
    // a put's bytes go to the shard with their operation, still holding the budget they took,
    // which their task gives back when it is done (F80)
    if let Some(op) = object {
        let msg = ServerMsg::Object {
            client: peer,
            span,
            op,
            data: Some(data.freeze()),
            hold: _reservation,
            stream: None,
        };
        if let Err(error) = kanal_tx.send(msg).await {
            event!(Level::ERROR, msg = "failed to forward an object operation", %peer, ?error);
            return false;
        }
        return true;
    }
    let base = Stamp::now();
    if let Err(error) = kanal_tx
        .send(ServerMsg::Client {
            peer,
            span,
            data,
            base,
            options,
            latency,
        })
        .await
    {
        event!(Level::ERROR, msg = "failed to forward a bundle", %peer, ?error);
        return false;
    }
    true
}

/// Read the body of a topology subscription or an admin request and say what it asks
///
/// The body is a query id followed by the request's JSON; a subscription carries no JSON at all.
/// A body too short for its id, or JSON that is not an admin request, is refused, which ends the
/// connection the way a bad header does.
///
/// # Arguments
///
/// * `tcp_rx` - The read half of the connection, positioned after the header
/// * `header` - The header, which says which of the two this is and how long its body is
/// * `peer` - The client
/// * `principal` - Who the connection authenticated as, if it did
async fn read_control_frame<S: ShoalDatabase>(
    tcp_rx: &mut ReadHalf<TcpStream>,
    header: &Header,
    peer: Uuid,
    principal: Option<&str>,
) -> Result<ServerMsg<S>, ServerError> {
    // a body that cannot hold its own id is not one of these
    let body_len = header.body_len();
    if body_len < protocol::QUERY_ID_LEN {
        return Err(ProtocolError::BodyTooShort {
            need: protocol::QUERY_ID_LEN,
            got: header.len,
        }
        .into());
    }
    // the id, then whatever json follows it
    let mut body = vec![0u8; body_len];
    tcp_rx.read_exact(&mut body).await?;
    let id = Uuid::from_slice(&body[..protocol::QUERY_ID_LEN])
        .map_err(|error| ServerError::GlommioGeneric(format!("a control frame's id: {error}")))?;
    match header.kind {
        // a subscription asks for nothing but the frames
        MessageType::Topology => Ok(ServerMsg::Subscribe { client: peer }),
        // an admin request is judged by the shard, so its json is decoded here
        MessageType::Admin => {
            let request: AdminRequest = proto_admin::decode_rest(&body[protocol::QUERY_ID_LEN..])
                .map_err(|error| {
                ServerError::GlommioGeneric(format!("decoding an admin request: {error}"))
            })?;
            Ok(ServerMsg::Admin {
                client: peer,
                id,
                principal: principal.map(str::to_string),
                request,
            })
        }
        other => Err(ProtocolError::UnexpectedMessageType {
            expected: MessageType::Queries,
            got: other,
        }
        .into()),
    }
}

/// Keep only the newest topology frame among the replies queued to one client
///
/// A topology frame supersedes every older one, so a client that fell behind by several map
/// versions is written the last of them and none of the rest. Answers and admin responses are
/// untouched and keep their order; the surviving frame takes the place of the last one, so it
/// is never written ahead of an answer that was queued before it
/// ([F39](../../../docs/src/features/membership.md)).
///
/// # Arguments
///
/// * `batch` - Everything queued to the client at this moment, in queue order
fn coalesce_topology(batch: &mut Vec<Reply>) {
    // which frame is newest, where the last frame sits, and how many there are
    let mut newest: Option<(u64, usize)> = None;
    let mut last = None;
    let mut frames = 0;
    for (at, reply) in batch.iter().enumerate() {
        if let ReplyKind::Topology { version } = reply.kind {
            frames += 1;
            last = Some(at);
            if newest.is_none_or(|(best, _)| version > best) {
                newest = Some((version, at));
            }
        }
    }
    // nothing to fold with fewer than two frames
    let (Some(last), Some((_, newest))) = (last, newest) else {
        return;
    };
    if frames < 2 {
        return;
    }
    // rebuild: every answer in its order, and the newest frame where the last frame was
    let mut kept = Vec::with_capacity(batch.len() - frames + 1);
    let mut winner = None;
    for (at, reply) in batch.drain(..).enumerate() {
        match reply.kind {
            ReplyKind::Topology { .. } if at == newest => winner = Some(reply),
            ReplyKind::Topology { .. } => {}
            _ => kept.push(reply),
        }
        // the newest frame is at or before the last one, so it is in hand by now
        if at == last {
            if let Some(frame) = winner.take() {
                kept.push(frame);
            }
        }
    }
    *batch = kept;
}

/// Tell one client that a query failed, without ending the connection it failed on
///
/// Returns whether the failure could be written. A client that cannot be told is a client that
/// cannot be served, so a write that fails here ends this connection the same way a failed
/// response write does.
///
/// This is a frame rather than a response because the relay only ever holds an opaque
/// `AlignedVec` — it has no idea which variant of the schema's response enum this query belongs
/// to, and cannot build one. That is the whole reason the protocol carries a frame level error
/// type alongside the response level one.
///
/// # Arguments
///
/// * `tcp_tx` - The write half of this client's connection
/// * `query_id` - The query this failure belongs to, or nil for the connection itself
/// * `code` - What class of failure this is
/// * `msg` - What to say about it, which is cut down to what a frame will carry
/// * `peer_max_frame_bytes` - The largest frame this client said it would accept
async fn write_error_frame(
    tcp_tx: &mut WriteHalf<TcpStream>,
    query_id: &Uuid,
    code: ErrorCode,
    msg: &str,
    peer_max_frame_bytes: u32,
) -> bool {
    // cut this message down to what a frame will carry
    let msg = proto_error::truncate_msg(msg);
    // build the header and the fixed fields that go ahead of it
    let preamble =
        match proto_error::error_preamble(query_id, code, msg.len(), peer_max_frame_bytes) {
            Ok(preamble) => preamble,
            // a client whose frame bound cannot hold even an empty error frame cannot be told
            // anything, so there is nothing left to do for it
            Err(error) => {
                event!(Level::ERROR, msg = "could not frame an error", %query_id, %error);
                return false;
            }
        };
    // build our vectored byte slices to send
    let mut bufs = &mut [IoSlice::new(&preamble), IoSlice::new(msg.as_bytes())][..];
    // keep sending until all of this failure has been sent
    while !bufs.is_empty() {
        match tcp_tx.write_vectored(bufs).await {
            Ok(0) => {
                event!(Level::ERROR, msg = "wrote no bytes of an error to a client", %query_id);
                return false;
            }
            Ok(n) => IoSlice::advance_slices(&mut bufs, n),
            Err(error) => {
                event!(Level::ERROR, msg = "failed to write an error", %query_id, ?error);
                return false;
            }
        }
    }
    true
}

/// The kind an answer this server sealed is, as an index into the node's query figures
///
/// Read off the answer rather than carried from the query, so nothing on the path between the
/// two has to carry it; a failed query reads as `error` whatever it asked
/// ([F65](../../../docs/src/features/query-figures-home-tab.md)). Never called for a forwarded
/// query's whole answer, which is a peer's bytes and carries its kind instead.
///
/// # Arguments
///
/// * `archived` - An answer's bytes, as a shard sealed them for a client
fn answer_op<S: ShoalDatabase>(archived: &[u8]) -> usize {
    // SAFETY: this is only called for an answer that carries no `op`, and every such answer was
    // sealed by this server, with rkyv, from a `ResponseKinds` of this schema or the borrowed
    // mirror sealed gets use, whose archive is the same by construction - the client reads both
    // with one checked `access`. The buffer is the aligned one the seal wrote and nothing writes
    // to it after. The one answer a client relay is handed that this server did not seal, a
    // forwarded query's whole answer, carries its `op` (`reply_sealed_as`), so no bytes off a
    // socket are read here. Reading the kind is a match on two discriminants.
    let response = unsafe {
        rkyv::access_unchecked::<
            <<S::ClientType as QuerySupport>::ResponseKinds as rkyv::Archive>::Archived,
        >(archived)
    };
    query_op_index(&<S::ClientType as QuerySupport>::kind(response))
}

/// Relay responses back to one client
///
/// Like the read half, nothing in here panics. A write that fails ends this connection and leaves
/// every other client this shard is serving alone.
///
/// A response that cannot be *framed* is different from a write that failed: the socket is fine
/// and only this one answer is impossible. That is answered with an error frame naming the query,
/// and this connection keeps serving everything else on it.
///
/// # Arguments
///
/// * `client_rx` - The channel this node's shards hand responses over
/// * `tcp_tx` - The write half of this client's connection
/// * `peer_max_frame_bytes` - The largest frame this client said it would accept
/// * `caps` - The optional sections this client's hello asked for
/// * `streams` - How to stream answers to this client, if it asked for streams
/// * `backlog` - What this relay has taken and not yet written, which the read relay waits on
/// * `client` - The client this relay writes to
/// * `meter` - Where this shard counts what its clients were answered
/// * `cancels` - The bundles this node's clients cancelled, whose answers are never written
/// * `pace` - The connection's pace on its link, which this relay alone touches (F147)
#[allow(clippy::too_many_arguments)]
async fn client_tx_relay<S: ShoalDatabase>(
    client_rx: AsyncReceiver<Reply>,
    tcp_tx: WriteHalf<TcpStream>,
    peer_max_frame_bytes: u32,
    caps: u8,
    streams: Option<StreamOut>,
    backlog: Rc<ReplyBacklog>,
    client: Uuid,
    meter: Rc<QueryMeter>,
    cancels: Arc<CancelBoard>,
    mut pace: crate::server::link_pace::ConnPace<crate::server::link_pace::FdSocket>,
    scan_stalls: ScanStalls,
) {
    // write until the client or the channel goes away, the write half kept here so the socket stays
    // open until the read relay is told
    let mut tcp_tx = tcp_tx;
    write_replies::<S>(
        &client_rx,
        &mut tcp_tx,
        peer_max_frame_bytes,
        caps,
        streams,
        &backlog,
        client,
        &meter,
        &cancels,
        &mut pace,
        &scan_stalls,
    )
    .await;
    // then tell the read relay, which may be waiting on this one for room that will never come
    backlog.close();
    // and end its read, which may be waiting on a client that sends nothing more, so a connection
    // this relay can no longer write to holds nothing its client left behind (item 380); the write
    // half held here keeps the descriptor this one's until it is done
    let fd = unsafe { std::os::fd::BorrowedFd::borrow_raw(scan_stalls.fd) };
    let _ = socket2::SockRef::from(&fd).shutdown(std::net::Shutdown::Read);
    drop(tcp_tx);
}

/// What a connection's write relay watches a scan's frames by: how long one may wait with none of
/// it taken, where the node counts the connections it ended for it, and the descriptor to end
/// ([item 380](../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
#[derive(Clone)]
struct ScanStalls {
    /// How long a scan's answer may wait with none of it taken before its connection is ended
    after: Duration,
    /// The connections this shard ended for it
    ended: Rc<Cell<u64>>,
    /// The connection's descriptor, good for as long as its write half is held
    fd: std::os::fd::RawFd,
    /// Whether the connection was granted scans, so every frame it is written is watched, a scan's
    /// answer it owes holding its draw while any other frame waits (item 397)
    watched: bool,
}

/// What became of one write to a client's socket
enum Wrote {
    /// It was written, or was impossible to frame and the client was told so
    Done,
    /// The socket failed, so the connection is over
    Dead,
    /// It was written, and was the server's refusal of the connection itself, which ends it
    /// ([Resolved #362](../../../docs/src/appendix/resolved/unreadable-bundle-ends-its-connection.md))
    Ended,
    /// A scan's frame waited with none of it taken by its client for the node's bound, so the
    /// connection is ended and its answers' draws let go
    /// ([item 380](../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
    Stalled,
}

/// How often a scan's frame being written is looked at for what its client has taken of it
const SCAN_WATCH_TICK: Duration = Duration::from_millis(250);

/// How long a scan's frame may wait with none of it taken before its connection stops counting
/// among its link's streaming connections, so one that stopped reading takes no share of the link
/// from those reading ([item 380](../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
const SCAN_ASIDE_AFTER: Duration = Duration::from_secs(1);

/// The fewest bytes a scan's connection must take of what it is written in each stall bound, so a
/// client that takes a little now and then is ended as one that takes nothing is: 64 KiB a bound of 30
/// seconds is about 2 KB a second, far under what a scan's share of a link gives a thousand
/// connections streaming at once ([item 397](../../../docs/src/appendix/resolved/every-frame-held-to-the-stall-bound.md))
const STALL_FLOOR: u64 = 64 << 10;

/// Write a frame of a connection granted scans, watching what its client takes of it: a connection
/// whose client takes none of it for a second stands aside on its link until it takes some, and one
/// that takes less than [`STALL_FLOOR`] in a stall bound is stalled
/// ([item 380](../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md),
/// [item 397](../../../docs/src/appendix/resolved/every-frame-held-to-the-stall-bound.md))
///
/// Every frame such a connection is written is watched, a scan's or not, since a scan's answer it
/// owes holds its draw while any other frame waits. A stalled frame's write is dropped part way,
/// which only the connection's end follows: a glommio socket's write is a send and a poll, so nothing
/// of it is left on the ring.
///
/// # Arguments
///
/// * `write` - The frame's write
/// * `taken` - What the socket has taken of it so far
/// * `pace` - The connection's pace on its link
/// * `stall_after` - The bound a connection must take the floor in
async fn watch_write(
    write: impl Future<Output = Wrote>,
    taken: &Cell<u64>,
    pace: &mut crate::server::link_pace::ConnPace<crate::server::link_pace::FdSocket>,
    stall_after: Duration,
) -> Wrote {
    let mut write = std::pin::pin!(write);
    // a write its socket takes at once, almost every frame, is never watched, so no timer is armed on
    // the path of every answer a connection granted scans is written (item 397)
    if let Some(wrote) = futures::FutureExt::now_or_never(write.as_mut()) {
        pace.rejoin();
        return wrote;
    }
    // the bytes taken when last looked at, and since when none more were
    let mut seen = taken.get();
    let mut quiet = std::time::Instant::now();
    // the bytes taken when the bound's window began, and when it began (item 397)
    let mut base = seen;
    let mut window = quiet;
    loop {
        let tick = std::pin::pin!(glommio::timer::sleep(SCAN_WATCH_TICK));
        match futures::future::select(write.as_mut(), tick).await {
            // written: a connection that stood aside counts on its link again
            futures::future::Either::Left((wrote, _)) => {
                pace.rejoin();
                return wrote;
            }
            futures::future::Either::Right(((), _)) => {
                let now = taken.get();
                if now != seen {
                    // some taken: counted on its link again
                    seen = now;
                    quiet = std::time::Instant::now();
                    pace.rejoin();
                } else if quiet.elapsed() >= SCAN_ASIDE_AFTER {
                    // none for a while: its share of its link goes to those reading
                    pace.stand_aside();
                }
                // a window of the bound in which it took less than the floor: the connection is
                // over, however often it took a little (item 397)
                if window.elapsed() >= stall_after {
                    if now - base < STALL_FLOOR {
                        return Wrote::Stalled;
                    }
                    base = now;
                    window = std::time::Instant::now();
                }
            }
        }
    }
}

/// Write the replies queued to one client until its socket or its channel fails
///
/// Since [F73](../../../docs/src/features/bodies-across-frames.md) an answer longer than a data
/// frame is streamed to a client that asked for streams: an opener, then data frames, with every
/// whole frame queued on the connection written between two of them. [`outbox::Outbox`] decides
/// which frame goes next; this writes it.
///
/// # Arguments
///
/// * `client_rx` - The channel this node's shards hand responses over
/// * `tcp_tx` - The write half of this client's connection
/// * `peer_max_frame_bytes` - The largest frame this client said it would accept
/// * `caps` - The optional sections this client's hello asked for
/// * `streams` - How to stream answers to this client, if it asked for streams
/// * `backlog` - What this relay has taken and not yet written, which the read relay waits on
/// * `client` - The client this relay writes to
/// * `meter` - Where this shard counts what its clients were answered
/// * `cancels` - The bundles this node's clients cancelled, whose answers are never written
/// * `pace` - The connection's pace on its link: a Bulk scan's frames paced to its share, every other
///   stream's, a Standard or Critical scan's among them, let go once no Bulk scan's answer is owed, a
///   whole frame never asked about ([F147](../../../docs/src/features/scan-link-pace.md),
///   [F177](../../../docs/src/features/latency-levels-at-a-link.md))
/// * `scan_stalls` - What a scan's frames are watched by, and where a connection ended for one is
///   counted ([item 380](../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
#[allow(clippy::too_many_arguments)]
async fn write_replies<S: ShoalDatabase>(
    client_rx: &AsyncReceiver<Reply>,
    tcp_tx: &mut WriteHalf<TcpStream>,
    peer_max_frame_bytes: u32,
    caps: u8,
    streams: Option<StreamOut>,
    backlog: &ReplyBacklog,
    client: Uuid,
    meter: &QueryMeter,
    cancels: &CancelBoard,
    pace: &mut crate::server::link_pace::ConnPace<crate::server::link_pace::FdSocket>,
    scan_stalls: &ScanStalls,
) {
    // whether an answer owed is a scan's, whose frames are watched whatever its level (items 380, 397)
    let is_scan = |reply: &Reply| matches!(reply.kind, ReplyKind::Scan { .. });
    // and whether it is a Bulk scan's, the one answer its link's pace is counted by (F147, F177)
    let is_bulk = |reply: &Reply| reply.kind.is_bulk_scan();
    // what this connection owes, in the order it is written
    let frame = streams.map_or(usize::MAX, |streams| streams.frame);
    let mut outbox: Outbox<Reply> = Outbox::new(STREAM_INTERLEAVE, frame);
    // loop over messages to send back to our client
    loop {
        // wait for the next reply when nothing owed may be written - nothing is owed, or only
        // streams of bundles whose cancel is still to be acknowledged (F114) - then take everything
        // else already queued, so a run of topology frames can be folded to the newest before any
        // is written
        let mut batch = Vec::new();
        if !outbox.writable() {
            match client_rx.recv().await {
                Ok(msg) => batch.push(msg),
                // if this channel was closed then stop our task
                // this should only happen exit/shutdown or when our client shutsdown
                Err(_) => break,
            }
        }
        while let Ok(Some(next)) = client_rx.try_recv() {
            batch.push(next);
        }
        coalesce_topology(&mut batch);
        // a cancel the read relay read since the last frame cuts a stream of its bundle begun by
        // then, and holds the bundle's streams until the shard's word on it is written, which
        // takes back the rest; acted on before anything taken now, since a retry's answer can only
        // follow that word (F114)
        for bundle in backlog.take_cancels() {
            outbox.hold(bundle);
            if let Some(cut) = outbox.cut_begun(bundle) {
                abandon(&cut.item, cut.unwritten, cut.begun, client, meter);
            }
        }
        // whether the socket failed while a cancel was answered, or its client stopped reading it
        let mut dead = false;
        let mut stalled = false;
        // an answer longer than a data frame is a stream, to a client that takes streams and
        // within what it assembles; everything else is a whole frame as it always was
        for reply in batch {
            // a cancel takes back what is owed of its bundle's arrivals before it, cuts a stream
            // of them begun, and is answered before anything queued after it is taken, which is
            // what puts its answer ahead of every frame of a retry under the same id (F75)
            if let ReplyKind::Cancel { before } = reply.kind {
                let id = reply.id;
                let cut = outbox.cancel(|owed| owed.id == id && cancelled_answer(owed, before));
                for cut in cut {
                    abandon(&cut.item, cut.unwritten, cut.begun, client, meter);
                }
                backlog.set_unstarted(outbox.unstarted());
                // watched as every frame of a connection granted scans is, so a client that stopped
                // reading is ended here too (item 397)
                let taken = Cell::new(0);
                let write = async {
                    let written = write_error_frame(
                        tcp_tx,
                        &id,
                        ErrorCode::Cancelled,
                        "the bundle was cancelled",
                        peer_max_frame_bytes,
                    )
                    .await;
                    taken.set(1);
                    if written {
                        Wrote::Done
                    } else {
                        Wrote::Dead
                    }
                };
                let wrote = if scan_stalls.watched {
                    watch_write(write, &taken, pace, scan_stalls.after).await
                } else {
                    write.await
                };
                if matches!(wrote, Wrote::Stalled) {
                    stalled = true;
                    break;
                }
                if !matches!(wrote, Wrote::Done) {
                    dead = true;
                    break;
                }
                // acknowledged, the bundle's streams the read relay held may open behind it (F114)
                outbox.release(id);
                continue;
            }
            // an answer of an arrival its client cancelled is never written; one atomic load
            // while nothing is cancelled (F75). one someone else stopped is written, since its client
            // still waits and has to be told (F192)
            if matches!(
                reply.kind,
                ReplyKind::Whole | ReplyKind::Share | ReplyKind::Object | ReplyKind::Scan { .. }
            ) && cancels.covers(client, reply.id, reply.attempt)
                && !cancels.was_stopped(client, reply.id)
            {
                let size = reply.size();
                abandon(&reply, size, false, client, meter);
                continue;
            }
            let len = reply.archived.len() as u64;
            match (streams, reply.kind) {
                // an object answer with a range is always an opener and data frames, however
                // short the range: the answer itself says it opens a stream (F80), and its frames
                // are written from the parts its stripes were read in (F109)
                (Some(out), ReplyKind::Object) if !reply.range.is_empty() => {
                    let id = reply.id;
                    let range = reply.range.len();
                    let stream = OutStream::new(reply, id, range, out.frame);
                    outbox.push_stream(stream);
                }
                // a scan's answer with a body is the same, its data frames no longer than a
                // scan's may be, so the writer turns to another answer between them (F144)
                (Some(out), ReplyKind::Scan { .. }) if !reply.range.is_empty() => {
                    let id = reply.id;
                    let range = reply.range.len();
                    let frame = out.frame.min(crate::shared::protocol::scan::SCAN_DATA_FRAME_BYTES);
                    outbox.push_stream(OutStream::new(reply, id, range, frame));
                }
                (Some(out), ReplyKind::Whole) if len > out.frame as u64 && len <= out.client_body => {
                    let id = reply.id;
                    outbox.push_stream(OutStream::new(reply, id, len, out.frame));
                }
                _ => {
                    let size = reply.archived.len();
                    outbox.push_whole(reply, size);
                }
            }
        }
        // a socket that failed answering a cancel ends the connection like any failed write
        if dead {
            break;
        }
        // and a client that stopped reading it is ended as one that stopped reading any frame
        if stalled {
            stall_ended(client, scan_stalls);
            let _ = tcp_tx.close().await;
            break;
        }
        // a cancel that took back the last Bulk scan's answer owed uncounts the connection on its link,
        // so its share goes to the connections still streaming one (F147, F177)
        if pace.is_streaming() {
            pace.scans_owed(outbox.holds_stream(is_bulk));
        }
        // say how many answers wait unstarted, which the read relay counts as owed
        backlog.set_unstarted(outbox.unstarted());
        let Some(next) = outbox.next() else { continue };
        let wrote = match next {
            Next::Whole(reply) => {
                // what the socket takes of it, which a connection granted scans is watched by (item 397)
                let taken = Cell::new(0);
                let write = write_whole::<S>(
                    tcp_tx,
                    reply,
                    peer_max_frame_bytes,
                    caps,
                    streams,
                    client,
                    meter,
                    &taken,
                );
                if scan_stalls.watched {
                    watch_write(write, &taken, pace, scan_stalls.after).await
                } else {
                    write.await
                }
            }
            Next::Stream(mut stream) => {
                // a Bulk scan's frame leaves at its part of its link's share; any other stream's, a
                // Standard or Critical scan's among them, at the link's speed once the connection owes no
                // Bulk scan's answer (F147, F177)
                let scan = is_scan(&stream.item);
                if is_bulk(&stream.item) {
                    pace.before_bulk_frame();
                } else {
                    pace.before_other_frame();
                }
                // what the socket takes of the frame, which a scan's frame is watched by (item 380)
                let taken = Cell::new(0);
                let write = write_stream_frame::<S>(
                    tcp_tx,
                    &mut stream,
                    peer_max_frame_bytes,
                    caps,
                    client,
                    meter,
                    &taken,
                );
                // every frame of a connection granted scans is watched, a scan's or not (item 397)
                let wrote = if scan || scan_stalls.watched {
                    watch_write(write, &taken, pace, scan_stalls.after).await
                } else {
                    write.await
                };
                outbox.put_back(stream);
                // and a connection whose last Bulk scan's answer is written is uncounted on its link
                if pace.is_streaming() {
                    pace.scans_owed(outbox.holds_stream(is_bulk));
                }
                // a write that never blocks never lets the read relay run, and a long stream to a
                // client that reads as fast as it is written would hold back the cancel the relay
                // has not read, so the executor is offered its turn between frames (F114)
                glommio::yield_if_needed().await;
                wrote
            }
        };
        backlog.set_unstarted(outbox.unstarted());
        // stop relaying to a client we could not write to
        if matches!(wrote, Wrote::Dead) {
            break;
        }
        // or one the server refused, its refusal written: this end of the connection is shut so
        // the client reads its end at once, and the read relay ends with the backlog closed behind
        // this (Resolved #362)
        if matches!(wrote, Wrote::Ended) {
            let _ = tcp_tx.close().await;
            break;
        }
        // or one whose client took none of a scan's answer for the bound: said once and counted, the
        // connection ended and every answer it owes, and their draws, let go with it (item 380)
        if matches!(wrote, Wrote::Stalled) {
            stall_ended(client, scan_stalls);
            let _ = tcp_tx.close().await;
            break;
        }
    }
}

/// Say once and count that a connection granted scans is ended for taking less than the floor of what
/// it was written in a stall bound ([item 380](../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md),
/// [item 397](../../../docs/src/appendix/resolved/every-frame-held-to-the-stall-bound.md))
///
/// # Arguments
///
/// * `client` - The connection's client
/// * `scan_stalls` - The bound, and where the shard counts the connections it ended for it
fn stall_ended(client: Uuid, scan_stalls: &ScanStalls) {
    event!(
        Level::WARN,
        msg = "a client took too little of what it was written for the node's bound, so its connection is ended",
        %client,
        after = ?scan_stalls.after,
        floor = STALL_FLOOR,
    );
    scan_stalls.ended.set(scan_stalls.ended.get() + 1);
}

/// Whether an answer is one a cancel bounded at an attempt covers
///
/// An answer whose attempt was not carried is never covered, so a path that forgets to carry
/// one weakens a cancel and never drops a retry's answer
/// ([F75](../../../docs/src/features/client-cancel.md)).
///
/// # Arguments
///
/// * `reply` - The answer
/// * `before` - Every answer at an attempt below this is cancelled
fn cancelled_answer(reply: &Reply, before: u64) -> bool {
    matches!(
        reply.kind,
        ReplyKind::Whole | ReplyKind::Share | ReplyKind::Object | ReplyKind::Scan { .. }
    ) && reply.attempt > 0
        && reply.attempt < before
}

/// Settle an answer a cancel left unwritten: its clock released, what it saved counted
///
/// # Arguments
///
/// * `reply` - The answer
/// * `unwritten` - Roughly how many of its bytes were never written
/// * `begun` - Whether some of it had been written, as a stream whose opener was out
/// * `client` - The client it was owed to
/// * `meter` - Where this shard counts what its clients were answered
fn abandon(reply: &Reply, unwritten: u64, begun: bool, client: Uuid, meter: &QueryMeter) {
    // nobody was answered, but the frame's clock still waits on it
    meter.abandoned(client, reply.id, reply.index);
    meter.count_cancels(|cancels| {
        cancels.dropped = cancels.dropped.saturating_add(1);
        cancels.dropped_bytes = cancels.dropped_bytes.saturating_add(unwritten);
        if begun {
            cancels.cut = cancels.cut.saturating_add(1);
        }
    });
}

/// The message type a reply is framed as, and whether its journey is profiled
///
/// # Arguments
///
/// * `kind` - The reply's kind
fn reply_message(kind: &ReplyKind) -> Option<(MessageType, bool)> {
    // an answer is a response frame; a topology frame and an admin answer are their own kinds
    // under the same preamble, and only an answer has a journey to profile
    // ([F39](../../../docs/src/features/membership.md))
    match kind {
        ReplyKind::Whole | ReplyKind::Share => Some((MessageType::Response, true)),
        ReplyKind::Topology { .. } => Some((MessageType::Topology, false)),
        ReplyKind::Admin => Some((MessageType::AdminResponse, false)),
        // an object's answer is its own kind, and has no query's journey to profile (F80)
        ReplyKind::Object => Some((MessageType::ObjectAnswer, false)),
        // a scan's answer is its own kind too, and no query's (F144)
        ReplyKind::Scan { .. } => Some((MessageType::ScanAnswer, false)),
        // a refusal is an error frame, a stale refusal is a peer's frame and never a client's,
        // and a cancel is an instruction to the relay rather than a frame of its own (F75)
        ReplyKind::Refused { .. }
        | ReplyKind::Fail { .. }
        | ReplyKind::Stale
        | ReplyKind::Cancel { .. } => None,
    }
}

/// The session token a reply carries, for a connection whose hello asked for one
///
/// A token a write minted goes between the id and the payload, but only down a connection whose
/// hello asked for one: a client that did not would read it as the first bytes of its archive
/// ([F41](../../../docs/src/features/read-consistency.md)).
///
/// # Arguments
///
/// * `reply` - The reply
/// * `caps` - The optional sections the connection asked for
fn reply_token(reply: &Reply, caps: u8) -> Option<[u8; read::SESSION_TOKEN_LEN]> {
    match reply.token {
        Some(token) if caps & CLIENT_CAP_READ_OPTIONS != 0 => Some(token.encode()),
        _ => None,
    }
}

/// The leader hint a reply carries after its token, for a connection whose hello asked for one
///
/// Only beside a token, which names the group the hint is for, and only down a connection that
/// asked: a client that did not would read the hint as the first bytes of its archive
/// ([F74](../../../docs/src/features/client-routing.md)).
///
/// # Arguments
///
/// * `reply` - The reply
/// * `caps` - The optional sections the connection asked for
/// * `token` - Whether the reply's token is being written
fn reply_hint(reply: &Reply, caps: u8, token: bool) -> Option<[u8; read::LEADER_HINT_LEN]> {
    match reply.leader {
        Some(leader) if token && caps & read::CLIENT_CAP_LEADER_HINTS != 0 => {
            Some(*leader.0.as_bytes())
        }
        _ => None,
    }
}

/// Count an answer as written and hand its journey to the profile
///
/// # Arguments
///
/// * `reply` - The answer, its last byte now the socket's
/// * `bytes` - The answer's bytes, for the node's figures
/// * `client` - The client it was written to
/// * `meter` - Where this shard counts what its clients were answered
fn answered<S: ShoalDatabase>(reply: Reply, bytes: usize, client: Uuid, meter: &QueryMeter) {
    let Reply {
        id,
        index,
        mut stamps,
        archived,
        op,
        ..
    } = reply;
    // count this answer by its kind and time it against its bundle's arrival, now that its last
    // byte is the socket's (F65)
    let op = op.map_or_else(|| answer_op::<S>(&archived), usize::from);
    meter.answered(client, id, index, op, bytes, Stamp::now());
    // record that this responses last byte is now the sockets problem
    stamps.mark_socket_written();
    // hand this queries journey to the profile
    //
    // this is the last moment the server knows anything about the query, so it is the only
    // place a record can be emitted with every server side stage filled in
    stage_profile::emit(id, stamps);
}

/// Write every byte of some buffers to a client, counting what the socket takes as it takes it, or
/// say the connection is over
///
/// The count is what a scan's answer is watched by, so a client that has stopped reading is told
/// apart from one its link's share writes to slowly
/// ([item 380](../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md)).
///
/// # Arguments
///
/// * `tcp_tx` - The write half of the client's connection
/// * `bufs` - What to write
/// * `query_id` - The query the bytes belong to, for the log
/// * `taken` - The bytes the socket has taken so far, added to as it takes them
async fn write_all_slices_taken(
    tcp_tx: &mut WriteHalf<TcpStream>,
    mut bufs: &mut [IoSlice<'_>],
    query_id: &Uuid,
    taken: &Cell<u64>,
) -> Wrote {
    // keep sending until every byte has been sent
    //
    // a short write or a write error here means this client is gone, so this connection ends
    while !bufs.is_empty() {
        match tcp_tx.write_vectored(bufs).await {
            Ok(0) => {
                event!(Level::ERROR, msg = "wrote no bytes to a client", %query_id);
                return Wrote::Dead;
            }
            Ok(n) => {
                taken.set(taken.get() + n as u64);
                IoSlice::advance_slices(&mut bufs, n);
            }
            Err(error) => {
                event!(Level::ERROR, msg = "failed to write a response", %query_id, ?error);
                return Wrote::Dead;
            }
        }
    }
    Wrote::Done
}

/// Write one reply as a whole frame: a response, a topology frame, an admin answer or a refusal
///
/// # Arguments
///
/// * `tcp_tx` - The write half of the client's connection
/// * `reply` - The reply
/// * `peer_max_frame_bytes` - The largest frame the client accepts
/// * `caps` - The optional sections the client asked for
/// * `streams` - How answers are streamed to this client, if they are
/// * `client` - The client
/// * `meter` - Where this shard counts what its clients were answered
async fn write_whole<S: ShoalDatabase>(
    tcp_tx: &mut WriteHalf<TcpStream>,
    reply: Reply,
    peer_max_frame_bytes: u32,
    caps: u8,
    streams: Option<StreamOut>,
    client: Uuid,
    meter: &QueryMeter,
    taken: &Cell<u64>,
) -> Wrote {
    let query_id = reply.id;
    // enter this query's own span for the framing and the write
    //
    // this is what puts the end of the trace on the socket rather than at the reply that queued
    // the bytes: `tracing-opentelemetry` timestamps a span when it is *exited*, so a span that is
    // only ever held and never entered exports with no duration at all. entering it here is what
    // makes `Coordinator::route` cover the whole query
    let span = reply.span.clone();
    let _guard = span.enter();
    // a refusal of the connection itself is an error frame naming nothing, after which the
    // connection ends (Resolved #362)
    if let ReplyKind::Fail { code } = reply.kind {
        let told = String::from_utf8_lossy(&reply.archived);
        return if write_error_frame(tcp_tx, &query_id, code, &told, peer_max_frame_bytes).await {
            Wrote::Ended
        } else {
            Wrote::Dead
        };
    }
    // a refusal of a stream is an error frame naming it
    if let ReplyKind::Refused { code } = reply.kind {
        let told = String::from_utf8_lossy(&reply.archived);
        return if write_error_frame(tcp_tx, &query_id, code, &told, peer_max_frame_bytes).await {
            Wrote::Done
        } else {
            Wrote::Dead
        };
    }
    let Some((message, profiled)) = reply_message(&reply.kind) else {
        event!(Level::ERROR, msg = "a stale refusal was queued to a client relay", %query_id);
        return Wrote::Done;
    };
    // an object answer with a range is a stream, and a connection that takes none was never
    // granted objects: say so rather than write a frame its client would misread (F80)
    if let ReplyKind::Object | ReplyKind::Scan { .. } = reply.kind {
        if !reply.range.is_empty() {
            return if write_error_frame(
                tcp_tx,
                &query_id,
                ErrorCode::Internal,
                "an object's bytes reached a connection that takes no streams",
                peer_max_frame_bytes,
            )
            .await
            {
                Wrote::Done
            } else {
                Wrote::Dead
            };
        }
    }
    let token = reply_token(&reply, caps);
    let (mut flags, mut token_len) = match &token {
        Some(token) => (Flags::SESSION_TOKEN, token.len()),
        None => (Flags::NONE, 0),
    };
    // and the leader a hopped write went through, after the token (F74)
    let hint = reply_hint(&reply, caps, token.is_some());
    if let Some(hint) = &hint {
        flags = flags.union(Flags::LEADER_HINT);
        token_len += hint.len();
    }
    // build the header and query id that go ahead of this frame
    //
    // a response too large for this client to accept is answered with a failure naming the
    // query and both sizes, rather than by closing a connection the client would never learn the
    // reason for. every other query on this connection is unaffected
    let framed = protocol::server_preamble(
        message,
        flags,
        &query_id,
        reply.archived.len() + token_len,
        peer_max_frame_bytes,
    );
    let preamble = match framed {
        Ok(preamble) => preamble,
        Err(error) => {
            event!(Level::ERROR, msg = "response too large to frame", %query_id, %error);
            // say what happened in terms of sizes rather than of internals, naming the bound
            // the client set: its frame, or the most it assembles from a stream
            let told = match streams {
                Some(out) => format!(
                    "this response is {} bytes, larger than the {} bytes this connection assembles from a stream",
                    reply.archived.len(),
                    out.client_body
                ),
                None => format!(
                    "this response is {} bytes, larger than the {peer_max_frame_bytes} byte frame this connection accepts",
                    reply.archived.len()
                ),
            };
            // a client we cannot even tell is a client we cannot serve
            if !write_error_frame(
                tcp_tx,
                &query_id,
                ErrorCode::ResponseTooLarge,
                &told,
                peer_max_frame_bytes,
            )
            .await
            {
                return Wrote::Dead;
            }
            // this query's journey ended here, so hand it to the profile before it is forgotten
            // - the failure is the last thing this server knows about it
            if profiled {
                // and it was answered, with a failure, for the node's figures (F65)
                let op = query_op_index(&ResponseActionNames::Error);
                let Reply {
                    index, mut stamps, ..
                } = reply;
                meter.answered(client, query_id, index, op, 0, Stamp::now());
                stamps.mark_socket_written();
                stage_profile::emit(query_id, stamps);
            }
            return Wrote::Done;
        }
    };
    // the preamble, the token and the hint if there are any, and the archive
    let token_slice: &[u8] = token.as_ref().map_or(&[], |token| token.as_slice());
    let hint_slice: &[u8] = hint.as_ref().map_or(&[], |hint| hint.as_slice());
    let mut bufs = [
        IoSlice::new(&preamble),
        IoSlice::new(token_slice),
        IoSlice::new(hint_slice),
        IoSlice::new(&reply.archived),
    ];
    if let Wrote::Dead = write_all_slices_taken(tcp_tx, &mut bufs[..], &query_id, taken).await {
        return Wrote::Dead;
    }
    // a frame or an admin answer has no journey to record
    if profiled {
        let bytes = reply.archived.len();
        answered::<S>(reply, bytes, client, meter);
    }
    Wrote::Done
}

/// Write a streamed answer's next frame: its opener, or its next data frame
///
/// # Arguments
///
/// * `tcp_tx` - The write half of the client's connection
/// * `stream` - The answer being streamed
/// * `peer_max_frame_bytes` - The largest frame the client accepts
/// * `caps` - The optional sections the client asked for
/// * `client` - The client
/// * `meter` - Where this shard counts what its clients were answered
/// * `taken` - The bytes the socket has taken of the frame so far, which a scan's answer is watched by
#[allow(clippy::too_many_arguments)]
async fn write_stream_frame<S: ShoalDatabase>(
    tcp_tx: &mut WriteHalf<TcpStream>,
    stream: &mut OutStream<Reply>,
    peer_max_frame_bytes: u32,
    caps: u8,
    client: Uuid,
    meter: &QueryMeter,
    taken: &Cell<u64>,
) -> Wrote {
    let query_id = stream.id;
    // every frame of an answer is written under its span, for the reason a whole one is
    let span = stream.item.span.clone();
    let _guard = span.enter();
    // an object's answer is its own opener, and its range follows it as data frames (F80)
    let object = matches!(stream.item.kind, ReplyKind::Object | ReplyKind::Scan { .. });
    if object && !stream.opened {
        // a scan's answer opens its body's stream as an object's answer opens its range's (F144)
        let message = match stream.item.kind {
            ReplyKind::Scan { .. } => MessageType::ScanAnswer,
            _ => MessageType::ObjectAnswer,
        };
        let preamble = match protocol::server_preamble(
            message,
            Flags::STREAMED,
            &query_id,
            stream.item.archived.len(),
            peer_max_frame_bytes,
        ) {
            Ok(preamble) => preamble,
            Err(error) => {
                event!(Level::ERROR, msg = "could not frame an object answer", %query_id, %error);
                return Wrote::Dead;
            }
        };
        stream.opened = true;
        let mut bufs = [IoSlice::new(&preamble), IoSlice::new(&stream.item.archived)];
        return write_all_slices_taken(tcp_tx, &mut bufs[..], &query_id, taken).await;
    }
    // the opener: the query id, the token if there is one, and the answer's length
    if !stream.opened {
        let token = reply_token(&stream.item, caps);
        let mut flags = Flags::STREAMED;
        let mut token_len = token.as_ref().map_or(0, |token| token.len());
        if token.is_some() {
            flags = flags.union(Flags::SESSION_TOKEN);
        }
        // and the leader a hopped write went through, after the token (F74)
        let hint = reply_hint(&stream.item, caps, token.is_some());
        if let Some(hint) = &hint {
            flags = flags.union(Flags::LEADER_HINT);
            token_len += hint.len();
        }
        let declared = (stream.item.archived.len() as u64).to_le_bytes();
        let preamble = match protocol::server_preamble(
            MessageType::Response,
            flags,
            &query_id,
            token_len + stream::DECLARED_LEN,
            peer_max_frame_bytes,
        ) {
            Ok(preamble) => preamble,
            // an opener is tens of bytes, and a client whose frame cannot hold one cannot be served
            Err(error) => {
                event!(Level::ERROR, msg = "could not frame an opener", %query_id, %error);
                return Wrote::Dead;
            }
        };
        stream.opened = true;
        let token_slice: &[u8] = token.as_ref().map_or(&[], |token| token.as_slice());
        let hint_slice: &[u8] = hint.as_ref().map_or(&[], |hint| hint.as_slice());
        let mut bufs = [
            IoSlice::new(&preamble),
            IoSlice::new(token_slice),
            IoSlice::new(hint_slice),
            IoSlice::new(&declared),
        ];
        return write_all_slices_taken(tcp_tx, &mut bufs[..], &query_id, taken).await;
    }
    // a data frame: the next piece of the answer, which is written straight from where it is
    let Some(piece) = stream.next_piece() else {
        return Wrote::Done;
    };
    let preamble = match stream::data_preamble(
        &query_id,
        piece.offset,
        piece.len,
        piece.last,
        peer_max_frame_bytes,
    ) {
        Ok(preamble) => preamble,
        Err(error) => {
            event!(Level::ERROR, msg = "could not frame a data frame", %query_id, %error);
            return Wrote::Dead;
        }
    };
    // an object's frame is written from slices of the parts its range was read in, the zeros of a
    // hole from a block of them (F109), and anything else's from its archive
    let wrote = if object {
        let window = stream.item.range.window(piece.offset, piece.len as u64);
        let mut bufs: Vec<IoSlice<'_>> = std::iter::once(IoSlice::new(&preamble))
            .chain(window.map(IoSlice::new))
            .collect();
        write_all_slices_taken(tcp_tx, &mut bufs[..], &query_id, taken).await
    } else {
        let start = piece.offset as usize;
        let payload = &stream.item.archived[start..start + piece.len];
        let mut bufs = [IoSlice::new(&preamble), IoSlice::new(payload)];
        write_all_slices_taken(tcp_tx, &mut bufs[..], &query_id, taken).await
    };
    if let Wrote::Dead = wrote {
        return Wrote::Dead;
    }
    // the last frame: the answer is written, and counted as an answer is; an object's answer is
    // no query's, and its bytes are no archive the count could read (F80)
    if piece.last && !object {
        let bytes = stream.item.archived.len();
        let reply = std::mem::replace(&mut stream.item, finished_placeholder());
        answered::<S>(reply, bytes, client, meter);
    }
    Wrote::Done
}

/// What a streamed answer leaves in its slot once its last frame is written and it is counted
///
/// The outbox gives a finished stream back to be dropped, so this is never written.
fn finished_placeholder() -> Reply {
    Reply {
        id: Uuid::nil(),
        index: 0,
        end: true,
        kind: ReplyKind::Whole,
        span: Span::none(),
        stamps: StageStamps::new(Stamp::now()),
        archived: AlignedVec::new(),
        range: crate::server::objects::RangeParts::default(),
        attempt: 0,
        slot: 0,
        token: None,
        leader: None,
        op: None,
    }
}

/// How long a shard waits for the control thread to answer a client's admin request
///
/// The control thread's own proposal deadline, plus a second for the hop.
const ADMIN_TIMEOUT: Duration = Duration::from_secs(11);

/// A reply that carries a topology frame or an admin answer rather than a query's response
///
/// # Arguments
///
/// * `id` - The id the frame is written under: nil for a push, the request's for an answer
/// * `kind` - Which of the two it is
/// * `json` - The encoded body
fn control_reply(id: Uuid, kind: ReplyKind, json: &[u8]) -> Reply {
    // the relay writes an aligned buffer, so the json goes into one
    let mut archived = AlignedVec::new();
    archived.extend_from_slice(json);
    Reply {
        id,
        index: 0,
        end: true,
        kind,
        span: Span::none(),
        stamps: StageStamps::new(Stamp::now()),
        archived,
        range: crate::server::objects::RangeParts::default(),
        attempt: 0,
        slot: 0,
        token: None,
        leader: None,
        op: None,
    }
}

/// How long a client has to finish its half of the handshake
///
/// A peer that connects and then says nothing would otherwise hold a task and a socket forever.
/// This is generous compared to a handshake that is one 24 byte write and one 24 byte read, and
/// deliberately so — it is here to bound a stalled peer, not to police a slow one.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a shard kept busy by a test pauses on each pass of its busy message
///
/// Long enough that the relays on this shard's executor get to run between passes, since a
/// message that re-queued itself with no pause would never let the loop yield; short enough to
/// look like ordinary work rather than a stall.
const BUSY_PAUSE: Duration = Duration::from_micros(100);

/// Every partition any shard of this process has evicted under memory pressure
///
/// Object buffers are drawn from a budget carved out of the node's before the rows' is, so object
/// work never has a shard evict rows ([S13](../../../docs/src/object-storage/isolation.md#memory));
/// `object_buffers_never_evict_rows` holds that to this count.
pub static EVICTED_PARTITIONS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How often a shard reads the process's resident memory against the node's budget
///
/// Each shard reads it on its own loop, so a node of six shards reads it 24 times a second; a
/// process past the budget has every shard evict its share once per read
/// ([Resolved #149](../../../docs/src/appendix/resolved/node-memory-budget.md)).
const MEMORY_CHECK: Duration = Duration::from_millis(250);

/// The process's resident memory in bytes, as the kernel counts it, or nothing if unreadable
///
/// `/proc/self/statm`'s second field, resident pages. A read of procfs, which touches no device.
pub(crate) fn process_resident_bytes() -> Option<usize> {
    // the pages, read fresh, and the page size they are counted in
    let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
    // SAFETY: sysconf reads a constant of the running system and has no preconditions
    let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
    resident_from_statm(&statm, usize::try_from(page).ok()?)
}

/// The resident bytes a `/proc/<pid>/statm` line says, at a page size
///
/// # Arguments
///
/// * `statm` - The line: size, resident, shared, text, lib, data, dirty, in pages
/// * `page` - The page size in bytes
fn resident_from_statm(statm: &str, page: usize) -> Option<usize> {
    // the second field is the resident set
    let pages: usize = statm.split_whitespace().nth(1)?.parse().ok()?;
    pages.checked_mul(page)
}

/// The largest handshake frame this server will read
///
/// A handshake body is sixteen bytes. Anything claiming more than this is not a peer whose version
/// we are trying to be careful about, so it is closed without the courtesy of a reply.
const MAX_HANDSHAKE_BODY: usize = 4096;

/// Why a bucket the schema declares serves no object on this node
///
/// A bucket this node's build appends to the cluster's schema is bound by the `ExtendSchema`
/// that commits it, and says so; any other bucket is one no binding names
/// ([F93](../../../docs/src/features/operations-and-the-real-cluster.md)).
///
/// # Arguments
///
/// * `map` - The map this node holds
/// * `bucket` - The bucket's name
fn unbound_bucket(map: &TabletMap, bucket: &str) -> String {
    // a bucket's object table is named after its marker, and a committed schema records it
    let objects = format!("{bucket}ObjectMeta");
    if map.initialized && !map.tables.iter().any(|(name, _)| *name == objects) {
        format!(
            "bucket {bucket} is one this node's build appends to the cluster's schema, which the \
             cluster has not committed: an `ExtendSchema` commits it and binds it to its pool"
        )
    } else {
        format!("bucket {bucket} is bound to no storage pool on this node")
    }
}

/// Read a client's `Hello` and answer it
///
/// # Invariants
///
/// **The client speaks first.** This reads before it writes, and the client writes before it
/// reads. If both peers waited to read, every connection would deadlock.
///
/// **A refusal is still answered.** The server writes a `HelloAck` naming why before it closes, so
/// that a mismatched client gets a legible error instead of a reset. That is only possible because
/// the eight header bytes mean the same thing in every protocol version, which is what lets this
/// read a version it does not speak and still know how many body bytes to drain.
///
/// **The body is drained before the refusal is written.** Closing a socket that still has unread
/// bytes queued sends a reset, which would discard the very reply this went to the trouble of
/// composing.
///
/// **The mechanism is chosen here and nowhere else.** The client offers a set and this picks one
/// out of the server's own preference order, so a client cannot talk this server into the weaker
/// of two mechanisms by offering only that one — it is refused instead.
///
/// # Arguments
///
/// * `stream` - The connection to shake hands over, before it has been split
/// * `max_frame_bytes` - The largest frame this server will accept
/// * `max_body` - The longest bundle this server assembles from a stream
/// * `store` - The users this server will accept, and whether it requires one
/// * `scans` - What of a scan this node answers, which decides what of it is granted
async fn server_handshake<S: ShoalDatabase>(
    stream: &mut TcpStream,
    max_frame_bytes: u32,
    max_body: u64,
    store: &CredentialStore,
    scans: ScanAnswers,
) -> Result<(handshake::Hello, Option<AuthMechanism>, bool), ServerError> {
    // the fingerprint of the schema this server was built from
    let ours = <S::ClientType as QuerySupport>::SCHEMA_FINGERPRINT;
    // build the ack we will send if everything about this client checks out
    let accept = handshake::HelloAck {
        schema_fingerprint: ours,
        max_frame_bytes,
        reason: handshake::RefusalReason::Accepted,
        // filled in once we have read what this client can do
        mechanism: None,
        caps: 0,
        max_body_log2: 0,
    };
    // read the header of whatever this client opened with
    let mut header_bytes = [0u8; protocol::HEADER_LEN];
    stream.read_exact(&mut header_bytes).await?;
    let raw = protocol::RawHeader::decode(&header_bytes);
    // a frame claiming more than any handshake could need is not worth answering
    if raw.len as usize > MAX_HANDSHAKE_BODY {
        return Err(ProtocolError::FrameTooLarge {
            len: raw.len,
            max: MAX_HANDSHAKE_BODY as u32,
        }
        .into());
    }
    // drain the body before we decide anything, so that a refusal can still be written
    let mut body = vec![0u8; raw.len as usize];
    stream.read_exact(&mut body).await?;
    // refuse a version we do not speak, naming ours so the client can say what happened: a
    // client is read from the client lane's version to this build's newest, and answered at
    // the client lane's ([F48](../../../docs/src/features/rolling-compatibility.md))
    if raw.version < protocol::CLIENT_WIRE_VERSION || raw.version > protocol::PROTOCOL_VERSION {
        // this reply carries our version in its header, which the client can read because the
        // header layout does not move between versions
        let refusal = handshake::HelloAck {
            reason: handshake::RefusalReason::UnsupportedVersion,
            ..accept
        };
        stream.write_all(&refusal.frame(max_frame_bytes)?).await?;
        stream.flush().await?;
        return Err(ProtocolError::UnsupportedVersion {
            got: raw.version,
            ours: protocol::CLIENT_WIRE_VERSION,
        }
        .into());
    }
    // a connection that opens with anything but a hello is not one we know how to have
    let kind = protocol::MessageType::from_byte(raw.kind)?;
    if kind != protocol::MessageType::Hello {
        return Err(ProtocolError::UnexpectedMessageType {
            expected: protocol::MessageType::Hello,
            got: kind,
        }
        .into());
    }
    // a hello is a fixed sixteen bytes, so one of any other size is not a hello
    let body: [u8; handshake::HANDSHAKE_BODY_LEN] =
        body.try_into().map_err(|_| ProtocolError::BodyTooShort {
            need: handshake::HANDSHAKE_BODY_LEN,
            got: raw.len,
        })?;
    let hello = handshake::Hello::decode(&body);
    // refuse a client built from a schema this server's does not hold, naming both
    // fingerprints: a client built from this schema or from one it only appends to is served,
    // since every table that client knows is this server's at the same position, so clients
    // are upgraded after their nodes ([F93](../../../docs/src/features/operations-and-the-real-cluster.md))
    if !crate::shared::lineage::holds(
        <S::ClientType as QuerySupport>::FINGERPRINT_LINEAGE,
        hello.schema_fingerprint,
    ) {
        let refusal = handshake::HelloAck {
            reason: handshake::RefusalReason::SchemaMismatch,
            ..accept
        };
        stream.write_all(&refusal.frame(max_frame_bytes)?).await?;
        stream.flush().await?;
        return Err(ProtocolError::SchemaMismatch {
            ours,
            theirs: hello.schema_fingerprint,
        }
        .into());
    }
    // and the acceptance echoes the fingerprint the client is served under, which is its own
    let accept = handshake::HelloAck {
        schema_fingerprint: hello.schema_fingerprint,
        ..accept
    };
    // work out what this client has to prove, if anything, before we accept it
    //
    // a server that requires nothing picks nothing whatever the client offered, so a client with
    // credentials talking to an open server is let straight in rather than made to use them
    let mechanism = store.select(hello.mechanisms);
    if store.is_required() && mechanism.is_none() {
        // this client cannot do anything we accept, and there is no exchange to have
        let refusal = handshake::HelloAck {
            reason: handshake::RefusalReason::NoCommonAuthMechanism,
            ..accept
        };
        stream.write_all(&refusal.frame(max_frame_bytes)?).await?;
        stream.flush().await?;
        return Err(AuthError::NoCredentials.into());
    }
    // this client speaks our protocol and was built from our schema, so let it in, granting
    // the optional sections it asked for that this build reads
    // ([F41](../../../docs/src/features/read-consistency.md))
    // a client that reads latency levels asks in its hello's header, since the hello's body has no bit
    // left, and is told this build reads them in its ack's: only then does it name a level on a scan's
    // page or an object's operation, whose heads a build before levels refuses a flag on (F173)
    let levels = if raw.flags.contains(Flags::READS_LATENCY_LEVELS) {
        Flags::READS_LATENCY_LEVELS
    } else {
        Flags::NONE
    };
    // and a client that opened this connection for its Critical bundles is told this build reads that, its relays
    // run in Critical's queue once its principal is judged one that holds `critical` somewhere, after its proof (F174),
    // for as long as it sends Critical bundles alone and its principal holds it (item 538)
    let wants_critical = raw.flags.contains(Flags::CRITICAL_CONNECTION);
    let levels = if wants_critical {
        levels.union(Flags::CRITICAL_CONNECTION)
    } else {
        levels
    };
    let accept = handshake::HelloAck {
        mechanism,
        caps: granted_caps(hello.caps, scans),
        // the longest bundle this server assembles, said to a client that asked for streams
        // ([F73](../../../docs/src/features/bodies-across-frames.md))
        max_body_log2: if hello.caps & stream::CLIENT_CAP_STREAMS != 0 {
            stream::log2_floor(max_body)
        } else {
            0
        },
        ..accept
    };
    stream.write_all(&accept.frame_flagged(levels, max_frame_bytes)?).await?;
    stream.flush().await?;
    Ok((hello, mechanism, wants_critical))
}

/// Read one `Auth` frame from a client
///
/// # Arguments
///
/// * `stream` - The connection to read from, before it has been split
async fn read_auth(
    stream: &mut TcpStream,
    selected: AuthMechanism,
) -> Result<Vec<u8>, ServerError> {
    // read the header first, so that a frame's size is known before anything allocates for it
    let mut header_bytes = [0u8; protocol::HEADER_LEN];
    stream.read_exact(&mut header_bytes).await?;
    // the auth payload bound is far tighter than the frame bound, and this peer has proved nothing
    // yet, so it is the one that is applied here
    let header = protocol::Header::decode(&header_bytes, proto_auth::MAX_AUTH_FRAME_BODY)?
        .expect(protocol::MessageType::Auth)?;
    let _ = proto_auth::payload_len(header)?;
    // now that the length has been judged, read the body it named
    let mut body = vec![0u8; header.body_len()];
    stream.read_exact(&mut body).await?;
    // check the mechanism this frame names is the one we selected, then hand back its payload
    //
    // this is checked against what the handshake chose rather than against a constant, so that a
    // client cannot switch mechanisms mid exchange once there is more than one to switch between
    let (named, payload) = proto_auth::decode_auth_body(&body)?;
    if named != selected {
        return Err(AuthError::UnsupportedMechanism(named).into());
    }
    Ok(payload.to_vec())
}

/// Run an authentication exchange with a client that has been accepted
///
/// # Invariants
///
/// **A refusal is written before the connection closes**, the same way a `HelloAck` refusal is,
/// and it carries one sentence for every way a client can fail. Which failure it actually was
/// stays in this server's log — see [`ServerError::Auth`].
///
/// **This runs before the stream is split.** Everything it reads would otherwise be handed to the
/// relays, which would decode a client's proof as a bundle of queries.
///
/// # Arguments
///
/// * `stream` - The connection to authenticate over, before it has been split
/// * `mechanism` - The mechanism this server selected in its `HelloAck`
/// * `max_frame_bytes` - The largest frame this client said it will accept
/// * `store` - The users this server will accept
async fn server_auth(
    stream: &mut TcpStream,
    mechanism: AuthMechanism,
    max_frame_bytes: u32,
    store: &CredentialStore,
) -> Result<Principal, ServerError> {
    // mutual TLS is defined on the wire and cannot be selected, since there is no TLS to read a
    // certificate off of. this is the arm it becomes when there is
    if mechanism != AuthMechanism::ScramSha256 {
        return Err(AuthError::UnsupportedMechanism(mechanism).into());
    }
    // run the exchange, answering each message the mechanism produces until it is done
    let mut scram = ScramServer::new(store);
    loop {
        // read whatever this client sent, and let the mechanism decide what it means
        let payload = read_auth(stream, mechanism).await?;
        match scram.step(&payload) {
            // another round, so answer with the challenge and wait for the next proof
            Ok(ServerStep::Challenge(challenge)) => {
                let frame = proto_auth::encode_auth_response(
                    AuthStatus::Challenge,
                    &challenge,
                    max_frame_bytes,
                )?;
                stream.write_all(&frame).await?;
                stream.flush().await?;
            }
            // this client is who it says it is, and the payload proves this server is too
            Ok(ServerStep::Success { payload, principal }) => {
                let frame = proto_auth::encode_auth_response(
                    AuthStatus::Success,
                    &payload,
                    max_frame_bytes,
                )?;
                stream.write_all(&frame).await?;
                stream.flush().await?;
                return Ok(principal);
            }
            // a failure is answered before the socket closes, in one sentence for every cause
            Err(error) => {
                let frame = proto_auth::encode_auth_response(
                    AuthStatus::Failed,
                    error.wire_msg().as_bytes(),
                    max_frame_bytes,
                )?;
                stream.write_all(&frame).await?;
                stream.flush().await?;
                return Err(error.into());
            }
        }
    }
}

/// A client's connection's minimum retransmission timeout, held at the node's floor until it carries
/// an object operation
///
/// A table's answer is one frame and one segment, and the kernel probes a lone segment's loss only
/// after its minimum, so the floor shortens how long a dropped answer waits. An object's answer is
/// bulk, and a connection idle past a short timeout restarts its window, so a connection that
/// carries an object gets the kernel's back
/// ([Resolved #304](../../../docs/src/appendix/resolved/lone-frame-loss-probe.md)).
#[derive(Debug, Clone, Copy)]
struct ClientRto {
    /// The connection's descriptor, open for as long as its relays run
    fd: std::os::fd::RawFd,
    /// The minimum the kernel gave the connection, which an object operation puts back
    kernels: Duration,
}

impl ClientRto {
    /// Hold a connection at the floor, if there is one and the kernel takes the option
    ///
    /// # Arguments
    ///
    /// * `stream` - The connection, just accepted
    /// * `floor` - The node's minimum for a client's connection; zero holds none
    fn hold(stream: &TcpStream, floor: Duration) -> Option<Self> {
        // no floor is nothing to hold or give back
        if floor.is_zero() {
            return None;
        }
        let fd = std::os::fd::AsRawFd::as_raw_fd(stream);
        // what the kernel gave it, read first so it can be given back
        let Ok(kernels) = crate::server::peer::rto_min_of(fd) else {
            // a kernel without the option holds nothing, and says so once through the set
            let _ = crate::server::peer::set_rto_min_of(fd, floor);
            return None;
        };
        crate::server::peer::set_rto_min_of(fd, floor).ok()?;
        Some(ClientRto { fd, kernels })
    }

    /// Give the connection the kernel's minimum back
    fn give_back(self) {
        // the relays hold the connection open, and a failure leaves it at the floor, which is
        // slower to restart its window and no less correct
        let _ = crate::server::peer::set_rto_min_of(self.fd, self.kernels);
    }
}

/// The congestion control a client's connection runs under once it carries an object operation
/// ([F112](../../../docs/src/features/object-congestion.md))
///
/// An object's answers come in bursts with idles between them, and under cubic a connection idle
/// past its retransmission timeout starts its next burst from a window of ten segments again. BBR,
/// the node's unless named, keeps the window it measured. A connection that carries no object is
/// left the host's.
#[derive(Debug, Clone)]
struct ObjectCongestion {
    /// The connection's descriptor, open for as long as its relays run
    fd: std::os::fd::RawFd,
    /// The congestion control it takes
    name: Rc<str>,
}

impl ObjectCongestion {
    /// What a connection just accepted takes once it carries an object, if a congestion control is
    /// named
    ///
    /// # Arguments
    ///
    /// * `stream` - The connection, just accepted
    /// * `name` - The node's congestion control for objects, if it names one
    fn of(stream: &TcpStream, name: Option<&Rc<str>>) -> Option<Self> {
        name.map(|name| ObjectCongestion {
            fd: std::os::fd::AsRawFd::as_raw_fd(stream),
            name: name.clone(),
        })
    }

    /// Run the connection under it
    fn set(self) {
        // the relays hold the connection open, and a host that refuses it has said so once, the
        // connection keeping the host's own
        let _ = crate::shared::sockets::set_object_congestion_of(self.fd, &self.name);
    }
}

/// Accept new clients and start a pair of relays for each one
///
/// # Invariants
///
/// **The accept loop never waits on a peer.** Everything a connection needs after `accept`
/// returns — the handshake, the broadcast, both relays — happens in a task of its own. A
/// handshake done inline would let one client that connects and then says nothing park this loop,
/// and with a single shard configured that is every subsequent connection to this server.
///
/// # Arguments
///
/// * `tcp_sock` - The socket to accept clients on
/// * `comms` - The channels to every shard on this node
/// * `node_local_tx` - The channel to forward this node's bundles on
/// * `max_frame_bytes` - The largest frame this server will accept
/// * `store` - The users this shard will accept, and whether it requires one
/// * `tls` - What to encrypt connections with, if this listener is encrypted
/// * `max_queued_replies` - The most answers one connection may owe before it stops being read
/// * `rto_min` - The least a connection waits before it sends lost data again, until it carries an
///   object operation
/// * `object_congestion` - The congestion control a connection runs under once it carries an
///   object operation, if one is named
/// * `meter` - Where this shard counts what its clients sent and were answered
/// * `streams` - What every connection that asks for streams is given
#[allow(clippy::future_not_send, clippy::too_many_arguments)]
async fn client_acceptor<S: ShoalDatabase>(
    tcp_sock: TcpListener,
    comms: Comms<S>,
    node_local_tx: AsyncSender<ServerMsg<S>>,
    max_frame_bytes: u32,
    store: Rc<CredentialStore>,
    tls: Option<Arc<ServerConfig>>,
    max_queued_replies: usize,
    rto_min: Duration,
    object_congestion: Option<Rc<str>>,
    meter: Rc<QueryMeter>,
    streams: StreamSettings,
) -> Result<(), ServerError> {
    loop {
        // try to read a single datagram from our udp socket
        let mut stream = tcp_sock.accept().await?;
        // disable nagles algorithm on this socket
        stream.set_nodelay(true)?;
        // a table's answer is one segment, so a lost one is probed after the node's minimum RTO,
        // not the kernel's 200 ms, until the connection carries an object
        // ([Resolved #304](../../../docs/src/appendix/resolved/lone-frame-loss-probe.md))
        let rto = ClientRto::hold(&stream, rto_min);
        // and once it carries one, it runs under the node's congestion control for objects, which
        // keeps its window through the idles between them (F112)
        let congestion = ObjectCongestion::of(&stream, object_congestion.as_ref());
        // and a client that vanished while it was owed nothing is probed and its connection
        // let go, a minute idle (item 310)
        let _ =
            crate::server::peer::set_keepalive(&stream, crate::shared::sockets::CLIENT_KEEPALIVE);
        // generate an id for this peer
        // TODO: detect collisions?
        let client = Uuid::new_v4();
        // hand this connection everything it needs to live on its own
        let comms = comms.clone();
        let node_local_tx = node_local_tx.clone();
        // the store is shared by every connection on this shard and is never written to, so it is
        // reference counted rather than cloned. an `Rc` and not an `Arc` because a shard is a
        // thread of its own and nothing here crosses one
        let store = store.clone();
        // the tls config is shared the same way, and is an `Arc` only because rustls asks for one
        let tls = tls.clone();
        // and so is the meter, which only client connections are handed (F65)
        let meter = meter.clone();
        // and the shard's stream settings and its assembly budget (F73)
        let streams = streams.clone();
        // and whether it answers scans, judged once for the connection's life at its accept (F151)
        let scans = streams.answers_scans();
        // run this whole connection under one task that owns its lifetime
        //
        // the two halves of a split stream keep the stream alive between them, so a read relay
        // that ends on its own would leave the write relay parked on an empty channel holding a
        // socket that nobody will ever read from again. owning the write task here is what lets
        // the end of the read relay actually close the connection
        //
        // TODO: do this with a task queue?
        glommio::spawn_local(async move {
            // shake hands before this stream is split, under a deadline so a peer that connects
            // and then stalls cannot hold this task open forever
            //
            // the handshake's own result is wrapped rather than converted, so that a peer that
            // stalled and a peer that was refused stay distinguishable in the log
            //
            // the deadline covers the TLS handshake and the authentication exchange as well as
            // the shoal handshake, since a peer that stalls between any two of them is holding
            // exactly as much of this server as one that stalls before all three
            let handshake = glommio::timer::timeout(HANDSHAKE_TIMEOUT, async {
                // take the wire before anything speaks the shoal protocol over it
                //
                // this has to come first: it is a handshake of its own, and everything below
                // reads and writes the socket expecting whatever this leaves behind. the
                // established session is bound rather than dropped so that rustls' record of it
                // outlives the socket, which is where a key update would be handled
                let _tls = match &tls {
                    Some(config) => match tls::accept(&mut stream, config).await {
                        Ok(established) => Some(established),
                        Err(error) => return Ok(Err(error)),
                    },
                    None => None,
                };
                // shake hands next, which is what decides whether there is anything to prove
                let (hello, mechanism, wants_critical) = match server_handshake::<S>(
                    &mut stream,
                    max_frame_bytes,
                    streams.bound,
                    &store,
                    scans,
                )
                .await
                {
                        Ok(accepted) => accepted,
                        Err(error) => return Ok(Err(error)),
                    };
                // then prove it, if this server asked for anything
                let principal = match mechanism {
                    Some(mechanism) => {
                        match server_auth(&mut stream, mechanism, hello.max_frame_bytes, &store)
                            .await
                        {
                            Ok(principal) => Some(principal),
                            Err(error) => return Ok(Err(error)),
                        }
                    }
                    None => None,
                };
                Ok(Ok((hello, principal, wants_critical)))
            })
            .await;
            let (hello, principal, wants_critical) = match handshake {
                Ok(Ok(accepted)) => accepted,
                Ok(Err(error)) => {
                    event!(Level::WARN, msg = "refused a client", %client, ?error);
                    return;
                }
                Err(error) => {
                    event!(Level::WARN, msg = "a client never finished its handshake", %client, ?error);
                    return;
                }
            };
            // say who this connection belongs to; the cluster's admin operations are judged by
            // it ([F39](../../../docs/src/features/membership.md)), and so is every query it
            // sends ([F77](../../../docs/src/features/authorization.md))
            match &principal {
                Some(principal) => {
                    event!(Level::INFO, msg = "authenticated a client", %client, %principal);
                }
                None => event!(Level::DEBUG, msg = "accepted a client", %client),
            }
            // the connection's pace on its link, which only its write relay touches, so its
            // descriptor is never paced once another socket may hold the number (F147)
            let fd = std::os::fd::AsRawFd::as_raw_fd(&stream);
            let pace = crate::server::link_pace::ConnPace::new(
                crate::server::link_pace::FdSocket(fd),
                streams.links.clone(),
            );
            // and what its scans' frames are watched by, which the same relay alone ends it for (item 380)
            let scan_stalls = ScanStalls {
                after: streams.stall_after,
                ended: streams.stalls.clone(),
                fd,
                watched: granted_caps(hello.caps, scans) & crate::shared::protocol::scan::CLIENT_CAP_SCANS != 0,
            };
            // whether its principal may have a connection read and written in Critical's queue, judged here with the
            // count of the grants it was judged against, which its relay compares before each frame; whether each
            // message it sends waits as Critical is judged where the shard drains it, against that message's own
            // table or bucket ([item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md))
            let seen = streams.critical.compiled.get();
            let may_critical = streams
                .critical
                .admits(principal.as_ref().map(|principal| principal.name.as_str()));
            // and a connection its client opened for Critical bundles, by such a principal, is read and written in
            // Critical's queue for as long as it carries Critical bundles alone and its principal holds `critical`
            // somewhere; any other in the acceptor's queue
            let critical = wants_critical && may_critical;
            let watch = critical.then(|| {
                CriticalWatch::new(
                    streams.critical.clone(),
                    principal.as_ref().map(|principal| principal.name.clone()),
                    seen,
                )
            });
            // break this stream up into a writer and a reader
            let (tcp_rx, tcp_tx) = stream.split();
            // create a channel for all of our shards to give data to send back to clients
            let (client_tx, client_rx) = kanal::unbounded_async();
            // a client that asked for streams is streamed answers past one data frame, up to what
            // it assembles, and may stream bundles up to what this server does; the read relay
            // queues its refusals of a stream on the same channel the shards answer on
            // ([F73](../../../docs/src/features/bodies-across-frames.md))
            let caps = granted_caps(hello.caps, scans);
            let granted = caps & stream::CLIENT_CAP_STREAMS != 0;
            let stream_out = granted.then(|| StreamOut {
                frame: stream::data_body(streams.frame, hello.max_frame_bytes),
                client_body: stream::body_bound(hello.max_body_log2),
            });
            let lane = granted.then(|| StreamLane {
                bound: streams.bound,
                budget: streams.budget.clone(),
                refusals: client_tx.clone(),
            });
            // tell every shard about this client before anything can send a query on its behalf
            //
            // the read relay pushes onto the same channels this broadcast uses, so broadcasting
            // first is what makes that ordering guaranteed on the local shard rather than
            // incidental
            //
            // its principal rides along, so the shard coordinating it holds every bundle it sends
            // to the grants in force from the first one on, and judges each message it names Critical by them as it
            // drains it (item 538)
            let msg = ServerMsg::NewClient {
                client,
                client_tx,
                principal: principal.as_ref().map(|principal| principal.name.clone()),
            };
            if let Err(error) = comms.broadcast(&msg).await {
                event!(Level::ERROR, msg = "failed to announce a client", %client, ?error);
                return;
            }
            // the read relay's way into this shard, which keeps the lowest level what it sends waits at, for the
            // connection's cancels and its end to wait behind (F174), a message naming Critical counted as Standard
            // since the shard judges it only as it drains it (item 538)
            let relay_tx = inbox::RelayTx::new(node_local_tx);
            // what the two relays need of this shard, the rest moved into their life whole
            let life_meter = meter.clone();
            let cancels = comms.cancels().clone();
            // a connection granted objects judges a put by this shard's map (F80)
            let objects = (caps & object::CLIENT_CAP_OBJECTS != 0).then(|| streams.objects.clone());
            // its principal rides along, since an admin request on this connection is judged by it
            let principal = principal.map(|principal| principal.name);
            // the connection's life from here: its two relays, in whichever queue its task runs in
            let life = async move {
                // start writing responses back to this client, bounded by what it said it accepts
                // and carrying the sections it asked for
                //
                // the read relay keeps a handle on the channel only to see how many answers wait on
                // it, and both relays share what the write relay has taken and not yet written; spawned
                // into the queue this life runs in, Critical's for a Critical connection
                let backlog = Rc::new(ReplyBacklog::default());
                let owed = client_rx.clone();
                let tx_task = glommio::spawn_local(client_tx_relay::<S>(
                    client_rx,
                    tcp_tx,
                    hello.max_frame_bytes,
                    caps & (CLIENT_CAP_READ_OPTIONS | read::CLIENT_CAP_LEADER_HINTS),
                    stream_out,
                    backlog.clone(),
                    client,
                    life_meter.clone(),
                    cancels,
                    pace,
                    scan_stalls,
                ));
                // read this clients bundles until it goes away, sends something we refuse, or can no
                // longer be written to
                client_rx_relay(
                    client,
                    tcp_rx,
                    &relay_tx,
                    max_frame_bytes,
                    principal,
                    &backlog,
                    &owed,
                    max_queued_replies,
                    &life_meter,
                    lane,
                    caps & cancel::CLIENT_CAP_CANCEL != 0,
                    objects,
                    caps & crate::shared::protocol::scan::CLIENT_CAP_SCANS != 0,
                    caps & (crate::shared::protocol::scan::CLIENT_CAP_SCAN_AGGREGATES
                        | crate::shared::protocol::scan::CLIENT_CAP_ORDERED_SCANS),
                    rto,
                    congestion,
                    watch,
                )
                .await;
                // stop writing to a client that is not reading, which drops the last half of the
                // stream and closes the socket
                tx_task.cancel().await;
                // and the lowest level anything it sent waits at, which its end is fenced behind
                relay_tx.behind()
            };
            // a Critical connection's life runs in Critical's queue, so its bundles' way in waits behind no other
            // connection's, until it sends anything else or its principal loses `critical` everywhere (item 538); any
            // other runs on in the acceptor's
            let behind = if critical {
                match glommio::spawn_local_into(life, streams.critical.queue) {
                    Ok(task) => task.await,
                    // a queue this shard made at its start is never gone, so this is never reached; the connection
                    // is dropped unread and retired as one that sent nothing
                    Err(error) => {
                        event!(Level::ERROR, msg = "failed to run a Critical connection", %client, ?error);
                        LatencyLevel::Critical
                    }
                }
            } else {
                life.await
            };
            // the answers this client is still owed will never be written, so their clocks go
            meter.forget(client);
            // then tell every shard this client is gone, the way a peer lane's end is told:
            // every shard was told of it, so every shard holds its channel until told otherwise
            // ([Resolved #32](../../../docs/src/appendix/resolved/client-gone-broadcast.md)); fenced behind
            // everything the connection sent, so no bundle of it is handled once its principal is forgotten (F174)
            if let Err(error) = comms.broadcast(&ServerMsg::ClientGone { client, behind }).await {
                event!(Level::ERROR, msg = "failed to retire a client", %client, ?error);
            }
        })
        .detach();
    }
}

/// Watch an atomic bool for when this shard should shutdown
///
/// # Arguments
///
/// * `should_shutdown` - A flag to denote when this shoal node is shuttind down
/// * `shard_local_tx` - A channel for sending shard local messages over
async fn shutdown_watcher<S: ShoalDatabase>(
    should_shutdown: Arc<AtomicBool>,
    shard_local_tx: AsyncSender<ServerMsg<S>>,
) -> Result<(), ServerError> {
    // loop until we receive the shutdown command sleeping for 3 seconds after each check
    loop {
        // check if we should shutdown or not
        if should_shutdown.load(Ordering::Relaxed) {
            // shutdown order recieved so tell our shard
            shard_local_tx.send(ServerMsg::Shutdown).await?;
            // stop looping
            break;
        }
        // this shard is not yet shutting down so sleep for 3 seconds
        glommio::timer::sleep(std::time::Duration::from_secs(3)).await;
    }
    Ok(())
}

/// How to message a specific shard
///
/// A local contact is an index into the node's kanal mesh. A remote one names a node and a shard
/// on it, and is never an index into anything here: it is reached through the shard's peer links
/// ([F38](../../../docs/src/features/inter-node-transport.md)). `local_index` is the one way to
/// turn a contact into a mesh index, and it says no for a remote one rather than guessing.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum ShardContact {
    /// This shard is on our current node
    Local(usize),
    /// This shard is on another node of the cluster
    Remote {
        /// The node it is on
        node: NodeId,
        /// Which of that node's shards it is
        shard: u16,
    },
}

impl ShardContact {
    /// The mesh index this contact is, if it is on this node
    #[must_use]
    pub fn local_index(&self) -> Option<usize> {
        match self {
            ShardContact::Local(index) => Some(*index),
            ShardContact::Remote { .. } => None,
        }
    }

    /// The node this contact is on, if it is on another node
    #[must_use]
    pub fn remote_node(&self) -> Option<NodeId> {
        match self {
            ShardContact::Local(_) => None,
            ShardContact::Remote { node, .. } => Some(*node),
        }
    }
}

/// What a shard tells the pool that started it
///
/// Sent on a `std::sync::mpsc` channel rather than the kanal mesh because the receiver is the
/// thread that called `ShoalPool::start`, which is on no executor at all. Exactly one of these is
/// sent per shard before it enters its loop, and a second `Failed` may follow if the loop itself
/// returns an error - so a pool that has seen every shard's `Ready` can still learn of a death.
#[derive(Clone, Debug)]
pub enum ShardEvent {
    /// This shard has bound its listener, joined the mesh and started its loaders
    ///
    /// Recovery replayed in `Shard::new`, before any of that, so a shard that is `Ready` is a
    /// shard that answers.
    Ready {
        /// Which shard
        shard: usize,
        /// The address its listener actually bound, which is what a port of zero resolves to
        addr: SocketAddr,
    },
    /// This shard returned an error, either before it was ready or from its loop afterwards
    Failed {
        /// Which shard
        shard: usize,
        /// What it said
        error: String,
    },
}

/// The info for a specific shard in Shoal
#[derive(Clone, Debug)]
pub struct ShardInfo {
    /// The name for this shard
    pub name: String,
    /// How to message this shard
    pub contact: ShardContact,
}

impl ShardInfo {
    /// Build a new shard info object
    ///
    /// # Arguments
    ///
    /// * `id` - This shards id
    #[must_use]
    pub fn new(id: usize) -> Self {
        Self {
            name: format!("Shard-{id}"),
            contact: ShardContact::Local(id),
        }
    }

    /// Get this shards mesh id, if it is on this node
    ///
    /// A remote shard has no mesh id: it is reached through a peer link, never through the
    /// local channels.
    #[must_use]
    pub fn local_index(&self) -> Option<usize> {
        self.contact.local_index()
    }
}

#[instrument(name = "Shard::shutdown_tasks", skip_all)]
#[cfg_attr(feature = "hotpath", hotpath::measure)]
async fn shutdown_tasks(tasks: Vec<Task<Result<(), ServerError>>>) -> Result<(), ServerError> {
    // cancel all of our tasks
    for task in tasks {
        // cancel this task
        if let Some(Err(error)) = task.cancel().await {
            // log this tasks error if it had one
            event!(Level::ERROR, error = format!("{error:#?}"));
        }
    }
    Ok(())
}

pub(super) struct Shard<D: ShoalDatabase> {
    /// This shards info
    info: ShardInfo,
    /// This shards index on the node's mesh, which is also its position in every ring
    shard_id: usize,
    /// The config for shoal
    conf: Conf,
    /// The token ring info for shoal
    ring: Ring,
    /// Handles communications across shoal shards/nodes
    comms: Comms<D>,
    /// The tables we are responsible for on this shard
    pub tables: D,
    /// The full archive map for all tables
    table_map: FullArchiveMap<D::TableNames>,
    /// A map of channels to send responses to our client relays over
    client_map: HashMap<Uuid, AsyncSender<Reply>>,
    /// Who each client that authenticated authenticated as, by its connection
    ///
    /// Empty on a server that requires no authentication, which is what keeps the check below
    /// one length load for every bundle there ([F77](../../../docs/src/features/authorization.md)).
    /// Such a server names no users, or it refuses to start
    /// ([Resolved #421](../../../docs/src/appendix/resolved/users-require-authentication.md)).
    principals: HashMap<Uuid, String>,
    /// The connections this shard ended because their clients took none of a scan's answer for the
    /// node's bound ([item 380](../../../docs/src/appendix/resolved/unread-scan-answers-bounded.md))
    scan_stalls: Rc<Cell<u64>>,
    /// The clients whose connection this shard refused a bundle that did not validate, until their
    /// connection is gone: what else they send is dropped unread, and said nothing of
    /// ([Resolved #362](../../../docs/src/appendix/resolved/unreadable-bundle-ends-its-connection.md))
    refused_clients: HashSet<Uuid>,
    /// When this shard last warned of a peer's forward it could not read, and how many it refused
    /// since: one warning every ten seconds at most (Resolved #362)
    refused_forwards: (Option<std::time::Instant>, u64),
    /// What this shard's loop was held by, and how long what waited for it waited, in a
    /// `loop-profile` build alone (O140)
    #[cfg(feature = "loop-profile")]
    pub(crate) loop_profile: crate::server::loop_profile::LoopProfile,
    /// What every principal may do to each table, compiled from the grants in force
    ///
    /// A standalone node's from its `auth.grants`; a cluster node's from the map, rebuilt with
    /// every map it installs.
    authorizer: Rc<RefCell<Authorizer>>,
    /// How many times this shard has compiled its grants since it started, bumped at each, which a connection read in
    /// Critical's queue compares before each frame to judge its principal again when it moved
    /// ([item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md))
    grants_compiled: Rc<Cell<u64>>,
    /// Which of this build's tables, by position, the cluster has not committed to its schema
    ///
    /// Empty on a standalone node and on a cluster whose committed schema is this build's whole:
    /// only a build that appends to the committed schema holds a table no group serves yet, and
    /// a query of one is refused by name until `ExtendSchema` commits it
    /// ([F93](../../../docs/src/features/operations-and-the-real-cluster.md)).
    uncommitted: Vec<bool>,
    /// The queries we split across several shards and are collecting the shares of
    ///
    /// Keyed by (query id, index), the pair that uniquely identifies one query within
    /// one bundle - the same key the tables use for their own partial results. Every one
    /// expires at its bundle's deadline ([F41](../../../docs/src/features/read-consistency.md)).
    gathering: gather::Gathers<D::TableNames, <D::ClientType as QuerySupport>::ResponseKinds>,
    /// What this shard counts or sizes for those who asked after its partitions, nothing unless somebody did
    /// ([F193](../../../docs/src/features/hot-partitions.md))
    partitions: partitions::PartitionsAsked<D::TableNames>,
    /// The attempt the next bundle this shard coordinates is minted with
    ///
    /// Per shard rather than per node: a bundle's attempt only has to be unique among the
    /// attempts at that bundle, and one shard coordinates every attempt at it.
    next_attempt: u64,
    /// What this shard's reads have waited on and dropped
    read_stats: crate::server::replication::ReadStats,
    /// The hops this shard took for its clients' queries: forwards and proposals through a
    /// leader on another node ([F74](../../../docs/src/features/client-routing.md))
    hops: crate::shared::protocol::stats::HopCounters,
    /// What this shard's clients sent and were answered, and how long they waited
    ///
    /// Shared with every client connection's relays on this shard and nothing else
    /// ([F65](../../../docs/src/features/query-figures-home-tab.md)).
    meter: Rc<QueryMeter>,
    /// The shares this shard is holding back rather than sending, for the fixture
    ///
    /// `None` unless a `HoldShares` verb is in force
    /// ([F41](../../../docs/src/features/read-consistency.md)).
    held: Option<reads::HeldShares<D>>,
    /// The channel to send shard local messages on
    shard_local_tx: AsyncSender<ServerMsg<D>>,
    /// The channel to Receive shard local messages on
    shard_local_rx: AsyncReceiver<ServerMsg<D>>,
    /// What the loop drained from its channel and has not yet handled, a queue a level
    /// ([F174](../../../docs/src/features/latency-levels-in-the-shard.md)), each beside its arrival: the attempt a
    /// client's bundle, page or object operation was minted as it was drained, or the bound a client's cancel took
    /// then (Resolved #511)
    inbox: inbox::LeveledInbox<(u64, ServerMsg<D>)>,
    /// A map of storage systems and their loader channel
    loader_channels: HashMap<
        Loaders,
        (
            AsyncSender<LoaderMsg<D::TableNames>>,
            AsyncReceiver<LoaderMsg<D::TableNames>>,
        ),
    >,
    /// The responses whose queries have been flushed to disk, each with the coordinator's
    /// attempt at its bundle
    flushed: Vec<(
        Uuid,
        Uuid,
        u64,
        Span,
        StageStamps,
        <D::ClientType as QuerySupport>::ResponseKinds,
    )>,
    /// Whether a write has landed since the last time we swept our tables
    ///
    /// A durable watermark only ever advances behind a completed IO, and every
    /// completed IO sends a [`ServerMsg::DataFlushed`], so no pending response can
    /// become releasable until one of those messages has arrived.
    data_flushed: bool,
    /// The longest this shard leaves a staged intent log write unwritten while its queue is busy
    ///
    /// Read once from `storage.flush_interval` so the loop compares two durations and parses
    /// nothing ([Resolved #36](../../../docs/src/appendix/resolved/staged-tail-deadline.md)).
    flush_interval: Duration,
    /// How long this shard handles messages past its executor's last poll of its rings before it yields
    ///
    /// Read once from `storage.loop_poll_budget`; none yields at its queue's preempt timer alone
    /// ([Resolved #547](../../../docs/src/appendix/resolved/log-io-held-by-a-burst.md)).
    loop_poll_budget: Option<Duration>,
    /// When this shard last wrote out every table's staged writes
    last_flush: std::time::Instant,
    /// Critical's task queue, above every other: a Critical connection's relays, and a Critical request's partition
    /// reads and read barriers ([F174](../../../docs/src/features/latency-levels-in-the-shard.md))
    critical_priority: TaskQueueHandle,
    /// The latency sensitive task queue
    high_priority: TaskQueueHandle,
    /// The medium priority task queue, where a payment of what a purge budget left owed on this shard's thread
    /// runs too ([O219](../../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget))
    medium_priority: TaskQueueHandle,
    /// The scan queue, below the other two: a scan's reads, in steps that yield
    /// ([F117](../../../docs/src/features/scan-class.md))
    scan_priority: TaskQueueHandle,
    /// The loop's second inbox: steps a background read takes on the loop, run only when no
    /// message waits, or one at most every bound when messages always do (F117)
    idle: idle::IdleSteps<D::TableNames>,
    /// What every shard of the node shares for a scan's pages: the scan budget (F118)
    scans: Arc<crate::server::scans::ScanResources>,
    /// The tasks we have spawned
    tasks: Vec<Task<Result<(), ServerError>>>,
    /// The total size of all data on this shard
    memory_usage: Arc<RefCell<usize>>,
    /// How much data this shard holds before it evicts: its share of the node's budget
    /// ([Resolved #149](../../../docs/src/appendix/resolved/node-memory-budget.md))
    memory_budget: usize,
    /// The node's memory budget, which the process's resident memory is judged against
    node_memory: Option<usize>,
    /// When this shard last read the process's resident memory
    memory_checked: Option<std::time::Instant>,
    /// What every shard of the node holds in rows, which this shard publishes its own to and
    /// judges the node's floor by ([item 338](../../../docs/src/appendix/resolved/resident-floor-reserve.md))
    node_rows: Arc<crate::server::memory::NodeRows>,
    /// The rows this shard evicted since it started, by what began each pass
    /// ([F104](../../../docs/src/features/memory-in-a-capture.md))
    evictions: crate::shared::protocol::stats::EvictionFigures,
    /// What a purge budget left owed on this shard's thread, paid a piece a poll by a task of its own once a
    /// check finds the node past its memory
    /// ([O219](../../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget))
    owed: Rc<crate::server::memory::OwedPayment>,
    /// This shard's freeing of the trees its evictions handed over, a piece a poll on a task of its own
    /// ([O229](../../../docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop))
    freeing: Rc<crate::server::memory::Freeing>,
    /// Whether the last check that found the node past its memory put its eviction off for a payment, so
    /// the next one never does
    owed_deferred: bool,
    /// The most recently used tables/partitions on this shard
    lru: Arc<RefCell<crate::server::memory::EvictionList<(D::TableNames, u64)>>>,
    /// The address our client listener bound, once it has
    ///
    /// The config says which port to ask for; this says which one the kernel gave, which
    /// differs when the config asked for zero.
    bound: Option<SocketAddr>,
    /// What this shard needs to talk to peers, on a cluster node
    ///
    /// `None` on a standalone node, which builds no links and binds no peer listener. Present,
    /// it carries the placement, the identity and the bounds every link shares.
    peer_setup: Option<PeerSetup>,
    /// The outbound peer links this shard owns, once it has forwarded anything
    ///
    /// `None` on a standalone node. Built lazily on a cluster node so a shard that never
    /// forwards a query dials nothing ([F38](../../../docs/src/features/inter-node-transport.md)).
    peers: Option<Peers<D>>,
    /// The map this shard holds, which its ring, its links and its listener all read
    ///
    /// Installed whole from what the control plane pushes; a standalone node holds the default
    /// and never installs another ([F39](../../../docs/src/features/membership.md)). A standalone
    /// node's carries the pools and bindings its own file defines, and nothing else (F80).
    map: MapCell,
    /// This shard's object lane: the virtual client every object task's queries answer to
    /// ([F80](../../../docs/src/features/object-wire.md))
    meta_client: objects::MetaClient,
    /// The lane's receiving end, until `start` hands it to the lane's demultiplexer
    meta_client_rx: Option<AsyncReceiver<Reply>>,
    /// The node's object store, once it has started, which every stripe chunk is asked through
    /// ([F86](../../../docs/src/features/replicated-pools.md))
    object_store: Arc<std::sync::OnceLock<crate::server::objects::ObjectStore>>,
    /// Whether this node holds tablets under the placement
    ///
    /// The placement, a configuration or a move names it, so it hosts groups; a standalone
    /// node always holds its own.
    placed: bool,
    /// Whether this node has a ring to coordinate queries with
    ///
    /// True on every node once the placement is initialized, placed or not: a member the
    /// placement does not name forwards every query to the tablets' holders. Only a node
    /// whose map has no placement yet answers every data query with `NotInitialized`
    /// ([Resolved #169](../../../docs/src/appendix/resolved/unplaced-member-forwards.md)).
    routes: bool,
    /// What this node says about itself in a hello, shared with the links and the listener
    ///
    /// A cell rather than a value because a joiner's cluster is learned after its shards start,
    /// from the map, and every later hello has to carry it.
    local: Option<Rc<RefCell<Local>>>,
    /// Bytes this shard has received on bulk lanes, for the transport view
    bulk_received: Rc<Cell<u64>>,
    /// Where this shard's replication lanes were read, for the transport view and the report
    /// ([F84](../../../docs/src/features/replication-lane-handoff.md))
    replication_lanes: Rc<peer::handoff::LaneCounters>,
    /// What this shard's peer listener shares with every lane, kept so a replication lane
    /// another executor hands this one is served the way the listener serves its own; none on a
    /// standalone node
    peer_listener: Option<ListenerContext<D>>,
    /// Queries this shard turned away at the admission bound, for the transport view
    /// ([Resolved #15](../../../docs/src/appendix/resolved/shard-mesh-admission.md))
    shed: u64,
    /// The control thread's request channel, for the admin requests clients send this shard
    ///
    /// None on a standalone node, which answers every admin request by saying so.
    control: Option<kanal::Sender<ControlRequest>>,
    /// The clients this shard accepted that asked for the topology and every change to it
    ///
    /// Only the accepting shard holds a connection here, so a map install pushes one frame per
    /// subscribed connection and never one per shard
    /// ([F39](../../../docs/src/features/membership.md)).
    subscribed: HashSet<Uuid>,
    /// The ring this shard routes queries with: a tablet it holds a replica of is served here
    ///
    /// The same as `ring` on a standalone node and under a placement of one copy; under a
    /// replicated placement it points every tablet this node holds at the local shard holding
    /// it, which reads its own copy and proposes writes through the group's leader, and every
    /// other tablet at its primary ([F40](../../../docs/src/features/replication.md)).
    replica_ring: Ring,
    /// `replica_ring` with every tablet whose copy on this node is installing a snapshot sent
    /// to another holder, which is the ring a query is routed with
    /// ([#184](../../../docs/src/appendix/resolved/installing-copy-reads-elsewhere.md))
    route_ring: Ring,
    /// The node's install generation `route_ring` was built under
    routed_generation: u64,
    /// The newest map a test's hold kept from this shard, installed once the hold is let go
    /// (item 336)
    held_map: Option<Arc<TabletMap>>,
    /// The tablet groups this shard hosts, their WAL and their network, on a cluster node
    ///
    /// `None` on a standalone node, which replicates nothing
    /// ([F40](../../../docs/src/features/replication.md)).
    replication: Option<groups::Replication<D>>,
    /// Which executor hosts each slot and each tablet on this node
    ///
    /// A frame that names a slot is dispatched to the executor hosting it, and a standalone
    /// node's ring is built from the tablets ([F47](../../../docs/src/features/local-rehome.md)).
    hosting: Arc<Hosting>,
    /// The pages of walks this shard is reading ([F87](../../../docs/src/features/tablet-walk.md))
    walks: walk::Walks,
}

impl<D: ShoalDatabase> Shard<D>
where
    [<<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds as Archive>::Archived]:
        DeserializeUnsized<
            [<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds],
            Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
{
    /// Create a new shard
    ///
    /// # Arguments
    ///
    /// * `conf` - The config to build this shard with
    /// * `comms` - The channels to the other shards on this node
    /// * `shard_id` - This shards id, minted by the pool so a failure here can still name it
    /// * `shard_count` - The number of shards on this node
    /// * `hosting` - Which executor hosts each slot and tablet ([F47](../../../docs/src/features/local-rehome.md))
    /// * `peer_setup` - What this shard needs to dial and judge peers, on a cluster node
    /// * `control` - The control thread's request channel, on a cluster node
    /// * `objects` - The pools and bindings a standalone node's file defines, with its consumer
    ///   ids; a cluster node serves the committed ones its map carries instead
    /// * `pool_map` - A standalone node's pool map
    /// * `store` - The node's object store, set once it starts after the shards answer (F86)
    /// * `scans` - What every shard of the node shares for a scan's pages: its budget (F118)
    /// * `node_rows` - What every shard of the node holds in rows (item 338)
    #[allow(clippy::too_many_arguments)]
    #[instrument(name = "Shard::new", skip_all, err(Debug))]
    pub async fn new(
        conf: &Conf,
        comms: Comms<D>,
        shard_id: usize,
        shard_count: usize,
        hosting: Arc<Hosting>,
        peer_setup: Option<PeerSetup>,
        control: Option<kanal::Sender<ControlRequest>>,
        objects: Arc<ObjectPolicy>,
        pool_map: Arc<crate::shared::poolmap::PoolMap>,
        store: Arc<std::sync::OnceLock<crate::server::objects::ObjectStore>>,
        scans: Arc<crate::server::scans::ScanResources>,
        node_rows: Arc<crate::server::memory::NodeRows>,
    ) -> Result<Self, ServerError> {
        // get a handle to our current executor
        let executor = glommio::executor();
        // build our shard info
        let info = ShardInfo::new(shard_id);
        // create names for our high and low priority task queues
        let high_name = format!("HighPriority:{}", info.name);
        let medium_name = format!("MediumPriority:{}", info.name);
        // create a high priority queue for this task queue
        let high_priority = executor.create_task_queue(
            Shares::Static(1000),
            Latency::Matters(Duration::from_micros(500)),
            &high_name,
        );
        // create a medium priority queue for this task queue
        let medium_priority = executor.create_task_queue(
            Shares::Static(500),
            Latency::Matters(Duration::from_millis(100)),
            &medium_name,
        );
        // a merge queue beside medium, at its shares so a merge's part of a busy core is what it was, its goal the
        // write queue's own, what makes a merge's steps' yields real: medium's 100 ms arms no preemption a write's
        // disk completion is seen by, so a merge that never suspends held every write behind it for milliseconds a
        // poll (O192)
        let merge_priority = executor.create_task_queue(
            Shares::Static(500),
            Latency::Matters(crate::server::faults::merge_goal().unwrap_or(crate::server::steps::MERGE_GOAL)),
            &format!("MergePriority:{}", info.name),
        );
        // and a scan queue below both, for a scan's reads in steps that yield: a twenty-sixth of a
        // busy core, all of an idle one, its goal what makes a yield in it real (F117)
        let scan_priority = executor.create_task_queue(
            Shares::Static(100),
            Latency::Matters(Duration::from_micros(100)),
            &format!("ScanPriority:{}", info.name),
        );
        // and Critical's queue above them all, for a Critical connection's relays and a Critical request's reads:
        // twice the high queue's shares and a tenth of its goal, X43's figures
        // ([F174](../../../docs/src/features/latency-levels-in-the-shard.md))
        let critical_priority = executor.create_task_queue(
            Shares::Static(2000),
            Latency::Matters(Duration::from_micros(50)),
            &format!("CriticalPriority:{}", info.name),
        );
        // named on this thread before any table is built, so each table's loader spawns a read into its level's
        // queue: Critical's here, Bulk's the scan queue, Standard's the loader's own (F174); Critical's and Bulk's
        // queues at their level's I/O priority (F176)
        crate::server::level_queues::install(crate::server::level_queues::LevelQueues {
            critical: critical_priority,
            bulk: scan_priority,
        })
        .map_err(|error| ServerError::GlommioGeneric(format!("a level's task queue took no I/O priority: {error}")))?;
        // build an archive map across all tables
        let table_map = FullArchiveMap::default();
        // start with an empty loader channel map
        let mut loader_channels = HashMap::with_capacity(1);
        // start with an initial memory usage of 0
        let memory_usage = Arc::new(RefCell::new(0));
        // build our list of evictable partitions, which keeps what they hold summed (item 338)
        let lru = Arc::new(RefCell::new(crate::server::memory::EvictionList::unbounded()));
        // get the channels for this shards channel on this node
        let (shard_local_tx, shard_local_rx) = comms.get_shards_channels(shard_id)?;
        // and the count every shard reads of what this shard's loop drained from it and holds (F174)
        let held = comms.held(shard_id)?;
        // a cluster node's map, made before its tables, so every table's merges are gated by the map
        // the node holds from its start, and one at the start is gated as every later one is: a
        // standalone node's write fields records always, a cluster node's once the fields wire is
        // activated, which a build before it cannot read (F155)
        let cluster_map = peer_setup.as_ref().map(|setup| MapCell::new(setup.initial_map.clone()));
        let fields_gate = match &cluster_map {
            Some(map) => crate::server::tables::storage::fs::map::FieldsGate::Cluster(map.clone()),
            None => crate::server::tables::storage::fs::map::FieldsGate::Standalone,
        };
        table_map.gate_fields_every(&fields_gate);
        // build our shards tables
        let tables = D::new(
            &info.name,
            &table_map,
            &mut loader_channels,
            conf,
            medium_priority,
            merge_priority,
            &memory_usage,
            &lru,
            &shard_local_tx,
        )
        .await?;
        // every table's archives read under the pace of the device they are on, this shard's
        // foreground reads counted there, unless the node answers no scans (F119)
        if let Some(paces) = &scans.paces {
            table_map.pace_every(paces, shard_id);
        }
        // build our tablet map: a standalone node's is its own shards, a cluster node's places
        // those shards among the members the map names, so a remote key routes to a remote
        // contact ([F38](../../../docs/src/features/inter-node-transport.md)); a member the
        // placement does not name coordinates with every tablet remote, and a node whose map has
        // no placement yet holds a ring of its own shards it routes nothing against
        let (ring, replica_ring, placed, routes, map, local) = match &peer_setup {
            Some(setup) => {
                // the cell the tables' gate holds, so the map pushed to it is the one they read
                let map = cluster_map
                    .clone()
                    .unwrap_or_else(|| MapCell::new(setup.initial_map.clone()));
                let mut local = setup.local.clone();
                local.cluster = local.cluster.or(setup.initial_map.cluster);
                // whether the placement names this node, which decides the groups it hosts
                let placed = setup.initial_map.places(setup.local.node);
                match setup.initial_map.ring_for(setup.local.node, &hosting)? {
                    Some(ring) => {
                        let replica_ring = setup
                            .initial_map
                            .read_ring_for(setup.local.node, &hosting)?
                            .unwrap_or_else(|| ring.clone());
                        (
                            ring,
                            replica_ring,
                            placed,
                            true,
                            map,
                            Some(Rc::new(RefCell::new(local))),
                        )
                    }
                    None => {
                        let ring = Ring::new(shard_count)?;
                        (
                            ring.clone(),
                            ring,
                            false,
                            false,
                            map,
                            Some(Rc::new(RefCell::new(local))),
                        )
                    }
                }
            }
            None => {
                // a standalone node owns its tablets as the hosting deals them, which is the
                // ring of old until a rehome moved some ([F47](../../../docs/src/features/local-rehome.md))
                let ring = Ring::from_hosting(&hosting)?;
                // its map carries its own file's pools and bindings, which it serves objects by
                // ([F80](../../../docs/src/features/object-wire.md))
                let map = MapCell::new(Arc::new(TabletMap {
                    objects: (*objects).clone(),
                    pool_map: (*pool_map).clone(),
                    ..TabletMap::default()
                }));
                (ring.clone(), ring, true, true, map, None)
            }
        };
        // the object lane, which `start` tells every shard of (F80)
        let (meta_client, meta_client_rx) = objects::MetaClient::new(shard_id);
        // what every principal may do to each table: the committed grants and admins on a
        // cluster node, its own file's grants on a standalone one, which has no admins
        // ([F77](../../../docs/src/features/authorization.md))
        let positions = Positions::of::<D::ClientType>();
        let authorizer = match &peer_setup {
            Some(setup) => Authorizer::compile(
                &setup.initial_map.grants,
                &setup.initial_map.admins,
                positions,
            ),
            None => Authorizer::compile(&conf.auth.grants, &[], positions),
        };
        // and the tables this build appends that the map it starts with has not committed, so a
        // query of one is refused by name before its first pushed map too (item 325)
        let uncommitted = peer_setup.as_ref().map_or_else(Vec::new, |setup| {
            setup
                .initial_map
                .uncommitted(<D::ClientType as QuerySupport>::table_names())
        });
        // build our shard
        let shard = Shard {
            info,
            shard_id,
            conf: conf.clone(),
            hosting,
            walks: walk::Walks::new(&conf.scans, shard_id, crate::server::step_clock::pinned_cpu()),
            ring,
            comms,
            tables,
            table_map,
            client_map: HashMap::with_capacity(500),
            principals: HashMap::new(),
            scan_stalls: Rc::new(Cell::new(0)),
            refused_clients: HashSet::new(),
            refused_forwards: (None, 0),
            #[cfg(feature = "loop-profile")]
            loop_profile: crate::server::loop_profile::LoopProfile::default(),
            authorizer: Rc::new(RefCell::new(authorizer)),
            grants_compiled: Rc::new(Cell::new(0)),
            uncommitted,
            gathering: gather::Gathers::default(),
            partitions: partitions::PartitionsAsked::default(),
            next_attempt: 1,
            read_stats: crate::server::replication::ReadStats::default(),
            hops: crate::shared::protocol::stats::HopCounters::default(),
            meter: Rc::new(QueryMeter::default()),
            held: None,
            shard_local_tx,
            shard_local_rx,
            inbox: inbox::LeveledInbox::new(held),
            loader_channels,
            flushed: Vec::with_capacity(1000),
            data_flushed: false,
            flush_interval: conf.storage.flush_interval.duration(),
            loop_poll_budget: conf.storage.loop_poll_budget_duration(),
            last_flush: std::time::Instant::now(),
            critical_priority,
            high_priority,
            medium_priority,
            scan_priority,
            idle: idle::IdleSteps::default(),
            scans,
            tasks: Vec::with_capacity(100),
            memory_usage,
            memory_budget: conf.resources.shard_budget(shard_count),
            node_memory: conf.resources.node_memory,
            memory_checked: None,
            node_rows,
            evictions: crate::shared::protocol::stats::EvictionFigures::default(),
            owed: Rc::new(crate::server::memory::OwedPayment::default()),
            freeing: Rc::new(crate::server::memory::Freeing::default()),
            owed_deferred: false,
            lru,
            bound: None,
            peer_setup,
            peers: None,
            map,
            meta_client,
            meta_client_rx: Some(meta_client_rx),
            object_store: store,
            placed,
            routes,
            local,
            bulk_received: Rc::new(Cell::new(0)),
            replication_lanes: Rc::new(peer::handoff::LaneCounters::default()),
            peer_listener: None,
            shed: 0,
            control,
            subscribed: HashSet::new(),
            // nothing is installing yet, so the ring routed with is the replica ring
            route_ring: replica_ring.clone(),
            routed_generation: 0,
            held_map: None,
            replica_ring,
            replication: None,
        };
        Ok(shard)
    }

    /// Build the ring queries are routed with again, if an install on this node began or ended
    ///
    /// The replica ring, with every tablet whose copy here is installing a snapshot sent to
    /// another holder that is up ([#184](../../../docs/src/appendix/resolved/installing-copy-reads-elsewhere.md)).
    /// A load of one atomic when nothing changed, which is every bundle but the few after an
    /// install's start or end.
    ///
    /// # Arguments
    ///
    /// * `force` - Build it whatever the generation, because the replica ring changed
    fn refresh_routes(&mut self, force: bool) {
        let Some(setup) = &self.peer_setup else {
            return;
        };
        // nothing began or ended since the last build
        let generation = setup.installing.generation();
        if !force && generation == self.routed_generation {
            return;
        }
        self.routed_generation = generation;
        // the replica ring, with the installing tablets steered off this node
        let mut ring = self.replica_ring.clone();
        let tablets = setup.installing.tablets();
        if !tablets.is_empty() {
            self.map
                .get()
                .steer_installing(&mut ring, setup.local.node, &tablets);
        }
        self.route_ring = ring;
    }

    /// Install a newer map, rebuilding the ring this shard routes with
    ///
    /// One assignment between two messages, so nothing ever routes against half a map; a map at
    /// or below the installed version is ignored.
    ///
    /// # Arguments
    ///
    /// * `map` - The map the control plane pushed
    async fn install_map(&mut self, map: Arc<TabletMap>) -> Result<(), ServerError> {
        let Some(setup) = &self.peer_setup else {
            return Ok(());
        };
        // a test's node behind the record it drives from: the newest map is kept while a hold is
        // on and this shard's carries a restore (item 336)
        if crate::server::faults::maps_held_past_restore() && !self.map.get().restores.is_empty() {
            self.held_map = Some(map);
            return Ok(());
        }
        if !self.map.install(map.clone()) {
            return Ok(());
        }
        // a joiner learns its cluster from the first map that names one, and every node the
        // schema the cluster committed, which its lanes refuse a peer below (F93)
        if let Some(local) = &self.local {
            let mut local = local.borrow_mut();
            if local.cluster.is_none() {
                local.cluster = map.cluster;
            }
            local.committed = map.schema;
        }
        // the ring this node routes with under the placement: its own tablets on its executors
        // if the placement names it, every tablet remote if not, and none before there is one
        // ([Resolved #169](../../../docs/src/appendix/resolved/unplaced-member-forwards.md))
        match map.ring_for(setup.local.node, &self.hosting)? {
            Some(ring) => {
                self.replica_ring = map
                    .read_ring_for(setup.local.node, &self.hosting)?
                    .unwrap_or_else(|| ring.clone());
                self.ring = ring;
                self.routes = true;
            }
            None => self.routes = false,
        }
        // whether it hosts groups follows whether the placement names it
        self.placed = map.places(setup.local.node);
        // and every client is held to the grants this map carries from the next bundle it sends
        // ([F77](../../../docs/src/features/authorization.md))
        *self.authorizer.borrow_mut() = Authorizer::compile(
            &map.grants,
            &map.admins,
            Positions::of::<D::ClientType>(),
        );
        // and every connection read in Critical's queue judges its principal against them at its next frame, so one
        // whose principal holds `critical` nowhere now is ended there
        // ([item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md))
        self.grants_compiled.set(self.grants_compiled.get().wrapping_add(1));
        // and refused a query of a table this build appends that the cluster has not committed,
        // which no group serves (F93); nothing is uncommitted before a placement records tables
        self.uncommitted = map.uncommitted(<D::ClientType as QuerySupport>::table_names());
        // and the tablets installing here steered off the new ring as off the old
        // ([#184](../../../docs/src/appendix/resolved/installing-copy-reads-elsewhere.md))
        self.refresh_routes(true);
        event!(
            Level::INFO,
            msg = "installed a tablet map",
            version = map.version,
            placed = self.placed,
            routes = self.routes,
            members = map.members.len(),
        );
        // the groups this shard hosts follow the placement
        // ([F40](../../../docs/src/features/replication.md))
        self.rebuild_groups().await?;
        // a repair the map carries is driven by whoever leads its groups
        // ([F44](../../../docs/src/features/repair.md)), and so is a move
        // ([F45](../../../docs/src/features/replica-migration.md)), a backup and a restore
        // ([F49](../../../docs/src/features/backup-and-recovery.md))
        self.drive_repairs();
        self.drive_moves();
        self.drive_backups();
        self.drive_restores();
        // every subscribed client hears of it; the relay folds a run of them to the newest
        self.push_topology(&map);
        Ok(())
    }

    /// Push a map's frame to every client subscribed on this shard
    ///
    /// # Arguments
    ///
    /// * `map` - The map to describe
    fn push_topology(&mut self, map: &TabletMap) {
        if self.subscribed.is_empty() {
            return;
        }
        // one encoding, cloned per client
        let json = match serde_json::to_vec(&map.frame()) {
            Ok(json) => json,
            Err(error) => {
                event!(
                    Level::ERROR,
                    msg = "a topology frame did not encode",
                    ?error
                );
                return;
            }
        };
        let kind = ReplyKind::Topology {
            version: map.version,
        };
        // a client whose channel is gone is one the acceptor is about to report gone
        self.subscribed
            .retain(|client| match self.client_map.get(client) {
                Some(tx) => tx.try_send(control_reply(Uuid::nil(), kind, &json)).is_ok(),
                None => false,
            });
    }

    /// Subscribe a client to the topology, answering with the current map at once
    ///
    /// # Arguments
    ///
    /// * `client` - The client
    fn subscribe(&mut self, client: Uuid) {
        // a client already retired is not subscribed, or nothing would ever take it back out
        if !self.client_map.contains_key(&client) {
            return;
        }
        self.subscribed.insert(client);
        let map = self.map.get();
        let json = match serde_json::to_vec(&map.frame()) {
            Ok(json) => json,
            Err(error) => {
                event!(
                    Level::ERROR,
                    msg = "a topology frame did not encode",
                    ?error
                );
                return;
            }
        };
        if let Some(tx) = self.client_map.get(&client) {
            let _ = tx.try_send(control_reply(
                Uuid::nil(),
                ReplyKind::Topology {
                    version: map.version,
                },
                &json,
            ));
        }
    }

    /// Answer an admin request a client sent this shard
    ///
    /// A read and an authorized mutation go to the control thread; a mutation from a principal
    /// the map's admins do not name is refused here, and a standalone node refuses everything by
    /// saying what it is ([F39](../../../docs/src/features/membership.md)).
    ///
    /// # Arguments
    ///
    /// * `client` - The client
    /// * `id` - The id the request was sent under
    /// * `principal` - Who the connection authenticated as, if it did
    /// * `request` - What is asked
    fn handle_admin(
        &mut self,
        client: Uuid,
        id: Uuid,
        principal: Option<String>,
        request: AdminRequest,
    ) {
        let Some(tx) = self.client_map.get(&client).cloned() else {
            return;
        };
        let map = self.map.get();
        let node = self
            .local
            .as_ref()
            .map_or(NodeId(Uuid::nil()), |local| local.borrow().node);
        // a refusal decided here, before the control thread hears of it
        let refuse = |error: AdminError| AdminResponse {
            node,
            topology_version: map.version,
            outcome: Err(error),
        };
        // a walk is answered by the shard hosting the tablet, from this node's copy, on a
        // standalone node too ([F87](../../../docs/src/features/tablet-walk.md))
        if matches!(
            request.kind,
            crate::shared::protocol::admin::AdminKind::Walk { .. }
        ) {
            self.admin_walk(tx, id, principal, &request);
            return;
        }
        // and a stripe's resolution by the shard the connection reached, as an object operation
        // is, since it is a commit to the stripe's row (F93)
        if matches!(
            request.kind,
            crate::shared::protocol::admin::AdminKind::ResolveStripe { .. }
        ) {
            self.admin_resolve(tx, id, principal, &request);
            return;
        }
        // and what is running by the shards themselves, a standalone node's too (F192)
        if matches!(
            request.kind,
            crate::shared::protocol::admin::AdminKind::Running
                | crate::shared::protocol::admin::AdminKind::Stop { .. }
        ) {
            self.admin_running(tx, id, principal, &request);
            return;
        }
        // and a table's largest and busiest partitions, by the shards that hold them (F193)
        if let crate::shared::protocol::admin::AdminKind::Partitions(ask) = request.kind {
            self.admin_partitions(tx, client, id, ask);
            return;
        }
        // and a standalone node's figures by its shards, since it has no control thread to hold them (F182)
        if let (None, crate::shared::protocol::admin::AdminKind::Stats { table }) = (&self.control, &request.kind) {
            self.admin_stats(tx, id, table.clone());
            return;
        }
        let Some(control) = self.control.clone() else {
            let answer = refuse(AdminError::new(
                ErrorCode::Unavailable,
                "this node is not a cluster member, so there is no cluster to administer",
            ));
            self.answer_admin(&tx, id, &answer);
            return;
        };
        // a mutation needs a principal the committed policy names
        if request.kind.is_mutation() {
            let allowed = principal
                .as_ref()
                .is_some_and(|principal| map.admins.contains(principal));
            if !allowed {
                // a refused mutation is audited as an applied one is, naming who asked (F93)
                event!(
                    Level::WARN,
                    msg = "admin operation refused",
                    principal = principal.as_deref().unwrap_or("unauthenticated"),
                    op = %request.op,
                    kind = request.kind.name(),
                    expected_version = request.expected_version,
                );
                // the reply names who asked, never the admins (item 422)
                let answer = refuse(not_an_admin(principal.as_deref(), "change the cluster"));
                self.answer_admin(&tx, id, &answer);
                return;
            }
        }
        // the control thread answers on a channel of its own; a task waits for it so this
        // shard keeps serving meanwhile
        let (reply, rx) = kanal::bounded(1);
        let call = AdminCall {
            request,
            principal,
            trusted: false,
            reply,
        };
        // a full channel is refused busy at once, which the client asks again after, where it used
        // to be taken as asked and answered at once that the control thread missed its deadline
        // (item 489)
        if let Err(why) = offer(&control, ControlRequest::Admin(call)) {
            let answer = control_not_taken(node, map.version, why);
            self.answer_admin(&tx, id, &answer);
            return;
        }
        glommio::spawn_local(async move {
            // the answer's receive is kept, never raced bare: a timer that wins after the answer
            // was handed over would drop it (Resolved #152)
            let mut answer = KeptReceiver::new(rx.to_async());
            let answered =
                glommio::timer::timeout(ADMIN_TIMEOUT, async { Ok(answer.next().await) })
                    .await;
            let answer = match answered {
                Ok(Ok(answer)) => answer,
                _ => AdminResponse {
                    node,
                    topology_version: map.version,
                    outcome: Err(AdminError::new(
                        ErrorCode::Timeout,
                        "the control thread did not answer within the deadline",
                    )),
                },
            };
            match serde_json::to_vec(&answer) {
                Ok(json) => {
                    let _ = tx.send(control_reply(id, ReplyKind::Admin, &json)).await;
                }
                Err(error) => event!(Level::ERROR, msg = "an admin answer did not encode", ?error),
            }
        })
        .detach();
    }

    /// What a driver with no connection makes its object tasks for a bucket from, on this shard
    ///
    /// None for a bucket the schema does not declare or the map binds to no pool
    /// ([F93](../../../docs/src/features/operations-and-the-real-cluster.md)).
    ///
    /// # Arguments
    ///
    /// * `map` - The map the tasks place by
    /// * `bucket` - The bucket, by name
    pub(crate) fn objects_base(
        &self,
        map: &Arc<TabletMap>,
        bucket: &str,
    ) -> Option<objects::archive::ObjectsBase<D>> {
        let bucket_id = crate::shared::identity::BucketId::of(bucket);
        let ops = <D::ClientType as QuerySupport>::object_queries(bucket_id)?;
        let (binding, pool) = map.objects.pool_of(ops.name())?;
        Some(objects::archive::ObjectsBase {
            ops,
            bucket: bucket_id,
            client: self.meta_client.clone(),
            shard_tx: self.shard_local_tx.clone(),
            pool_name: binding.pool.clone(),
            pool: pool.clone(),
            consumer: binding.consumer,
            map: self.map.clone(),
            store: self.object_store.get().cloned(),
            store_starts: !self.conf.resources.object_cpus.is_empty(),
            timings: self.conf.storage.object_timings.clone(),
            wait: self.conf.networking.query_deadline.duration() + OBJECT_QUERY_SLACK,
        })
    }

    /// Answer an operator's word on a stripe whose row is behind its chunks
    ///
    /// Admins only, as every mutation; the bucket's binding and pool from the map this shard
    /// holds; the resolution itself an object task of its own, holding nothing of this shard, which
    /// answers on the connection's relay. Versioned by the stripe row's sequence, which the request's
    /// expected version names ([F93](../../../docs/src/features/operations-and-the-real-cluster.md)).
    ///
    /// # Arguments
    ///
    /// * `tx` - The client's relay
    /// * `id` - The id the request was sent under
    /// * `principal` - Who the connection authenticated as, if it did
    /// * `request` - The request, a `ResolveStripe`
    fn admin_resolve(
        &mut self,
        tx: AsyncSender<Reply>,
        id: Uuid,
        principal: Option<String>,
        request: &AdminRequest,
    ) {
        use crate::shared::protocol::admin::AdminKind;
        let map = self.map.get();
        let node = self
            .local
            .as_ref()
            .map_or(NodeId(Uuid::nil()), |local| local.borrow().node);
        let topology_version = map.version;
        let refuse = |error: AdminError| AdminResponse {
            node,
            topology_version,
            outcome: Err(error),
        };
        let AdminKind::ResolveStripe {
            bucket,
            path,
            stripe,
            resolution,
        } = &request.kind
        else {
            return;
        };
        // a cluster's admins alone, and nobody on a standalone node, which has no stripe a
        // recovery could leave behind its chunks
        let allowed = self.control.is_some()
            && principal
                .as_ref()
                .is_some_and(|principal| map.admins.contains(principal));
        if !allowed {
            // the reply names who asked, never the admins (item 422)
            let answer = refuse(not_an_admin(principal.as_deref(), "resolve a stripe"));
            self.answer_admin(&tx, id, &answer);
            return;
        }
        // the bucket the schema declares, bound to a pool
        let bucket_id = crate::shared::identity::BucketId::of(bucket);
        let Some(ops) = <D::ClientType as QuerySupport>::object_queries(bucket_id) else {
            let answer = refuse(AdminError::new(
                ErrorCode::InvalidRequest,
                format!("the schema declares no bucket {bucket}"),
            ));
            self.answer_admin(&tx, id, &answer);
            return;
        };
        let Some((binding, pool)) = map.objects.pool_of(ops.name()) else {
            let answer = refuse(AdminError::new(ErrorCode::InvalidRequest, unbound_bucket(&map, ops.name())));
            self.answer_admin(&tx, id, &answer);
            return;
        };
        event!(Level::INFO, msg = "admin operation", principal = principal.as_deref().unwrap_or("process"), op = %request.op, kind = request.kind.name(), expected_version = request.expected_version);
        // the task, as an object operation's would be, its answer the admin one
        let op = crate::shared::protocol::object::ObjectOp {
            id: request.op,
            bucket: bucket_id,
            kind: crate::shared::protocol::object::ObjectOpKind::Stat,
            level: None,
            latency: None,
            offset: 0,
            length: 0,
            checksum: 0,
            path: path.clone(),
            attributes: None,
        };
        let (reply_tx, _replies) = kanal::bounded_async(1);
        let task = objects::ObjectTask::<D> {
            meta: objects::Meta {
                ops,
                client: self.meta_client.clone(),
                shard_tx: self.shard_local_tx.clone(),
                span: info_span!("Admin::resolve_stripe", %bucket, %path, stripe),
                wait: self.conf.networking.query_deadline.duration() + OBJECT_QUERY_SLACK,
                latency: LatencyLevel::Standard,
            },
            op,
            data: None,
            stream: None,
            _hold: None,
            pool_name: binding.pool.clone(),
            pool: pool.clone(),
            consumer: binding.consumer,
            map: map.clone(),
            store: self.object_store.get().cloned(),
            store_starts: !self.conf.resources.object_cpus.is_empty(),
            timings: self.conf.storage.object_timings.clone(),
            reply_tx,
            attempt: 0,
        };
        let (stripe, resolution, expected) = (*stripe, *resolution, request.expected_version);
        glommio::spawn_local(async move {
            let outcome = match task.resolve(stripe, resolution, expected).await {
                Ok(resolved) if resolved.repeated => Ok(crate::shared::protocol::admin::AdminOutcome::Repeated {
                    version: resolved.sequence,
                }),
                Ok(resolved) => Ok(crate::shared::protocol::admin::AdminOutcome::Applied {
                    version: resolved.sequence,
                }),
                Err(error) => Err(error),
            };
            let answer = AdminResponse {
                node,
                topology_version,
                outcome,
            };
            match serde_json::to_vec(&answer) {
                Ok(json) => {
                    let _ = tx.send(control_reply(id, ReplyKind::Admin, &json)).await;
                }
                Err(error) => event!(Level::ERROR, msg = "a resolution's answer did not encode", ?error),
            }
        })
        .detach();
    }

    /// Write an admin answer decided on this shard to the client's relay
    ///
    /// # Arguments
    ///
    /// * `tx` - The client's relay channel
    /// * `id` - The id the request was sent under
    /// * `answer` - The answer
    fn answer_admin(&self, tx: &AsyncSender<Reply>, id: Uuid, answer: &AdminResponse) {
        match serde_json::to_vec(answer) {
            Ok(json) => {
                let _ = tx.try_send(control_reply(id, ReplyKind::Admin, &json));
            }
            Err(error) => event!(Level::ERROR, msg = "an admin answer did not encode", ?error),
        }
    }

    /// Spawn our client network listener
    fn spawn_client_listener(&mut self) -> Result<(), ServerError> {
        // build this listener's tls config before it binds, if it has one
        //
        // reading a certificate off disk once per shard at startup rather than once per
        // connection, for the same reason the credential store is derived here: it is the same
        // work every time and a connection is the wrong place to discover a missing file
        let tls = match &self.conf.networking.tls {
            Some(options) => {
                // refuse to start rather than fall back to plaintext if the kernel cannot do this
                //
                // a server that asked for encryption and silently served in clear is the failure
                // this whole feature exists to prevent, so it is checked before anything binds
                if !crate::shared::tls::ktls::is_available() {
                    return Err(
                        crate::shared::tls::TlsError::UlpUnavailable(std::io::Error::new(
                            std::io::ErrorKind::Unsupported,
                            "the 'tls' kernel module is not loaded",
                        ))
                        .into(),
                    );
                }
                Some(crate::shared::tls::server_config(options)?)
            }
            None => None,
        };
        // bind our tcp socket, reusably, so a restart on the same port binds at once
        let addr: SocketAddr = self.conf.networking.to_addr().parse().map_err(|error| {
            ServerError::GlommioGeneric(format!("the client address does not parse: {error}"))
        })?;
        let tcp_sock = peer::bind_reusable(addr)?;
        // remember what the kernel actually gave us, which is the only answer when the config
        // asked for port zero
        self.bound = Some(tcp_sock.local_addr()?);
        // clone our kanal transmitter
        let node_local_tx = self.shard_local_tx.clone();
        // spawn or client listener
        let handle = glommio::spawn_local_into(
            client_acceptor(
                tcp_sock,
                self.comms.clone(),
                node_local_tx,
                self.conf.networking.max_frame_bytes,
                // derive every credential this config named once per shard, at startup, rather
                // than once per connection - a PBKDF2 derivation is the whole point of the cost
                Rc::new(self.conf.auth.store()?),
                tls,
                self.conf.networking.max_queued_replies,
                self.conf.networking.rto_min.duration(),
                // and the congestion control a connection takes once it carries an object (F112)
                self.conf.networking.object_congestion.as_deref().map(Rc::from),
                self.meter.clone(),
                // one assembly budget for every connection this shard accepts (F73)
                StreamSettings {
                    frame: self.conf.networking.stream_frame(),
                    bound: self.conf.networking.request_body_bound(),
                    budget: AssemblyBudget::new(self.conf.networking.assembling_budget()),
                    objects: ObjectGate {
                        map: self.map.clone(),
                        store: self.object_store.clone(),
                        store_starts: !self.conf.resources.object_cpus.is_empty(),
                        window_frames: self.conf.storage.object_timings.put_window_frames,
                        feed_stall: self.conf.networking.query_deadline.duration(),
                    },
                    // a cluster answers no scan until its scans' wire version is activated (F151)
                    standalone: self.local.is_none(),
                    // and a scan's answers leave by their link at its share, paced, a cluster's too,
                    // so a resident scan never fills the link its node's leases share (F147, F151)
                    links: self.scans.links.clone(),
                    // and a connection whose client takes none of a scan's answer for long is ended
                    stall_after: self.conf.scans.stall_after.duration(),
                    stalls: self.scan_stalls.clone(),
                    // and a connection opened for Critical bundles judged by this shard's grants, and run in
                    // Critical's queue while they hold it there (F174, item 538)
                    critical: CriticalGate {
                        authorizer: self.authorizer.clone(),
                        compiled: self.grants_compiled.clone(),
                        queue: self.critical_priority,
                    },
                },
            ),
            self.high_priority,
        )?;
        // add this task to our task list
        self.tasks.push(handle);
        Ok(())
    }

    /// Initialize this shard
    ///
    /// # Arguments
    ///
    /// * `mesh_rx` - The glommio channel to receive node local messages on
    ///
    /// # Errors
    ///
    /// This will only fail if the coordinator has not joined the local mesh.
    #[allow(clippy::future_not_send)]
    #[instrument(name = "Shard::init", skip_all, err(Debug))]
    async fn init(&mut self, should_shutdown: Arc<AtomicBool>) -> Result<(), ServerError> {
        // the large trees this shard evicts are freed on a task of its own, a piece a poll (O229)
        crate::server::memory::enable_freeing();
        // spawn our client listeners
        self.spawn_client_listener()?;
        // stand up the peer listener and links, on a cluster node, and the tablet groups
        // behind them ([F40](../../../docs/src/features/replication.md))
        if let Some(network) = self.spawn_peer_listener()? {
            self.open_replication(network).await?;
        }
        // and the timer that expires what waits too long, on every node
        self.spawn_sweeper()?;
        // start our loaders
        self.tables
            .init_storage_loaders(
                &self.table_map,
                &mut self.loader_channels,
                &self.shard_local_tx,
            )
            .await?;
        // spawn our shutdown watcher
        let handle = glommio::spawn_local_into(
            shutdown_watcher(should_shutdown, self.shard_local_tx.clone()),
            self.medium_priority,
        )?;
        // add this task to our task list
        self.tasks.push(handle);
        // report what our recovery discarded now that every table has been replayed
        self.report_recovery();
        Ok(())
    }

    /// Report what replaying this shards intent logs discarded
    ///
    /// Tables are built in `Shard::new`, so by the time a shard finishes initializing
    /// this is everything its recovery lost. There is no equivalent report across a
    /// whole pool yet: `ShoalPool::ready` now knows the moment every shard has finished
    /// starting, which is what such a report would need, and it is still filed in
    /// `docs/src/appendix/todos.md`.
    fn report_recovery(&self) {
        // gather what every table on this shard had to discard
        let recovery = self.tables.recovery_stats();
        // an operator has to be told about loss, so say it at a level they will see
        if recovery.is_clean() {
            event!(
                Level::INFO,
                msg = "Recovery complete",
                shard = self.info.name,
                updates_after_delete = recovery.updates_after_delete,
            );
        } else {
            event!(
                Level::WARN,
                msg = "Recovery discarded data",
                shard = self.info.name,
                orphaned_updates = recovery.orphaned_updates,
                unreplayable_entries = recovery.unreplayable_entries,
                truncated_logs = recovery.truncated_logs,
                updates_after_delete = recovery.updates_after_delete,
            );
        }
    }

    /// What a client's principal may do to each table, when it is held to anything at all
    ///
    /// None for a connection with no principal and for an admin, which holds every table; either
    /// way no query of its bundle needs checking ([F77](../../../docs/src/features/authorization.md)).
    /// A connection with no principal is a client of a server that requires no authentication and
    /// so names no users ([Resolved #421](../../../docs/src/appendix/resolved/users-require-authentication.md)),
    /// or this node's own object lane or a peer's, which the coordinator that forwarded held to it.
    ///
    /// # Arguments
    ///
    /// * `client` - The connection the bundle arrived on
    fn restricted_access(&self, client: Uuid) -> Option<Access> {
        // nobody on this shard authenticated, which is every server requiring nothing
        if self.principals.is_empty() {
            return None;
        }
        // a connection that did not authenticate, or one whose principal holds everything
        let principal = self.principals.get(&client)?;
        let access = self.authorizer.borrow().access(principal);
        (!access.is_everything()).then_some(access)
    }

    /// Whether a client's message that names a level above its kind's default may wait at it in this shard's inbox
    ///
    /// Critical is judged as the message is drained, against the grants as they stand then, by the table or bucket it
    /// names ([item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md)):
    ///
    /// - a connection with no principal is held to nothing, on a node that asks no authentication or a connection that
    ///   did not authenticate, and an admin holds everything;
    /// - a bundle is admitted unread when its principal holds `critical` on every table the schema declares, and waits
    ///   as Standard unread when it holds it on none; on some, the bundle is read to find each query's table, up to
    ///   [`CRITICAL_JUDGED_BUNDLE_BYTES`], and one past it or unreadable waits as Standard;
    /// - a scan's page by the table it reads, or a listing's bucket;
    /// - an object operation by its bucket.
    ///
    /// One not admitted waits as Standard, and is refused by name when it is handled if what it names does not hold
    /// `critical` then.
    ///
    /// Standard is judged so only for a scan's page whose kind defaults to Bulk, a whole scan's, a listing's or an
    /// aggregate's, by the table it reads or the bucket it lists holding `standard` or `critical`; one not admitted
    /// waits as Bulk, to be refused by name when it is handled
    /// ([Resolved #537](../../../docs/src/appendix/resolved/standard-scans-granted.md)). Any other level, and Standard
    /// on any other message, is admitted.
    ///
    /// # Arguments
    ///
    /// * `msg` - The message
    /// * `level` - The level it names, above its kind's default
    fn admits_level(&self, msg: &ServerMsg<D>, level: LatencyLevel) -> bool
    where
        for<'b> <<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds as Archive>::Archived:
            CheckBytes<Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>>,
    {
        // the connection it came on: only a client's bundle, page or object operation names a level
        let client = match msg {
            ServerMsg::Client { peer, .. } => peer,
            ServerMsg::ScanFrame { client, .. } | ServerMsg::Object { client, .. } => client,
            _ => return false,
        };
        match level {
            // Critical, judged by what its principal holds on what it names
            LatencyLevel::Critical => self.judged_access(client, |access| match msg {
                // a bundle, by every table it names
                ServerMsg::Client { data, .. } => critical_bundle::<D>(access, data),
                // a scan's page, by the table it reads or the bucket it lists
                ServerMsg::ScanFrame { page, .. } => scan::page_holds::<D>(access, page, Privileges::CRITICAL),
                // an object operation, by its bucket
                ServerMsg::Object { op, .. } => object_holds_critical::<D>(access, op),
                _ => false,
            }),
            // Standard, which only a scan's page whose kind defaults to Bulk asks a grant for
            LatencyLevel::Standard => match msg {
                ServerMsg::ScanFrame { page, .. } => {
                    // `standard` or `critical` on the table it reads or the bucket it lists
                    let needed = Privileges::needed_for(page.request_kind(), Some(LatencyLevel::Standard));
                    needed.is_empty() || self.judged_access(client, |access| scan::page_holds::<D>(access, page, needed))
                }
                _ => true,
            },
            // Bulk is no kind's above its default
            LatencyLevel::Bulk => true,
        }
    }

    /// Judge what a connection's principal holds now by a test of it, or admit a connection held to nothing
    ///
    /// The shard's compiled grants are borrowed for the test alone and let go of before anything awaits.
    ///
    /// # Arguments
    ///
    /// * `client` - The connection
    /// * `judge` - What its principal's grants must pass, asked of neither a connection with no principal nor an admin
    fn judged_access(&self, client: &Uuid, judge: impl FnOnce(&Access) -> bool) -> bool {
        // nobody on this shard authenticated, which is every server requiring nothing
        if self.principals.is_empty() {
            return true;
        }
        // a connection that did not authenticate is held to nothing
        let Some(principal) = self.principals.get(client) else {
            return true;
        };
        // what its grants hold now, an admin's everything
        let authorizer = self.authorizer.borrow();
        let access = authorizer.held_by(principal);
        access.is_everything() || judge(access)
    }

    /// Refuse every query of a bundle that names a table a bucket generated
    ///
    /// A bucket's `ObjectMeta` and `StripeMeta` are tables like any other to the dispatch layer,
    /// and no client's query may reach one: each such query is answered `GeneratedTable` under its
    /// own index, naming the table and its bucket, and marked so nothing after this routes or
    /// answers it again. Run for every connection - an admin's and an unauthenticated one's too,
    /// which `authorize` skips - and called only for a schema that declares a bucket
    /// ([F79](../../../docs/src/features/bucket-schema.md)).
    ///
    /// # Arguments
    ///
    /// * `client` - The connection the bundle arrived on
    /// * `request` - The root span the relay opened for the bundle
    /// * `queries` - The bundle
    /// * `attempt` - This shard's attempt at the bundle, which its answers carry
    /// * `stamps` - When the bundle reached each stage so far
    /// * `refused` - Which of the bundle's queries are answered here, by offset
    #[cfg_attr(feature = "open-generated-tables", allow(dead_code))]
    async fn refuse_generated(
        &mut self,
        client: Uuid,
        request: &Span,
        queries: &ArchivedQueries<D::ClientType>,
        attempt: u64,
        stamps: StageStamps,
        refused: &mut [bool],
    ) -> Result<(), ServerError> {
        // every query naming a bucket's table, with the bucket that generated it
        let mut generated = Vec::new();
        for (offset, kind) in queries.queries.iter().enumerate() {
            let table = <D::ClientType as QuerySupport>::archived_query_table(kind);
            if let Some(bucket) = table.bucket() {
                refused[offset] = true;
                generated.push((offset, table, bucket));
            }
        }
        // a bundle of declared tables alone is routed as it always was
        if generated.is_empty() {
            return Ok(());
        }
        // say what was refused, once a bundle
        event!(
            Level::INFO,
            msg = "refused queries of a bucket's generated tables",
            %client,
            refused = generated.len(),
            queries = queries.queries.len(),
        );
        // answer each refused query by name, under its own index
        let bundle_id = queries.id;
        let base_index = queries.base_index.to_native() as usize;
        let end_index = base_index + queries.queries.len() - 1;
        for (offset, table, bucket) in generated {
            let index = offset + base_index;
            let error = crate::shared::responses::ResponseError::new(
                ErrorCode::GeneratedTable,
                format!(
                    "{table} is a table bucket {bucket} generated, which no query reaches; it \
                     is reached through the bucket alone"
                ),
            );
            let response = <D::ClientType as QuerySupport>::failed(
                table,
                bundle_id,
                index,
                index == end_index,
                error,
            );
            let span = info_span!(parent: request, "Coordinator::route", id = %bundle_id, index);
            self.reply(client, bundle_id, attempt, span, stamps, response)
                .await?;
        }
        Ok(())
    }

    /// Refuse every query of a bundle that names a table the cluster has not committed
    ///
    /// Each such query is answered `UncommittedTable` under its own index, naming the table, and
    /// marked so nothing after this routes or answers it again
    /// ([F93](../../../docs/src/features/operations-and-the-real-cluster.md)).
    ///
    /// # Arguments
    ///
    /// * `client` - The connection the bundle arrived on
    /// * `request` - The root span the relay opened for the bundle
    /// * `queries` - The bundle
    /// * `attempt` - This shard's attempt at the bundle, which its answers carry
    /// * `stamps` - When the bundle reached each stage so far
    /// * `refused` - Which of the bundle's queries are answered here, by offset
    async fn refuse_uncommitted(
        &mut self,
        client: Uuid,
        request: &Span,
        queries: &ArchivedQueries<D::ClientType>,
        attempt: u64,
        stamps: StageStamps,
        refused: &mut [bool],
    ) -> Result<(), ServerError> {
        // every query naming a table no group serves yet, not refused already
        let mut uncommitted = Vec::new();
        for (offset, kind) in queries.queries.iter().enumerate() {
            if refused[offset] {
                continue;
            }
            let table = <D::ClientType as QuerySupport>::archived_query_table(kind);
            if self.uncommitted.get(table.position()).copied().unwrap_or(false) {
                refused[offset] = true;
                uncommitted.push((offset, table));
            }
        }
        if uncommitted.is_empty() {
            return Ok(());
        }
        event!(
            Level::INFO,
            msg = "refused queries of tables the cluster has not committed",
            %client,
            refused = uncommitted.len(),
            queries = queries.queries.len(),
        );
        // answer each refused query by name, under its own index
        let bundle_id = queries.id;
        let base_index = queries.base_index.to_native() as usize;
        let end_index = base_index + queries.queries.len() - 1;
        for (offset, table) in uncommitted {
            let index = offset + base_index;
            let error = crate::shared::responses::ResponseError::new(
                ErrorCode::UncommittedTable,
                format!(
                    "{table} is a table this node's build appends to the cluster's schema, which \
                     the cluster has not committed: no group serves it until an `ExtendSchema` \
                     commits it"
                ),
            );
            let response = <D::ClientType as QuerySupport>::failed(
                table,
                bundle_id,
                index,
                index == end_index,
                error,
            );
            let span = info_span!(parent: request, "Coordinator::route", id = %bundle_id, index);
            self.reply(client, bundle_id, attempt, span, stamps, response)
                .await?;
        }
        Ok(())
    }

    /// Refuse every query of a bundle its client's principal holds no grant for
    ///
    /// Each refused query is answered `Unauthorized` under its own index, naming the principal,
    /// the table and what it holds there, and marked so routing skips it; the rest of the bundle
    /// is routed as usual. Not instrumented as a whole, for the reason [`Self::send_to_shard`] is
    /// not: each answer hangs off a span of its own query, and the work is
    /// `Coordinator::handle_client`'s.
    ///
    /// # Arguments
    ///
    /// * `client` - The connection the bundle arrived on
    /// * `request` - The root span the relay opened for the bundle
    /// * `queries` - The bundle
    /// * `attempt` - This shard's attempt at the bundle, which its answers carry
    /// * `stamps` - When the bundle reached each stage so far
    /// * `access` - What the client's principal may do to each table
    /// * `latency` - The latency level the bundle named, if it named one: Critical needs `critical` on every table
    ///   it names ([F173](../../../docs/src/features/latency-levels-on-the-wire.md))
    /// * `refused` - Which of the bundle's queries are answered here, by offset
    #[allow(clippy::too_many_arguments)]
    async fn authorize(
        &mut self,
        client: Uuid,
        request: &Span,
        queries: &ArchivedQueries<D::ClientType>,
        attempt: u64,
        stamps: StageStamps,
        access: &Access,
        latency: Option<LatencyLevel>,
        refused: &mut [bool],
    ) -> Result<(), ServerError> {
        // every query whose table this principal holds too little on, with what it needed
        let mut denied = Vec::new();
        // say who is refused, once a bundle, if anyone is
        let principal = || self.principals.get(&client).cloned().unwrap_or_default();
        for (offset, kind) in queries.queries.iter().enumerate() {
            // a query already answered, by the front door's refusal of a bucket's table, is never
            // answered a second time
            if refused[offset] {
                continue;
            }
            let table = <D::ClientType as QuerySupport>::archived_query_table(kind);
            let needed = Privileges::for_query(
                <<D::ClientType as QuerySupport>::QueryKinds as ArchivedShardRouting>::archived_is_write(kind),
            );
            let held = access.on(table.position());
            if !held.contains(needed) {
                refused[offset] = true;
                denied.push((offset, table, format!("{} may not {needed} {table}: it holds {held} on it", principal())));
            } else if !held.admits(RequestKind::Queries, latency) {
                // allowed the work but not the level it asked for, which is refused rather than lowered: only Critical
                // is above a bundle's default
                refused[offset] = true;
                let level = LatencyLevel::or_default(latency, RequestKind::Queries).name();
                denied.push((offset, table, format!("{} may not {needed} {table} at {level}: it holds {held} on it", principal())));
            }
        }
        // a bundle within its grants is routed whole
        if denied.is_empty() {
            return Ok(());
        }
        // say who was refused what, once a bundle, where an operator auditing access reads
        let principal = principal();
        event!(
            Level::INFO,
            msg = "refused queries their principal holds no grant for",
            %client,
            principal,
            refused = denied.len(),
            queries = queries.queries.len(),
        );
        // answer each refused query by name, under its own index
        let bundle_id = queries.id;
        let base_index = queries.base_index.to_native() as usize;
        let end_index = base_index + queries.queries.len() - 1;
        for (offset, table, why) in denied {
            let index = offset + base_index;
            let error = crate::shared::responses::ResponseError::new(ErrorCode::Unauthorized, why);
            let response = <D::ClientType as QuerySupport>::failed(
                table,
                bundle_id,
                index,
                index == end_index,
                error,
            );
            let span = info_span!(parent: request, "Coordinator::route", id = %bundle_id, index);
            self.reply(client, bundle_id, attempt, span, stamps, response)
                .await?;
        }
        Ok(())
    }

    /// Forward our queries to the correct shards
    ///
    /// Nothing here deserializes a query. Every field this reads - the partition keys, the
    /// limit, the bundles id and base index - is a scalar sitting inline in the archive, so a
    /// bundle of megabyte rows is routed for the cost of its keys
    /// ([F26](../../../docs/src/features/archive-routed-requests.md)). The shard that answers a
    /// query is the shard that pays for turning it back into one.
    ///
    /// # Arguments
    ///
    /// * `client` - The client that sent this bundle
    /// * `request` - The root span the relay opened for the bundle being routed
    /// * `body` - The buffer the bundle arrived in, shared with every shard it routes to
    /// * `queries` - The bundle, read out of that buffer
    /// * `stamps` - When this bundle reached each stage so far
    /// * `base` - When the bundle's last byte came off the socket, which its deadline counts from
    /// * `options` - What the bundle said about its reads, if anything
    /// * `front` - Whether a client sent the bundle or the object layer built it
    /// * `latency` - The latency level the bundle named, if it named one, which a forward carries on (F173)
    /// * `attempt` - This attempt at the bundle, minted as a client's was drained or as an internal one was built,
    ///   which a cancel of it is bounded by (Resolved #511)
    ///
    /// This is deliberately **not** instrumented as a whole. The span it used to open was one
    /// per bundle and was what every query in that bundle took as its parent, so a batch of a
    /// hundred queries produced one flat list of a hundred siblings. The span opened per query
    /// below replaces it - the routing work itself is attributed to `Coordinator::handle_client`,
    /// which is the caller and covers exactly the same instants.
    async fn send_to_shard(
        &mut self,
        client: Uuid,
        request: &Span,
        body: &Bytes,
        queries: &ArchivedQueries<D::ClientType>,
        stamps: StageStamps,
        base: Stamp,
        options: Option<&ReadOptions>,
        front: Front,
        latency: Option<LatencyLevel>,
        attempt: u64,
    ) -> Result<(), ServerError> {
        // an empty bundle has no last query, and nothing to send either way
        let Some(last_offset) = queries.queries.len().checked_sub(1) else {
            return Ok(());
        };
        // the budget every query in the bundle shares: the server's, or a shorter one the
        // bundle named, measured from when its last byte came off the socket
        // ([F41](../../../docs/src/features/read-consistency.md))
        let deadline = self.bundle_deadline(base, options);
        // remember how many queries this bundle held
        //
        // a queries position in its batch is uninterpretable without this beside it, since
        // position four means something very different in a batch of five than in one of five
        // hundred
        let batch_len = queries.queries.len();
        // read the bundles own scalars out of the archive
        //
        // a uuid archives to itself - rkyv's `Archived` for it is `Uuid`, since it is sixteen
        // bytes with no endianness to have - while a usize is stored little endian and has to
        // be read back into whatever this host uses
        let bundle_id = queries.id;
        let base_index = queries.base_index.to_native() as usize;
        // get the absolute index for the last query in this bundle
        //
        // every index below is absolute, so this has to carry the base index too or a
        // streamed bundle would compare an absolute index against a relative one
        let end_index = base_index + last_offset;
        // a node whose map has no placement has nowhere to send a query, so nothing here can be
        // answered; every query is refused by name rather than routed to a shard that would find
        // nothing ([F39](../../../docs/src/features/membership.md)). A member the placement does
        // not name routes every query remotely instead
        // ([Resolved #169](../../../docs/src/appendix/resolved/unplaced-member-forwards.md))
        if !self.routes {
            for (offset, kind) in queries.queries.iter().enumerate() {
                let index = offset + base_index;
                let table = <D::ClientType as QuerySupport>::archived_query_table(kind);
                let error = crate::shared::responses::ResponseError::new(
                    ErrorCode::NotInitialized,
                    "this node has no placement to route by: the cluster has not been initialized",
                );
                let response = <D::ClientType as QuerySupport>::failed(
                    table,
                    bundle_id,
                    index,
                    index == end_index,
                    error,
                );
                let span =
                    info_span!(parent: request, "Coordinator::route", id = %bundle_id, index);
                self.reply(client, bundle_id, attempt, span, stamps, response)
                    .await?;
            }
            return Ok(());
        }
        // the queries of this bundle answered by name here rather than routed: those naming a
        // bucket's table, those its client may not run, then the writes the cluster cannot admit
        let mut refused = vec![false; batch_len];
        // a bucket's generated tables are reached through the bucket alone, so a query naming
        // one is answered `GeneratedTable` whoever sent it - before the grants, which an admin
        // and an unauthenticated connection skip. A schema with no bucket compiles this away
        // ([F79](../../../docs/src/features/bucket-schema.md)); a spike that has to write the
        // generated rows itself builds with `open-generated-tables`, which no product build does
        //
        // a bundle the object layer built on this shard is the one way past it: no client can
        // name one, and it is how a bucket's tables are written (F80)
        #[cfg(not(feature = "open-generated-tables"))]
        if <D::ClientType as QuerySupport>::HAS_BUCKETS && front == Front::Client {
            self.refuse_generated(client, request, queries, attempt, stamps, &mut refused)
                .await?;
        }
        // a table this build appends to the committed schema is served by no group until the
        // cluster extends its schema, so a query of one is answered `UncommittedTable` by name
        // rather than routed to nobody; a build whose schema is the committed one skips this
        // on one length load (F93)
        if !self.uncommitted.is_empty() && front == Front::Client {
            self.refuse_uncommitted(client, request, queries, attempt, stamps, &mut refused)
                .await?;
        }
        // a principal is held to its grants, before anything is routed: a query on a table it
        // holds no grant for is answered `Unauthorized`, so it reads and changes nothing
        // ([F77](../../../docs/src/features/authorization.md)). A connection with no principal,
        // on a server requiring none, costs this one length load, and an admin one lookup more
        if let Some(access) = self.restricted_access(client) {
            self.authorize(client, request, queries, attempt, stamps, &access, latency, &mut refused)
                .await?;
        }
        // a write under the cluster's write consistency needs enough members up, judged once
        // per bundle on the map this shard holds; a standalone node has nobody to be short of
        // ([F39](../../../docs/src/features/membership.md))
        let admission = if self.peer_setup.is_some() {
            let map = self.map.get();
            map.write_admission().map_err(|shortfall| (shortfall, map))
        } else {
            Ok(())
        };
        // a write the cluster cannot admit is refused by name before anything is routed, and
        // skipped below; a read in the same bundle is served as usual
        if let Err((shortfall, map)) = &admission {
            for (offset, kind) in queries.queries.iter().enumerate() {
                // a query refused above was already answered
                if refused[offset] {
                    continue;
                }
                if !<<D::ClientType as QuerySupport>::QueryKinds as ArchivedShardRouting>::archived_is_write(kind) {
                    continue;
                }
                refused[offset] = true;
                let index = offset + base_index;
                let table = <D::ClientType as QuerySupport>::archived_query_table(kind);
                let error = crate::shared::responses::ResponseError::new(
                    ErrorCode::QuorumUnavailable,
                    format!(
                        "writes need {} up nodes for {} at rf {}; have {}",
                        shortfall.need,
                        map.write_consistency.as_str(),
                        map.desired_rf,
                        shortfall.have
                    ),
                );
                let response = <D::ClientType as QuerySupport>::failed(
                    table,
                    bundle_id,
                    index,
                    index == end_index,
                    error,
                );
                let span =
                    info_span!(parent: request, "Coordinator::route", id = %bundle_id, index);
                self.reply(client, bundle_id, attempt, span, stamps, response)
                    .await?;
            }
        }
        // route around any copy on this node that began installing a snapshot since the last
        // bundle ([#184](../../../docs/src/appendix/resolved/installing-copy-reads-elsewhere.md))
        self.refresh_routes(false);
        // initialize a vec to store the per shard shares we find
        let mut found = Vec::with_capacity(3);
        // the reads refused by name while routing, answered once the ring borrow is over
        let mut refused_reads = Vec::new();
        // the remote shares of this bundle, gathered per node into one forward each
        let mut remote: HashMap<
            NodeId,
            Vec<(crate::shared::protocol::peer::ForwardEntry, Pending<D>)>,
        > = HashMap::new();
        // crawl over our queries
        for (offset, kind) in queries.queries.iter().enumerate() {
            // get this queries absolute index in its stream
            //
            // this is per query and not per shard, so that every shard answering one
            // query answers it under the same index
            let index = offset + base_index;
            // check if this is the last query or not
            let end = index == end_index;
            // a write refused above was already answered
            if refused[offset] {
                continue;
            }
            // open the span this query and everything it causes hangs off
            //
            // per query rather than per bundle, so a batch is one trace with one subtree per
            // query in it. it is the parent every hop from here rejoins through - the shard
            // that executes the query, the loader that reads its partition, the flush that
            // makes its write durable, and the write of its response - so it lives until the
            // last of those has finished with the metadata carrying it
            let query_span = info_span!(
                parent: request,
                "Coordinator::route",
                id = %bundle_id,
                index,
            );
            // give this query its own copy of the bundles stamps to carry from here on
            let mut stamps = stamps;
            // note where in its batch this query sat, since a query near the tail of a
            // bundle waits on every query ahead of it and that is not a server side cost
            stamps.set_batch(offset, batch_len);
            // remember the index this query answers under, which is half of a records key
            stamps.set_index(index);
            // find the shards that answer this query, and the keys each of them owns: the
            // local replica when this node holds one, which proposes a write through the
            // group's leader itself, else the tablet's primary
            // ([F40](../../../docs/src/features/replication.md))
            <<D::ClientType as QuerySupport>::QueryKinds as ArchivedShardRouting>::route_archived(
                kind,
                &self.route_ring,
                &mut found,
            );
            // record that this query is leaving us for the shards that own its partitions
            stamps.mark_routed();
            // the table this query names, so a peer that never answers can be answered with a
            // failure in the right variant, and so can a gather that expires
            let table = <D::ClientType as QuerySupport>::archived_query_table(kind);
            // the partitions this query names, in its own order: a gather merges in it, and a
            // forward keeps its share of them so it can be sent to another holder
            let partitions = <<D::ClientType as QuerySupport>::QueryKinds as ArchivedShardRouting>::archived_partition_keys(kind);
            // a query that names no partition has no shard to answer it: refused by name, since a
            // query with no share was never answered at all, and no query reads a table by
            // naming no key ([Resolved #381](../../../docs/src/appendix/resolved/empty-get-refused.md))
            if found.is_empty() {
                let error = crate::shared::responses::ResponseError::new(
                    ErrorCode::InvalidRequest,
                    "this query names no partition key, so it reads nothing: a table is read whole only by a scan".to_owned(),
                );
                refused_reads.push((table, index, end, query_span, stamps, error));
                continue;
            }
            // a total is refused by name until the cluster has activated the wire version every member reads
            // one at: a build before it ends the connection of a forward it cannot read
            // ([F195](../../../docs/src/features/partition-totals.md))
            let action = <<D::ClientType as QuerySupport>::QueryKinds as ArchivedShardRouting>::archived_action(kind);
            let activated = self.map.get().activated_wire;
            if action == ResponseActionNames::Total && self.local.is_some() && activated < TOTALS_WIRE_VERSION {
                let error = crate::shared::responses::ResponseError::new(
                    ErrorCode::WireVersion,
                    format!(
                        "a partition's totals need wire version {TOTALS_WIRE_VERSION} activated, and this cluster has \
                         activated {activated}"
                    ),
                );
                refused_reads.push((table, index, end, query_span, stamps, error));
                // nothing of it is sent
                found.clear();
                continue;
            }
            // a query answered by one shard alone is replied to directly, so only a
            // query we actually split needs its shares collected back here
            let gather = if found.len() > 1 {
                // remember what we are owed before we send anything, so a share that
                // comes straight back to us still finds somewhere to land: one slot per
                // shard, filled by the share that names it
                let gather = gather::Gather {
                    client,
                    span: query_span.clone(),
                    stamps,
                    table,
                    end,
                    attempt,
                    deadline,
                    began: base,
                    limit: <<D::ClientType as QuerySupport>::QueryKinds as ArchivedShardRouting>::archived_limit(kind),
                    // remember the order this query named its partitions in, since the
                    // narrowed queries only carry each shards own share of them
                    partition_order: partitions.clone(),
                    slots: found
                        .iter()
                        .map(|(shard_info, _)| gather::Slot {
                            contact: shard_info.contact.clone(),
                            state: gather::SlotState::Outstanding,
                        })
                        .collect(),
                    merged: None,
                };
                self.gathering.insert((bundle_id, index), gather);
                // tell every shard we split this to answer back to us
                Some(self.info.contact.clone())
            } else {
                None
            };
            // how every share of this query is served: at what level, past which tokens, and
            // under which attempt and deadline; the slot is set per share below. A token
            // from another cluster refuses the read by name before anything is sent
            let plan = match self.read_plan(table, kind, deadline, attempt, options) {
                Ok(plan) => plan,
                Err(error) => {
                    // nothing was sent, so the gather that was just recorded is withdrawn
                    self.gathering.forget_query((bundle_id, index));
                    found.clear();
                    refused_reads.push((table, index, end, query_span, stamps, error));
                    continue;
                }
            };
            // a shard that has fallen behind is not sent more: a share bound for another local
            // shard whose queue already holds the bound is shed here, the whole query with it,
            // and the client told by name rather than left to wait on a queue nothing drains.
            // A share for this shard is never shed: this loop is the one draining that queue,
            // and what waits on it has waited already
            // ([Resolved #15](../../../docs/src/appendix/resolved/shard-mesh-admission.md))
            let bound = self.conf.networking.max_queued_queries;
            let over = found
                .iter()
                .find_map(|(shard_info, _)| match &shard_info.contact {
                    ShardContact::Local(shard)
                        if *shard != self.shard_id && self.comms.queued(*shard) >= bound =>
                    {
                        Some(*shard)
                    }
                    _ => None,
                });
            if let Some(shard) = over {
                // nothing was sent, so the gather that was just recorded is withdrawn
                self.gathering.forget_query((bundle_id, index));
                found.clear();
                self.shed += 1;
                let error = crate::shared::responses::ResponseError::new(
                    ErrorCode::Shedding,
                    format!(
                        "shard {shard} has {bound} messages waiting and this query was not queued behind them"
                    ),
                );
                refused_reads.push((table, index, end, query_span, stamps, error));
                continue;
            }
            // note whether the share each shard carries is a share of a query we split
            //
            // a split query produces one of these per shard plus the one client visible
            // record the gather emits, so a report that counted them all would multiply
            // count it. The copy we kept in the gather above is deliberately not flagged.
            let mut share_stamps = stamps;
            share_stamps.set_share_of_gathered(gather.is_some());
            // the trace this query is part of, put on every remote entry so the remote work
            // hangs off this span rather than off the bundle's root
            let trace = trace::context_of(&query_span);
            // send each share to its shard: a local one over the mesh, a remote one into a
            // forward accumulated per node ([F38](../../../docs/src/features/inter-node-transport.md))
            for (slot, (shard_info, keys)) in found.drain(..).enumerate() {
                // the slot this share fills, which is its position among the pieces
                // truncation cannot happen: a query is split to at most one slot per shard
                #[allow(clippy::cast_possible_truncation)]
                let slot = slot as u16;
                match &shard_info.contact {
                    ShardContact::Local(_) => {
                        // where this share ran, relative to the shard that accepted the bundle
                        let mut share_stamps = share_stamps;
                        share_stamps.set_hop(if shard_info.contact == self.info.contact {
                            stage_profile::StageHop::Same
                        } else {
                            stage_profile::StageHop::LocalShard
                        });
                        let mut meta = QueryMetadata::new(
                            client,
                            bundle_id,
                            index,
                            end,
                            gather.clone(),
                            query_span.clone(),
                            share_stamps,
                        );
                        meta.read = ReadPlan {
                            slot,
                            ..plan.clone()
                        };
                        // at the level its bundle named, which `authorize` admitted, or a bundle's default (F174)
                        meta.latency = LatencyLevel::or_default(latency, RequestKind::Queries);
                        let msg = ServerMsg::Query {
                            meta,
                            body: body.clone(),
                            offset,
                            keys,
                        };
                        self.comms.send(&shard_info.contact, msg).await?;
                    }
                    ShardContact::Remote { node, shard } => {
                        // this share crosses a node; the op it turns out to be comes back with
                        // the answer, since nothing here decodes the query
                        let mut share_stamps = share_stamps;
                        share_stamps.set_hop(stage_profile::StageHop::RemoteNode);
                        // the partitions this share covers: the keys the ring put on that
                        // shard, or the query's own for a write, which the router keys by nothing
                        let share_partitions = keys.clone().unwrap_or_else(|| partitions.clone());
                        // one entry per remote share, gathered per node below
                        // truncation cannot happen: a bundle holds far fewer than a u32 of queries
                        #[allow(clippy::cast_possible_truncation)]
                        let entry = crate::shared::protocol::peer::ForwardEntry {
                            offset: offset as u32,
                            index: index as u64,
                            end,
                            shard: *shard,
                            origin_shard: self.shard_id as u16,
                            gather: gather.is_some(),
                            trace,
                            // the plan travels resolved: the serving node validates the
                            // level and never re-resolves it
                            read: Some(crate::shared::protocol::peer::EntryRead {
                                level: plan.level,
                                slot,
                                tokens: plan.tokens.to_vec(),
                            }),
                            keys: keys.unwrap_or_default(),
                        };
                        let shares = remote.entry(*node).or_insert_with(Vec::new);
                        let pending = Pending {
                            client,
                            span: query_span.clone(),
                            stamps: share_stamps,
                            table,
                            end,
                            share: gather.is_some(),
                            sent_at: Stamp::now(),
                            deadline,
                            attempt,
                            slot,
                            entry: entry.clone(),
                            body: body.clone(),
                            partitions: share_partitions,
                            base_index: base_index as u64,
                            bundle_deadline: deadline,
                            rerouted: false,
                            latency,
                        };
                        shares.push((entry, pending));
                    }
                }
            }
        }
        // answer every read refused while routing, in its own table variant
        for (table, index, end, query_span, stamps, error) in refused_reads {
            let response =
                <D::ClientType as QuerySupport>::failed(table, bundle_id, index, end, error);
            self.reply(client, bundle_id, attempt, query_span, stamps, response)
                .await?;
        }
        // flush one forward per node, and answer at once anything the queue could not take
        self.flush_forwards(body, bundle_id, base_index, attempt, deadline, latency, remote)
            .await?;
        Ok(())
    }

    /// Send the remote shares of a bundle as one forward per node, answering what is shed
    ///
    /// The queue to a peer is bounded in bytes; a forward that would pass the bound is a
    /// definite refusal, since nothing was accepted, and every entry of it is answered
    /// [`ErrorCode::Shedding`] on the spot. A forward that is queued is recorded as pending,
    /// and its fate becomes the deadline sweep's or the link's to report
    /// ([F38](../../../docs/src/features/inter-node-transport.md)).
    ///
    /// # Arguments
    ///
    /// * `body` - The bundle's bytes, shared into the forward without a copy
    /// * `bundle_id` - The bundle these queries arrived in
    /// * `base_index` - The bundle's base index
    /// * `attempt` - This attempt at the bundle
    /// * `deadline` - When the bundle stops waiting
    /// * `latency` - The latency level the bundle named, if it named one, which every forward of it carries (F173)
    /// * `remote` - The remote shares, grouped by node
    #[allow(clippy::future_not_send)]
    async fn flush_forwards(
        &mut self,
        body: &Bytes,
        bundle_id: Uuid,
        base_index: usize,
        attempt: u64,
        deadline: Stamp,
        latency: Option<LatencyLevel>,
        remote: HashMap<NodeId, Vec<(crate::shared::protocol::peer::ForwardEntry, Pending<D>)>>,
    ) -> Result<(), ServerError> {
        for (node, shares) in remote {
            let Some(peers) = self.peers.as_mut() else {
                // a node routed to a remote contact without peers is a bug in setup, not a
                // query; answer every share so no client waits forever
                for (entry, pending) in shares {
                    self.fail_forward(
                        node,
                        bundle_id,
                        entry.index,
                        pending,
                        ErrorCode::Internal,
                        "this node has no peers",
                    )
                    .await?;
                }
                continue;
            };
            // a peer up on a build before item 453 reads none of this build's bundles, so each share is
            // refused by name rather than sent to be misread; a link that is down queues it for its next hello,
            // which an older build reads as its own query, its names left unread
            if peers.lacks(node, Lane::Data, crate::shared::protocol::peer::CAP_NAMED_BUNDLES_V1) {
                for (entry, pending) in shares {
                    self.fail_forward(node, bundle_id, entry.index, pending, ErrorCode::InvalidRequest, UNNAMED_FORWARD)
                        .await?;
                }
                continue;
            }
            // the budget the origin will still wait, from now: the bundle's, which the
            // serving node counts down from rather than re-minting
            let now = Stamp::now();
            let remaining = Duration::from_nanos(deadline.since(now));
            // and what this shard waits for the peer: the forward timeout from now, or the
            // bundle's deadline if that comes first
            let forward_timeout = peers.transport().forward_timeout.duration();
            let forward_deadline =
                now.plus_nanos(forward_timeout.as_nanos().min(u128::from(u64::MAX)) as u64);
            let pending_deadline = if deadline.since(forward_deadline) > 0 {
                forward_deadline
            } else {
                deadline
            };
            // split the shares into the entries the frame carries and the pendings we record
            let mut entries = Vec::with_capacity(shares.len());
            let mut pendings = Vec::with_capacity(shares.len());
            let mut keys = Vec::with_capacity(shares.len());
            for (entry, mut pending) in shares {
                keys.push((bundle_id, entry.index));
                entries.push(entry);
                pending.deadline = pending_deadline;
                pendings.push(pending);
            }
            // build the forward: preamble, entries, then the bundle bytes shared not copied
            let entry_bytes = crate::shared::protocol::peer::encode_entries(&entries)?;
            // truncation cannot happen: a bundle holds far fewer than a u32 of entries
            #[allow(clippy::cast_possible_truncation)]
            let preamble = crate::shared::protocol::peer::ForwardPreamble {
                bundle: *bundle_id.as_bytes(),
                attempt,
                base_index: base_index as u64,
                hops: 0,
                // the level the client named, carried as it was named so the serving node resolves it by kind
                level: latency,
                remaining_ms: remaining.as_millis().min(u128::from(u32::MAX)) as u32,
                entries: entries.len() as u16,
                entries_len: entry_bytes.len() as u32,
            }
            .encode();
            let max = self
                .peer_setup
                .as_ref()
                .map_or(u32::MAX, |setup| setup.local.max_frame_bytes);
            // the bundle's bytes, or as many no node can read when a test sends this one so
            // (Resolved #362): one load while nothing is armed
            let carried = if crate::server::faults::corrupt_this_forward() {
                Bytes::from(vec![0xFF; body.len()])
            } else {
                body.clone()
            };
            let frame = Frame::new(
                MessageType::Forward,
                vec![
                    Bytes::copy_from_slice(&preamble),
                    Bytes::from(entry_bytes),
                    carried,
                ],
                FrameKey::Forward(keys),
                max,
            )?;
            // try to queue it, answering every entry with a definite refusal if the queue is full
            //
            // through the peers bound at the top of this iteration, rather than looked up again
            // and expected to be there ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md))
            match peers.enqueue(node, Lane::Data, frame) {
                Ok(()) => {
                    // every entry queued is a hop a client routing by topology would not
                    // have needed (F74)
                    let hopped = u64::try_from(entries.len()).unwrap_or(u64::MAX);
                    // the connection the bundle arrived on, which every share of it names
                    let client = pendings.first().map(|pending| pending.client);
                    // recorded as pending, one entry at a time
                    for (entry, pending) in entries.into_iter().zip(pendings) {
                        peers.expect(bundle_id, entry.index, node, pending);
                    }
                    self.hops.forwarded = self.hops.forwarded.saturating_add(hopped);
                    // a cancel of the bundle this shard took before it, which waits at System and so may be
                    // handled first, follows the forward down the same lane, as one taken after it would
                    // (Resolved #511); one atomic load while nothing is cancelled
                    let covering = client
                        .and_then(|client| self.comms.cancels().bound(client, bundle_id))
                        .filter(|before| attempt != 0 && attempt < *before);
                    if let Some(before) = covering {
                        if send_peer_cancel(peers, node, bundle_id, before, max) {
                            self.meter.count_cancels(|cancels| {
                                cancels.forwarded = cancels.forwarded.saturating_add(1);
                            });
                        }
                    }
                }
                Err(_) => {
                    // the queue is full, so nothing was accepted: a definite refusal
                    for (entry, pending) in entries.into_iter().zip(pendings) {
                        // a write among them counted and warned of under its cause: an entry
                        // this node planned carries a read's plan, and a write's none (item 357)
                        if entry.read.is_none() {
                            crate::server::sheds::note(
                                crate::shared::protocol::stats::WriteShedCause::ForwardQueue,
                                "the queue to this node is full",
                            );
                        }
                        self.fail_forward(
                            node,
                            bundle_id,
                            entry.index,
                            pending,
                            ErrorCode::Shedding,
                            "the queue to this node is full",
                        )
                        .await?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Answer one forwarded query with a failure this node produced
    ///
    /// # Arguments
    ///
    /// * `node` - The peer the query was for
    /// * `bundle_id` - The bundle it arrived in
    /// * `index` - The index it is owed under
    /// * `pending` - What is owed
    /// * `code` - The class of failure
    /// * `msg` - What to say about it
    #[allow(clippy::future_not_send)]
    async fn fail_forward(
        &mut self,
        _node: NodeId,
        bundle_id: Uuid,
        index: u64,
        pending: Pending<D>,
        code: ErrorCode,
        msg: &str,
    ) -> Result<(), ServerError> {
        // build the failure in the query's own table variant, so the client reads it as one
        let error = crate::shared::responses::ResponseError::new(code, msg);
        let response = <D::ClientType as QuerySupport>::failed(
            pending.table,
            bundle_id,
            index as usize,
            pending.end,
            error,
        );
        // a share of a split query fails its slot, which fails the whole answer; a whole
        // answer goes to the client
        if pending.share {
            let mut meta = QueryMetadata::untimed(
                pending.client,
                bundle_id,
                index as usize,
                pending.end,
                Some(self.info.contact.clone()),
                pending.span,
            );
            meta.read.attempt = pending.attempt;
            meta.read.slot = pending.slot;
            self.handle_gathered(meta, response, true).await
        } else {
            self.reply(
                pending.client,
                bundle_id,
                pending.attempt,
                pending.span,
                pending.stamps,
                response,
            )
            .await
        }
    }

    /// Record a cancel of a bundle, pass it to the nodes holding shares of it, and stop its
    /// answers ([F75](../../../docs/src/features/client-cancel.md))
    ///
    /// A client's cancel arrives on this shard's own queue, behind every bundle its relay read
    /// before it, and takes as its bound the attempts this shard minted by the time it drained it,
    /// each arrival being minted as it is drained: so it covers exactly the arrivals it came
    /// after, whatever order the inbox's levels take them in, and a retry under the same id sent
    /// after it is minted a higher attempt and is not covered, even when it is taken first
    /// ([Resolved #511](../../../docs/src/appendix/resolved/cancel-bounded-at-arrival.md)). A
    /// peer's cancel names its own bound, the origin shard's, which is the counter every forward
    /// on its lane was minted from.
    ///
    /// # Arguments
    ///
    /// * `client` - The connection the bundle arrived on
    /// * `bundle` - The bundle
    /// * `before` - The bound a peer named, or none for a client's cancel
    /// * `arrived` - For a client's cancel, every attempt this shard minted before it drained it
    #[allow(clippy::future_not_send)]
    #[instrument(name = "Shard::handle_cancel", skip_all, fields(%client, %bundle))]
    async fn handle_cancel(&mut self, client: Uuid, bundle: Uuid, before: Option<u64>, arrived: u64) {
        // a client's cancel is bounded by every attempt this shard had minted when it drained it
        let from_peer = before.is_some();
        let before = before.unwrap_or(arrived);
        // a page of a scan the bundle names stops at its next step rather than being read to its
        // end, and is answered as any cancelled bundle is (F144)
        if !from_peer {
            self.walks.cancel_served(client, bundle);
        }
        // an entry outlives every bundle's deadline, and work a shard that checks no deadline
        // still has queued past one
        let lifetime = self
            .conf
            .networking
            .query_deadline
            .duration()
            .saturating_mul(2)
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64;
        let until = Stamp::now().plus_nanos(lifetime);
        // record it where every shard of this node reads it before running a query
        let recorded = self.comms.cancels().record(client, bundle, before, until);
        // pass it to every node this shard forwarded shares of the bundle to
        let forwarded = self.forward_cancel(client, bundle, before);
        // count what it was, and whether the board had room for it
        self.meter.count_cancels(|cancels| {
            if !from_peer {
                cancels.received = cancels.received.saturating_add(1);
            }
            if !recorded {
                cancels.unrecorded = cancels.unrecorded.saturating_add(1);
            }
            cancels.forwarded = cancels.forwarded.saturating_add(forwarded);
        });
        // a peer's lane has no relay to stop: every share it carried is still answered
        if from_peer {
            return;
        }
        // tell the connection's write relay to drop what it owes of the bundle and answer the
        // cancel; a relay that has ended has nothing left to write
        if let Some(client_tx) = self.client_map.get(&client) {
            let reply = Reply {
                id: bundle,
                index: 0,
                end: false,
                kind: ReplyKind::Cancel { before },
                span: Span::none(),
                stamps: StageStamps::new(Stamp::now()),
                archived: AlignedVec::new(),
                range: crate::server::objects::RangeParts::default(),
                attempt: before,
                slot: 0,
                token: None,
                leader: None,
                op: None,
            };
            let _ = client_tx.send(reply).await;
        }
    }

    /// Pass a cancel to every node this shard forwarded shares of a bundle to
    ///
    /// Only a node whose data lane is up and negotiated [`CAP_CANCEL_V1`] is sent one; any other
    /// runs its shares to the end, and their answers are dropped here as a cancel always dropped
    /// them. Returns how many nodes were sent one.
    ///
    /// # Arguments
    ///
    /// * `client` - The connection the bundle arrived on
    /// * `bundle` - The bundle
    /// * `before` - Every forward of the bundle at an attempt below this is cancelled
    ///
    /// [`CAP_CANCEL_V1`]: crate::shared::protocol::peer::CAP_CANCEL_V1
    fn forward_cancel(&mut self, client: Uuid, bundle: Uuid, before: u64) -> u64 {
        // a node with no peers forwarded nothing
        let max = self
            .peer_setup
            .as_ref()
            .map_or(u32::MAX, |setup| setup.local.max_frame_bytes);
        let Some(peers) = self.peers.as_mut() else {
            return 0;
        };
        // pass it to each node owed a share below the bound, once a node
        let mut sent = 0;
        for node in peers.holding(client, bundle, before) {
            if send_peer_cancel(peers, node, bundle, before, max) {
                sent += 1;
            }
        }
        sent
    }

    /// Handle a client messages
    ///
    /// # Arguments
    ///
    /// * `peer` - The client this bundle came from
    /// * `span` - The root span the relay opened when this bundle came off the socket
    /// * `data` - The bundle to route
    /// * `base` - When the last byte of this bundle came off the socket
    /// * `options` - What the bundle said about its reads, if anything
    /// * `latency` - The latency level the bundle named, if it named one (F173)
    #[allow(clippy::future_not_send)]
    #[instrument(
        name = "Coordinator::handle_client",
        parent = &span,
        skip_all,
        err(Debug)
    )]
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    async fn handle_client<'a>(
        &mut self,
        peer: Uuid,
        span: Span,
        data: RequestBody,
        base: Stamp,
        options: Option<ReadOptions>,
        latency: Option<LatencyLevel>,
        attempt: u64,
    ) -> Result<(), ServerError>
    where
        for<'b> <<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds as Archive>::Archived:
            CheckBytes<
                Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>,
            >,
    {
        // a connection whose bundle this shard refused sends nothing more that is read: it is
        // ending, and what it sent behind that bundle is dropped unread (Resolved #362)
        if self.refused_clients.contains(&peer) {
            return Ok(());
        }
        // start this bundles stamps from when its last byte came off the socket
        let mut stamps = StageStamps::new(base);
        // record that we have dequeued this bundle, which closes the ingress queue stage
        stamps.mark_bundle_dequeued();
        // hand this body over as a buffer every shard that answers part of it can hold at once
        //
        // this happens before the archive is read rather than after, so that the archive and
        // the clones handed to each shard all borrow the same buffer
        let body = data.freeze();
        // check that these bytes really are a bundle of this schemas queries
        //
        // this is the only validation the bundle gets. every shard it routes to reads its own
        // query straight out of these same bytes without walking them again, which is only
        // sound because this ran first - see `ShoalDatabase::unarchive_queries`. A bundle that
        // fails it is the client's, never the shard's: its connection is refused by name and
        // ended, and the shard and every other connection serve on (Resolved #362)
        let archived = match Queries::access(&body) {
            Ok(archived) => archived,
            Err(error) => {
                self.refuse_unreadable(peer, &error.to_string()).await;
                return Ok(());
            }
        };
        // record that this bundle is readable, which is now all this stage covers
        //
        // it used to cover deserializing every query in the bundle as well. that moved to the
        // shards that execute them, where it is stamped as `query_decoded`
        // ([F26](../../../docs/src/features/archive-routed-requests.md)). this stage is still
        // paid once per bundle and charged to every query in it, so the report still has to
        // label it as a batch level cost rather than a per query one
        stamps.mark_decoded();
        // note when this frame arrived, before any of its queries can be answered, so the
        // client's write relay can time their answers against it (F65)
        self.meter.arrived(
            peer,
            archived.id,
            archived.base_index.to_native() as usize,
            archived.queries.len(),
            base,
            // the level its answers are counted and timed at: the one it named, or a bundle's default (F180), Critical
            // only where every table it names holds `critical` for its principal, judged on the archive just read
            // ([Resolved #529](../../../docs/src/appendix/resolved/level-figures-attributed.md),
            // [item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md))
            match LatencyLevel::or_default(latency, RequestKind::Queries) {
                LatencyLevel::Critical
                    if !self.judged_access(&peer, |access| bundle_holds_critical::<D>(access, archived)) =>
                {
                    LatencyLevel::Standard
                }
                level => level,
            },
        );
        // route every query in the bundle to the shards that answer it
        self.send_to_shard(
            peer,
            &span,
            &body,
            archived,
            stamps,
            base,
            options.as_ref(),
            Front::Client,
            latency,
            attempt,
        )
        .await
    }

    /// Refuse a client's connection whose bundle did not validate, once, and end it
    ///
    /// The bundle's bytes are the client's, so nothing of them is read: no query is named, and the
    /// connection is answered with one error frame of its own and ended, which its client's pool
    /// replaces; what it sent behind the bundle is dropped unread until it is gone
    /// ([Resolved #362](../../../docs/src/appendix/resolved/unreadable-bundle-ends-its-connection.md)).
    ///
    /// # Arguments
    ///
    /// * `peer` - The client's connection
    /// * `why` - What the validation said
    async fn refuse_unreadable(&mut self, peer: Uuid, why: &str) {
        // once a connection
        if !self.refused_clients.insert(peer) {
            return;
        }
        event!(
            Level::WARN,
            msg = "a client's bundle did not validate; its connection is refused and ended",
            client = %peer,
            shard = self.shard_id,
            error = why,
        );
        // the refusal, for the connection's write relay to write and end it with
        let Some(tx) = self.client_map.get(&peer) else {
            return;
        };
        let told = format!("the bundle is not a valid archive of this schema's queries ({why}); the connection is ended");
        let mut archived = AlignedVec::new();
        archived.extend_from_slice(told.as_bytes());
        let reply = Reply {
            id: Uuid::nil(),
            index: 0,
            end: true,
            kind: ReplyKind::Fail {
                code: ErrorCode::InvalidRequest,
            },
            span: Span::none(),
            stamps: StageStamps::new(Stamp::now()),
            archived,
            range: crate::server::objects::RangeParts::default(),
            attempt: 0,
            slot: 0,
            token: None,
            leader: None,
            op: None,
        };
        // a relay already gone has ended the connection itself
        let _ = tx.send(reply).await;
    }

    /// Refuse every entry of a peer's forward this node cannot read, to its origin by name
    ///
    /// Each entry's bundle id and index ride the forward's preamble and entries, outside the
    /// archive, so each is answered as a forwarded error with `InvalidRequest`, which the origin
    /// answers its client with in the query's own variant; nothing of the body is read. Warned of
    /// once every ten seconds at most, with how many were refused since
    /// ([Resolved #362](../../../docs/src/appendix/resolved/unreadable-bundle-ends-its-connection.md)).
    ///
    /// # Arguments
    ///
    /// * `conn` - The peer connection the forward came in on
    /// * `origin` - The node that forwarded it
    /// * `preamble` - The forward's preamble
    /// * `entries` - The entries it names
    /// * `base` - When its last byte came off the socket
    /// * `why` - Why it could not be read
    #[allow(clippy::future_not_send)]
    async fn refuse_forward(
        &mut self,
        conn: Uuid,
        origin: NodeId,
        preamble: &crate::shared::protocol::peer::ForwardPreamble,
        entries: &[crate::shared::protocol::peer::ForwardEntry],
        base: Stamp,
        why: &str,
    ) -> Result<(), ServerError> {
        // said once every ten seconds at most, with how many were refused since
        let (warned, since) = &mut self.refused_forwards;
        *since += 1;
        if warned.is_none_or(|at| at.elapsed() >= Duration::from_secs(10)) {
            event!(
                Level::WARN,
                msg = "a peer's forward could not be read; every entry it names is refused to its origin",
                origin = %origin,
                bundle = %Uuid::from_bytes(preamble.bundle),
                entries = entries.len(),
                refused = *since,
                error = why,
            );
            *warned = Some(std::time::Instant::now());
            *since = 0;
        }
        let bundle = Uuid::from_bytes(preamble.bundle);
        let payload = crate::shared::protocol::peer::encode_error_payload(ErrorCode::InvalidRequest.as_u16(), why);
        for entry in entries {
            let mut aligned = rkyv::util::AlignedVec::<16>::with_capacity(payload.len());
            aligned.extend_from_slice(&payload);
            let index = usize::try_from(entry.index).unwrap_or(usize::MAX);
            let slot = entry.read.as_ref().map_or(0, |read| read.slot);
            self.reply_sealed(
                conn,
                bundle,
                index,
                entry.end,
                ReplyKind::Stale,
                Span::none(),
                StageStamps::new(base),
                aligned,
                None,
                (preamble.attempt, slot),
            )
            .await?;
        }
        Ok(())
    }

    /// Route a bundle an object task built on this shard, whose answers go to its object lane
    ///
    /// A client's bundle without the parts only a client's needs: no clock is started, since only
    /// a connection's write relay releases one, and a bundle that does not validate is logged and
    /// left unanswered rather than ending the shard's loop - its task gives up at its deadline
    /// ([F80](../../../docs/src/features/object-wire.md)).
    ///
    /// # Arguments
    ///
    /// * `client` - The object lane
    /// * `span` - The span of the object operation the bundle serves
    /// * `body` - The bundle's archive
    /// * `options` - The read level and deadline it is served under
    /// * `latency` - The latency level of the operation it serves, which every step routed for it carries
    ///   ([F179](../../../docs/src/features/latency-levels-in-the-object-store.md))
    #[allow(clippy::future_not_send)]
    async fn handle_internal(
        &mut self,
        client: Uuid,
        span: Span,
        body: Bytes,
        options: Option<ReadOptions>,
        latency: LatencyLevel,
    ) -> Result<(), ServerError>
    where
        for<'b> <<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds as Archive>::Archived:
            CheckBytes<
                Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>,
            >,
    {
        // its clock starts now: it was built here a moment ago and never sat on a socket
        let base = Stamp::now();
        let mut stamps = StageStamps::new(base);
        stamps.mark_bundle_dequeued();
        // the bundle this shard built, validated as every bundle is before it is routed
        let archived = match Queries::access(&body) {
            Ok(archived) => archived,
            Err(error) => {
                event!(Level::ERROR, msg = "an object task built a bundle that does not validate", ?error);
                return Ok(());
            }
        };
        stamps.mark_decoded();
        // its attempt, minted as it is handled: it was built here, and no client's cancel names it
        let attempt = self.next_attempt;
        self.next_attempt += 1;
        // routed as a client's is, past the front door, at its operation's level, which its grant was
        // judged for where the operation was read (F179)
        self.send_to_shard(
            client,
            &span,
            &body,
            archived,
            stamps,
            base,
            options.as_ref(),
            Front::Internal,
            Some(latency),
            attempt,
        )
        .await
    }

    /// Start an object operation a connection read: judge its bucket, then run it on a task
    ///
    /// The bucket is one the schema declares and the pool it is bound to holds an object this
    /// size; the connection's principal holds the bucket's grant; and the shard is running fewer
    /// operations than it may. Anything else is answered at once, by name or as the failure a
    /// query would get ([F80](../../../docs/src/features/object-wire.md)).
    ///
    /// # Arguments
    ///
    /// * `client` - The connection
    /// * `span` - The operation's span
    /// * `op` - The operation
    /// * `data` - A put's bytes
    /// * `hold` - The assembly budget a put's bytes hold until the operation is done
    /// * `stream` - A put past its pool's inline threshold: its bytes as they arrive (F86)
    #[allow(clippy::future_not_send)]
    async fn handle_object(
        &mut self,
        client: Uuid,
        span: Span,
        op: ObjectOp,
        data: Option<Bytes>,
        hold: Option<Reservation>,
        stream: Option<AsyncReceiver<Vec<u8>>>,
        attempt: u64,
    ) {
        // a connection that has gone has nobody to answer
        let Some(reply_tx) = self.client_map.get(&client).cloned() else {
            return;
        };
        // what is refused here is answered here, once
        let refuse = |outcome, why: String| {
            objects::answer_reply(
                &object::ObjectAnswer::refused(op.id, op.kind, outcome, why),
                None,
                attempt,
                &span,
            )
        };
        // a bucket the schema declares
        let Some(ops) = <D::ClientType as QuerySupport>::object_queries(op.bucket) else {
            let why = format!("the schema declares no bucket of id {:#018x}", op.bucket.0);
            let _ = reply_tx.send(refuse(ObjectOutcome::UnknownBucket, why)).await;
            return;
        };
        // that the connection's principal may read, or write
        if let Some(access) = self.restricted_access(client) {
            let position = <D::ClientType as QuerySupport>::bucket_names()
                .iter()
                .position(|name| *name == ops.name())
                .unwrap_or(usize::MAX);
            let (needed, verb) = if op.kind.writes() {
                (Privileges::WRITE, "write")
            } else {
                (Privileges::READ, "read")
            };
            if !access.allows_bucket(position, needed) {
                let principal = self.principals.get(&client).cloned().unwrap_or_default();
                let why = format!("{principal} may not {verb} bucket {}", ops.name());
                let reply = objects::failure_reply(op.id, ErrorCode::Unauthorized, &why, attempt, &span);
                let _ = reply_tx.send(reply).await;
                return;
            }
            // and the level it asked at, which Critical needs a grant of its own for, refused rather than lowered
            // ([F173](../../../docs/src/features/latency-levels-on-the-wire.md))
            if !Privileges::NONE.admits(RequestKind::Object, op.latency)
                && !access.allows_bucket(position, Privileges::CRITICAL)
            {
                let principal = self.principals.get(&client).cloned().unwrap_or_default();
                let why = format!("{principal} may not {verb} bucket {} at critical", ops.name());
                let reply = objects::failure_reply(op.id, ErrorCode::Unauthorized, &why, attempt, &span);
                let _ = reply_tx.send(reply).await;
                return;
            }
        }
        // bound to a pool, which holds an object this size here
        let map = self.map.get();
        let Some((binding, pool)) = map.objects.pool_of(ops.name()) else {
            let why = unbound_bucket(&map, ops.name());
            let _ = reply_tx.send(refuse(ObjectOutcome::UnknownBucket, why)).await;
            return;
        };
        // judged as this node will be once its object store runs, which the task waits on by
        // refusing what needs it as one to try again (item 237)
        let store = self.object_store.get().cloned();
        let store_starts = !self.conf.resources.object_cpus.is_empty();
        if let Err((outcome, why)) =
            object::judge_op(&op, pool.inline_threshold(), store.is_some() || store_starts)
        {
            let _ = reply_tx.send(refuse(outcome, why)).await;
            return;
        }
        // a stripe is written only once the cluster speaks the version its lane needs; until
        // then a put past the threshold is refused by name, and its bytes drained (F86)
        if stream.is_some()
            && !map.members.is_empty()
            && map.activated_wire < crate::shared::protocol::OBJECT_WIRE_VERSION
        {
            let why = format!(
                "this cluster has activated wire {} and a stripe is written at {}",
                map.activated_wire,
                crate::shared::protocol::OBJECT_WIRE_VERSION
            );
            let _ = reply_tx.send(refuse(ObjectOutcome::NotReady, why)).await;
            return;
        }
        // and room for one more operation on this shard
        if self.meta_client.running() >= objects::MAX_OBJECT_TASKS {
            /// The warnings that a shard refused an object operation at its bound, one logged every
            /// `WARN_EVERY` with the count of the rest (F108)
            static REFUSED: crate::server::objects::inflight::Throttle =
                crate::server::objects::inflight::Throttle::new();
            // counted in the node's figures, and said once a while (F108)
            self.meta_client.count_refused();
            if let Some(besides) = REFUSED.pass(crate::server::objects::inflight::WARN_EVERY) {
                event!(
                    Level::WARN,
                    msg = "a shard refused an object operation: it runs as many as it may",
                    running = objects::MAX_OBJECT_TASKS,
                    refused_besides = besides,
                );
            }
            let why = format!(
                "this shard is running {} object operations, as many as it runs at once",
                objects::MAX_OBJECT_TASKS
            );
            let reply = objects::failure_reply(op.id, ErrorCode::Shedding, &why, attempt, &span);
            let _ = reply_tx.send(reply).await;
            return;
        }
        // the operation runs on a task of its own, holding nothing of this shard, at the level it named or
        // an object operation's default, its grant judged above: in its level's queue, its store asked at
        // its level and its internal bundles placed and routed at it
        // ([F179](../../../docs/src/features/latency-levels-in-the-object-store.md))
        let level = LatencyLevel::or_default(op.latency, RequestKind::Object);
        let pool_name = binding.pool.clone();
        let consumer = binding.consumer;
        let pool = pool.clone();
        let task = objects::ObjectTask::<D> {
            meta: objects::Meta {
                ops,
                client: self.meta_client.clone(),
                shard_tx: self.shard_local_tx.clone(),
                span,
                wait: self.conf.networking.query_deadline.duration() + OBJECT_QUERY_SLACK,
                latency: level,
            },
            op,
            data,
            stream,
            _hold: hold,
            pool_name,
            pool,
            consumer,
            map,
            store: store.map(|store| store.at(level)),
            store_starts,
            timings: self.conf.storage.object_timings.clone(),
            reply_tx,
            attempt,
        };
        match self.spawn_at(level, task.run()) {
            Ok(spawned) => {
                spawned.detach();
            }
            Err(error) => {
                event!(Level::ERROR, msg = "an object operation's task could not be spawned", error = %error);
            }
        }
    }

    /// Send a respones back to the client
    ///
    /// # Arguments
    ///
    /// * `client` - The client to send this reply to
    /// * `query_id` - The id of the query being answered
    /// * `attempt` - The coordinator's attempt at the bundle this answers, which a relay judges a
    ///   cancel by, or zero when it is not known ([F75](../../../docs/src/features/client-cancel.md))
    /// * `span` - The span to reply under
    /// * `stamps` - When this query reached each stage so far, and its index
    /// * `response` - The response to send
    #[instrument(
        name = "Shard::reply",
        parent = &span,
        skip_all,
        fields(id = %query_id),
        err(Debug)
    )]
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    async fn reply(
        &mut self,
        client: Uuid,
        query_id: Uuid,
        attempt: u64,
        span: Span,
        stamps: StageStamps,
        response: <D::ClientType as QuerySupport>::ResponseKinds,
    ) -> Result<(), ServerError> {
        self.reply_with_token(
            client, query_id, attempt, span, stamps, response, None, None,
        )
        .await
    }

    /// Send a response back to the client, with the session token a write minted
    ///
    /// The one path a token takes to a client: a committed write's answer carries the group
    /// and index it committed at, so a later read can be served past it
    /// ([F41](../../../docs/src/features/read-consistency.md)). Every other answer goes
    /// through [`Self::reply`], which passes none.
    ///
    /// # Arguments
    ///
    /// * `client` - The client to send this reply to
    /// * `query_id` - The id of the query being answered
    /// * `attempt` - The coordinator's attempt at the bundle this answers, or zero when it is not
    ///   known
    /// * `span` - The span to reply under
    /// * `stamps` - When this query reached each stage so far, and its index
    /// * `response` - The response to send
    /// * `token` - The token the write minted, if it committed
    /// * `leader` - The node leading the token's group, when the write hopped there from here
    #[allow(clippy::too_many_arguments)]
    async fn reply_with_token(
        &mut self,
        client: Uuid,
        query_id: Uuid,
        attempt: u64,
        span: Span,
        mut stamps: StageStamps,
        response: <D::ClientType as QuerySupport>::ResponseKinds,
        token: Option<SessionToken>,
        leader: Option<NodeId>,
    ) -> Result<(), ServerError> {
        // read the index and the end flag off the response before it is bytes
        //
        // a client relay never uses them, but a peer relay frames an answer by bundle and index,
        // and reading the index back out of the archive it just sealed would mean validating
        // what it wrote ([F38](../../../docs/src/features/inter-node-transport.md))
        let index = <<D::ClientType as QuerySupport>::ResponseKinds as ShoalResponseSupport>::index(
            &response,
        );
        let end = <<D::ClientType as QuerySupport>::ResponseKinds as ShoalResponseSupport>::end(
            &response,
        );
        // archive our response
        let archived = rkyv::to_bytes::<_>(&response)?;
        // record what serializing this response cost
        //
        // this is a whole row through rkyv rather than a queue hop, so it is one of the few
        // stages on the get path large enough to be worth measuring on its own
        stamps.mark_replied();
        // and hand the bytes on the same way an answer serialized in the table is, with the
        // leader it hopped to when it did (F74), and the attempt a relay judges a cancel by (F75)
        self.reply_sealed_as(
            client,
            query_id,
            index,
            end,
            ReplyKind::Whole,
            span,
            stamps,
            archived,
            token,
            (attempt, 0),
            None,
            leader,
        )
        .await
    }

    /// Send a reply that has already been serialized back to the client
    ///
    /// A get whose partitions are all resident is serialized inside the table that found its
    /// rows, because those rows cannot outlive the scan
    /// ([O2](../../../docs/src/features/grouped-responses.md)). Its bytes arrive here having
    /// already been stamped `exec_done` and `replied`, so this is [`Self::reply`] with the
    /// serialize taken out - and [`Self::reply`] is now written in terms of it, so there is one
    /// path to the relay rather than two.
    ///
    /// # Arguments
    ///
    /// * `client` - The client to send this reply to
    /// * `query_id` - The id of the query being answered
    /// * `span` - The span to reply under
    /// * `stamps` - When this query reached each stage so far, and its index
    /// * `archived` - The serialized response
    /// * `token` - The session token a committed write minted, if this answers one
    /// * `route` - The attempt and slot a peer relay echoes on the answer head
    #[allow(clippy::too_many_arguments)]
    async fn reply_sealed(
        &mut self,
        client: Uuid,
        query_id: Uuid,
        index: usize,
        end: bool,
        kind: ReplyKind,
        span: Span,
        stamps: StageStamps,
        archived: rkyv::util::AlignedVec<16>,
        token: Option<SessionToken>,
        route: (u64, u16),
    ) -> Result<(), ServerError> {
        // an answer sealed on this node is read for its kind where it is written
        self.reply_sealed_as(
            client, query_id, index, end, kind, span, stamps, archived, token, route, None, None,
        )
        .await
    }

    /// Send a serialized reply back to the client, naming the kind of query it answers
    ///
    /// [`Self::reply_sealed`] for an answer whose bytes this node did not seal: a forwarded
    /// query's whole answer is a peer's bytes, passed on unvalidated, so the client relay is
    /// told its kind rather than reading it off them
    /// ([F65](../../../docs/src/features/query-figures-home-tab.md)).
    ///
    /// # Arguments
    ///
    /// * `client` - The client to send this reply to
    /// * `query_id` - The id of the query being answered
    /// * `index` - The index the answer is owed under
    /// * `end` - Whether the answered query was the last of its stream
    /// * `kind` - Whether this is a whole answer or a share
    /// * `span` - The span to reply under
    /// * `stamps` - When this query reached each stage so far, and its index
    /// * `archived` - The serialized response
    /// * `token` - The session token a committed write minted, if this answers one
    /// * `route` - The attempt and slot a peer relay echoes on the answer head
    /// * `op` - The kind of query answered, as an index into the node's query figures, when
    ///   the answer is not this node's to read
    /// * `leader` - The node leading the token's group, when the write hopped there from here
    #[allow(clippy::too_many_arguments)]
    async fn reply_sealed_as(
        &mut self,
        client: Uuid,
        query_id: Uuid,
        index: usize,
        end: bool,
        kind: ReplyKind,
        span: Span,
        mut stamps: StageStamps,
        archived: rkyv::util::AlignedVec<16>,
        token: Option<SessionToken>,
        route: (u64, u16),
        op: Option<u8>,
        leader: Option<NodeId>,
    ) -> Result<(), ServerError> {
        // get this clients channel to send replies over
        match self.client_map.get(&client) {
            Some(client_tx) => {
                // note that this response is now the relays problem rather than ours
                stamps.mark_queued_to_client();
                // a send that fails is a client whose relay has already ended - its socket
                // closed with this answer still owed. That is not this shard's failure to
                // report: it happens on every connection that leaves mid query, and a peer
                // link that is cut and reconnects makes it happen often
                // ([Resolved #32, #94](../../../docs/src/appendix/resolved/disconnected-client-cleanup.md)).
                // The channel is dropped when the client's `ClientGone` arrives; until then a
                // late answer is logged and let go
                if client_tx
                    .send(Reply {
                        id: query_id,
                        index,
                        end,
                        kind,
                        span,
                        stamps,
                        archived,
                        range: crate::server::objects::RangeParts::default(),
                        attempt: route.0,
                        slot: route.1,
                        token,
                        leader,
                        op,
                    })
                    .await
                    .is_err()
                {
                    event!(
                        Level::DEBUG,
                        msg = "an answer was owed to a client that had left",
                        %client,
                        %query_id,
                    );
                }
            }
            // a client with no channel is one that has already gone away and been retired; its
            // answer has nowhere to go and is dropped, not panicked on. Panicking here ended
            // the shard and every other client on it, which is the defect this closes
            None => event!(
                Level::DEBUG,
                msg = "an answer was owed to a client that is gone",
                %client,
                %query_id,
            ),
        }
        Ok(())
    }

    /// Handle a query on this shard
    ///
    /// This is where a query is turned back into one. The coordinator routed it by the scalars
    /// in its archive and handed on the buffer it arrived in, so every `String`, `Vec` and
    /// filter it carries is copied out here, on the shard that is about to read them, rather
    /// than on the one core every request passes through
    /// ([F26](../../../docs/src/features/archive-routed-requests.md)).
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata about the query to handle
    /// * `body` - The bundle this query arrived in
    /// * `offset` - Which query in that bundle this is
    /// * `keys` - The partition keys this shard owns, if the query was narrowed to a subset
    #[allow(clippy::future_not_send)]
    #[instrument(
        name = "Shard::handle_query",
        parent = &meta.span,
        skip(self, body, keys),
        fields(index = meta.index)
    )]
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    async fn handle_query(
        &mut self,
        mut meta: QueryMetadata,
        body: &Bytes,
        offset: usize,
        keys: Option<Vec<u64>>,
    ) -> Result<(), ServerError>
    where
        for<'a> <<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds as Archive>::Archived:
            CheckBytes<
                Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
            >,
    {
        // copy our span for it we reply
        let span = meta.span.clone();
        // keep a copy of our metadata only if this query was actually split
        //
        // a share of a split query has to travel back with the metadata it came from, but
        // this used to be cloned for every query whether or not one was ever needed, which
        // paid for a gather on the overwhelming majority that never have one. See O26.
        let gathered_meta = meta.gather.is_some().then(|| meta.clone());
        // record that this shard now has this query in hand, closing the routing queue stage
        meta.stamps.mark_exec_dequeued();
        // read the bundle back out of the buffer it arrived in
        //
        // SAFETY: the coordinator validated these exact bytes with `Queries::access` before
        // sharing them, and a `Bytes` cannot be written to, so nothing has changed them since.
        // Revalidating here would mean walking the whole bundle to reach one query in it.
        let archived = unsafe { D::unarchive_queries(body) };
        // a read its client cancelled while it waited in this shard's queue is answered
        // `Cancelled` and never decoded or run; one atomic load while nothing is cancelled. A
        // write is never stopped: what it does is what its sender wanted, and a sender that
        // stopped waiting has not taken it back, so it runs and only its answer is dropped
        // ([F75](../../../docs/src/features/client-cancel.md))
        if self
            .comms
            .cancels()
            .covers(meta.client, meta.id, meta.read.attempt)
        {
            let kind = &archived.queries[offset];
            if !<<D::ClientType as QuerySupport>::QueryKinds as ArchivedShardRouting>::archived_is_write(kind) {
                let table = <D::ClientType as QuerySupport>::archived_query_table(kind);
                return self
                    .refuse_cancelled(meta, table, span, gathered_meta)
                    .await;
            }
        }
        // turn our own query in it back into one we can execute
        //
        // the index cannot be out of range: `send_to_shard` takes it from `enumerate` over this
        // same bundle and puts the two in one message, so an offset only ever travels with the
        // buffer it was read from
        let query = D::deserialize_query(&archived.queries[offset])?;
        // narrow it to the partitions this shard owns, if the coordinator split it
        let query = match keys {
            Some(keys) => query.narrow_to(keys),
            // a write named one partition and was routed by it, so there is nothing to narrow
            None => query,
        };
        // record what turning our share of this bundle back into a query cost
        //
        // this is the per query half of what `decoded` used to hold whole, and unlike
        // `decoded` it is paid on the shard that reads the row rather than on the coordinator
        meta.stamps.mark_query_decoded();
        // count it for whoever asked which partitions are busiest, here alone: a query parked or held for a
        // barrier runs again past this ([F193](../../../docs/src/features/hot-partitions.md))
        if self.partitions.is_counting() {
            self.count_partitions(&query);
        }
        // execute it now that it is a query rather than bytes
        self.execute_query(meta, query, span, gathered_meta).await
    }

    /// Run a query again after the partition it was parked on was read
    ///
    /// A released query was decoded and narrowed when it first arrived and has been sitting in
    /// a tables `blocked` map ever since, so there is no bundle to read it out of and no
    /// decode to charge it for a second time. That is the whole difference between this and
    /// [`Shard::handle_query`], and it is why the two are separate messages.
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata about the query being run again
    /// * `query` - The query, as it was when it was parked
    #[allow(clippy::future_not_send)]
    #[instrument(
        name = "Shard::handle_released",
        parent = &meta.span,
        skip(self, query),
        fields(index = meta.index)
    )]
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    async fn handle_released(
        &mut self,
        mut meta: QueryMetadata,
        query: <D::ClientType as QuerySupport>::QueryKinds,
    ) -> Result<(), ServerError> {
        // copy our span for it we reply
        let span = meta.span.clone();
        // keep a copy of our metadata only if this query was actually split
        let gathered_meta = meta.gather.is_some().then(|| meta.clone());
        // record that this shard has this query in hand again
        //
        // this is deliberately not `mark_exec_dequeued`: that stamp is what `query_decode` is
        // measured from, and this query was decoded on the pass that parked it. Overwriting it
        // here would report every parked query as having decoded in no time at all, and would
        // put the whole disk wait inside `execute` as well as inside `exec_queue`
        meta.stamps.mark_exec_resumed();
        // execute it, with nothing to decode
        self.execute_query(meta, query, span, gathered_meta).await
    }

    /// Execute a query and answer whoever is owed the answer
    ///
    /// This is everything both ways into a shard have in common: a query, and whether its
    /// answer belongs to a client or to the shard collecting the shares of a split query.
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata for this query
    /// * `query` - The query to execute
    /// * `span` - The span to reply under
    /// * `gathered_meta` - The metadata to answer with, if this is a share of a split query
    #[allow(clippy::future_not_send)]
    async fn execute_query(
        &mut self,
        meta: QueryMetadata,
        query: <D::ClientType as QuerySupport>::QueryKinds,
        span: Span,
        gathered_meta: Option<QueryMetadata>,
    ) -> Result<(), ServerError> {
        // remember the index, the end flag and the attempt before `handle` consumes the
        // metadata: a sealed answer owed to a peer needs them to be framed, and it cannot read
        // them back out of the bytes it just sealed
        let (m_index, m_end, m_attempt) = (meta.index, meta.end, meta.read.attempt);
        // on a cluster node a write is a command its tablet group commits before anything
        // applies it, so it never reaches the table from here
        // ([F40](../../../docs/src/features/replication.md))
        if self.replication.is_some() {
            // a tablet no group on this shard serves was routed here by a map older than the
            // configuration it lives under: refused by name, never answered from files the
            // cluster no longer counts, and sent on by the origin to another holder
            // ([F45](../../../docs/src/features/replica-migration.md))
            // an update carries the largest row its copies may leave once the cluster has activated the
            // wire every member reads that at, so every copy and every fold refuses one past it alike
            // ([item 378](../../../docs/src/appendix/resolved/update-row-bound.md)), and a write names its key
            // beside its identity once every member reads that, so every copy refuses another key's partition
            // alike ([item 453](../../../docs/src/appendix/resolved/key-named-for-every-table.md))
            let form = crate::server::tables::IntentForm::at(self.map.get().activated_wire, self.conf.row_bound());
            // a write whose intent cannot be archived fails alone, as a write nothing accepted
            let command = match self.tables.write_command(&query, form) {
                Ok(command) => command,
                // a declared table's row past its entry's bound is the caller's to fix, by name (F164)
                Err(ServerError::Shoal(crate::server::errors::ShoalError::OrderEntry(refusal))) => {
                    let error = crate::shared::responses::ResponseError::new(
                        ErrorCode::InvalidRequest,
                        refusal.to_string(),
                    );
                    return self
                        .answer_read_failure(meta, query, span, gathered_meta, error)
                        .await;
                }
                Err(error) => {
                    event!(
                        Level::ERROR,
                        msg = "failed to archive a write's intent",
                        ?error
                    );
                    let error = crate::shared::responses::ResponseError::new(
                        ErrorCode::StorageWrite,
                        "the write could not be archived and was not applied".to_owned(),
                    );
                    return self
                        .answer_read_failure(meta, query, span, gathered_meta, error)
                        .await;
                }
            };
            // a conditional write is judged at apply on every replica, so it is refused until
            // the cluster has activated the wire version every member that judges one speaks:
            // a replica from before it would refuse the command its peers applied, and the
            // copies would no longer agree ([F68](../../../docs/src/features/conditional-writes.md))
            // one held to any field of its row needs a later version than one held by its filter
            // ([F190](../../../docs/src/features/conditions-on-any-field.md)), and one held to a `NaN` a later one
            // still ([F185](../../../docs/src/features/conditions-on-a-nan.md))
            if let (Some(_), Some(needed)) = (&command, D::condition_wire(&query)) {
                // read the wire version the installed map says the cluster activated
                let activated = self.map.get().activated_wire;
                if activated < needed {
                    let error = crate::shared::responses::ResponseError::new(
                        ErrorCode::WireVersion,
                        format!(
                            "{} needs wire version {needed} activated, and this cluster has activated {activated}",
                            match needed {
                                NAN_HELD_WIRE_VERSION => "a write held to a NaN",
                                HELD_WIRE_VERSION => "a write held to a field that is not a filter",
                                _ => "a conditional write",
                            }
                        ),
                    );
                    return self
                        .answer_read_failure(meta, query, span, gathered_meta, error)
                        .await;
                }
            }
            if let Some((table, key, payload)) = command {
                // a write names no partitions of its own, so its tablet is judged from its key
                // truncation cannot happen: a tablet id is twelve bits
                #[allow(clippy::cast_possible_truncation)]
                let tablet = Ring::tablet_of(key) as u16;
                if !self.serves_tablet(table, tablet) {
                    return self
                        .answer_stale(meta, query, span, gathered_meta, tablet)
                        .await;
                }
                return self.propose_write(meta, table, key, payload).await;
            }
            if let Some(tablet) = self.stale_tablet(&query) {
                return self
                    .answer_stale(meta, query, span, gathered_meta, tablet)
                    .await;
            }
            // a tablet whose copy here is a move's learner serves no read, before anything is waited
            // for: a client is told so by name and asks a voter, and a peer whose map sent it here is
            // told the map moved ([Resolved #393](../../../docs/src/appendix/resolved/learner-copy-get.md))
            if let Some((group, tablet)) = self.learner_copy(&query) {
                if meta.from_peer {
                    return self
                        .answer_stale(meta, query, span, gathered_meta, tablet)
                        .await;
                }
                let error = crate::shared::responses::ResponseError::new(
                    ErrorCode::Unavailable,
                    format!(
                        "this node's copy of group {group} is a move's learner, still being brought current; read it through a voter"
                    ),
                );
                return self
                    .answer_read_failure(meta, query, span, gathered_meta, error)
                    .await;
            }
            // a strong or session read waits for its barrier and its lower bounds first, on a
            // task of its own; it comes back here as `ReadReady` with its plan marked ready
            // ([F41](../../../docs/src/features/read-consistency.md))
            if !meta.read.ready && meta.read.needs_wait() {
                return self.await_read_barrier(meta, query, span, gathered_meta);
            }
            // a tablet whose group is installing a snapshot serves no read: what is resident
            // is the old generation and what is on disk is half the new one
            // ([F43](../../../docs/src/features/node-recovery.md))
            if let Some(group) = self.installing_group(&query) {
                let msg = format!("group {group} is installing a snapshot; its tablets are not readable until it is installed");
                // a peer's read is handed back for another holder, which can answer it now
                // ([#184](../../../docs/src/appendix/resolved/installing-copy-reads-elsewhere.md))
                if meta.from_peer {
                    return self
                        .answer_elsewhere(meta, query, span, gathered_meta, msg)
                        .await;
                }
                let error =
                    crate::shared::responses::ResponseError::new(ErrorCode::Unavailable, msg);
                return self
                    .answer_read_failure(meta, query, span, gathered_meta, error)
                    .await;
            }
            // a tablet whose copy is quarantined serves no read either: the copy is not to be
            // trusted until a verified repair or an operator lifts it
            // ([F44](../../../docs/src/features/repair.md))
            if let Some((group, reason)) = self.quarantined_group(&query) {
                let error = crate::shared::responses::ResponseError::new(
                    ErrorCode::Quarantined,
                    format!("this node's copy of group {group} is quarantined ({}); read it through another replica", reason.as_str()),
                );
                return self
                    .answer_read_failure(meta, query, span, gathered_meta, error)
                    .await;
            }
        }
        // try to handle this query
        if let Some((addr, query_id, mut stamps, answer)) = self.tables.handle(meta, query).await {
            // an answer the table already serialized has nothing left to do here but be sent
            //
            // it stamped `exec_done` and `replied` itself, on either side of the serialize it
            // ran while the rows were still in the partitions holding them
            // ([O2](../../../docs/src/features/grouped-responses.md)). It can only be a whole
            // answer, never a share, because a share has to be merged somewhere else and bytes
            // cannot be - but that whole answer may be owed to a client or to a peer that
            // forwarded the query, which is why the kind is carried
            let Answer::Open(response) = answer else {
                let Answer::Sealed(archived) = answer else {
                    unreachable!("an answer is either open or sealed")
                };
                return self
                    .reply_sealed(
                        addr,
                        query_id,
                        m_index,
                        m_end,
                        ReplyKind::Whole,
                        span,
                        stamps,
                        archived,
                        None,
                        (m_attempt, 0),
                    )
                    .await;
            };
            // record that this queries synchronous work is finished
            //
            // a query that parks on the intent log returns nothing here and stamps its own
            // `exec_done` when its commit returns, so this only covers the ones we can
            // answer in a single pass
            stamps.mark_exec_done();
            // a share of a query someone else split goes back to them, not to the client
            //
            // the shard collecting it is read out of the metadata here rather than trusted to
            // be there: metadata naming no collector is a whole query, owed to its client
            // ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md))
            let share_of = gathered_meta.and_then(|gathered_meta| {
                gathered_meta
                    .gather
                    .clone()
                    .map(|contact| (contact, gathered_meta))
            });
            match share_of {
                Some((contact, gathered_meta)) => {
                    // a share collected on this node goes over the mesh; one collected on the
                    // node that forwarded the query goes back down the peer connection it came
                    // in on, as a share the origin merges
                    // ([F38](../../../docs/src/features/inter-node-transport.md)). A fixture
                    // holding this shard's shares keeps it instead
                    if contact.remote_node().is_some() {
                        let archived = rkyv::to_bytes::<_>(&response)?;
                        stamps.mark_replied();
                        let share = reads::HeldShare::Remote {
                            client: gathered_meta.client,
                            id: gathered_meta.id,
                            index: gathered_meta.index,
                            end: gathered_meta.end,
                            span,
                            stamps,
                            archived,
                            route: (gathered_meta.read.attempt, gathered_meta.read.slot),
                        };
                        self.send_share(share).await?;
                    } else {
                        // build the message carrying our share of this queries answer
                        let share = reads::HeldShare::Local {
                            contact,
                            meta: gathered_meta,
                            response,
                            failed: false,
                        };
                        self.send_share(share).await?;
                    }
                }
                // this query was ours alone to answer
                None => {
                    self.reply(addr, query_id, m_attempt, span, stamps, response)
                        .await?
                }
            }
        }
        Ok(())
    }

    /// Collect one shards share of a query we split across several shards
    ///
    /// The client is owed exactly one response per query, so the shares are merged
    /// here and answered once, after the last slot we are waiting on has reported. A
    /// share for a query already answered or expired, or for an attempt we have moved past,
    /// is late; one for a slot already covered is a duplicate. Both are counted and dropped
    /// ([F41](../../../docs/src/features/read-consistency.md)).
    ///
    /// # Arguments
    ///
    /// * `meta` - The metadata for the query this is part of the answer to
    /// * `response` - This shards share of the answer
    /// * `failed` - Whether the share is a failure rather than rows
    #[allow(clippy::future_not_send)]
    #[instrument(
        name = "Shard::handle_gathered",
        parent = &meta.span,
        skip(self, response, failed),
        fields(index = meta.index),
        err(Debug)
    )]
    async fn handle_gathered(
        &mut self,
        meta: QueryMetadata,
        response: <D::ClientType as QuerySupport>::ResponseKinds,
        failed: bool,
    ) -> Result<(), ServerError> {
        // take this share into the gather it names, if it names one we are still waiting on
        let key = (meta.id, meta.index);
        let gather =
            match self
                .gathering
                .arrive(key, meta.read.attempt, meta.read.slot, response, failed)
            {
                // more shares are still owed
                gather::Arrival::Merged => return Ok(()),
                // every slot has reported, so this query is ours to answer now
                gather::Arrival::Complete(gather) => gather,
                // we already answered this query, or it expired, or this is an older attempt at
                // it: there is nothing left to merge it into
                gather::Arrival::Late => {
                    self.read_stats.late_shares += 1;
                    event!(
                        Level::DEBUG,
                        msg = "a share arrived for a query we already answered",
                        id = meta.id.to_string(),
                        index = meta.index,
                        attempt = meta.read.attempt,
                    );
                    return Ok(());
                }
                // this slot was already filled, so the share is a repeat
                gather::Arrival::Duplicate => {
                    self.read_stats.duplicate_shares += 1;
                    event!(
                        Level::DEBUG,
                        msg = "a share arrived for a slot already covered",
                        id = meta.id.to_string(),
                        index = meta.index,
                        slot = meta.read.slot,
                    );
                    return Ok(());
                }
            };
        // a query with no shares at all has nothing to answer with
        let Some(mut merged) = gather.merged else {
            return Ok(());
        };
        // the shares were merged as they arrived, so put their rows back into the order
        // this query named its partitions in
        //
        // this has to happen before the limit is applied, or the rows kept would be the
        // first ones to arrive rather than the first ones asked for
        merged.order_by_partitions(&gather.partition_order);
        // each shard applied our limit as it scanned, but their union can still be
        // over it, so trim it back down to what was actually asked for
        if let Some(limit) = gather.limit {
            merged.truncate(limit);
        }
        // record that the work behind this query is finished
        //
        // for a split query that is the moment the last share landed and was merged, since
        // nothing before then could have answered the client
        let mut stamps = gather.stamps;
        stamps.mark_exec_done();
        // send our merged response back to the client
        self.reply(
            gather.client,
            meta.id,
            gather.attempt,
            gather.span,
            stamps,
            merged,
        )
        .await
    }

    /// Get all flushed messages and send their response back
    ///
    /// This is deliberately not inside a `tracing` span. It used to be, and the span was
    /// created once per message the shard handled — 711,638 times in the profiled run —
    /// on a path that almost always has nothing to do. `Shard::reply` parents itself off
    /// the query's own span rather than off this one, so nothing is orphaned by its
    /// absence.
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    async fn handle_flushed(&mut self) -> Result<(), ServerError> {
        // consume our wakeup signal now that we are acting on it
        self.data_flushed = false;
        // get all flushed query responses
        self.tables.handle_flushed(&mut self.flushed).await?;
        // pop all of our flushed responses
        while let Some((client, query_id, attempt, span, stamps, response)) = self.flushed.pop() {
            // send our responses, under the attempt a relay judges a cancel by (F75)
            self.reply(client, query_id, attempt, span, stamps, response)
                .await?;
        }
        Ok(())
    }

    /// Route a bundle another node forwarded to this one
    ///
    /// This is the coordinator's job seen from the far side of a hop. The listener read the
    /// frame and judged its lengths; this validates the bundle - a process boundary trusts
    /// nothing it did not check - checks every offset against it, opens a span per entry that
    /// hangs off the origin's own query span, and hands each entry to the shard it names as a
    /// query whose "client" is the peer connection ([F38](../../../docs/src/features/inter-node-transport.md)).
    ///
    /// # Arguments
    ///
    /// * `conn` - The peer connection every answer goes back down
    /// * `origin` - The node that forwarded this bundle
    /// * `preamble` - The forward's fixed fields
    /// * `entries` - Which queries this node answers, and on which shards
    /// * `data` - The bundle's bytes
    /// * `base` - When the last byte of it came off the socket
    #[allow(clippy::future_not_send)]
    async fn handle_forward(
        &mut self,
        conn: Uuid,
        origin: NodeId,
        preamble: crate::shared::protocol::peer::ForwardPreamble,
        entries: Vec<crate::shared::protocol::peer::ForwardEntry>,
        data: RequestBody,
        base: Stamp,
    ) -> Result<(), ServerError>
    where
        for<'a> <<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds as Archive>::Archived:
            CheckBytes<
                Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
            >,
    {
        // hand the bundle over as a shared buffer, then validate it: this is the process
        // boundary, so these bytes are checked here whatever a peer said about them
        let body = data.freeze();
        // a forward this node cannot read - its body does not validate, or an entry names a query
        // past the bundle - is the peer's, never the shard's: every entry it names is refused to
        // its origin by name, and nothing of it is routed, so none is half sent (Resolved #362)
        match Queries::<D::ClientType>::access(&body) {
            // validated, every entry within it: each shard reads its query out of these bytes
            Ok(archived)
                if entries
                    .iter()
                    .all(|entry| (entry.offset as usize) < archived.queries.len()) => {}
            Ok(_) => {
                return self
                    .refuse_forward(conn, origin, &preamble, &entries, base, "a forward names a query its bundle does not hold")
                    .await;
            }
            Err(error) => {
                let why = format!("the forward's bundle is not a valid archive of this node's queries: {error}");
                return self.refuse_forward(conn, origin, &preamble, &entries, base, &why).await;
            }
        }
        let bundle = Uuid::from_bytes(preamble.bundle);
        // the origin's budget, counted down from here rather than re-minted: a whole
        // forwarded query never outlives the client's deadline
        // ([F41](../../../docs/src/features/read-consistency.md))
        let deadline = base.plus_nanos(u64::from(preamble.remaining_ms) * 1_000_000);
        // route every entry the peer named to the shard it named
        for entry in entries {
            // the span this entry's work hangs off, joined to the origin's trace if it sent one
            let span =
                info_span!(
                    parent: None,
                    "Shoal::forwarded",
                    id = %bundle,
                    index = entry.index,
                    // the level its origin's client named, or a bundle's default; nothing here re-judges it (F173)
                    level = LatencyLevel::or_default(preamble.level, RequestKind::Queries).name(),
                );
            if let Some(trace) = &entry.trace {
                trace::adopt_remote_parent(&span, trace);
            }
            // stamps that start from when the frame arrived, marked as a peer's own record
            let mut stamps = StageStamps::new(base);
            stamps.set_index(entry.index as usize);
            stamps.set_hop(stage_profile::StageHop::RemoteNode);
            stamps.set_served_for_peer(true);
            // a share goes back to the origin as a share; a whole answer as a whole answer. Both
            // are answered to the peer connection, so both name it as the gather target when the
            // origin split the query
            let gather = if entry.gather {
                Some(ShardContact::Remote {
                    node: origin,
                    shard: entry.origin_shard,
                })
            } else {
                None
            };
            let mut meta = QueryMetadata::new(
                conn,
                bundle,
                entry.index as usize,
                entry.end,
                gather,
                span,
                stamps,
            );
            meta.from_peer = true;
            // at the level its client named, which its coordinator admitted, or a bundle's default (F174)
            meta.latency = LatencyLevel::or_default(preamble.level, RequestKind::Queries);
            // the plan the coordinator resolved, or a `One` read with nothing to wait on for
            // an entry that carries none
            meta.read = match entry.read {
                Some(read) => ReadPlan {
                    level: read.level,
                    deadline,
                    tokens: Arc::from(read.tokens),
                    slot: read.slot,
                    attempt: preamble.attempt,
                    ready: false,
                },
                None => ReadPlan {
                    attempt: preamble.attempt,
                    ..ReadPlan::one(deadline)
                },
            };
            let keys = if entry.keys.is_empty() {
                None
            } else {
                Some(entry.keys)
            };
            // hand it to the executor hosting the slot that owns its partitions, over the mesh
            // ([F47](../../../docs/src/features/local-rehome.md))
            self.comms
                .send(
                    &ShardContact::Local(self.hosting.host_of_slot(entry.shard)),
                    ServerMsg::Query {
                        meta,
                        body: body.clone(),
                        offset: entry.offset as usize,
                        keys,
                    },
                )
                .await?;
        }
        Ok(())
    }

    /// Act on what one of this shard's peer links learned
    ///
    /// # Arguments
    ///
    /// * `event` - The link event, or the deadline tick
    #[allow(clippy::future_not_send)]
    async fn handle_peer_event(&mut self, event: PeerEvent) -> Result<(), ServerError> {
        match event {
            // the replication lane's events are the tablet groups'
            PeerEvent::Link(
                event @ (LinkEvent::Frame {
                    lane: Lane::Replication,
                    ..
                }
                | LinkEvent::Down {
                    lane: Lane::Replication,
                    ..
                }),
            ) => {
                if let LinkEvent::Down {
                    node,
                    slot,
                    reason,
                    connected,
                    ..
                } = &event
                {
                    // a link that was up and dropped is a warning; a dial that never connected was
                    // logged by its link, once a run of them (item 319)
                    if *connected {
                        event!(Level::WARN, msg = "a replication link went down", %node, ?slot, reason);
                    } else {
                        event!(Level::DEBUG, msg = "a replication link could not be made", %node, ?slot, reason);
                    }
                }
                self.handle_replication_link(event);
            }
            PeerEvent::Link(LinkEvent::Up {
                node,
                lane,
                slot,
                incarnation,
                negotiated,
            }) => {
                event!(Level::DEBUG, msg = "a peer link came up", %node, %lane, ?slot, incarnation, wire = negotiated.version);
            }
            // the bulk lane carries snapshot streams and owes nothing to a client: a lost link
            // is dialled afresh by the next stream, and the receiver's resume offset recovers
            // what it lost ([F43](../../../docs/src/features/node-recovery.md))
            PeerEvent::Link(LinkEvent::Down {
                node,
                lane: Lane::Bulk,
                reason,
                connected,
                ..
            }) => {
                // a dial that never connected was logged by its link (item 319)
                if connected {
                    event!(Level::WARN, msg = "a bulk link went down", %node, reason);
                } else {
                    event!(Level::DEBUG, msg = "a bulk link could not be made", %node, reason);
                }
            }
            PeerEvent::Link(LinkEvent::Frame {
                lane: Lane::Bulk, ..
            }) => {}
            PeerEvent::Link(LinkEvent::Frame {
                node,
                header,
                head,
                payload,
                ..
            }) => {
                self.handle_forwarded(node, header, &head, payload).await?;
            }
            PeerEvent::Link(LinkEvent::Down {
                node,
                unsent,
                reason,
                connected,
                ..
            }) => {
                // a dial that never connected was logged by its link (item 319)
                if connected {
                    event!(Level::WARN, msg = "a peer link went down", %node, reason);
                } else {
                    event!(Level::DEBUG, msg = "a peer link could not be made", %node, reason);
                }
                self.resolve_lost_link(node, &unsent).await?;
            }
            PeerEvent::Tick => {
                // an attribution build times each step of the tick, every step on every tick, so
                // the parts sum to the tick's hold less their clock reads (O160); a part's time
                // includes whatever the executor ran while the step awaited
                #[cfg(feature = "loop-profile")]
                let mut part = std::time::Instant::now();
                // gathers first, so an expired one forgets its pendings before the forward
                // sweep could answer them a second time
                self.sweep_gathers().await?;
                #[cfg(feature = "loop-profile")]
                self.loop_profile.mark("tick:gathers", &mut part);
                self.sweep_deadlines().await?;
                #[cfg(feature = "loop-profile")]
                self.loop_profile.mark("tick:deadlines", &mut part);
                // cancels past the work they can stop; one atomic load while there are none (F75)
                self.comms.cancels().sweep(Stamp::now());
                #[cfg(feature = "loop-profile")]
                self.loop_profile.mark("tick:cancels", &mut part);
                self.maybe_report_replication();
                #[cfg(feature = "loop-profile")]
                self.loop_profile.mark("tick:report", &mut part);
                // a node short of space leads nothing, and says so once a second at most
                self.check_disk();
                #[cfg(feature = "loop-profile")]
                self.loop_profile.mark("tick:disk", &mut part);
                // a lead an election or a stop moved off its placement primary goes back
                self.balance_leadership();
                #[cfg(feature = "loop-profile")]
                self.loop_profile.mark("tick:leadership", &mut part);
                // a snapshot build a member's hold deferred is built once the hold is over
                // ([#185](../../../docs/src/appendix/resolved/snapshot-outrun-by-purge.md))
                self.build_deferred_snapshots();
                #[cfg(feature = "loop-profile")]
                self.loop_profile.mark("tick:snapshots", &mut part);
                // a map a test's hold kept, once the hold is let go (item 336)
                if let Some(map) = self
                    .held_map
                    .take_if(|_| !crate::server::faults::maps_held_past_restore())
                {
                    self.install_map(map).await?;
                }
                #[cfg(feature = "loop-profile")]
                self.loop_profile.mark("tick:held-map", &mut part);
                // a repair or a move a group this shard now leads is waiting on, and a scrub
                // that is due; a backup or a restore the same
                self.drive_repairs();
                #[cfg(feature = "loop-profile")]
                self.loop_profile.mark("tick:repairs", &mut part);
                self.drive_moves();
                #[cfg(feature = "loop-profile")]
                self.loop_profile.mark("tick:moves", &mut part);
                self.drive_backups();
                #[cfg(feature = "loop-profile")]
                self.loop_profile.mark("tick:backups", &mut part);
                self.drive_restores();
                #[cfg(feature = "loop-profile")]
                self.loop_profile.mark("tick:restores", &mut part);
                self.schedule_scrubs();
                #[cfg(feature = "loop-profile")]
                self.loop_profile.mark("tick:scrubs", &mut part);
                // a member that stalled on an unreadable partition is repaired unasked
                self.repair_stalled_copies();
                #[cfg(feature = "loop-profile")]
                self.loop_profile.mark("tick:stalled", &mut part);
                // a retired copy whose grace is over is reclaimed
                // ([F45](../../../docs/src/features/replica-migration.md))
                self.sweep_retired().await?;
                // the last part, and the groups the shard hosts beside it, so a part's cost a
                // group can be read off
                #[cfg(feature = "loop-profile")]
                {
                    self.loop_profile.mark("tick:retired", &mut part);
                    let groups = self
                        .replication
                        .as_ref()
                        .map_or(0, |replication| replication.groups.len());
                    self.loop_profile
                        .count_value("count:tick-groups", groups as u64);
                }
            }
        }
        Ok(())
    }

    /// The kind of query a forward carried, as an index into the node's query figures
    ///
    /// Read off the bundle this node validated rather than off the peer's answer, which is
    /// passed to the client unvalidated ([F65](../../../docs/src/features/query-figures-home-tab.md)).
    /// A query that cannot be found in its bundle, which a pending forward never names, is
    /// counted as a failure.
    ///
    /// # Arguments
    ///
    /// * `pending` - What this node kept of the forward
    fn forwarded_op(&self, pending: &Pending<D>) -> u8 {
        // SAFETY: a pending forward's body is the bundle the coordinator validated with
        // `Queries::access` before routing any of it, held as immutable `Bytes` ever since,
        // which is the contract `unarchive_queries` asks for
        let queries = unsafe { D::unarchive_queries(&pending.body) };
        // the query this forward carried, by its place in the bundle
        let action = usize::try_from(pending.entry.offset)
            .ok()
            .and_then(|offset| queries.queries.get(offset))
            .map_or(ResponseActionNames::Error, |query| {
                <<D::ClientType as QuerySupport>::QueryKinds as ArchivedShardRouting>::archived_action(
                    query,
                )
            });
        u8::try_from(query_op_index(&action)).unwrap_or(u8::MAX)
    }

    /// Turn an answer a peer sent back into a reply, a share, or a failure
    ///
    /// # Arguments
    ///
    /// * `node` - The peer that answered
    /// * `header` - The frame's header
    /// * `head` - The forwarded preamble
    /// * `payload` - The answer's bytes
    #[allow(clippy::future_not_send)]
    async fn handle_forwarded(
        &mut self,
        node: NodeId,
        header: Header,
        head: &[u8],
        payload: AlignedVec,
    ) -> Result<(), ServerError> {
        // only a forwarded frame comes back on a data link
        if header.kind != MessageType::Forwarded {
            return Ok(());
        }
        let raw: [u8; crate::shared::protocol::peer::FORWARDED_PREAMBLE_LEN] = head
            .try_into()
            .map_err(|_| ProtocolError::MalformedForward("a forwarded head is the wrong size"))?;
        let preamble = crate::shared::protocol::peer::ForwardedPreamble::decode(&raw)?;
        let bundle = Uuid::from_bytes(preamble.bundle);
        use crate::shared::protocol::peer::ForwardedKind;
        // find what we were owed; a frame with no pending entry is late or duplicate. A share is
        // still put to its gather, which judges it by attempt and slot and counts it either way;
        // a whole answer with nobody waiting is late by definition
        // ([F41](../../../docs/src/features/read-consistency.md))
        let Some(mut pending) = self
            .peers
            .as_mut()
            .and_then(|peers| peers.take(bundle, preamble.index, node))
        else {
            if preamble.kind == ForwardedKind::Share {
                let response = <<D::ClientType as QuerySupport>::ResponseKinds as crate::shared::traits::RkyvSupport>::deserialize(
                    <<D::ClientType as QuerySupport>::ResponseKinds as crate::shared::traits::RkyvSupport>::access(&payload)?,
                )?;
                let span = info_span!(parent: None, "Shoal::late_share", id = %bundle, index = preamble.index);
                let mut meta = QueryMetadata::untimed(
                    Uuid::nil(),
                    bundle,
                    preamble.index as usize,
                    false,
                    Some(self.info.contact.clone()),
                    span,
                );
                meta.read.attempt = preamble.attempt;
                meta.read.slot = preamble.slot;
                return self.handle_gathered(meta, response, false).await;
            }
            self.read_stats.late_shares += 1;
            event!(Level::DEBUG, msg = "a peer answered a query we were not waiting for", %node, index = preamble.index);
            return Ok(());
        };
        // the peer ran the query, so it knows what kind it was; this record did not until now
        pending.stamps.adopt_served(preamble.served);
        match preamble.kind {
            // a whole answer is bytes for the client, never re-validated on this node, so its
            // kind for the node's figures is read off the query this node validated (F65)
            ForwardedKind::Whole => {
                let op = Some(self.forwarded_op(&pending));
                self.reply_sealed_as(
                    pending.client,
                    bundle,
                    preamble.index as usize,
                    pending.end,
                    ReplyKind::Whole,
                    pending.span,
                    pending.stamps,
                    payload,
                    preamble.token,
                    // the origin's own attempt, which the client's relay judges a cancel by;
                    // a peer echoes none on a whole answer (F75)
                    (pending.attempt, 0),
                    op,
                    None,
                )
                .await
            }
            // a share is merged here, so it is validated and turned back into a response
            ForwardedKind::Share => {
                let response = <<D::ClientType as QuerySupport>::ResponseKinds as crate::shared::traits::RkyvSupport>::deserialize(
                    <<D::ClientType as QuerySupport>::ResponseKinds as crate::shared::traits::RkyvSupport>::access(&payload)?,
                )?;
                let mut meta = QueryMetadata::untimed(
                    pending.client,
                    bundle,
                    preamble.index as usize,
                    pending.end,
                    Some(self.info.contact.clone()),
                    pending.span,
                );
                // the attempt and slot the answer echoes are what the gather judges it by
                meta.read.attempt = preamble.attempt;
                meta.read.slot = preamble.slot;
                self.handle_gathered(meta, response, false).await
            }
            // a failure the peer produced is answered in the query's own variant; a stale
            // refusal is sent once to another holder first, under the same attempt and slot,
            // since nothing accepted it ([F45](../../../docs/src/features/replica-migration.md))
            ForwardedKind::Error => {
                let (code, msg) = crate::shared::protocol::peer::decode_error_payload(&payload)?;
                let code = ErrorCode::from_u16(code);
                let pending = if code == ErrorCode::StaleTopology {
                    self.read_stats.stale_refusals += 1;
                    match self
                        .reroute_pending(node, bundle, preamble.index, pending)
                        .await?
                    {
                        Some(pending) => pending,
                        None => return Ok(()),
                    }
                } else {
                    pending
                };
                self.fail_forward(node, bundle, preamble.index, pending, code, &msg)
                    .await
            }
        }
    }

    /// Answer everything a lost link owed: definite refusals and unknown outcomes
    ///
    /// # Arguments
    ///
    /// * `node` - The node whose link was lost
    /// * `unsent` - The keys of frames the link never wrote
    #[allow(clippy::future_not_send)]
    async fn resolve_lost_link(
        &mut self,
        node: NodeId,
        unsent: &[FrameKey],
    ) -> Result<(), ServerError> {
        let Some(peers) = self.peers.as_mut() else {
            return Ok(());
        };
        let (refused, unknown) = peers.drain_node(node, unsent);
        let me = self.node_id();
        let map = self.map.get();
        // a frame the link never wrote is a query nothing accepted: sent again, once, to
        // another holder of its partitions that is up, within the bundle's budget - under the
        // same attempt and slot, since nothing under them was accepted and the gather's slot
        // still waits for exactly that share - else a definite refusal
        // ([F42](../../../docs/src/features/primary-failover.md))
        let _ = (me, map);
        for ((bundle, index), pending) in refused {
            let Some(pending) = self.reroute_pending(node, bundle, index, pending).await? else {
                continue;
            };
            self.fail_forward(
                node,
                bundle,
                index,
                pending,
                ErrorCode::Unavailable,
                "the link to this node went down before the query was sent",
            )
            .await?;
        }
        // a frame written but unanswered when the link dropped is an unknown outcome
        for ((bundle, index), pending) in unknown {
            self.fail_forward(
                node,
                bundle,
                index,
                pending,
                ErrorCode::OutcomeUnknown,
                "the link to this node went down after the query was sent",
            )
            .await?;
        }
        Ok(())
    }

    /// Send a forward nothing accepted to another holder of its partitions, once
    ///
    /// Under the same attempt and slot, since nothing under them was accepted and the
    /// gather's slot still waits for exactly that share; only once per pending, only within
    /// the bundle's budget, and only to a holder that is up and neither the failed node nor
    /// this one.
    ///
    /// # Arguments
    ///
    /// * `node` - The node that did not take it
    /// * `bundle` - The bundle
    /// * `index` - The query's index in it
    /// * `pending` - What was owed, handed back if it was not sent
    #[allow(clippy::future_not_send)]
    async fn reroute_pending(
        &mut self,
        node: NodeId,
        bundle: Uuid,
        index: u64,
        pending: Pending<D>,
    ) -> Result<Option<Pending<D>>, ServerError> {
        if pending.rerouted || Stamp::now() >= pending.bundle_deadline {
            return Ok(Some(pending));
        }
        let me = self.node_id();
        let map = self.map.get();
        let Some(holder) = map.alternate_holder(&pending.partitions, me, node) else {
            return Ok(Some(pending));
        };
        event!(
            Level::INFO,
            msg = "sending a forward nothing accepted to another holder",
            id = %bundle,
            index,
            from = %node,
            to = %holder,
        );
        self.read_stats.reroutes += 1;
        let mut entry = pending.entry.clone();
        entry.shard = holder.shard;
        let again = Pending {
            rerouted: true,
            sent_at: Stamp::now(),
            ..pending
        };
        let attempt = again.attempt;
        let base_index = usize::try_from(again.base_index).unwrap_or_default();
        let bundle_deadline = again.bundle_deadline;
        let latency = again.latency;
        let body = again.body.clone();
        let mut remote = HashMap::new();
        remote.insert(holder.node, vec![(entry, again)]);
        self.flush_forwards(&body, bundle, base_index, attempt, bundle_deadline, latency, remote)
            .await?;
        Ok(None)
    }

    /// Answer every forwarded query that has waited longer than its deadline
    #[allow(clippy::future_not_send)]
    async fn sweep_deadlines(&mut self) -> Result<(), ServerError> {
        let Some(peers) = self.peers.as_mut() else {
            return Ok(());
        };
        let expired = peers.expired(Stamp::now());
        for ((bundle, index, node), pending) in expired {
            self.fail_forward(
                node,
                bundle,
                index,
                pending,
                ErrorCode::OutcomeUnknown,
                "the peer did not answer within the deadline",
            )
            .await?;
        }
        Ok(())
    }

    /// Drive a snapshot stream of a given size at a peer, for the bounded-bytes test
    ///
    /// The one producer of bulk traffic at M2. It enqueues a begin, chunks of 64 KiB until the
    /// requested bytes are accepted or the queue sheds, and an end. Nothing installs what it
    /// sends; the receiver counts and checksums it, which is enough to prove the bulk lane is a
    /// lane of its own that a stall bounds ([F38](../../../docs/src/features/inter-node-transport.md)).
    ///
    /// # Arguments
    ///
    /// * `node` - The peer to stream at
    /// * `bytes` - How many payload bytes to stream
    fn probe_bulk(&mut self, node: NodeId, bytes: u64) {
        let Some(peers) = self.peers.as_mut() else {
            return;
        };
        let max = self
            .peer_setup
            .as_ref()
            .map_or(u32::MAX, |setup| setup.local.max_frame_bytes);
        let stream = *Uuid::new_v4().as_bytes();
        // one begin, with an empty manifest
        let begin = crate::shared::protocol::peer::SnapshotBegin {
            stream,
            transition: [0u8; 16],
            boundary: 0,
            total: bytes,
            manifest_len: 0,
        }
        .encode();
        let _ = peers.enqueue(
            node,
            Lane::Bulk,
            match Frame::new(
                MessageType::SnapshotBegin,
                vec![Bytes::copy_from_slice(&begin)],
                FrameKey::Bulk(0),
                max,
            ) {
                Ok(frame) => frame,
                Err(_) => return,
            },
        );
        // chunks of 64 KiB until the queue sheds or the bytes are met
        const CHUNK: usize = 64 * 1024;
        let payload = vec![0xabu8; CHUNK];
        let mut sent = 0u64;
        let mut offset = 0u64;
        while sent < bytes {
            let len = CHUNK.min((bytes - sent) as usize);
            let chunk = crate::shared::protocol::peer::SnapshotChunk {
                stream,
                offset,
                len: len as u32,
                checksum: crate::shared::protocol::peer::checksum(&payload[..len]),
            }
            .encode();
            let frame = match Frame::new(
                MessageType::SnapshotChunk,
                vec![
                    Bytes::copy_from_slice(&chunk),
                    Bytes::copy_from_slice(&payload[..len]),
                ],
                FrameKey::Bulk(len),
                max,
            ) {
                Ok(frame) => frame,
                Err(_) => break,
            };
            // a shed chunk ends the stream: the queue is full and the point is made
            if peers.enqueue(node, Lane::Bulk, frame).is_err() {
                break;
            }
            sent += len as u64;
            offset += len as u64;
        }
        // and an end, best effort
        let end = crate::shared::protocol::peer::SnapshotEnd {
            stream,
            total: sent,
            checksum: 0,
            status: if sent == bytes {
                crate::shared::protocol::peer::SnapshotStatus::Complete
            } else {
                crate::shared::protocol::peer::SnapshotStatus::Aborted
            },
            resume_from: sent,
        }
        .encode();
        if let Ok(frame) = Frame::new(
            MessageType::SnapshotEnd,
            vec![Bytes::copy_from_slice(&end)],
            FrameKey::Bulk(0),
            max,
        ) {
            let _ = peers.enqueue(node, Lane::Bulk, frame);
        }
    }

    /// What this shard's peer links look like, for the transport view
    fn transport_view(&self) -> ShardTransportView {
        // the data and bulk links the forwards go over, and the replication links the groups
        // go over, which is where a mixed cluster's negotiated versions are read from
        // ([F48](../../../docs/src/features/rolling-compatibility.md))
        let mut links = self.peers.as_ref().map(Peers::views).unwrap_or_default();
        if let Some(replication) = self.replication.as_ref() {
            links.extend(replication.network.views());
        }
        ShardTransportView {
            shard: self.shard_id,
            links,
            bulk_received: self.bulk_received.get(),
            shed: self.shed,
            // connections alone: every shard's object lane is in the map too, and is not one (F80)
            clients: self
                .client_map
                .keys()
                .filter(|client| !objects::is_meta_client(client))
                .count(),
            // where its replication lanes were read (F84)
            replication_lanes: self.replication_lanes.view(),
        }
    }

    /// Serve a replication lane the executor that accepted it handed to this one
    ///
    /// Its hello named a slot this shard hosts, and the connection arrives whole, with its first
    /// request still in the socket. It is served on the queue the listener serves its own lanes
    /// on, so it reads and answers as one this shard had accepted itself
    /// ([F84](../../../docs/src/features/replication-lane-handoff.md)). A lane this shard cannot
    /// serve is dropped, which closes it, and the peer dials again; nothing a lane does ever
    /// ends the shard.
    ///
    /// # Arguments
    ///
    /// * `lane` - The lane
    #[instrument(name = "Shard::adopt_lane", skip_all, fields(origin = %lane.origin, slot = ?lane.slot))]
    fn adopt_lane(&mut self, lane: peer::handoff::HandedLane) {
        // a node that serves no peer lanes has nobody to serve it for
        let Some(ctx) = self.peer_listener.clone() else {
            event!(
                Level::WARN,
                msg = "a replication lane was handed to a shard with no peer listener"
            );
            return;
        };
        self.replication_lanes.taken_in();
        // served where the listener serves its own, beside the client acceptor
        let origin = lane.origin;
        let slot = lane.slot;
        if let Err(error) =
            glommio::spawn_local_into(peer::listener::serve_handed(ctx, lane), self.high_priority)
                .map(glommio::Task::detach)
        {
            event!(Level::WARN, msg = "a handed replication lane could not be served", %origin, ?slot, ?error);
        }
    }

    /// Bind the peer listener and build the peer links, on a cluster node
    ///
    /// A standalone node calls this and does nothing, since it has no setup. A cluster node
    /// binds `advertise:port` beside its client listener with `SO_REUSEPORT`, builds the tls
    /// configs on its own executor the way the client listener does, and stands up the `Peers`
    /// its forwards go through.
    fn spawn_peer_listener(&mut self) -> Result<Option<ShardNetwork>, ServerError> {
        let Some(setup) = self.peer_setup.clone() else {
            return Ok(None);
        };
        // the material was read by the pool into the holder every executor shares; what a
        // shard checks is that the kernel can take the keys
        if setup.tls.is_encrypted() && !crate::shared::tls::ktls::is_available() {
            return Err(
                crate::shared::tls::TlsError::UlpUnavailable(std::io::Error::new(
                    std::io::ErrorKind::Unsupported,
                    "the 'tls' kernel module is not loaded",
                ))
                .into(),
            );
        }
        // what this node says about itself, shared by the listener and the links on this shard
        let local = self
            .local
            .clone()
            .unwrap_or_else(|| Rc::new(RefCell::new(setup.local.clone())));
        // the links this shard forwards through, delivering what they learn onto this shard
        self.peers = Some(Peers::new(
            self.map.clone(),
            setup.dial.clone(),
            local.clone(),
            setup.tls.clone(),
            setup.transport.clone(),
            self.shard_local_tx.clone_sync(),
        ));
        // and the replication links its tablet groups speak over, delivering the same way
        let events = self.shard_local_tx.clone_sync();
        // a snapshot transfer asks the loop for its file through the mesh, since the transmitter
        // runs on a task of openraft's ([F43](../../../docs/src/features/node-recovery.md))
        let builder_tx = self.shard_local_tx.clone_sync();
        let replication_conf = self
            .conf
            .cluster
            .as_ref()
            .map(|cluster| cluster.replication.clone())
            .unwrap_or_default();
        // the node's byte budget every stream it sends draws on, which every shard shares
        // ([F46](../../../docs/src/features/capacity-rebalancing.md), Resolved #204)
        let stream_budget = setup.stream_budget.clone();
        let network = ShardNetwork::new(
            self.map.clone(),
            setup.dial.clone(),
            local.clone(),
            setup.tls.clone(),
            setup.transport.clone(),
            replication_conf,
            Rc::new(move |event| {
                let _ = events.try_send(ServerMsg::Peer(PeerEvent::Link(event)));
            }),
            Rc::new(move |group, at_least, reply| {
                if let Err(error) = builder_tx.try_send(ServerMsg::BuildSnapshot {
                    group,
                    at_least,
                    reply,
                }) {
                    // the loop is gone; the reply it carried is dropped, which the asker hears
                    let _ = error;
                }
            }),
            stream_budget,
        );
        // bind the peer listener, every shard on the same port with SO_REUSEPORT
        let listener = peer::bind_reusable(setup.bind)?;
        let ctx = ListenerContext {
            comms: self.comms.clone(),
            node_local_tx: self.shard_local_tx.clone(),
            local,
            map: self.map.clone(),
            tls: setup.tls.clone(),
            handshake_timeout: setup.transport.handshake_timeout.duration(),
            unacked_timeout: setup.transport.unacked_timeout.duration(),
            keepalive: setup.transport.keepalive.duration(),
            rto_min: setup.transport.rto_min.duration(),
            // and the congestion control an object lane runs under (F112)
            object_congestion: setup.transport.object_congestion.as_deref().map(Rc::from),
            inflight_bound: setup.transport.inflight_bytes,
            // a frame names a slot, and the slots are what a peer may name; which executor
            // hosts one is the dispatch's business ([F47](../../../docs/src/features/local-rehome.md))
            shard_count: self.hosting.slots,
            hosting: self.hosting.clone(),
            bulk_received: self.bulk_received.clone(),
            // a lane's slot is judged against the executor it landed on (F84)
            shard: self.shard_id,
            lanes: self.replication_lanes.clone(),
            // an object lane goes to the object executor owning its slice (F86)
            objects: self.object_store.clone(),
        };
        // kept, so a lane another executor hands this one is served as the listener would
        self.peer_listener = Some(ctx.clone());
        let handle =
            glommio::spawn_local_into(peer::peer_acceptor(listener, ctx), self.high_priority)?;
        self.tasks.push(handle);
        Ok(Some(network))
    }

    /// Start the timer that sweeps gathers and forwards whose deadline has passed
    ///
    /// On every node, not only a cluster one: a standalone node splits queries across its
    /// shards and its gathers expire the same way
    /// ([Resolved #33](../../../docs/src/appendix/resolved/gather-expiry.md)). The interval is
    /// a tenth of the shortest deadline in play, with a floor so a short deadline does not turn
    /// into a busy timer.
    fn spawn_sweeper(&mut self) -> Result<(), ServerError> {
        // the shortest budget anything on this shard waits under
        let mut shortest = self.conf.networking.query_deadline.duration();
        if let Some(setup) = &self.peer_setup {
            shortest = shortest.min(setup.transport.forward_timeout.duration());
        }
        let interval = (shortest / 10).max(Duration::from_millis(50));
        let tick_tx = self.shard_local_tx.clone_sync();
        let sweeper = glommio::spawn_local_into(
            async move {
                loop {
                    glommio::timer::sleep(interval).await;
                    if tick_tx.try_send(ServerMsg::Peer(PeerEvent::Tick)).is_err() {
                        break;
                    }
                }
                Ok(())
            },
            self.medium_priority,
        )?;
        self.tasks.push(sweeper);
        Ok(())
    }

    /// What this shard's eviction list holds, estimated from its length
    ///
    /// An entry is a boxed node of the key, the size and two links, in the allocator's 48 byte
    /// class, and a bucket of the key's reference and the node's pointer in a table seven
    /// eighths full. Held beside the rows, counted by no budget, and reported so a node's
    /// figures add up ([Resolved #196](../../../docs/src/appendix/resolved/row-charge-undercount.md)).
    pub(super) fn lru_bytes(&self) -> usize {
        // the boxed entry, rounded to its size class
        let node = 48;
        // the bucket and its control byte, at the table's load factor
        let bucket = (std::mem::size_of::<(&(D::TableNames, u64), usize)>() + 1) * 8 / 7;
        self.lru.borrow().len() * (node + bucket)
    }

    /// Publish what this shard's rows hold, and what eviction could free of them, for every shard of
    /// the node to judge its floor by, and say what eviction could free
    ///
    /// Every row the shard counts and its eviction list, which the node's readiness takes out of its
    /// floor; and the partitions the list names and the list itself, which evicting them would free
    /// together. A row past its last archive is in the first and never in the second
    /// ([item 338](../../../docs/src/appendix/resolved/resident-floor-reserve.md)).
    fn publish_rows(&self) -> usize {
        // the rows as the shard counts them, and the list that names the evictable ones
        let list = self.lru_bytes();
        let rows = self.memory_usage.borrow().saturating_add(list);
        let evictable = self.lru.borrow().bytes().saturating_add(list);
        self.node_rows.publish(self.shard_id, rows, evictable);
        evictable
    }

    /// Whether this shard should evict, and why: its rows past its own budget, the process past the
    /// node's, or the node past its floor with this shard's rows above their reserve
    ///
    /// The shard's counter is an estimate of its rows alone, and on the lab it was a hundred
    /// megabytes of a node holding nine gigabytes: every index, cache and allocator page outside
    /// it grew with the data and nothing stopped them. Where a node budget is set, the process's
    /// resident memory is read, at most every [`MEMORY_CHECK`], and a process past it has every
    /// shard evict its share once per read
    /// ([Resolved #149](../../../docs/src/appendix/resolved/node-memory-budget.md)). Since F104
    /// it says which, so the pass is counted under it. Since item 338 a process past the node's
    /// memory by more than eviction could free of every shard's rows is past its floor, which no
    /// eviction can bring it under: the check is counted and warned of, and the shard evicts only
    /// while its evictable rows are above their reserve ([item 338](../../../docs/src/appendix/resolved/resident-floor-reserve.md)).
    /// Since O219 a check that finds the process past the node's memory first begins paying what a purge
    /// budget left owed on the shard's own thread, a piece a poll ([`Shard::begin_owed_payment`]), and puts
    /// the eviction it would have made off to the next check, which goes on to the caches and the rows if
    /// the process is still past it. No check puts one off twice running.
    fn over_memory(&mut self) -> Option<crate::shared::protocol::stats::MemoryPressure> {
        use crate::server::memory::{self, Judgement};
        use crate::shared::protocol::stats::MemoryPressure;
        // what a payment begun at an earlier check paid since, counted with the shard's figures (O219)
        let (pieces, bytes) = self.owed.take();
        self.evictions.owed_pieces += pieces;
        self.evictions.owed_bytes += bytes;
        // and what the freeing of evicted trees freed since (O229)
        let (pieces, trees, bytes) = self.freeing.take();
        self.evictions.freed_pieces += pieces;
        self.evictions.freed_trees += trees;
        self.evictions.freed_bytes += bytes;
        // the shard's own rows past its own budget
        if *self.memory_usage.borrow() > self.memory_budget {
            return Some(MemoryPressure::Budget);
        }
        // the process past the node's budget, read no more often than the check interval, so a
        // process that stays over evicts once an interval rather than on every message; a test may
        // move the budget under a running node
        let node_memory = crate::server::faults::node_memory_override().or(self.node_memory)?;
        let now = std::time::Instant::now();
        if self
            .memory_checked
            .is_some_and(|at| now.duration_since(at) < MEMORY_CHECK)
        {
            return None;
        }
        self.memory_checked = Some(now);
        // what eviction could free of this shard's rows, published at every check so every shard
        // judges the node's by them
        let evictable = self.publish_rows();
        let resident = process_resident_bytes()?;
        if resident <= node_memory {
            // under it, so the next check past it may put its eviction off for a payment again
            self.owed_deferred = false;
            return None;
        }
        // trees an earlier eviction handed over are still being freed a piece a poll, so the memory they hold is on
        // its way back and nothing more is evicted for it: the check puts its eviction off to the next, unless the
        // check before put one off, so a node that stays past its memory still evicts at every other check (O229)
        if crate::server::memory::freeing() && !self.owed_deferred {
            self.owed_deferred = true;
            self.evictions.freeing_deferrals += 1;
            return None;
        }
        // what a purge budget left owed on this shard's thread goes back first, a piece a poll: memory the
        // allocator holds only because its returns were paced is the first thing a node past its memory
        // gives up, before any cache or row (O219). The check that begins a payment puts its eviction off to
        // the next, by when the payment has given back what it could, unless the check before put one off,
        // so a node that stays past its memory still evicts at every other check
        if self.begin_owed_payment() && !self.owed_deferred {
            self.owed_deferred = true;
            self.evictions.owed_deferrals += 1;
            return None;
        }
        self.owed_deferred = false;
        // the node's caches of read units give units back next, and rows are evicted only once
        // they hold none: what a cache holds is the first thing a node past its memory gives up
        // ([F107](../../../docs/src/features/cache-default-share.md))
        if let Some(store) = self.object_store.get() {
            if store.yield_caches((resident - node_memory) as u64) {
                self.evictions.cache_yields += 1;
                return None;
            }
        }
        // whether evicting can bring the node under at all, by what it could free of every shard's
        // rows
        let reserve = memory::reserve(self.memory_budget);
        let node_rows = self.node_rows.evictable();
        match memory::judge(resident, node_memory, node_rows, evictable, reserve) {
            // inside its memory after all, which the read above already answered
            Judgement::Under => None,
            // the rows can cover what the node is over by, so a pass is worth it, as #149 has it
            Judgement::Evict => Some(MemoryPressure::Resident),
            // past its floor: counted and warned of, and this shard keeps its reserve of evictable rows
            Judgement::Floor { evict } => {
                self.evictions.floor_checks += 1;
                memory::warn_floor(resident, node_memory, node_rows, reserve);
                evict.then_some(MemoryPressure::Floor)
            }
        }
    }

    /// Begin paying what a purge budget left owed on this shard's thread, once a check finds the node past
    /// its memory, and say whether a payment began
    /// ([O219](../../../docs/src/appendix/optimizations.md#o219-a-threads-purge-spends-from-a-budget))
    ///
    /// The check pays the first piece itself, which says whether anything is owed, and a task of its own in
    /// the medium queue pays the rest, a piece a poll ([`crate::server::memory::pay_owed`]): paid whole at
    /// the check, on the lab's fourth cell, a payment held its poll for 1.8 to 3.8 ms. A payment already
    /// running pays on, and none begins beside it.
    fn begin_owed_payment(&mut self) -> bool {
        use crate::server::memory;
        // a payment already running pays on, and the check judges as it would have
        if self.owed.paying() {
            return false;
        }
        // the first piece, timed, which says whether anything is owed at all
        let started = std::time::Instant::now();
        let first = memory::return_owed_piece();
        if first == 0 {
            return false;
        }
        let took = started.elapsed();
        self.evictions.owed_returns += 1;
        self.evictions.owed_pieces += 1;
        self.evictions.owed_bytes += first as u64;
        // the rest on a task of its own, a piece a poll, its first pause giving back the share of this one
        self.owed.begin();
        match glommio::spawn_local_into(memory::pay_owed(self.owed.clone(), took), self.medium_priority) {
            Ok(task) => {
                task.detach();
            }
            Err(error) => {
                // what is left stays owed, and the shard's budget pays it as it renews
                self.owed.end();
                event!(Level::WARN, msg = "a payment of what this shard's thread owes could not be spawned", shard = self.shard_id, ?error);
            }
        }
        true
    }

    /// Begin freeing the trees this shard's evictions handed over, a piece a poll on a task of its own in the medium
    /// queue ([O229](../../../docs/src/appendix/optimizations.md#o229-an-eviction-drops-a-loaded-partitions-whole-tree-in-one-call-on-the-shards-loop))
    ///
    /// A task already freeing frees what a later eviction adds, and none begins beside it. Where the task cannot be
    /// spawned the trees are freed here, as every eviction freed them before O229.
    fn begin_freeing(&mut self) {
        use crate::server::memory;
        // a task already freeing frees these too, and nothing queued needs none
        if self.freeing.running() || !memory::freeing() {
            return;
        }
        // marked begun before the spawn, which polls the task once before it returns
        self.freeing.begin();
        match glommio::spawn_local_into(memory::free_queued(self.freeing.clone()), self.medium_priority) {
            Ok(task) => {
                task.detach();
            }
            Err(error) => {
                // freed where they stand
                self.freeing.end();
                memory::free_all_queued();
                event!(Level::WARN, msg = "the freeing of this shard's evicted trees could not be spawned", shard = self.shard_id, ?error);
            }
        }
    }

    /// Find partitions to evict, and count the pass under what began it (F104)
    ///
    /// # Arguments
    ///
    /// * `pressure` - What began the pass
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    async fn evict_data(&mut self, pressure: crate::shared::protocol::stats::MemoryPressure) -> Result<(), ServerError> {
        // track how much data we are trying to evict
        // we will always try to evict at least 40% of our cache when we hit memory pressure, and past
        // the node's floor what the evictable rows hold above three fifths of their reserve (item 338)
        let mut need = match pressure {
            crate::shared::protocol::stats::MemoryPressure::Floor => crate::server::memory::floor_need(
                self.lru.borrow().bytes(),
                crate::server::memory::reserve(self.memory_budget),
            ),
            _ => (*self.memory_usage.borrow() as f64 * 0.40).ceil() as usize,
        };
        // and how much the partitions found hold, as the shard counts them
        let mut freed = 0usize;
        // build a map of tables and the partitions we can remove from them
        let mut evictable = HashMap::with_capacity(10);
        // keep popping from our lru cache until we have meet our eviction needs
        loop {
            // try to pop something from our lru
            match self.lru.borrow_mut().pop_lru() {
                Some(((table_name, key), size)) => {
                    // get an entry to this tables evictable partitions
                    let entry = evictable
                        .entry(table_name)
                        .or_insert_with(|| Vec::with_capacity(1000));
                    // add this partition we are going to evict
                    entry.push(key);
                    // decrement the amount of data we need to evict still
                    need = need.saturating_sub(size);
                    freed = freed.saturating_add(size);
                    // if we have found enough partitions to evict then stop looking
                    // and start evicting
                    if need == 0 {
                        break;
                    }
                }
                // we have no more rows we could evict even if we wanted too
                None => break,
            }
        }
        // step over each table with evictions and evict its data
        let mut partitions = 0u64;
        for (table_name, victims) in evictable {
            // count them for the node's figures and a test that object work evicts none (F85)
            EVICTED_PARTITIONS.fetch_add(victims.len() as u64, std::sync::atomic::Ordering::Relaxed);
            partitions += victims.len() as u64;
            // evict this tables data
            self.tables.evict(table_name, victims);
        }
        // the large trees those evictions handed over are freed a piece a poll, off this call (O229)
        self.begin_freeing();
        // the pass, under what began it, for the node's figures and a capture's (F104)
        self.evictions
            .count(pressure, partitions, u64::try_from(freed).unwrap_or(u64::MAX));
        Ok(())
    }

    /// Spawn a request's task into its latency level's queue: Critical's, the loop's own for Standard as every such task
    /// was before levels, or the scan queue for Bulk ([F174](../../../docs/src/features/latency-levels-in-the-shard.md))
    ///
    /// # Arguments
    ///
    /// * `level` - The level of the request the task serves
    /// * `future` - The task
    ///
    /// # Errors
    ///
    /// A queue this shard made at its start is gone, which never happens.
    fn spawn_at<T: 'static>(
        &self,
        level: LatencyLevel,
        future: impl Future<Output = T> + 'static,
    ) -> Result<Task<T>, ServerError> {
        // the queue of its level, Standard's being the loop's own
        let queue = match level {
            LatencyLevel::Critical => self.critical_priority,
            LatencyLevel::Bulk => self.scan_priority,
            LatencyLevel::Standard => return Ok(glommio::spawn_local(future)),
        };
        glommio::spawn_local_into(future, queue)
            .map_err(|error| ServerError::GlommioGeneric(format!("a level's task queue is gone: {error}")))
    }

    /// Add a new client to this shard's client map, with who it is
    ///
    /// # Arguments
    ///
    /// * `client` - The connection
    /// * `client_tx` - The channel its answers go to
    /// * `principal` - Who it authenticated as, if it did, which every message it names Critical is judged by as
    ///   this shard drains it (item 538)
    fn new_client(&mut self, client: Uuid, client_tx: AsyncSender<Reply>, principal: Option<String>) {
        match self.client_map.entry(client) {
            // add this client to our client map, and who it is if it said
            std::collections::hash_map::Entry::Vacant(vacant) => {
                vacant.insert(client_tx);
                if let Some(principal) = principal {
                    self.principals.insert(client, principal);
                }
            }
            // a v4 id minted twice names two connections, and a reply routed by it
            // could reach the wrong one, so neither is answered - which every shard
            // decides alike, since every shard is told of both - rather than this
            // shard panicking ([Resolved #16](../../../docs/src/appendix/resolved/hot-path-panics.md))
            std::collections::hash_map::Entry::Occupied(occupied) => {
                occupied.remove();
                self.principals.remove(&client);
                event!(
                    Level::ERROR,
                    msg = "a client id named two connections, and neither is answered",
                    %client
                );
            }
        }
    }

    /// Hold a message drained from this shard's mesh in its inbox at its level, or handle a connection's opening now
    ///
    /// A connection's opening is never held: a lower level's turn may come ahead of a higher level's message, and a
    /// bundle handled before its connection's opening would be judged by no grant. Everything the connection sends
    /// comes after its opening on the mesh, so nothing it sends is drained before it
    /// ([F174](../../../docs/src/features/latency-levels-in-the-shard.md)).
    ///
    /// A client's message that names a level above its kind's default waits at it only where [`Shard::admits_level`]
    /// admits it, against its own table's or bucket's grant as the grants stand now: Critical
    /// ([item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md)), and Standard on a scan's page whose
    /// kind defaults to Bulk ([Resolved #537](../../../docs/src/appendix/resolved/standard-scans-granted.md)).
    ///
    /// # Arguments
    ///
    /// * `msg` - The message
    fn hold(&mut self, msg: ServerMsg<D>)
    where
        for<'b> <<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds as Archive>::Archived:
            CheckBytes<Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>>,
    {
        // a connection's opening is handled as it is drained, ahead of anything its connection sends
        if let ServerMsg::NewClient {
            client,
            client_tx,
            principal,
        } = msg
        {
            self.new_client(client, client_tx, principal);
            return;
        }
        // anything else waits at its level, Critical only where its own table or bucket holds `critical` for its
        // principal and a scan's Standard above its default of Bulk only where it holds `standard` or `critical`,
        // beside the arrival it was stamped with as it was drained
        let placement = msg.placement(|level| self.admits_level(&msg, level));
        let arrived = self.arrival(&msg);
        self.inbox.push((arrived, msg), placement);
    }

    /// Stamp a message with its arrival as it is drained from this shard's mesh
    ///
    /// A client's bundle, page of a scan or object operation is minted its attempt here, in the order its connection's
    /// relay sent it, and a client's cancel takes as its bound every attempt minted so far. So a cancel covers exactly
    /// the arrivals its relay read before it, whatever order the inbox's levels then take them in: a bundle it names
    /// that waits at a lower level is still covered when its turn comes, and a retry sent after it, taken ahead of it
    /// at a higher level, never is
    /// ([Resolved #511](../../../docs/src/appendix/resolved/cancel-bounded-at-arrival.md)). Anything else is
    /// stamped zero, an attempt nothing covers.
    ///
    /// # Arguments
    ///
    /// * `msg` - The message drained
    fn arrival(&mut self, msg: &ServerMsg<D>) -> u64 {
        match msg {
            // a client's arrival, minted its attempt in the order its relay read it
            ServerMsg::Client { .. } | ServerMsg::ScanFrame { .. } | ServerMsg::Object { .. } => {
                let attempt = self.next_attempt;
                self.next_attempt += 1;
                attempt
            }
            // a client's cancel, bounded by every attempt minted before it; a peer's names its own bound
            ServerMsg::Cancel { before: None, .. } => self.next_attempt,
            // nothing else is covered by a cancel
            _ => 0,
        }
    }

    /// This shard's next message, by level
    ///
    /// What the mesh holds is drained into the inbox, at most what it held as the drain began so a mesh filled as fast
    /// as it is read never holds the loop here, and the head of the highest level holding one is taken, or a lower
    /// level's once its bound is due. A message that came alone, with nothing held, is taken as it came and never
    /// queued, so a loop that keeps up pays a length check a message
    /// ([F174](../../../docs/src/features/latency-levels-in-the-shard.md)).
    ///
    /// Each comes with its arrival, the attempt or bound it was stamped with as it was drained
    /// ([Resolved #511](../../../docs/src/appendix/resolved/cancel-bounded-at-arrival.md)).
    ///
    /// # Errors
    ///
    /// This shard's mesh closed.
    async fn next_message(&mut self) -> Result<(ServerMsg<D>, Option<inbox::Taken>, u64), ServerError>
    where
        for<'b> <<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds as Archive>::Archived:
            CheckBytes<Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>>,
    {
        loop {
            // with nothing held, wait for a message, and take one that came alone as it came, stamped as it is
            if self.inbox.is_empty() {
                let msg = self.shard_local_rx.recv().await?;
                if self.shard_local_rx.is_empty() {
                    let arrived = self.arrival(&msg);
                    return Ok((msg, None, arrived));
                }
                self.hold(msg);
            }
            // then what came behind it, as much as the mesh holds now and no more
            for _ in 0..self.shard_local_rx.len() {
                match self.shard_local_rx.try_recv()? {
                    Some(msg) => self.hold(msg),
                    None => break,
                }
            }
            // a partition read's answer a request parked on since it was held waits at that request's level now
            // ([Resolved #514](../../../docs/src/appendix/resolved/waits-raised-to-their-waiters.md))
            if inbox::take_raised() {
                self.inbox.raise(|(_, msg)| msg.load_level());
            }
            // the highest level's head, or a lower level's whose bound is due; nothing when all that was drained was a
            // connection's opening, handled as it came, and the loop waits again
            if let Some(((arrived, msg), taken)) = self.inbox.pop(std::time::Instant::now) {
                return Ok((msg, Some(taken), arrived));
            }
        }
    }

    /// Start handling queries from users
    ///
    /// # Arguments
    ///
    /// * `mesh_rx` - The glommio channel to receive node local messages on
    ///
    /// # Errors
    ///
    /// This wil return an error if a message cannot be sent to a coordinator or if a query fails
    #[allow(clippy::future_not_send)]
    pub async fn start<'a>(
        mut self,
        should_shutdown: Arc<AtomicBool>,
        events: &std::sync::mpsc::Sender<ShardEvent>,
    ) -> Result<(), ServerError>
    where
        for<'b> <<<D as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds as Archive>::Archived:
            CheckBytes<
                Strategy<Validator<ArchiveValidator<'b>, SharedValidator>, rkyv::rancor::Error>,
            >,
    {
        // initalize this shard
        self.init(should_shutdown).await?;
        // tell every shard of this shard's object lane, before any object task can send a query
        // on it: the mesh is in order, so every query the lane's tasks route reaches a shard
        // after this does, and its answers have somewhere to go
        // ([F80](../../../docs/src/features/object-wire.md))
        let lane = ServerMsg::NewClient {
            client: self.meta_client.id,
            client_tx: self.meta_client.tx.clone(),
            // the node's own lane holds nobody to the grants, and names no level
            principal: None,
        };
        self.comms.broadcast(&lane).await?;
        if let Some(rx) = self.meta_client_rx.take() {
            glommio::spawn_local(self.meta_client.clone().demux(rx)).detach();
        }
        // one shard of the node asks the rows of the stages its slices' stagers left (F86)
        if self.shard_id == 0 {
            glommio::spawn_local(objects::decide::poll::<D>(
                self.meta_client.clone(),
                self.shard_local_tx.clone(),
                self.map.clone(),
                self.object_store.clone(),
                self.conf.storage.object_timings.decide_after.duration(),
                self.conf.networking.query_deadline.duration() + OBJECT_QUERY_SLACK,
            ))
            .detach();
        }
        // every shard rebuilds what the missed records of the stripe groups it leads name, unless
        // a test turned recovery off (F88)
        if self.conf.storage.object_timings.recovery {
            glommio::spawn_local(objects::recover::poll::<D>(
                self.meta_client.clone(),
                self.shard_local_tx.clone(),
                self.map.clone(),
                self.object_store.clone(),
                self.conf.storage.object_timings.recovery_poll.duration(),
                self.conf.storage.object_timings.recovery_inflight,
                self.conf.networking.query_deadline.duration() + OBJECT_QUERY_SLACK,
            ))
            .detach();
        }
        // and scrubs the placement groups of the stripe groups it leads, on a cluster node, unless
        // a node turned scrubs off (F89)
        if let (true, Some(_)) = (self.conf.storage.object_timings.scrub, self.control.as_ref()) {
            glommio::spawn_local(objects::scrub::poll::<D>(
                self.meta_client.clone(),
                self.shard_local_tx.clone(),
                self.map.clone(),
                self.object_store.clone(),
                self.conf.storage.object_timings.scrub_poll.duration(),
                self.conf.storage.object_timings.scrub_inflight,
                self.conf.storage.object_timings.decide_after.duration(),
                self.conf.networking.query_deadline.duration() + OBJECT_QUERY_SLACK,
            ))
            .detach();
        }
        // and reclaims what nothing refers to in the object groups it leads, or the tablets it
        // hosts on a standalone node, unless a node turned reclamation off (M20)
        if self.conf.storage.object_timings.reclaim {
            glommio::spawn_local(objects::reclaim::poll::<D>(
                self.meta_client.clone(),
                self.shard_local_tx.clone(),
                self.map.clone(),
                self.object_store.clone(),
                // a node that names an object cpu waits for its store, and one that names none
                // reclaims at once what needs no store (item 426)
                !self.conf.resources.object_cpus.is_empty(),
                // one shard a node sweeps the node's slices of stray groups (item 253)
                self.shard_id == 0,
                self.conf.storage.object_timings.reclaim_poll.duration(),
                self.conf.storage.object_timings.reclaim_grace.duration(),
                self.conf.networking.query_deadline.duration() + OBJECT_QUERY_SLACK,
            ))
            .detach();
        }
        // and moves the placement groups of the stripe groups it leads to their pools' targets,
        // on a cluster node, with recovery on (F88)
        if let (true, Some(control)) = (self.conf.storage.object_timings.recovery, self.control.clone()) {
            glommio::spawn_local(objects::moves::poll::<D>(
                self.meta_client.clone(),
                self.shard_local_tx.clone(),
                self.map.clone(),
                self.object_store.clone(),
                control,
                self.conf.storage.object_timings.recovery_poll.duration(),
                self.conf.storage.object_timings.moves_inflight,
                self.conf.networking.query_deadline.duration() + OBJECT_QUERY_SLACK,
                self.conf
                    .storage
                    .object_timings
                    .reclaim
                    .then(|| self.conf.storage.object_timings.reclaim_grace.duration()),
            ))
            .detach();
        }
        // tell the pool we are answering, and on which address
        //
        // `init` bound the listener, so `bound` is set by now; a shard with no address after
        // that is a bug in `spawn_client_listener` rather than a state to report
        let addr = self
            .bound
            .ok_or_else(|| ServerError::GlommioGeneric("shard ready without a listener".into()))?;
        // what this shard's rows hold as it starts, which the pool judges the node's floor by once
        // every shard is ready (item 338)
        self.publish_rows();
        // the pool may have stopped listening for events, which is not this shard's problem
        let _ = events.send(ShardEvent::Ready {
            shard: self.shard_id,
            addr,
        });
        // the loop profile's last mark, in a `loop-profile` build: each phase of the loop is counted
        // from it to its own end (O140)
        #[cfg(feature = "loop-profile")]
        let mut profiled = std::time::Instant::now();
        // keep handling messages until we get a shutdown command
        loop {
            // the executor's other tasks run once this loop's slice is spent, between two
            // messages: a burst of thousands of queued messages otherwise held every lane, group
            // and timer of this executor for the whole burst, and its peers judged it silent
            // (item 284); and once its poll budget has passed since the executor last polled its rings,
            // so a burst never holds its intent logs' writes and syncs, its relays or its timers past
            // it: its queue's preempt timer is 100 ms, which in a burst each step of a write's log
            // waited out ([Resolved #547](../../../docs/src/appendix/resolved/log-io-held-by-a-burst.md))
            match self.loop_poll_budget {
                Some(budget) => glommio::yield_if_past(budget).await,
                None => glommio::yield_if_needed().await,
            }
            #[cfg(feature = "loop-profile")]
            self.loop_profile.mark("loop:yield", &mut profiled);
            // the second inbox's steps, while no message waits, or one ahead of a waiting message
            // once its bound is due, so a shard never idle cannot starve a scan for ever (F117);
            // the queue's length is read first, so an empty one costs one check a message
            while !self.idle.is_empty() && !crate::server::faults::idle_steps_held() {
                // a test may have every step taken as a busy loop's, a message always waiting (O174)
                let forced = !self.shard_local_rx.is_empty()
                    || !self.inbox.is_empty()
                    || crate::server::faults::idle_steps_forced();
                if forced && !self.idle.forced_due(std::time::Instant::now()) {
                    break;
                }
                // a test may hold the inbox's encode steps once a count of them ran (M23)
                if self.idle.front_is_encode() && !crate::server::faults::encode_step_runs() {
                    break;
                }
                let Some(step) = self.idle.pop() else {
                    break;
                };
                let started = std::time::Instant::now();
                match step {
                    idle::IdleStep::Capture(queued) => self.capture_queued(*queued),
                    idle::IdleStep::Encode(ask) => self.encode_step(*ask),
                    idle::IdleStep::MarkEvictable {
                        table,
                        generation,
                        partitions,
                    } => self.mark_evictable_step(table, generation, partitions),
                    idle::IdleStep::Report => self.report_step(),
                    // a compactor gone stops the shard, as an awaited send's failure did (O200)
                    idle::IdleStep::Handoff => self.handoff_step()?,
                }
                self.idle.ran(started.elapsed(), forced, std::time::Instant::now());
                glommio::yield_if_needed().await;
                // a forced step is one, and then the message it ran ahead of
                if forced {
                    break;
                }
            }
            #[cfg(feature = "loop-profile")]
            self.loop_profile.mark("loop:idle-steps", &mut profiled);
            // a scan place freed by the last message or a step, a walk's among them, goes to the page
            // waiting for one in this shard's queue before the loop waits again; most often none waits
            // ([O198](../../../docs/src/appendix/optimizations.md#o198-a-page-past-a-shards-scan-places-waits-on-the-shard))
            if self.walks.any_queued() {
                self.place_next();
            }
            // the next message by level: what our mesh holds is drained into the inbox and the highest level's head
            // taken, or a lower level's once its bound is due; one that came alone is taken as it came (F174)
            let (msg, taken, arrived) = self.next_message().await?;
            // a message taken at Critical has its staged writes written out after it, never batched behind
            // the flush interval ([Resolved #547](../../../docs/src/appendix/resolved/log-io-held-by-a-burst.md))
            let critical = taken
                .as_ref()
                .is_some_and(|taken| matches!(taken.level, inbox::QueueLevel::Critical));
            // a message taken ahead of a higher level is timed, which spaces its level's next one
            let forced_at = taken
                .filter(|taken| taken.forced)
                .map(|taken| (taken, std::time::Instant::now()));
            // the wait for it is the loop's own idle time, and how long what it carries waited (O140)
            #[cfg(feature = "loop-profile")]
            let kind = {
                self.loop_profile.mark("loop:waiting", &mut profiled);
                match &msg {
                    ServerMsg::Client { base, .. } => {
                        let waited = Stamp::now().since(*base);
                        self.loop_profile.count("wait:client", std::time::Duration::from_nanos(waited));
                    }
                    ServerMsg::Query { meta, .. } => {
                        self.loop_profile.count("wait:query", meta.queued.elapsed());
                    }
                    _ => (),
                }
                msg.profile_kind()
            };
            // a test can have this loop take longer over each message, as a loaded host does
            if let Some(slower) = crate::server::objects::faults::message_slowed() {
                std::thread::sleep(slower);
            }
            // handle this message
            match msg {
                // a newer map from the control plane
                ServerMsg::Map(map) => self.install_map(map).await?,
                // a test asked this shard to die
                ServerMsg::Fail => {
                    return Err(ServerError::GlommioGeneric(format!(
                        "shard {} failed on request",
                        self.shard_id
                    )));
                }
                // Add this new client to our client map, taken as it came with nothing held (F174)
                ServerMsg::NewClient {
                    client,
                    client_tx,
                    principal,
                } => self.new_client(client, client_tx, principal),
                // a client has gone away, so drop the channel every shard was holding for it
                //
                // without this every shard kept every connection's channel until the process
                // ended ([Resolved #32](../../../docs/src/appendix/resolved/disconnected-client-cleanup.md))
                ServerMsg::ClientGone { client, .. } => {
                    self.client_map.remove(&client);
                    self.principals.remove(&client);
                    self.refused_clients.remove(&client);
                    self.subscribed.remove(&client);
                    // and the gathers it was waiting on, which nobody will read now
                    self.gathering.forget_client(client);
                    // and the pages of a scan it had in flight, which stop at their next step (F144)
                    self.walks.forget_served(client);
                    // and the cancels it sent, which can stop nothing more (F75)
                    self.comms.cancels().forget_client(client);
                    // and its scans, listed no longer than their pages take to stop (F192)
                    self.comms.running().forget_client(client);
                }
                // a client cancelled a bundle, or a peer cancelled shares it forwarded here
                ServerMsg::Cancel {
                    client,
                    bundle,
                    before,
                } => self.handle_cancel(client, bundle, before, arrived).await,
                // a client asked for the topology and every change to it
                ServerMsg::Subscribe { client } => self.subscribe(client),
                // a client sent an admin request over its connection
                ServerMsg::Admin {
                    client,
                    id,
                    principal,
                    request,
                } => self.handle_admin(client, id, principal, request),
                // a page of a walk of a tablet this node hosts, and one whose reads have landed
                ServerMsg::Walk(call) => self.handle_walk(*call),
                // a page of a scan over some of this node's tablets, and one whose task has ended
                ServerMsg::Scan(call) => self.handle_scan(*call),
                ServerMsg::Scanned(scanned) => self.handle_scanned(*scanned),
                ServerMsg::Walked {
                    call,
                    outcome,
                    read,
                    holds,
                } => {
                    self.handle_walked(call, outcome, read, holds).await?;
                }
                // a planned page's partition: a scan's encoded as a step of the second inbox, and a
                // driver's now, in order with what is queued beside it, so recovery never waits for
                // the loop to go idle (M23)
                ServerMsg::EncodeStep(ask) => match ask.class {
                    crate::shared::protocol::admin::WalkClass::Driver => self.encode_step(*ask),
                    crate::shared::protocol::admin::WalkClass::Scan => self.idle.push(idle::IdleStep::Encode(ask)),
                },
                // Handle this client query
                ServerMsg::Client {
                    peer,
                    span,
                    data,
                    base,
                    options,
                    latency,
                } => self.handle_client(peer, span, data, base, options, latency, arrived).await?,
                // route a bundle an object task built, past the front door (F80)
                ServerMsg::Internal {
                    client,
                    span,
                    body,
                    options,
                    latency,
                } => self.handle_internal(client, span, body, options, latency).await?,
                // answer a page of a scan a connection read, and forget one answered (F144)
                ServerMsg::ScanFrame { client, span, page } => {
                    self.handle_scan_frame(client, span, *page, arrived).await;
                }
                ServerMsg::ScanServed(served) => self.handle_scan_served(&served),
                // the shard an admin request reached asks what this one's split reads are, or stops one (F192)
                ServerMsg::Running(call) => self.handle_running(*call).await?,
                // or for a table's largest or busiest partitions, as does this shard's own work for one (F193)
                ServerMsg::Partitions(call) => self.handle_partitions(*call)?,
                // or what this shard holds and counts, for a standalone node's figures (F182)
                ServerMsg::Figures(reply) => self.handle_figures(&reply),
                // start an object operation a connection read (F80)
                ServerMsg::Object {
                    client,
                    span,
                    op,
                    data,
                    hold,
                    stream,
                } => self.handle_object(client, span, *op, data, hold, stream, arrived).await,
                // handle this query from the user, reading it out of the bundle it arrived in
                ServerMsg::Query {
                    meta,
                    body,
                    offset,
                    keys,
                } => self.handle_query(meta, &body, offset, keys).await?,
                // run this query again now that the partition it waited on has been read
                ServerMsg::Released { meta, query } => self.handle_released(meta, query).await?,
                // collect this shards share of a query we split across shards
                ServerMsg::Gathered {
                    meta,
                    response,
                    failed,
                } => self.handle_gathered(meta, response, failed).await?,
                // load this partition from disk
                ServerMsg::Partition(loaded) => {
                    let (table, partition_id) = (loaded.table, loaded.loaded.partition_id);
                    self.tables
                        .load_partition(loaded, &self.shard_local_tx)
                        .await?;
                    // an apply batch waiting on this read carries on
                    self.resume_parked(table, partition_id, false).await?;
                }
                // this partition could not be read, so release the queries waiting on it
                ServerMsg::PartitionLoadFailed {
                    span,
                    table,
                    partition_id,
                    error,
                    ..
                } => {
                    let failed = error.is_some();
                    // a record that failed its checksum quarantines the copy it belongs to,
                    // before the queries parked on it hear why
                    // ([F44](../../../docs/src/features/repair.md))
                    if error
                        .as_ref()
                        .is_some_and(|error| error.code == ErrorCode::CorruptArchive.as_u16())
                    {
                        self.quarantine_for_checksum(table, partition_id).await;
                    }
                    // a record whose archive is gone is lost to this copy, which found that out
                    // itself, as a stall does: quarantined as unreadable, so its group's leader
                    // repairs it from a peer with no operator
                    // ([Resolved #363](../../../docs/src/appendix/resolved/lost-archive-repaired.md))
                    if error
                        .as_ref()
                        .is_some_and(|error| error.code == ErrorCode::ArchiveMissing.as_u16())
                    {
                        self.quarantine_partition(
                            table,
                            partition_id,
                            crate::server::control::repair::QuarantineReason::Unreadable,
                        )
                        .await;
                    }
                    self.tables
                        .fail_partition(
                            table,
                            partition_id,
                            // the read that gave up, which every query it releases is linked to
                            &span,
                            error,
                            &self.shard_local_tx,
                        )
                        .await?;
                    // an apply batch waiting on this read carries on, or the shard cannot
                    self.resume_parked(table, partition_id, failed).await?;
                }
                // Inform a table that some of its data has been flushed to storage
                // this carries no position, it only tells us a durable watermark may
                // have moved, so the work happens in handle_flushed below
                ServerMsg::DataFlushed => self.data_flushed = true,
                // Mark some partitions as evictable
                ServerMsg::MarkEvictable {
                    generation,
                    table,
                    partitions,
                    ..
                } => {
                    // how many partitions the marking walks, in an attribution build (O159)
                    #[cfg(feature = "loop-profile")]
                    self.loop_profile
                        .count_value("count:evictable-partitions", partitions.len() as u64);
                    // a chunk now and the rest a chunk a step of the second inbox
                    crate::server::faults::count_marking(partitions.len());
                    self.mark_evictable_step(table, generation, partitions);
                }
                // a bundle forwarded by another node, which this shard accepted and now routes
                ServerMsg::Forward {
                    conn,
                    origin,
                    preamble,
                    entries,
                    data,
                    base,
                    named,
                } => {
                    // a bundle of a build before item 453 is refused by name, never read as this build's
                    if named {
                        self.handle_forward(conn, origin, preamble, entries, data, base)
                            .await?
                    } else {
                        self.refuse_forward(conn, origin, &preamble, &entries, base, UNNAMED_FORWARD)
                            .await?
                    }
                }
                // something a peer link this shard owns learned
                ServerMsg::Peer(event) => self.handle_peer_event(event).await?,
                // drive a snapshot stream at a peer, for the bounded-bytes test
                ServerMsg::BulkProbe { node, bytes } => self.probe_bulk(node, bytes),
                // report what this shard's peer links look like
                ServerMsg::Transport(reply) => {
                    let _ = reply.send(self.transport_view());
                }
                // hold the loop, so the queue behind it grows: a test of the admission bound
                ServerMsg::Hold(ms) => {
                    event!(
                        Level::WARN,
                        msg = "holding the shard loop for a test",
                        shard = self.shard_id,
                        ms
                    );
                    glommio::timer::sleep(Duration::from_millis(ms)).await;
                }
                // a test is keeping this queue from draining
                ServerMsg::Busy(until) => {
                    // stand in for a little work, which also lets this shard's relays run
                    glommio::timer::sleep(BUSY_PAUSE).await;
                    // and queue this again behind whatever arrived meanwhile, until it is due
                    if std::time::Instant::now() < until {
                        self.shard_local_tx.send(ServerMsg::Busy(until)).await?;
                    }
                }
                // a tablet group's committed batch, applied here in committed order
                ServerMsg::Apply {
                    group,
                    entries,
                    done,
                } => {
                    self.handle_apply(group, entries, done).await?;
                }
                // a proposal this shard made resolved
                ServerMsg::Proposed {
                    meta,
                    table,
                    tablet,
                    group,
                    outcome,
                    bytes,
                    hop,
                } => {
                    // a write proposed through a leader on another node took a hop a client
                    // routing by topology would not have needed (F74)
                    let leader = hop
                        .map(|leader| leader.node)
                        .filter(|leader| *leader != self.node_id());
                    if leader.is_some() {
                        self.hops.proposals_hopped = self.hops.proposals_hopped.saturating_add(1);
                    }
                    self.answer_proposal(meta, table, tablet, group, outcome, bytes, leader)
                        .await?
                }
                // a read's waits are done, so it runs now
                ServerMsg::ReadReady {
                    meta,
                    query,
                    span,
                    gathered_meta,
                    outcome,
                } => {
                    self.handle_read_ready(meta, query, span, gathered_meta, outcome)
                        .await?
                }
                // a peer's replication request for a group this shard hosts
                ServerMsg::Replication {
                    origin,
                    head,
                    payload,
                    version,
                    reply,
                } => self.handle_replication(origin, head, payload, version, reply),
                // a replication lane another executor accepted for a slot this shard hosts (F84)
                ServerMsg::AdoptLane(lane) => self.adopt_lane(lane),
                // a group's handle, from the task that built it
                ServerMsg::GroupUp { group, raft } => self.handle_group_up(group, raft).await?,
                ServerMsg::GroupStopped { group } => self.handle_group_stopped(group).await?,
                // every group is down: the shutdown that asked for it can finish
                ServerMsg::GroupsDown => break,
                // the led groups have been handed off, so the groups can stop now
                ServerMsg::HandedOff => {
                    self.stop_groups_now();
                }
                // the WAL sealed a segment, which may be resolved already
                ServerMsg::WalSealed { generation } => {
                    event!(Level::DEBUG, msg = "the wal sealed a segment", generation);
                    // its parts counted under its own names, never the sweeps' between messages (O160)
                    self.sweep_segments(
                        #[cfg(feature = "loop-profile")]
                        groups::SweepKinds::SEALED,
                    )
                    .await?;
                }
                // a table's compactor finished a segment
                ServerMsg::SegmentCompacted { table, generation } => {
                    self.handle_segment_compacted(table, generation);
                }
                // the checkpoint file landed
                ServerMsg::BuildSnapshot {
                    group,
                    at_least,
                    reply,
                } => self.handle_build_snapshot(group, at_least, reply).await?,
                ServerMsg::SnapshotBuilt { group, outcome } => {
                    self.handle_snapshot_built(group, outcome).await?
                }
                ServerMsg::InstallSnapshot {
                    group,
                    path,
                    manifest,
                    meta,
                    done,
                } => {
                    self.handle_install_snapshot(group, path, manifest, meta, done)
                        .await?
                }
                ServerMsg::SnapshotInstalled {
                    table,
                    group,
                    outcome,
                } => {
                    self.handle_snapshot_installed(table, group, outcome)
                        .await?;
                }
                ServerMsg::SnapshotRecords { group, outcome } => {
                    self.handle_snapshot_records(group, outcome).await?
                }
                ServerMsg::PlacementRead {
                    table,
                    tablet,
                    keys,
                    reply,
                } => self.handle_placement_read(table, tablet, keys, reply),
                ServerMsg::RecoveryWork { reply } => {
                    let _ = reply.send(self.recovery_work());
                }
                ServerMsg::LedStripes { reply } => {
                    let _ = reply.send(self.led_stripes());
                }
                ServerMsg::ScrubGroups { reply } => {
                    let _ = reply.send(self.scrub_groups());
                }
                ServerMsg::ReclaimTargets { reply } => {
                    let _ = reply.send(self.reclaim_targets());
                }
                ServerMsg::PlacementPropose {
                    table,
                    command,
                    reply,
                } => self.propose_placement(table, command, reply),
                ServerMsg::SnapshotCleaned { group, outcome } => {
                    self.handle_snapshot_cleaned(group, outcome)
                }
                ServerMsg::Digested {
                    group,
                    op,
                    index,
                    outcome,
                } => self.handle_digested(group, op, index, outcome),
                // an archive compaction left a corrupt record where it was: the copy holding
                // it is quarantined, as a read that met it would have
                // what a probe of the groups' cores found, off the loop (item 352)
                ServerMsg::CoresProbed { dead, took } => self.cores_probed(dead, took),
                ServerMsg::CorruptRecord {
                    table,
                    partition,
                    unreadable,
                } => {
                    let reason = if unreadable {
                        crate::server::control::repair::QuarantineReason::Unreadable
                    } else {
                        crate::server::control::repair::QuarantineReason::Checksum
                    };
                    self.quarantine_partition(table, partition, reason).await;
                }
                // a compaction met records whose archive is gone: each partition's copy is
                // quarantined as unreadable, which its leader repairs without an operator
                // ([Resolved #363](../../../docs/src/appendix/resolved/lost-archive-repaired.md))
                ServerMsg::LostRecords { table, partitions } => {
                    for partition in partitions {
                        self.quarantine_partition(
                            table,
                            partition,
                            crate::server::control::repair::QuarantineReason::Unreadable,
                        )
                        .await;
                    }
                }
                ServerMsg::Quarantine {
                    group,
                    action,
                    reply,
                } => self.handle_quarantine(group, action, reply).await,
                ServerMsg::RepairDone { op, group, phase } => {
                    self.handle_repair_done(op, group, phase)
                }
                // an answer to this shard's ask for a stalled member's repair, so the next is asked
                // ([Resolved #469](../../../docs/src/appendix/resolved/stalled-copies-asked-in-turn.md))
                ServerMsg::StallRepairAnswered {
                    group,
                    floor,
                    stale,
                } => self.handle_stall_repair_answered(group, floor, stale),
                // a backup driver or a restore driver finished with a group
                // ([F49](../../../docs/src/features/backup-and-recovery.md))
                ServerMsg::BackupDone { op, group, phase, retry } => {
                    self.handle_backup_done(op, group, phase, retry)
                }
                ServerMsg::RestoreDone {
                    op,
                    group,
                    generation,
                    phase,
                    attempts,
                    installed,
                    taken_over,
                } => self.handle_restore_done(
                    op, group, generation, phase, attempts, installed, taken_over,
                ),
                // an archive's restore driver finished with it (F93)
                ServerMsg::ArchiveDone {
                    op,
                    archive,
                    committed,
                } => self.handle_archive_done(op, archive, committed),
                // a driver asking for a group's current handle, after a restart it caused
                ServerMsg::GroupHandle { group, reply } => {
                    let handle = self
                        .replication
                        .as_ref()
                        .and_then(|replication| replication.groups.get(&group))
                        .and_then(|slot| slot.raft.clone().map(|raft| (raft, slot.state.clone())));
                    let _ = reply.send(handle);
                }
                ServerMsg::MoveDone {
                    op,
                    group,
                    progress,
                } => self.handle_move_done(op, group, progress),
                ServerMsg::TabletsDropped { group, outcome, .. } => {
                    self.handle_tablets_dropped(group, outcome).await?
                }
                ServerMsg::RepairInstall {
                    group,
                    path,
                    manifest,
                    reply,
                } => {
                    let outcome = self.restart_group_for_install(group, path, manifest);
                    let _ = reply.send(outcome);
                }
                ServerMsg::RepairRotate { reply } => {
                    if let Some(replication) = self.replication.as_mut() {
                        replication.wal.rotate();
                        let _ = replication.wal.flush().await;
                    }
                    self.sweep_segments(
                        #[cfg(feature = "loop-profile")]
                        groups::SweepKinds::BETWEEN,
                    )
                    .await?;
                    let _ = reply.send(());
                }
                ServerMsg::SnapshotBytes {
                    node,
                    stream,
                    offset,
                    bytes,
                } => {
                    self.handle_snapshot_bytes(node, stream, offset, bytes);
                }
                ServerMsg::BulkLaneEnded { node } => self.handle_bulk_lane_ended(node),
                ServerMsg::CheckpointWritten {
                    version,
                    outcome,
                    #[cfg(feature = "loop-profile")]
                    steps,
                } => {
                    self.handle_checkpoint_written(
                        version,
                        outcome,
                        #[cfg(feature = "loop-profile")]
                        steps,
                    )?;
                }
                // report what this shard's groups look like
                ServerMsg::ReplicationView(reply) => {
                    let _ = reply.send(self.replication_report());
                }
                // drive a replication verb, for the fixture
                ServerMsg::ReplicationVerb { verb, reply } => {
                    self.handle_replication_verb(verb, reply).await?;
                }
                // drive a read verb, for the fixture
                ServerMsg::ReadVerb { verb, reply } => {
                    let answer = self.handle_read_verb(verb);
                    let _ = reply.send(answer);
                }
                // the hold on this shard's shares ran out
                ServerMsg::ReleaseHeld => self.release_held().await?,
                // shutdown this shard
                ServerMsg::Shutdown => {
                    // signal all of our loaders to shutdown
                    for (_, (loader_tx, _)) in &self.loader_channels {
                        // signal this loader to shutdown
                        loader_tx.send(LoaderMsg::Shutdown).await?;
                    }
                    // hand this threads buffered stage records over before it goes away
                    //
                    // records are handed over in batches as the run proceeds, so this only
                    // covers the tail sitting below that batch size. Without it the last
                    // few thousand queries of a run would be missing from the profile.
                    stage_profile::flush();
                    // a scan's pages still waiting for their capture are refused, never captured
                    // by a shard that is stopping (F117)
                    let waiting: Vec<_> = self.idle.drain().collect();
                    for step in waiting {
                        match step {
                            idle::IdleStep::Capture(queued) => self.refuse_queued(*queued),
                            // a dropped ask fails its page, which a stopping shard refuses anyway
                            idle::IdleStep::Encode(ask) => drop(ask),
                            // a stopping shard evicts nothing, so its marking is left
                            idle::IdleStep::MarkEvictable { .. } => (),
                            // nor reports its groups again
                            idle::IdleStep::Report => (),
                            // nor hands a segment on: a restart hands it whole again, since every
                            // sealed segment then looks unhanded (O200)
                            idle::IdleStep::Handoff => (),
                        }
                    }
                    // and the tablets captured ahead of their walks are let go, read by no walk (O174)
                    self.walks.drop_every_ahead();
                    // the tablet groups stop first, on a task that posts back when they are
                    // down; the loop keeps applying for them until then, since a group mid
                    // apply has to hear the batch is through before it can stop
                    // ([F40](../../../docs/src/features/replication.md))
                    if self.stop_groups() {
                        continue;
                    }
                    break;
                }
            }
            // what a message taken ahead of a higher level held the loop for spaces its level's next one (F174)
            if let Some((taken, at)) = forced_at {
                self.inbox.ran(taken, at.elapsed());
            }
            #[cfg(feature = "loop-profile")]
            self.loop_profile.mark(kind, &mut profiled);
            // the groups' cores probed on a task of their own, at most once a second: never after
            // every applied batch, and never awaited here (item 352)
            if self
                .replication
                .as_ref()
                .is_some_and(|replication| replication.probe_due)
            {
                self.probe_cores();
            }
            // a sealed or applied segment is judged between two messages
            if self
                .replication
                .as_ref()
                .is_some_and(|replication| replication.sweep_due)
            {
                self.sweep_segments(
                    #[cfg(feature = "loop-profile")]
                    groups::SweepKinds::BETWEEN,
                )
                .await?;
                // a WAL that could not be written takes nothing more, and what it holds past its
                // durable watermark is unknown: the shard stops, the node with it, and a restart
                // recovers from what is on disk rather than serving on as copies that take
                // nothing ([Resolved #156](../../../docs/src/appendix/resolved/wal-failure-stops-the-node.md))
                if let Some(error) = self
                    .replication
                    .as_ref()
                    .and_then(|replication| replication.wal.failure())
                {
                    event!(Level::ERROR, msg = "this shard's wal could not be written; stopping", shard = self.shard_id, %error);
                    return Err(ServerError::ShardFailed {
                        shard: self.shard_id,
                        error: format!("the shard's wal could not be written: {error}"),
                    });
                }
            }
            #[cfg(feature = "loop-profile")]
            self.loop_profile.mark("loop:sweep", &mut profiled);
            // write out every table's staged writes when our queue drains, which batches the
            // writes that arrived together, or when a queue that never drains has kept them
            // waiting past their bound; the clock is only read while the queue is busy
            // ([Resolved #36](../../../docs/src/appendix/resolved/staged-tail-deadline.md))
            // the queue is the mesh and what the loop drained from it alike (F174); and after a message taken at
            // Critical, whose write is never batched behind the interval
            // ([Resolved #547](../../../docs/src/appendix/resolved/log-io-held-by-a-burst.md))
            if critical
                || (self.shard_local_rx.is_empty() && self.inbox.is_empty())
                || self.last_flush.elapsed() >= self.flush_interval
            {
                self.tables.flush().await?;
                self.last_flush = std::time::Instant::now();
            }
            #[cfg(feature = "loop-profile")]
            self.loop_profile.mark("loop:flush", &mut profiled);
            // sweep our tables only when that sweep could do something
            //
            // a response can only be released once a write has landed, and every landed
            // write sends us a DataFlushed; a rotation is only due once a log has grown
            // past its size, which the tables can answer without touching storage. If
            // neither holds then the sweep would walk every table to learn nothing
            if self.data_flushed || self.tables.compaction_due() {
                // check for any flushed response to handle
                self.handle_flushed().await?;
            }
            #[cfg(feature = "loop-profile")]
            self.loop_profile.mark("loop:flushed", &mut profiled);
            // check if we need to evict any data
            // the rows it caches past its own budget, or the process past the node's
            // ([Resolved #149](../../../docs/src/appendix/resolved/node-memory-budget.md))
            if let Some(pressure) = self.over_memory() {
                // try to evict our least recently used data, counted under what pressed it, unless
                // a test holds evictions so a partition it loaded stays resident (M23)
                if !crate::server::faults::evictions_held() {
                    self.evict_data(pressure).await?;
                }
            }
            #[cfg(feature = "loop-profile")]
            self.loop_profile.mark("loop:memory", &mut profiled);
        }
        // check for any flushed response to handle
        //
        // unconditional on purpose, unlike the call in the loop: shutdown has to drain
        // whatever is still pending whether or not a wakeup happened to arrive for it
        self.handle_flushed().await?;
        // the WAL closes once every group is down, and before the tables
        self.close_replication().await;
        // shudown our tables
        self.tables.shutdown().await?;
        // shutdown all of our tasks
        shutdown_tasks(self.tasks).await?;
        Ok(())
    }
}

/// The sync senders to every shard's mesh channel, for the pool to push maps through
///
/// One per shard, in shard order. Handed to the control thread inside the map sink, which is
/// why it needs to be `Send`: the mesh's senders already cross threads as [`Comms`] does, and
/// this is the same set of channels under the same argument.
pub struct ShardSenders<S: ShoalDatabase>(pub Vec<kanal::Sender<ServerMsg<S>>>);

// SAFETY: these are the same senders `Comms` carries across the shard threads, and `Comms` is
// `Send` under the same bound; the map they carry is an `Arc<TabletMap>`, which is `Send` and
// `Sync`, and nothing about a `ServerMsg::Map` is executor local
unsafe impl<S: ShoalDatabase> Send for ShardSenders<S> where S::TableNames: Send {}

impl<S: ShoalDatabase> ShardSenders<S> {
    /// Push a map to every shard
    ///
    /// A shard that is gone is one the pool is already reporting dead; its channel is skipped.
    ///
    /// # Arguments
    ///
    /// * `map` - The map to install
    pub fn push_map(&self, map: &Arc<TabletMap>) {
        for tx in &self.0 {
            let _ = tx.try_send(ServerMsg::Map(map.clone()));
        }
    }
}

/// Start a node's shards, one an executor on its cpus
///
/// # Arguments
///
/// * `conf` - The node's config
/// * `cpus` - The cpus its shards run on, one each
/// * `io_workers` - The cpus every shard's io_uring workers and blocking thread run on, or each
///   shard's own cpu when none ([F139](../../../docs/src/features/io-workers-off-the-shards.md))
/// * `hosting` - Which executor hosts each slot and tablet ([F47](../../../docs/src/features/local-rehome.md))
/// * `peer_setup` - What a shard needs to dial and judge peers, on a cluster node
/// * `control_requests` - The control thread's request channel, on a cluster node
/// * `objects` - The pools and bindings a standalone node's file defines
/// * `pool_map` - A standalone node's pool map
/// * `store` - The node's object store, set once it starts after the shards answer (F86)
/// * `scans` - What every shard of the node shares for a scan's pages (F118)
/// * `node_rows` - What every shard of the node holds in rows, one slot a shard (item 338)
#[allow(clippy::too_many_arguments)]
#[cfg_attr(feature = "hotpath", hotpath::measure)]
pub fn start<S: ShoalDatabase>(
    conf: Conf,
    cpus: CpuSet,
    io_workers: Option<CpuSet>,
    hosting: Arc<Hosting>,
    peer_setup: Option<PeerSetup>,
    control_requests: Option<kanal::Sender<crate::server::control::ControlRequest>>,
    objects: Arc<ObjectPolicy>,
    pool_map: crate::shared::poolmap::PoolMap,
    store: Arc<std::sync::OnceLock<crate::server::objects::ObjectStore>>,
    scans: Arc<crate::server::scans::ScanResources>,
    node_rows: Arc<crate::server::memory::NodeRows>,
) -> Result<
    (
        PoolThreadHandles<Result<(), ServerError>>,
        Arc<AtomicBool>,
        std::sync::mpsc::Receiver<ShardEvent>,
        ShardSenders<S>,
    ),
    ServerError,
>
where
    for<'a> <<<S as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds as Archive>::Archived:
        CheckBytes<Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>>,
    [<<<S as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds as Archive>::Archived]:
        DeserializeUnsized<
            [<<S as ShoalDatabase>::ClientType as QuerySupport>::QueryKinds],
            Strategy<rkyv::de::Pool, rkyv::rancor::Error>,
        >,
{
    // we will have one shard per core, which every shard builds its tablet map from
    let shard_count = cpus.len();
    // build our comms object for this nodes shards
    let comms = Comms::<S>::with_capacity(shard_count);
    // An atomic bool used to signal that shards should exit
    let should_shutdown = Arc::new(AtomicBool::new(false));
    // A counter to assign shard IDs starting from zero, independent of executor IDs
    let shard_counter = Arc::new(AtomicUsize::new(0));
    // the channel every shard reports its readiness or death on
    let (events, event_rx) = std::sync::mpsc::channel();
    // setup our executor
    let mut executor_builder =
        LocalExecutorPoolBuilder::new(PoolPlacement::MaxSpread(shard_count, Some(cpus)));
    // every shard's io_uring workers, which run each WAL batch's sync, and its blocking thread, which
    // runs its renames and removes, off the shards' cpus where the node names where (O147, O170)
    if let Some(set) = io_workers {
        executor_builder = executor_builder
            .io_worker_cpus(set.clone())
            .blocking_thread_pool_placement(PoolPlacement::Custom(vec![set]));
    }
    // a standalone node's pool map, which every shard's map carries (F85)
    let pool_map = Arc::new(pool_map);
    // build and spawn our shards on all of remaining available cores
    let shards = executor_builder.on_all_shards(
        enclose!((comms, should_shutdown, shard_counter, events, hosting, peer_setup, control_requests, objects, pool_map, store, scans, node_rows) move || {
            async move {
                // mint this shards id here rather than in `Shard::new`, so that a failure in
                // there can still be reported under the id it would have had
                let shard_id = shard_counter.fetch_add(1, Ordering::Relaxed);
                // build and run this shard, keeping the outcome so it can be reported first
                let outcome = async {
                    // build an empty shard
                    let shard: Shard<S> =
                        Shard::new(&conf, comms, shard_id, shard_count, hosting.clone(), peer_setup, control_requests.clone(), objects.clone(), pool_map.clone(), store.clone(), scans.clone(), node_rows.clone()).await?;
                    // start this shard
                    shard.start(should_shutdown.clone(), &events).await
                }
                .await;
                // whoever started the pool is told about a death, whether it happened before
                // the shard was ready or after (item 58)
                if let Err(error) = &outcome {
                    // the pool may already be gone, which is not this shard's problem
                    let _ = events.send(ShardEvent::Failed {
                        shard: shard_id,
                        error: format!("{error:?}"),
                    });
                    // and the control plane, so the cluster hears of it too: once per slot
                    // the dead executor hosted, since a slot is what a peer knows this node by
                    // ([F39](../../../docs/src/features/membership.md), [F47](../../../docs/src/features/local-rehome.md))
                    if let Some(control) = &control_requests {
                        let hosted = hosting.slots_by_executor().get(shard_id).cloned().unwrap_or_default();
                        for slot in hosted {
                            let _ = control.send(crate::server::control::ControlRequest::ShardHealth(
                                crate::server::control::ShardHealthEvent {
                                    shard: usize::from(slot),
                                    error: format!("{error:?}"),
                                },
                            ));
                        }
                    }
                }
                outcome
            }
        }),
    )?;
    // a sync sender to every shard's mesh channel, so the pool (which is on no executor) can
    // ask shard 0 for the transport view, drive a bulk probe, and push every map to all of them
    let senders = ShardSenders(
        (0..shard_count)
            .map(|shard| {
                comms
                    .get_shards_channels(shard)
                    .map(|(tx, _)| tx.clone_sync())
            })
            .collect::<Result<Vec<_>, ServerError>>()?,
    );
    Ok((shards, should_shutdown, event_rx, senders))
}

/// The answer to an admin call the control thread did not take
///
/// A full request channel is refused `Shedding`, a definite refusal the client asks again after,
/// and a control thread gone `Unavailable`. A call the full channel dropped used to be taken as
/// asked, and its waiter heard the dropped reply as a deadline missed
/// ([Resolved #489](../../../docs/src/appendix/resolved/full-control-channel-read-as-sent.md)).
///
/// # Arguments
///
/// * `node` - This node
/// * `version` - The topology version this node is at
/// * `why` - Why the control thread did not take the call
fn control_not_taken(node: NodeId, version: u64, why: NotTaken) -> AdminResponse {
    // busy is over capacity now, and gone is no control thread to answer at all
    let code = match why {
        NotTaken::Busy => ErrorCode::Shedding,
        NotTaken::Gone => ErrorCode::Unavailable,
    };
    AdminResponse {
        node,
        topology_version: version,
        outcome: Err(AdminError::new(code, why.to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An admin call the control thread's full channel refused is answered `Shedding` at once
    ///
    /// A refusal the client asks again after, and not that the control thread is gone, which a
    /// closed channel is answered (`Unavailable`); a full channel used to be taken as asked, and
    /// the call answered `Timeout` though no deadline had passed
    /// ([Resolved #489](../../../docs/src/appendix/resolved/full-control-channel-read-as-sent.md)).
    #[test]
    fn a_busy_control_thread_answers_an_admin_call_shedding() {
        let node = NodeId(Uuid::nil());
        // busy: shedding, said so, at the node's version
        let busy = control_not_taken(node, 4, NotTaken::Busy);
        assert_eq!(busy.topology_version, 4);
        let refused = busy.outcome.expect_err("a call not taken is refused");
        assert_eq!(refused.code(), ErrorCode::Shedding);
        assert!(refused.msg.contains("busy"), "a busy refusal says so: {}", refused.msg);
        // gone: unavailable, as it was
        let gone = control_not_taken(node, 4, NotTaken::Gone)
            .outcome
            .expect_err("a call not taken is refused");
        assert_eq!(gone.code(), ErrorCode::Unavailable);
    }

    /// The process's resident memory is read from `statm`, which is what a node's budget is judged by (item 149)
    ///
    /// A shard's own counter saw a hundred megabytes of a node holding nine gigabytes, so a
    /// node's budget is judged against what the kernel says the process holds
    /// ([Resolved #149](../../../docs/src/appendix/resolved/node-memory-budget.md)).
    #[test]
    fn a_nodes_resident_memory_is_read_from_statm() {
        // the second field, in pages
        assert_eq!(
            resident_from_statm("6011045 1309075 5000 1024 0 900000 0\n", 4096),
            Some(1_309_075 * 4096)
        );
        // a line that is not one is nothing, never zero
        assert_eq!(resident_from_statm("", 4096), None);
        assert_eq!(resident_from_statm("12 x", 4096), None);
        // and this process has some
        assert!(process_resident_bytes().is_some_and(|bytes| bytes > 0));
    }

    /// A reply of a kind, with nothing else worth reading
    fn reply(kind: ReplyKind, id: Uuid) -> Reply {
        control_reply(id, kind, b"{}")
    }

    /// A run of topology frames queued to one client is folded to the newest, where the last
    /// one sat, and every answer keeps its place (F39)
    #[test]
    fn topology_frames_fold_to_the_newest_and_answers_keep_their_order() {
        let a = Uuid::new_v4();
        let b = Uuid::new_v4();
        // frames 3, 5 and 4 around two answers: 5 is newest, the last frame sits at index 4
        let mut batch = vec![
            reply(ReplyKind::Topology { version: 3 }, Uuid::nil()),
            reply(ReplyKind::Whole, a),
            reply(ReplyKind::Topology { version: 5 }, Uuid::nil()),
            reply(ReplyKind::Admin, b),
            reply(ReplyKind::Topology { version: 4 }, Uuid::nil()),
            reply(ReplyKind::Whole, a),
        ];
        coalesce_topology(&mut batch);
        let kinds: Vec<ReplyKind> = batch.iter().map(|reply| reply.kind).collect();
        assert_eq!(
            kinds,
            vec![
                ReplyKind::Whole,
                ReplyKind::Admin,
                ReplyKind::Topology { version: 5 },
                ReplyKind::Whole,
            ]
        );
        // a single frame, or none, is left alone
        let mut single = vec![
            reply(ReplyKind::Whole, a),
            reply(ReplyKind::Topology { version: 1 }, Uuid::nil()),
        ];
        coalesce_topology(&mut single);
        assert_eq!(single.len(), 2);
        let mut none = vec![reply(ReplyKind::Whole, a), reply(ReplyKind::Share, b)];
        coalesce_topology(&mut none);
        assert_eq!(none.len(), 2);
    }
}
