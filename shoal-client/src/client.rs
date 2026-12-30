//! The client for a Shoal database

use shoal_channel::KeptReceiver;
use bb8::ManageConnection;
use kanal::{AsyncReceiver, AsyncSender};
use papaya::HashMap;
use rkyv::bytecheck::CheckBytes;
use rkyv::de::Pool;
use rkyv::option::ArchivedOption;
use rkyv::rancor::Strategy;
use rkyv::util::AlignedVec;
use rkyv::validation::archive::ArchiveValidator;
use rkyv::validation::shared::SharedValidator;
use rkyv::validation::Validator;
use rkyv::vec::ArchivedVec;
use rkyv::Archive;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{ErrorKind, IoSlice};
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, ReadBuf};
use tokio::net::tcp::OwnedReadHalf;
use tokio::net::{TcpStream, ToSocketAddrs};
use tokio::task::JoinHandle;

/// How much longer than its own deadline a client waits for a bundle before calling it unknown
///
/// A server answers `Timeout` at the bundle's deadline itself, so a client that waited only as
/// long would turn a definite answer into an unknown one; the slack is for that answer to
/// arrive. Past it the client stops waiting and gives back the waiter, and the outcome is
/// unknown ([F42](../../../docs/src/features/primary-failover.md)).
const DEADLINE_SLACK: Duration = Duration::from_secs(1);

/// The first pause between two tries of a retried bundle
const RETRY_BACKOFF_MIN: Duration = Duration::from_millis(20);

/// The longest pause between two tries of a retried bundle
const RETRY_BACKOFF_MAX: Duration = Duration::from_millis(500);
use tracing::{event, info_span, instrument, Instrument, Level, Span};
// the extension trait that resolves what trace the caller is in, which only exists with a layer
// that can answer the question
#[cfg(feature = "otel")]
use tracing_opentelemetry::OpenTelemetrySpanExt;
use uuid::Uuid;

pub mod builder;
pub(crate) mod cancel;
pub mod at;
mod link;
pub mod messages;
pub mod objects;
pub mod routing;
pub mod partitions;
pub mod running;
pub mod scans;
pub mod steps;
pub mod tls;
pub mod totals;

pub use builder::{Deadlines, PoolConfig, ShoalBuilder, StreamConfig};
use cancel::{Canceller, ConnShared, RecentCancels, ScanPlace, Writers};
use link::{LinkBoard, OpenLink};
pub use link::{LinkFacts, LinkState};
pub use routing::{CopyPath, QueryPath, Routing, TabletPath};
use routing::{LeaderHints, NodePools, Router, Suspects};
use shoal_proto::shared::identity::NodeId;
use shoal_proto::shared::routes::RouteTable;

// the error types are protocol, not transport - `QuerySupport` and `shared::responses` both name
// them, so they cannot live above the crate that defines those
pub use at::At;
pub use messages::SendOptions;
pub use shoal_proto::shared::levels::LatencyLevel;
pub use steps::{KeyRows, KeySteps, KEY_STEP_CHUNK, KEY_STEP_WINDOW};
pub use objects::{BucketHandle, ObjectFile, ObjectInfo, Objects, PutOptions, DEFAULT_OBJECT_RETRY};
pub use shoal_proto::shared::listing::ListedObject;
use messages::{BatchStamps, ClientMsg, ClientStamps, Framing};
pub use shoal_proto::client::{
    ChannelError, ConnectError, Errors, FromShoal, QuerySuceededOpts, ShqlFix, ShqlParseError,
};
use shoal_proto::shared::auth::scram::{ClientStep, ScramClient};
use shoal_proto::shared::auth::{AuthError, Credentials};
use shoal_proto::shared::protocol::admin::{
    self as proto_admin, AdminRequest, AdminResponse, TopologyFrame,
};
use shoal_proto::shared::protocol::auth::{self as proto_auth, AuthMechanism, AuthStatus};
#[cfg(test)]
use shoal_proto::shared::protocol::cancel as cancel_proto;
use shoal_proto::shared::protocol::error::{self, ErrorCode};
pub use shoal_proto::shared::protocol::read::ReadLevel;
use shoal_proto::shared::protocol::read::{self, SessionToken};
use shoal_proto::shared::protocol::stream::{self, Hold, Inbound, Step};
use shoal_proto::shared::protocol::trace::TraceContext;
use shoal_proto::shared::protocol::{self, handshake, Flags, MessageType, ProtocolError};
use shoal_proto::shared::protocol::object::ObjectAnswer;
use shoal_proto::shared::protocol::scan::{self, ScanAnswer};
pub use shoal_proto::shared::queries::Queries;
use shoal_proto::shared::responses::{
    ArchivedResponseError, ArchivedRowGroup, ResponseActionNames,
};
use shoal_proto::shared::tls::{self as shared_tls, TlsClientOptions};
use shoal_proto::shared::traits::{
    ExistsQuery, QuerySupport, RkyvSupport, ShoalQuerySupport, ShoalResponseSupport,
};

/// Takes an admin request's slot out as the request ends, answered or given up
///
/// Its answer is one frame and nothing is cancelled for it, so one that comes later finds no slot and is
/// dropped, as an answer to a bundle nobody waits on is.
struct Untrack<'a> {
    /// The client's slots
    channel_map: &'a HashMap<Uuid, Waiter>,
    /// The request
    id: Uuid,
}

impl Drop for Untrack<'_> {
    /// Take the slot out
    fn drop(&mut self) {
        forget_slot(self.channel_map, &self.id);
    }
}

/// Take a slot out of the client's map, letting go of every connection it holds open
///
/// The map drops what it removes only later, once enough was removed after it, and for a client that is
/// gone never. So whatever a slot holds of a connection goes here, and not as the slot is dropped, or a
/// dropped client's connection stays open for good
/// ([Resolved #565](../../../docs/src/appendix/resolved/dropped-scans-connections.md)).
///
/// # Arguments
///
/// * `channel_map` - The client's slots
/// * `id` - The slot's id
fn forget_slot(channel_map: &HashMap<Uuid, Waiter>, id: &Uuid) {
    if let Some(waiter) = channel_map.pin().remove(id) {
        waiter.owed.let_go();
    }
}

/// Say that a send found nobody left to receive it
///
/// The channel crate's own error type is mapped here rather than through a `From` impl, because
/// [`Errors`] is shared with every peer and must not name the channels this particular client
/// happens to be built on.
///
/// # Arguments
///
/// * `error` - The send failure to describe
fn send_failed(error: kanal::SendError) -> Errors {
    // say which end went away without naming the crate that told us
    Errors::Channel(match error {
        kanal::SendError::Closed => ChannelError::Closed,
        kanal::SendError::ReceiveClosed => ChannelError::ReceiveClosed,
    })
}

/// Say that a receive found nothing left to wait for
///
/// # Arguments
///
/// * `error` - The receive failure to describe
/// Record that a tracked id's bundle was written to a connection and is owed answers there
///
/// [`Shoal::owe`]'s body, which a scan page's front written on a task of its own calls with the
/// client's map (item 394).
///
/// # Arguments
///
/// * `channel_map` - The client's slots
/// * `id` - The tracked id
/// * `conn` - The connection the bundle was written to
/// * `queries` - How many answers it is owed
/// * `tx` - The id's channel, to register it again if its slot is gone
fn owe_in(
    channel_map: &HashMap<Uuid, Waiter>,
    id: &Uuid,
    conn: &ShoalConnection,
    queries: usize,
    tx: &AsyncSender<ClientMsg>,
) {
    let map = channel_map.pin();
    match map.get(id) {
        // the usual case: the waiter `track_response` registered
        Some(waiter) => waiter.owed.written(conn.id, queries, Some(&conn.shared)),
        // a slot that went already is registered again, so what it is owed can fail it
        None => {
            let waiter = Waiter::unwritten(tx.clone());
            waiter.owed.written(conn.id, queries, Some(&conn.shared));
            map.insert(*id, waiter);
        }
    }
}

/// Add a slot to a client's map of slots, a scan page's with what its page holds
///
/// [`Shoal::track_slot`]'s body, which a scan page's front written on a task of its own calls with
/// the client's map and queue (item 394). A page's slot carries the most its answer's body may be,
/// which the reader holds a declared body to before it allocates a byte of it
/// ([item 388](../../../docs/src/appendix/resolved/scan-body-held-to-its-page.md)), and its place on
/// its connection, which the reader gives back as it delivers the answer
/// ([item 386](../../../docs/src/appendix/resolved/scan-pages-held-to-the-bound.md)).
///
/// # Arguments
///
/// * `channel_map` - The client's slots
/// * `queue_rx` - The channel pairs given back
/// * `queue_tx` - Where a pair is given back
/// * `query_id` - The bundle or page id, re-minted on a collision unless pinned
/// * `pinned` - Whether the id is the caller's and must stay what it is
/// * `page` - What a scan page's slot holds, for a page's slot
#[allow(clippy::type_complexity)]
fn track_slot_in(
    channel_map: &HashMap<Uuid, Waiter>,
    queue_rx: &AsyncReceiver<(AsyncSender<ClientMsg>, AsyncReceiver<ClientMsg>)>,
    queue_tx: &AsyncSender<(AsyncSender<ClientMsg>, AsyncReceiver<ClientMsg>)>,
    query_id: &mut Uuid,
    pinned: bool,
    page: Option<PageSlot>,
) -> Result<(AsyncSender<ClientMsg>, AsyncReceiver<ClientMsg>), Errors> {
    // get the next available response channel or create a new one
    let (tx, rx) = reused_pair(queue_rx)?;
    // keep trying new query ids until we don't hit a collision
    loop {
        // check if this id already exists in our channel map
        if channel_map.pin().get(&*query_id).is_none() {
            // insert this id, with no connection yet since nothing has been written
            // the caller's own span, since this runs inside the send that is registering
            // the query rather than in a task of its own, and what a page's slot holds with it
            let mut waiter = Waiter::unwritten(tx.clone());
            // a page's slot may be left to its reader, closed, by a client that sends no cancels,
            // which drops the answer as it arrives (Resolved #402)
            if page.is_some() {
                waiter.open = Some(Arc::new(AtomicBool::new(true)));
            }
            waiter.page = page;
            channel_map.pin().insert(*query_id, waiter);
            // we found a unique query id so stop trying to find a new id
            break;
        }
        // a pinned id that collides is the same bundle still in flight: refused, and the
        // channel pair goes back to the queue
        if pinned {
            let _ = queue_tx.try_send((tx, rx));
            return Err(Errors::Config(format!(
                "bundle {query_id} is still in flight on this client; a retry waits for its last try to end"
            )));
        }
        // try to generate a unique query id, time-ordered like every bundle identity
        *query_id = Uuid::now_v7();
    }
    // return our channels
    Ok((tx, rx))
}

/// A response channel pair from the queue of those given back, or a new one
///
/// # Arguments
///
/// * `queue` - The pairs given back
///
/// # Errors
///
/// A queue that closed.
fn reused_pair(
    queue: &AsyncReceiver<(AsyncSender<ClientMsg>, AsyncReceiver<ClientMsg>)>,
) -> Result<(AsyncSender<ClientMsg>, AsyncReceiver<ClientMsg>), Errors> {
    match queue.try_recv().map_err(receive_failed)? {
        Some((tx, rx)) => {
            // whatever its last query was sent after it stopped reading goes with it: a failure a
            // dead connection sent between that query's answer and its slot's removal (item 400)
            while let Ok(Some(_)) = rx.try_recv() {}
            Ok((tx, rx))
        }
        None => Ok(kanal::unbounded_async()),
    }
}

fn receive_failed(error: kanal::ReceiveError) -> Errors {
    // say which end went away without naming the crate that told us
    Errors::Channel(match error {
        kanal::ReceiveError::Closed => ChannelError::Closed,
        kanal::ReceiveError::SendClosed => ChannelError::SendClosed,
    })
}

/// The order to try endpoints in, for a connection whose turn it is to start at `start`
///
/// Every endpoint exactly once, wrapping, so that one attempt to open a connection has tried every
/// server before it reports that it could not. Pulled out of [`ManageConnection::connect`] so that
/// "every endpoint, once, starting here" can be asserted without standing up a pool and a set of
/// servers to observe it through.
///
/// # Arguments
///
/// * `start` - The endpoint whose turn it is, which may be any number and is taken modulo `count`
/// * `count` - How many endpoints there are
fn endpoint_order(start: usize, count: usize) -> impl Iterator<Item = usize> {
    // walk forward from this connection's turn, wrapping, for exactly as many as there are
    (0..count).map(move |offset| (start.wrapping_add(offset)) % count.max(1))
}

/// The trace context to put on the wire, if this caller is in a trace at all
///
/// The context names the caller's current span, which is what the server's `Shoal::request` span
/// hangs off - so a query's spans and the shard's answering it are one trace
/// ([F35](../../../docs/src/features/wire-trace-context.md)).
///
/// Returns `None` when there is nothing to carry, which is every caller with no OpenTelemetry
/// layer installed: the context such a caller resolves to is all zeroes, and `TraceContext::new`
/// refuses to build one from ids that name no parent. **So a build with this feature on and no
/// collector configured writes exactly the bytes it wrote before the feature existed.**
#[cfg(feature = "otel")]
fn current_trace_context() -> Option<TraceContext> {
    // resolve what trace the caller is in, which the OTLP layer answers and nothing else does
    let context = tracing::Span::current().context();
    // bound rather than chained, since the span reference this resolves to is a temporary
    let span = opentelemetry::trace::TraceContextExt::span(&context);
    let span_context = span.span_context();
    // and hand its ids to the codec, which refuses the invalid pair an untraced caller resolves to
    TraceContext::new(
        span_context.trace_id().to_bytes(),
        span_context.span_id().to_bytes(),
        span_context.trace_flags().to_u8(),
    )
}

/// The trace context to put on the wire, which is never one in a build without `otel`
///
/// A client that cannot resolve a trace context sets no flag bit and writes no extra bytes, which
/// is why this feature can be off without either peer being confused: the *reading* half is
/// unconditional, so a server understands the bit whether or not anything it serves ever sets it.
#[cfg(not(feature = "otel"))]
fn current_trace_context() -> Option<TraceContext> {
    None
}

/// The channel a query's responses are routed through, and where they are owed from
///
/// The connection is here rather than in a map of its own so that there is exactly one place a
/// query's routing state lives. A second map would have to be inserted into and removed from in
/// step with this one, and the failure mode of getting that wrong is a leak that nothing notices.
/// The topology this client last heard, shared by every connection's reader
///
/// A frame arrives on every connection that subscribed, and only a newer version replaces what
/// is held, so the frame here is the newest any connection has read
/// ([F39](../../../../docs/src/features/membership.md)).
pub(crate) struct TopologyState {
    /// The newest frame, if any connection has read one
    frame: std::sync::RwLock<Option<TopologyFrame>>,
    /// The routes that frame describes, if it places anything, which every routed send reads
    /// ([F74](../../../docs/src/features/client-routing.md))
    routes: std::sync::RwLock<Option<Arc<RouteTable>>>,
    /// The version of that frame, which a waiter watches
    version: tokio::sync::watch::Sender<u64>,
}

impl TopologyState {
    /// An empty state, at version zero
    fn new() -> Self {
        TopologyState {
            frame: std::sync::RwLock::new(None),
            routes: std::sync::RwLock::new(None),
            version: tokio::sync::watch::Sender::new(0),
        }
    }

    /// The routes the newest frame describes, if it places anything
    fn routes(&self) -> Option<Arc<RouteTable>> {
        self.routes
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// Install a frame if it is newer than what is held
    ///
    /// # Arguments
    ///
    /// * `frame` - The frame a connection read
    fn install(&self, frame: TopologyFrame) {
        // under the lock, so two connections cannot race an older frame over a newer one
        let mut held = self
            .frame
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if held
            .as_ref()
            .is_some_and(|held| held.version >= frame.version)
        {
            return;
        }
        let version = frame.version;
        // the routes it describes, built once per version and read by every routed send; under
        // the frame's lock, so the two always describe the same version
        let routes = RouteTable::from_frame(&frame).map(Arc::new);
        *self
            .routes
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = routes;
        *held = Some(frame);
        drop(held);
        self.version.send_replace(version);
    }
}

/// How many answers each connection still owes one query stream
///
/// A stream takes whatever connection the pool hands it for each bundle, so its answers can be
/// owed by several connections at once. Each one that dies owing any of them has to fail the
/// stream, and one that dies owing none must not
/// ([Resolved #131](../../../docs/src/appendix/resolved/stream-connection-accounting.md)).
/// Counts are signed because an answer can be read before the send that owes it has recorded
/// the write; the two always meet at the same total.
///
/// **A connection that owes answers keeps its write half.** A send gives its connection back to
/// the pool once its frames are written, and the pool drops one past its lifetime as it is given
/// back; dropping the last hold on a write half shuts it down, which its server reads as its client
/// gone, and drops what it owed. So each connection's write half is held here from the write that
/// is owed answers to the last answer read
/// ([Resolved #317](../../../docs/src/appendix/resolved/owed-connection-kept.md)).
#[derive(Debug, Default)]
struct Owed {
    /// Each connection this stream wrote to and what it still owes
    conns: std::sync::Mutex<Vec<Owing>>,
}

/// What one connection still owes one query stream
#[derive(Debug)]
struct Owing {
    /// The connection
    conn: u64,
    /// How many answers it still owes, below zero while an answer was read before its write was
    /// recorded
    owed: i64,
    /// Its write half, held while it owes anything, so the pool letting it go closes nothing under
    /// an answer still to come
    held: Option<Arc<ConnShared>>,
}

impl Owed {
    /// Record that a bundle of some queries was written to a connection
    ///
    /// # Arguments
    ///
    /// * `conn` - The connection the bundle was written to
    /// * `queries` - How many answers the bundle is owed
    /// * `shared` - The connection's write half, held while it owes anything; none only where no
    ///   connection was ever opened, as in a test of the counts
    fn written(&self, conn: u64, queries: usize, shared: Option<&Arc<ConnShared>>) {
        // a poisoned lock only means another thread panicked mid-update of a counter
        let mut conns = self.conns.lock().unwrap_or_else(PoisonError::into_inner);
        let queries = i64::try_from(queries).unwrap_or(i64::MAX);
        // add to this connection's count, or start one
        let owing = match conns.iter_mut().position(|owing| owing.conn == conn) {
            Some(at) => {
                conns[at].owed = conns[at].owed.saturating_add(queries);
                &mut conns[at]
            }
            None => {
                conns.push(Owing {
                    conn,
                    owed: queries,
                    held: None,
                });
                conns.last_mut().expect("just pushed")
            }
        };
        // a connection that owes answers keeps its write half until the last of them is read
        if owing.owed > 0 && owing.held.is_none() {
            owing.held = shared.cloned();
        }
    }

    /// Record that one answer arrived on a connection
    ///
    /// # Arguments
    ///
    /// * `conn` - The connection the answer arrived on
    fn answered(&self, conn: u64) {
        let mut conns = self.conns.lock().unwrap_or_else(PoisonError::into_inner);
        // take one off this connection's count, starting it below zero if the write is not
        // recorded yet, and let its write half go once it owes nothing
        let released = match conns.iter_mut().find(|owing| owing.conn == conn) {
            Some(owing) => {
                owing.owed -= 1;
                if owing.owed <= 0 {
                    owing.held.take()
                } else {
                    None
                }
            }
            None => {
                conns.push(Owing {
                    conn,
                    owed: -1,
                    held: None,
                });
                None
            }
        };
        // a write half let go after the lock, since the last hold on one shuts it down
        drop(conns);
        drop(released);
    }

    /// Let go of every connection's write half, once nobody waits for what they still owe
    fn let_go(&self) {
        let mut conns = self.conns.lock().unwrap_or_else(PoisonError::into_inner);
        let released: Vec<Arc<ConnShared>> = conns.iter_mut().filter_map(|owing| owing.held.take()).collect();
        // let go after the lock, since the last hold on one shuts it down
        drop(conns);
        drop(released);
    }

    /// Whether a connection still owes this stream any answers
    ///
    /// # Arguments
    ///
    /// * `conn` - The connection to ask about
    fn owes(&self, conn: u64) -> bool {
        let conns = self.conns.lock().unwrap_or_else(PoisonError::into_inner);
        conns.iter().any(|owing| owing.conn == conn && owing.owed > 0)
    }

    /// The connections that still owe this query answers, which a cancel of it is sent on
    /// ([F75](../../../docs/src/features/client-cancel.md))
    fn owing(&self) -> Vec<u64> {
        let conns = self.conns.lock().unwrap_or_else(PoisonError::into_inner);
        conns
            .iter()
            .filter(|owing| owing.owed > 0)
            .map(|owing| owing.conn)
            .collect()
    }

    /// Whether every answer written for has arrived, on whichever connection
    fn settled(&self) -> bool {
        let conns = self.conns.lock().unwrap_or_else(PoisonError::into_inner);
        conns.iter().map(|owing| owing.owed).sum::<i64>() <= 0
    }
}

#[derive(Clone)]
struct Waiter {
    /// What each connection this query was written to still owes it
    ///
    /// Shared by every copy of the waiter, so a stream that is registered again for its next
    /// bundle keeps what its earlier bundles are still owed. A query that has been registered
    /// but not yet written owes nothing to any connection.
    owed: Arc<Owed>,
    /// Whether this slot is one bundle of a query stream, removed once its answers are all in
    ///
    /// A query stream gives each bundle an identity of its own, so a long-lived stream never
    /// writes under an identity older than the group's retry window
    /// ([Resolved #138](../../../docs/src/appendix/resolved/stream-bundle-identity.md)).
    /// Nobody releases such a slot: it goes when its last answer arrives or its connection dies.
    bundle: bool,
    /// Whether the stream a bundle belongs to is still reading, for a bundle's slot
    ///
    /// A bundle's slot outlives its stream until its answers are in, and the stream's channel
    /// pair may be handed to the next stream by then. A late answer for a closed stream is
    /// dropped here rather than delivered into that channel
    /// ([Resolved #141](../../../docs/src/appendix/resolved/recycled-stream-channels.md)).
    open: Option<Arc<AtomicBool>>,
    /// The channel to hand this query's responses to
    tx: AsyncSender<ClientMsg>,
    /// The span this query's answers hang off
    ///
    /// The response half of a query runs in a detached reader task shared by every query on one
    /// connection, so it inherits nothing from the caller that sent the query. This is how it
    /// finds its way back: the span is parked here when the query is registered and read out
    /// again when a frame for it arrives.
    ///
    /// **This must never be an empty span.** `tracing` turns a parent it cannot resolve into
    /// `Attributes::new_root`, so an empty one here does not produce an orphan that something
    /// would notice - every response span silently starts a **new trace**. This is the client's
    /// half of the trap `QueryMetadata.span` documents on the server's side.
    span: Span,
    /// What a scan page's slot holds, none for any other query's, whose slot is answered no body
    /// of a scan's at all ([item 388](../../../docs/src/appendix/resolved/scan-body-held-to-its-page.md))
    page: Option<PageSlot>,
}

/// What a scan page's slot holds beside every slot's
#[derive(Clone, Debug)]
struct PageSlot {
    /// The most the page's answer may carry of a body, which the reader holds a declared body to
    /// before it allocates a byte of it ([item 388](../../../docs/src/appendix/resolved/scan-body-held-to-its-page.md))
    body: u64,
    /// The most of a body the reader reserves before its bytes arrive, what a page is answered
    /// with unless a partition carried it past its bound; a longer body grows as it comes, so a
    /// node that declares the most a page may be costs no reservation it does not send (item 388)
    reserve: u64,
    /// The page's place on the connection it was written to, which the reader gives back as it
    /// delivers the answer, so a scan whose caller pauses holds no place its answers left
    /// ([item 386](../../../docs/src/appendix/resolved/scan-pages-held-to-the-bound.md))
    place: Arc<ScanPlace>,
}

impl Waiter {
    /// A waiter registered before anything was written for it
    ///
    /// # Arguments
    ///
    /// * `tx` - The channel to hand its responses to
    fn unwritten(tx: AsyncSender<ClientMsg>) -> Self {
        Waiter {
            owed: Arc::new(Owed::default()),
            bundle: false,
            open: None,
            tx,
            span: Span::current(),
            page: None,
        }
    }

    /// A waiter whose first bundle was written to a connection
    ///
    /// # Arguments
    ///
    /// * `conn` - The connection the bundle was written to
    /// * `queries` - How many answers it is owed
    /// * `tx` - The channel to hand its responses to
    #[cfg(test)]
    fn written(conn: u64, queries: usize, tx: AsyncSender<ClientMsg>) -> Self {
        let waiter = Waiter::unwritten(tx);
        waiter.owed.written(conn, queries, None);
        waiter
    }
}

/// The write half of a pooled connection, and which connection it is
///
/// The identity is what lets a read loop that has died fail the queries that were written to
/// *its* socket, and only those. The pool holds up to fifty connections and one map of every
/// query in flight across all of them, so a sweep without an identity to filter on would fail
/// forty nine other connections worth of healthy queries.
pub(crate) struct ShoalConnection {
    /// The write half of this connection, shared with whoever cancels a bundle on it
    ///
    /// A bundle's connection goes back to the pool once its frames are written, so a cancel
    /// cannot be written through the pooled handle: it reaches the write half through this, and
    /// every frame written on the connection takes the same lock
    /// ([F75](../../../docs/src/features/client-cancel.md)).
    shared: Arc<ConnShared>,
    /// Which connection this is
    id: u64,
    /// The optional sections the server granted this connection in its hello ack
    ///
    /// A read options section is written down this connection only when the bit is set; a
    /// server built before the section existed grants nothing and is sent nothing
    /// ([F41](../../../docs/src/features/read-consistency.md)).
    caps: u8,
    /// Whether the server's hello ack said it reads latency levels
    ///
    /// A scan's page and an object's operation name a level only down a connection that says so, since a
    /// server built before levels refuses any flag on their heads and ends the connection; a bundle carries its
    /// level whatever this says ([F173](../../../docs/src/features/latency-levels-on-the-wire.md)).
    pub(crate) levels: bool,
}

// Connection manager for bb8
#[derive(Clone)]
pub(crate) struct ShoalConnectionManager {
    /// The shoal servers to connect too, in the order they were given
    ///
    /// A client knows every address every endpoint it was given resolved to, rather than the one
    /// address the first of them happened to resolve to first. That is what makes a server going
    /// away survivable: `bb8` asks for another connection, and this manager tries the next one.
    endpoints: Arc<Vec<SocketAddr>>,
    /// Which endpoint to try first for the next connection this manager opens
    ///
    /// Shared with every clone of this manager, since `bb8` clones it and the point of the
    /// counter is to spread connections across endpoints for the whole pool rather than within
    /// one clone of it. It only ever increases; the index into `endpoints` is taken modulo.
    next_endpoint: Arc<AtomicUsize>,
    /// How long a server has to finish its half of opening a connection
    handshake_timeout: std::time::Duration,
    /// The channel to send our read halves to our proxy over, with the connection they came from,
    /// the node it was opened to, if this manager opens connections to one node, and what counts it
    /// among those of the endpoints, if it does not
    proxy_tx: AsyncSender<(u64, Option<NodeId>, OwnedReadHalf, Option<OpenLink>)>,
    /// Whether each connection subscribes to the topology as it opens
    ///
    /// The endpoint pools' connections do, which is how the client hears every version; a
    /// node's own pool's do not, since the frame would be the same on every one of them
    /// ([F74](../../../docs/src/features/client-routing.md)).
    subscribe: bool,
    /// Whether each connection is opened for Critical bundles alone, said on its hello, which a node reads and
    /// writes in its shard's Critical task queue for a principal holding `critical` somewhere, and ends on any other
    /// frame ([F174](../../../docs/src/features/latency-levels-in-the-shard.md),
    /// [item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md))
    critical: bool,
    /// The node this manager opens connections to, if it opens them to one node
    node: Option<NodeId>,
    /// The id to give the next connection this manager opens
    ///
    /// Shared with every clone of this manager, since `bb8` clones it and the ids have to be
    /// unique across the whole pool rather than within one clone of it.
    next_conn_id: Arc<AtomicU64>,
    /// The connections whose read half has stopped, which the pool has not discarded yet
    ///
    /// A connection is only half broken when its reader dies: the write half still accepts bytes
    /// into the kernel's buffer, and `peer_addr` still answers, so neither of the pool's health
    /// checks notices. Without this the pool hands out a socket whose answers nobody is listening
    /// for, and the query written to it waits forever.
    ///
    /// This is self draining. An entry is removed by whichever health check reads it, and reading
    /// it is what makes the pool throw that connection away.
    dead_conns: Arc<HashMap<u64, ()>>,
    /// Every open connection's shared write half, by id, which a cancel finds its connections in
    ///
    /// Shared with every clone of this manager and with the client's result streams
    /// ([F75](../../../docs/src/features/client-cancel.md)).
    writers: Writers,
    /// The largest frame the server on the other end of these connections will accept
    ///
    /// This is shared with the client that owns this manager rather than copied into it, since it
    /// is learned from the server when a connection opens and every send has to see it.
    peer_max_frame_bytes: Arc<AtomicU32>,
    /// The longest bundle the server assembles from a stream, zero if it granted none
    ///
    /// Shared with the client for the reason the frame bound is
    /// ([F73](../../../docs/src/features/bodies-across-frames.md)).
    peer_max_body: Arc<AtomicU64>,
    /// How this client's connections carry what is longer than one frame
    streams: StreamConfig,
    /// The fingerprint of the schema this client was built from
    ///
    /// This is carried as a value rather than reached through a generic, because the manager is
    /// not generic over the database and does not need to be for this one number.
    schema_fingerprint: u64,
    /// What this client proves itself with, if the server asks it to
    ///
    /// These live on the manager rather than on the client because the manager is where a
    /// connection is *made*, and `bb8` already treats that as the place a connection becomes
    /// usable. A connection the pool replaces after a failure re-authenticates with no code
    /// anywhere else.
    credentials: Arc<Credentials>,
    /// What this client encrypts with, if it encrypts
    ///
    /// The certificate authority is read once here rather than once per connection, so a pool
    /// opening ten connections at startup parses one PEM file rather than ten. It lives beside the
    /// credentials for the reason they do: a connection the pool replaces re-encrypts for free.
    tls: Option<(Arc<rustls::ClientConfig>, TlsClientOptions)>,
    /// Where the connections opened through the endpoints are counted, which [`Shoal::link`] follows
    links: LinkBoard,
    /// Whether the client that owns this manager has been dropped
    ///
    /// Shared with every clone of this manager and with the client, which sets it as it drops.
    /// `bb8` goes on opening connections for a pool its client left behind, toward `min_idle`
    /// or in place of one returned broken, and each would dial, shake hands and subscribe only
    /// to fail at the hand-off to the proxy the drop stopped, an ERROR line each. A manager
    /// whose client is gone opens nothing ([Resolved #303](../../../docs/src/appendix/resolved/dropped-client-dials-nothing.md)).
    shutting_down: Arc<AtomicBool>,
}

/// Everything a client can be told about a connection beyond where to make it
///
/// This exists because `addr × credentials × tls` is three constructors' worth of combinations and
/// [F12](../../../docs/src/features/authentication.md) predicted that a third one would be the
/// signal that [D6](../../../docs/src/direction/connection-pool.md)'s builder is overdue. It is
/// the seam that builder should absorb rather than sit beside — deadlines, pool sizing and health
/// checks all belong on the same object and none of them are here.
#[derive(Debug, Clone, Default)]
pub struct ClientOptions {
    /// What this client proves itself with, if the server asks it to
    pub credentials: Credentials,
    /// What this client encrypts with, if the server it is calling is encrypted
    pub tls: Option<TlsClientOptions>,
}

impl ClientOptions {
    /// Build options that prove nothing and encrypt nothing
    ///
    /// This is what every client had before either feature existed, and it is what a server with
    /// no `auth` and no `networking.tls` section expects.
    pub fn new() -> Self {
        ClientOptions::default()
    }

    /// Prove this client's identity with a username and password
    ///
    /// # Arguments
    ///
    /// * `credentials` - What to prove this client's identity with
    pub fn credentials(mut self, credentials: Credentials) -> Self {
        self.credentials = credentials;
        self
    }

    /// Encrypt this client's connections
    ///
    /// # Arguments
    ///
    /// * `tls` - Which authority to trust, and what name to ask the server for
    ///
    /// # Examples
    ///
    /// ```
    /// use shoal_client::client::ClientOptions;
    /// use shoal_proto::shared::auth::Credentials;
    /// use shoal_proto::shared::tls::TlsClientOptions;
    ///
    /// let options = ClientOptions::new()
    ///     .credentials(Credentials::scram("reader", "hunter2"))
    ///     .tls(TlsClientOptions::new("/etc/shoal/ca.pem"));
    /// ```
    pub fn tls(mut self, tls: TlsClientOptions) -> Self {
        self.tls = Some(tls);
        self
    }
}

impl ShoalConnectionManager {
    /// Create a new shoal connection manager
    ///
    /// # Arguments
    ///
    /// * `endpoints` - The addresses of the servers to connect too
    /// * `handshake_timeout` - How long a server has to finish opening a connection
    /// * `proxy_tx` - The channel to hand read halves to the proxy over
    /// * `dead_conns` - Where read loops record that their connection has stopped
    /// * `writers` - Where every open connection's shared write half is found by its id
    /// * `peer_max_frame_bytes` - Where to record the largest frame the server will accept
    /// * `peer_max_body` - Where to record the longest bundle the server assembles
    /// * `schema_fingerprint` - The fingerprint of the schema this client was built from
    /// * `options` - What this client proves itself with and encrypts with
    /// * `streams` - How this client's connections carry what is longer than one frame
    /// * `shutting_down` - Whether the client that owns this manager has been dropped
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        endpoints: Vec<SocketAddr>,
        handshake_timeout: std::time::Duration,
        proxy_tx: AsyncSender<(u64, Option<NodeId>, OwnedReadHalf, Option<OpenLink>)>,
        dead_conns: &Arc<HashMap<u64, ()>>,
        writers: &Writers,
        peer_max_frame_bytes: &Arc<AtomicU32>,
        peer_max_body: &Arc<AtomicU64>,
        schema_fingerprint: u64,
        options: ClientOptions,
        streams: StreamConfig,
        shutting_down: &Arc<AtomicBool>,
    ) -> Result<Self, Errors> {
        // read the certificate authority once here rather than once per connection
        let tls = match options.tls {
            Some(tls) => Some((
                shared_tls::client_config(&tls).map_err(ConnectError::Tls)?,
                tls,
            )),
            None => None,
        };
        Ok(ShoalConnectionManager {
            endpoints: Arc::new(endpoints),
            next_endpoint: Arc::new(AtomicUsize::new(0)),
            handshake_timeout,
            proxy_tx,
            subscribe: true,
            // every connection is opened for any bundle unless set apart for Critical's
            critical: false,
            node: None,
            // start at one so that zero is never a connection, and a default can never name one
            next_conn_id: Arc::new(AtomicU64::new(1)),
            dead_conns: dead_conns.clone(),
            writers: writers.clone(),
            peer_max_frame_bytes: peer_max_frame_bytes.clone(),
            peer_max_body: peer_max_body.clone(),
            streams,
            schema_fingerprint,
            credentials: Arc::new(options.credentials),
            tls,
            links: LinkBoard::new(),
            shutting_down: shutting_down.clone(),
        })
    }

    /// A manager for the connections to one node, sharing everything but where they go
    ///
    /// The connection ids, the proxy, the dead connections, the credentials and the encryption are
    /// this manager's own, so a node's connections are failed, discarded and authenticated
    /// exactly as an endpoint's are; they do not subscribe to the topology, which the endpoint
    /// pools' connections already hear ([F74](../../../docs/src/features/client-routing.md)).
    ///
    /// # Arguments
    ///
    /// * `node` - The node
    /// * `addr` - Where it is
    /// * `server_name` - The name to ask its certificate for, when the caller named none
    fn for_node(&self, node: NodeId, addr: SocketAddr, server_name: Option<String>) -> Self {
        // a caller's own name for the servers wins; otherwise the member's advertised one
        let tls = self.tls.clone().map(|(config, mut options)| {
            if options.server_name.is_none() {
                options.server_name = server_name;
            }
            (config, options)
        });
        ShoalConnectionManager {
            endpoints: Arc::new(vec![addr]),
            next_endpoint: Arc::new(AtomicUsize::new(0)),
            subscribe: false,
            node: Some(node),
            tls,
            ..self.clone()
        }
    }

    /// A manager for connections opened for Critical bundles alone, sharing everything but what their hello says
    ///
    /// They do not subscribe to the topology, which the shared pools' connections already hear, nor carry an admin
    /// request, since a node ends such a connection on any frame but a Critical bundle, its data and its cancels; it
    /// runs each in its shard's Critical task queue for a principal holding `critical` somewhere, and ends one at its
    /// next frame once that principal holds it nowhere, which this pool replaces with an ordinary connection
    /// ([F174](../../../docs/src/features/latency-levels-in-the-shard.md),
    /// [item 538](../../../docs/src/appendix/resolved/critical-judged-by-table.md)).
    pub(crate) fn critical(&self) -> Self {
        ShoalConnectionManager {
            subscribe: false,
            critical: true,
            ..self.clone()
        }
    }

    /// Shake hands with the server over a connection that has not been split yet
    ///
    /// # Invariants
    ///
    /// **The client speaks first.** This writes before it reads, and the server reads before it
    /// writes. If both peers waited to read, every connection would deadlock and nothing about
    /// the frame layout would show it.
    ///
    /// # Arguments
    ///
    /// * `stream` - The connection to shake hands over
    async fn handshake(&self, stream: &mut TcpStream) -> Result<(handshake::HelloAck, bool), ConnectError> {
        // say who we are, how large a frame we are willing to be sent, and what we can prove
        let hello = handshake::Hello {
            schema_fingerprint: self.schema_fingerprint,
            max_frame_bytes: self.streams.max_frame_bytes,
            mechanisms: self.credentials.mechanisms(),
            // ask for the read options and token sections, and for streams; the ack says whether
            // this server reads them, and nothing is sent until it does
            // ([F41](../../../docs/src/features/read-consistency.md),
            // [F73](../../../docs/src/features/bodies-across-frames.md))
            caps: stream::CLIENT_CAPS,
            // and the longest answer this client assembles from a stream
            max_body_log2: stream::log2_floor(self.streams.max_body_bytes),
        };
        // asking in its header whether the server reads latency levels, since the hello's body has no bit left
        // for it; only a server that says so in its ack's header is sent a level on a scan's page or an
        // object's operation, whose heads a build before levels refuses a flag on
        // ([F173](../../../docs/src/features/latency-levels-on-the-wire.md))
        // and a connection set apart for Critical bundles says so beside it, which a node runs in its shard's Critical
        // queue for a principal holding `critical` somewhere (F174, item 538)
        let flags = if self.critical {
            Flags::READS_LATENCY_LEVELS.union(Flags::CRITICAL_CONNECTION)
        } else {
            Flags::READS_LATENCY_LEVELS
        };
        stream
            .write_all(&hello.frame_flagged(flags, protocol::DEFAULT_MAX_FRAME_BYTES)?)
            .await?;
        stream.flush().await?;
        // read the header of whatever the server answered with
        let mut header_bytes = [0u8; protocol::HEADER_LEN];
        stream.read_exact(&mut header_bytes).await?;
        let raw = protocol::RawHeader::decode(&header_bytes);
        // a server speaking a version we do not is refused here, from the header alone
        //
        // this works because the eight header bytes mean the same thing in every version of the
        // protocol, so a version we cannot speak is still a header we can read. the client lane
        // is served at `CLIENT_WIRE_VERSION`, which is what a build answers a client at whatever
        // its peers speak, so anything from there to this build's newest is a server we read
        // ([F48](../../docs/src/features/rolling-compatibility.md))
        if raw.version < protocol::CLIENT_WIRE_VERSION || raw.version > protocol::PROTOCOL_VERSION {
            return Err(ProtocolError::UnsupportedVersion {
                got: raw.version,
                ours: protocol::CLIENT_WIRE_VERSION,
            }
            .into());
        }
        // an answer that is not an ack means this server is not the one we thought we called
        let kind = protocol::MessageType::from_byte(raw.kind)?;
        if kind != protocol::MessageType::HelloAck {
            return Err(ProtocolError::UnexpectedMessageType {
                expected: protocol::MessageType::HelloAck,
                got: kind,
            }
            .into());
        }
        // an ack is a fixed sixteen bytes, so one of any other size is not an ack
        if raw.len as usize != handshake::HANDSHAKE_BODY_LEN {
            return Err(ProtocolError::BodyTooShort {
                need: handshake::HANDSHAKE_BODY_LEN,
                got: raw.len,
            }
            .into());
        }
        let mut body = [0u8; handshake::HANDSHAKE_BODY_LEN];
        stream.read_exact(&mut body).await?;
        let ack = handshake::HelloAck::decode(&body);
        // a refusal names both fingerprints, so that whichever peer's log is read says the same
        // thing the other one's does
        if !ack.reason.is_accepted() {
            return Err(match ack.reason {
                handshake::RefusalReason::SchemaMismatch => ProtocolError::SchemaMismatch {
                    ours: self.schema_fingerprint,
                    theirs: ack.schema_fingerprint,
                },
                reason => ProtocolError::Refused { reason },
            }
            .into());
        }
        // a server that accepted us but was built from a different schema is a server that is
        // not checking, so refuse it from this side too
        if ack.schema_fingerprint != self.schema_fingerprint {
            return Err(ProtocolError::SchemaMismatch {
                ours: self.schema_fingerprint,
                theirs: ack.schema_fingerprint,
            }
            .into());
        }
        // prove who we are, if this server asked us to
        //
        // the server picked one mechanism out of what we offered, so a `None` here is a server
        // that requires nothing and a name we could not read is one we cannot satisfy
        if let Some(mechanism) = ack.mechanism {
            self.authenticate(stream, mechanism, ack.max_frame_bytes)
                .await?;
        }
        // whether the server said it reads latency levels, which a build before them never sets
        let levels = raw.flags.contains(Flags::READS_LATENCY_LEVELS);
        Ok((ack, levels))
    }

    /// Prove who this client is with the mechanism the server selected
    ///
    /// # Invariants
    ///
    /// **This runs before the stream is split**, for the reason the handshake does: everything it
    /// reads would otherwise be handed to the proxy, which would decode a challenge as a response
    /// to a query nobody sent.
    ///
    /// **The server is checked too.** SCRAM is mutual, and the final message is verified rather
    /// than assumed — a client that skipped it would prove itself to anything that answered.
    ///
    /// # Arguments
    ///
    /// * `stream` - The connection to authenticate over, before it has been split
    /// * `mechanism` - The mechanism the server selected
    /// * `max_frame_bytes` - The largest frame this server said it will accept
    async fn authenticate(
        &self,
        stream: &mut TcpStream,
        mechanism: AuthMechanism,
        max_frame_bytes: u32,
    ) -> Result<(), ConnectError> {
        // work out whether we hold anything that can do what this server asked for
        let (username, password) = match (mechanism, self.credentials.as_ref()) {
            (AuthMechanism::ScramSha256, Credentials::Scram { username, password }) => {
                (username, password)
            }
            // a server that asked for a mechanism we cannot do, or asked at all when we hold
            // nothing. the second is reachable even though a server picks from what we offered,
            // since a `HelloAck` naming a mechanism byte this build cannot read decodes to `None`
            (mechanism, Credentials::None) => {
                return Err(AuthError::UnsupportedMechanism(mechanism).into())
            }
            (mechanism, _) => return Err(AuthError::UnsupportedMechanism(mechanism).into()),
        };
        // run the exchange, answering each challenge until the server accepts or refuses us
        let mut scram = ScramClient::new(username, password);
        let mut payload = scram.first()?;
        loop {
            // write whatever the mechanism produced, then wait for the server's half
            let frame = proto_auth::encode_auth(mechanism, &payload, max_frame_bytes)?;
            stream.write_all(&frame).await?;
            stream.flush().await?;
            let (status, answer) = self.read_auth_response(stream).await?;
            match status {
                // another round, so let the mechanism answer it
                AuthStatus::Challenge => {
                    let ClientStep::Send(next) = scram.step(&answer)?;
                    payload = next;
                }
                // we are in, once the server has proved it holds this credential too
                AuthStatus::Success => {
                    scram.finish(&answer)?;
                    return Ok(());
                }
                // the server refused us, and its prose is the same sentence for every cause
                AuthStatus::Failed => {
                    return Err(ConnectError::AuthFailed {
                        msg: String::from_utf8_lossy(&answer).into_owned(),
                    })
                }
            }
        }
    }

    /// Read one `AuthResponse` frame from the server
    ///
    /// # Arguments
    ///
    /// * `stream` - The connection to read from, before it has been split
    async fn read_auth_response(
        &self,
        stream: &mut TcpStream,
    ) -> Result<(AuthStatus, Vec<u8>), ConnectError> {
        // read the header first, so that a frame's size is known before anything allocates for it
        let mut header_bytes = [0u8; protocol::HEADER_LEN];
        stream.read_exact(&mut header_bytes).await?;
        let header = protocol::Header::decode(&header_bytes, proto_auth::MAX_AUTH_FRAME_BODY)?
            .expect(MessageType::AuthResponse)?;
        // the auth payload bound is far tighter than the frame bound, and it is what applies here
        let _ = proto_auth::payload_len(header)?;
        // now that the length has been judged, read the body it named
        let mut body = vec![0u8; header.body_len()];
        stream.read_exact(&mut body).await?;
        let (status, payload) = proto_auth::decode_auth_response_body(&body)?;
        Ok((status, payload.to_vec()))
    }

    /// Open one connection to one server, all the way to a usable pair of halves
    ///
    /// This is the whole of what opening a connection is; [`ManageConnection::connect`] is a loop
    /// around it that decides *which* server to ask. Splitting them is what lets an endpoint that
    /// refuses us be tried past rather than being the end of the attempt.
    ///
    /// # Invariants
    ///
    /// **Nothing is handed to the proxy until every handshake has succeeded.** A failed attempt
    /// therefore leaves no read half registered anywhere, which is what makes trying the next
    /// endpoint safe rather than a way to accumulate half-open connections. The hand-off is
    /// [`Self::hand_over`]'s, outside this span: every failure here is logged as an ERROR, and a
    /// client dropped while its connection was opened is no failure
    /// ([item 364](../../docs/src/appendix/resolved/dropped-client-connects-quietly.md)).
    ///
    /// # Arguments
    ///
    /// * `addr` - The address of the server to open a connection to
    #[instrument(name = "ShoalConnectionManager::connect_to", skip_all, err(Debug))]
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    async fn connect_to(&self, addr: SocketAddr) -> Result<Opened, ConnectError> {
        let mut stream = TcpStream::connect(&addr).await?;
        // a node that vanished while this connection owed it nothing is probed and noticed, the
        // connection's reader ending and its operations failing by name (item 310)
        let _ = shoal_proto::shared::sockets::set_keepalive(
            &stream,
            shoal_proto::shared::sockets::CLIENT_KEEPALIVE,
        );
        // Disable Nagle's algorithm
        stream.set_nodelay(true)?;
        // take the wire before anything speaks the shoal protocol over it
        //
        // this is inside the deadline below along with the other two handshakes. the established
        // session is bound rather than dropped so rustls' record of it outlives the socket, which
        // is where a key update would be handled
        let tls = match &self.tls {
            Some((config, options)) => Some(
                tokio::time::timeout(
                    self.handshake_timeout,
                    tls::connect(&mut stream, config, options, &addr),
                )
                .await
                .map_err(|_| ConnectError::HandshakeTimeout)??,
            ),
            None => None,
        };
        // shake hands before this stream is split
        //
        // this has to happen before the read half is handed to the proxy below, or the proxy
        // consumes the ack and decodes it as a response to a query nobody sent. moving the
        // handshake after the split is the natural looking refactor that would break that
        let (ack, levels) = tokio::time::timeout(self.handshake_timeout, self.handshake(&mut stream))
            .await
            .map_err(|_| ConnectError::HandshakeTimeout)??;
        // remember how large a frame this server is willing to be sent
        self.peer_max_frame_bytes
            .store(ack.max_frame_bytes, Ordering::Relaxed);
        // and how long a bundle it assembles from a stream, which is nothing unless it granted
        // streams ([F73](../../../docs/src/features/bodies-across-frames.md))
        let body = if ack.caps & stream::CLIENT_CAP_STREAMS != 0 {
            stream::body_bound(ack.max_body_log2)
        } else {
            0
        };
        self.peer_max_body.store(body, Ordering::Relaxed);
        // subscribe to the topology, so this connection is pushed every map the server installs
        //
        // after the handshake and any authentication, since a server that never heard of a
        // subscription would close the connection on the frame; still before the split, so the
        // frame is on the wire before anything else this connection carries
        // ([F39](../../../../docs/src/features/membership.md)); a node's own connections do not,
        // since the endpoints' already hear every version (F74)
        if self.subscribe {
            let subscribe = protocol::client_preamble(
                MessageType::Topology,
                protocol::QUERY_ID_LEN,
                ack.max_frame_bytes,
            )?;
            stream.write_all(&subscribe).await?;
            stream.write_all(Uuid::nil().as_bytes()).await?;
            stream.flush().await?;
        }
        // who the server took us for, which is nobody unless it asked: credentials it never saw are
        // no part of what this connection is
        let principal = match (ack.mechanism, self.credentials.as_ref()) {
            (Some(_), Credentials::Scram { username, .. }) => Some(username.clone()),
            _ => None,
        };
        // every handshake succeeded, so the connection is ready to be handed over
        Ok(Opened {
            stream,
            caps: ack.caps,
            levels,
            facts: LinkFacts { addr, principal, encrypted: tls.is_some() },
            _tls: tls,
        })
    }

    /// Hand a connection whose every handshake succeeded to its client's proxy, unless the client
    /// has been dropped meanwhile
    ///
    /// A connection is opened over a socket's connect and up to three handshakes, and its client
    /// may be dropped in the middle, which stops the proxy at once ([`Drop for Shoal`](Shoal)). Its
    /// hand-off would then fail, which inside [`Self::connect_to`]'s span was logged as an ERROR
    /// in every bench run whose client went while its pool opened a connection
    /// ([item 364](../../docs/src/appendix/resolved/dropped-client-connects-quietly.md)). It is
    /// refused `ClientDropped` here instead, as [`ManageConnection::connect`] refuses one asked
    /// for after the drop, and its socket is closed as it is dropped.
    ///
    /// # Arguments
    ///
    /// * `opened` - The connection, its handshakes done
    async fn hand_over(&self, opened: Opened) -> Result<ShoalConnection, ConnectError> {
        // a client dropped while this connection was opened has no proxy to take it
        if self.shutting_down.load(Ordering::Relaxed) {
            return Err(ConnectError::ClientDropped);
        }
        // claim an id for this connection, so a read loop that dies can say which one it was
        let id = self.next_conn_id.fetch_add(1, Ordering::Relaxed);
        // split our stream into read and write halves
        let (tcp_rx, tcp_tx) = opened.stream.into_split();
        // count it until its reader stops, unless it is one member's of a cluster
        let open = self.node.is_none().then(|| self.links.open(opened.facts));
        // send the read half to our tcp proxy, along with which connection it belongs to and
        // the node it reached, if this manager opens connections to one
        if let Err(error) = self.proxy_tx.send((id, self.node, tcp_rx, open)).await {
            // the proxy stops only when its client is dropped, which a drop after the check above
            // can still do: the flag is set before the proxy is stopped, so a hand-off that met a
            // stopped proxy reads it set unless the proxy ended some other way, which is a failure
            if self.shutting_down.load(Ordering::Relaxed) {
                return Err(ConnectError::ClientDropped);
            }
            event!(
                Level::ERROR,
                msg = "a connection could not be handed to its client's proxy",
                %error,
            );
            return Err(ConnectError::Io(std::io::Error::new(
                ErrorKind::Other,
                format!("failed to send to proxy: {error}"),
            )));
        }
        // share the write half where a cancel of a bundle written on it can find it (F75)
        Ok(ShoalConnection {
            shared: ConnShared::enter(id, opened.caps, tcp_tx, &self.writers),
            id,
            caps: opened.caps,
            levels: opened.levels,
        })
    }
}

/// A connection whose every handshake succeeded, not yet handed to its client's proxy
struct Opened {
    /// The connection, not yet split
    stream: TcpStream,
    /// The optional sections the server granted it in its hello ack
    caps: u8,
    /// Whether the server's ack said it reads latency levels (F173)
    levels: bool,
    /// What its handshakes settled
    facts: LinkFacts,
    /// What rustls kept of its session, held until the hand-off as it was before item 364
    _tls: Option<shoal_proto::shared::tls::Established<rustls::client::ClientConnectionData>>,
}

#[async_trait::async_trait]
impl ManageConnection for ShoalConnectionManager {
    type Connection = ShoalConnection;
    type Error = ConnectError;

    async fn connect(&self) -> Result<Self::Connection, Self::Error> {
        // a client that has been dropped opens nothing: its pool would go on dialling for it, and
        // each connection would fail at the hand-off to the stopped proxy (Resolved #303). Refused
        // here, never in `connect_to`, whose every failure is logged as an ERROR
        if self.shutting_down.load(Ordering::Relaxed) {
            return Err(ConnectError::ClientDropped);
        }
        // start at whichever endpoint is this connection's turn, and take the next one for the
        // connection after it
        //
        // the counter is shared by every clone of this manager, so a pool opening ten connections
        // at startup spreads them across the endpoints rather than piling all ten onto the first
        let start = self.next_endpoint.fetch_add(1, Ordering::Relaxed);
        // remember why the last endpoint refused us, so a client that cannot reach any of them
        // fails with a reason rather than with a count
        let mut last: Option<ConnectError> = None;
        // try each endpoint exactly once before giving up
        //
        // `bb8` is what retries and backs off after this returns, so looping here is about
        // reaching a *different* server rather than about trying the same one again. the counter
        // alone would eventually find a live endpoint across enough of bb8's retries, but those
        // retries are bounded by the pool's connection timeout — a client with four dead
        // endpoints and one live one would spend that whole budget on backoff instead of on the
        // one address that would have answered
        for index in endpoint_order(start, self.endpoints.len()) {
            // work out which endpoint this attempt is for
            let addr = self.endpoints[index];
            match self.connect_to(addr).await {
                // handed over outside `connect_to`'s logged span, since a client dropped meanwhile
                // is no failure (item 364)
                Ok(opened) => return self.hand_over(opened).await,
                Err(error) => {
                    event!(
                        Level::DEBUG,
                        msg = "an endpoint refused a connection",
                        %addr,
                        ?error,
                    );
                    last = Some(error);
                }
            }
        }
        // every endpoint refused us, so hand back whatever the last one said
        Err(last.unwrap_or_else(|| {
            ConnectError::Io(std::io::Error::new(
                ErrorKind::NotFound,
                "this client has no endpoints to connect to",
            ))
        }))
    }

    /// Check if a connection is still valid
    ///
    /// A connection whose read half has stopped is refused here even though its write half is
    /// still perfectly writable, because a socket nobody is reading the answers off of is not a
    /// connection this client can use. `peer_addr` cannot see that on its own — it asks the
    /// kernel about our end of the socket and never touches the wire.
    ///
    /// # Arguments
    ///
    /// * `conn` - The conn to check
    async fn is_valid(&self, conn: &mut Self::Connection) -> Result<(), Self::Error> {
        // TODO implement a ping/pong type request?
        //
        // reading this entry is what discards the connection, so it is taken rather than peeked
        if self.dead_conns.pin().remove(&conn.id).is_some() {
            return Err(ConnectError::Io(std::io::Error::new(
                ErrorKind::ConnectionAborted,
                "this connection's read half has stopped",
            )));
        }
        // a socket that has gone, when nobody is writing on it to say otherwise
        if conn.shared.broken() {
            return Err(ConnectError::Io(std::io::Error::new(
                ErrorKind::NotConnected,
                "this connection's socket has gone",
            )));
        }
        Ok(())
    }

    /// Check if a connection is broken, without an async context to do it in
    ///
    /// # Arguments
    ///
    /// * `conn` - The conn to check
    fn has_broken(&self, conn: &mut Self::Connection) -> bool {
        // a connection whose reader has stopped is broken however writable it still looks
        if self.dead_conns.pin().remove(&conn.id).is_some() {
            return true;
        }
        // Check if connection is broken without async context
        conn.shared.broken()
    }
}

pub struct Shoal<S: QuerySupport> {
    // A pool of tcp connections to send messages over
    pool: bb8::Pool<ShoalConnectionManager>,
    /// The connections set apart for long streams, if any are
    ///
    /// A bundle past the server's frame and a send marked bulk go here, so their data frames are
    /// never ahead of small answers on a connection other bundles share
    /// ([F73](../../../docs/src/features/bodies-across-frames.md)).
    bulk_pool: Option<bb8::Pool<ShoalConnectionManager>>,
    /// The connections a scan's pages go on, apart from those set apart for long streams, so an
    /// object's answer is never on a connection its node paces to a scan's share of its link
    /// ([F147](../../../docs/src/features/scan-link-pace.md)), a Bulk page's apart from a Standard or
    /// Critical page's ([F177](../../../docs/src/features/latency-levels-at-a-link.md)), up to
    /// `scan_connections` of them a level, each with where its pages find a place, never past what its node
    /// serves a connection ([item 386](../../../docs/src/appendix/resolved/scan-pages-held-to-the-bound.md))
    scan_pools: scans::ScanPools,
    /// The connections a Critical bundle goes on, opened for Critical bundles alone and up to
    /// `critical_connections` of them, which a node reads and writes in its shard's Critical queue
    /// ([F174](../../../docs/src/features/latency-levels-in-the-shard.md))
    critical_pool: Option<bb8::Pool<ShoalConnectionManager>>,
    /// Every open connection's shared half, by connection id, which this client's figures of its
    /// connections are read from
    writers: Writers,
    /// A concurrent map of what channel to send streaming results too
    channel_map: Arc<HashMap<Uuid, Waiter>>,
    /// The channel to add unused response streams too
    channel_queue_tx: AsyncSender<(AsyncSender<ClientMsg>, AsyncReceiver<ClientMsg>)>,
    /// A channel of channels to send streaming results over
    channel_queue_rx: AsyncReceiver<(AsyncSender<ClientMsg>, AsyncReceiver<ClientMsg>)>,
    /// Whether this client is shutting down or not
    is_shutting_down: Arc<AtomicBool>,
    /// The connections whose read half has stopped, which the pool has not discarded yet
    dead_conns: Arc<HashMap<u64, ()>>,
    /// The largest frame the server will accept, which it tells us when a connection opens
    ///
    /// Every send checks against this before it writes, so that a bundle the server would refuse
    /// comes back as an error naming both sizes rather than as a closed socket.
    peer_max_frame_bytes: Arc<AtomicU32>,
    /// The longest bundle the server assembles from a stream, zero if it granted none
    ///
    /// A bundle past the server's frame is streamed when it is within this, and refused before a
    /// connection is taken when it is not ([F73](../../../docs/src/features/bodies-across-frames.md)).
    peer_max_body: Arc<AtomicU64>,
    /// How this client's connections carry what is longer than one frame
    streams: StreamConfig,
    /// The handle to this clients proxy
    proxy_handle: JoinHandle<()>,
    /// The topology the servers last pushed, and a watch on its version
    topology: Arc<TopologyState>,
    /// What every send says about its reads unless told otherwise
    read_options: SendOptions,
    /// What picks the node each query goes to, unless this client sends through its endpoints
    /// ([F74](../../../docs/src/features/client-routing.md))
    router: Option<Arc<Router>>,
    /// What a result stream that ends before its answers are all in cancels them with, unless
    /// this client was built not to ([F75](../../../docs/src/features/client-cancel.md))
    canceller: Option<Canceller>,
    /// The fingerprint of the ancestor schema this client presents instead of its own, if any
    ///
    /// Such a client is served by a node of the ancestor's build and sends admin requests alone,
    /// which name no table: every query and object operation is refused here, before it reaches
    /// a node that would read it under a schema shorter than this one's
    /// ([F93](../../../docs/src/features/operations-and-the-real-cluster.md)).
    presented: Option<u64>,
    /// How long an object operation's attempt may go without progress before it is given up
    /// ([Resolved #308](../../../docs/src/appendix/resolved/an-object-attempt-gives-up.md))
    object_attempt: Duration,
    /// The congestion control a connection runs under once it carries an object operation, if one
    /// is named ([F112](../../../docs/src/features/object-congestion.md))
    object_congestion: Option<String>,
    /// Whether the cluster is known to answer a partition's totals, which it is asked once
    /// ([F195](../../../docs/src/features/partition-totals.md))
    totals_served: AtomicBool,
    /// What this client was built from, for one that [`Shoal::pinned`] builds beside it
    parts: Arc<Parts>,
    /// Where the connections opened through the endpoints are counted
    links: LinkBoard,
    /// The database kind we are querying
    phantom: PhantomData<S>,
}

/// Everything a client is built from, once its endpoints are resolved
///
/// One struct rather than eight arguments to [`Shoal::connect`], with every default the three
/// shorthand constructors take.
#[derive(Clone)]
pub(crate) struct Parts {
    /// The addresses of the servers to connect to, already resolved
    pub(crate) endpoints: Vec<SocketAddr>,
    /// What to prove this client's identity with and what to encrypt with
    pub(crate) options: ClientOptions,
    /// How to size and age the pool through the endpoints
    pub(crate) pool: PoolConfig,
    /// How to size and age the pool to each node a query is routed to
    pub(crate) node_pool: PoolConfig,
    /// How long to give each part of this client's work
    pub(crate) deadlines: Deadlines,
    /// What every send says about its reads unless told otherwise
    pub(crate) read_options: SendOptions,
    /// How this client's connections carry what is longer than one frame
    pub(crate) streams: StreamConfig,
    /// Where this client sends its queries
    pub(crate) routing: Routing,
    /// Whether a result stream that ends before its answers are all in cancels them
    /// ([F75](../../../docs/src/features/client-cancel.md))
    pub(crate) cancel_abandoned: bool,
    /// The fingerprint of an ancestor schema to present at the hello instead of this one's
    pub(crate) presented: Option<u64>,
    /// The congestion control a connection runs under once it carries an object operation, if one
    /// is named ([F112](../../../docs/src/features/object-congestion.md))
    pub(crate) object_congestion: Option<String>,
}

impl Parts {
    /// Every default, for some endpoints and options
    ///
    /// # Arguments
    ///
    /// * `endpoints` - The addresses of the servers to connect to, already resolved
    /// * `options` - What to prove this client's identity with and what to encrypt with
    pub(crate) fn new(endpoints: Vec<SocketAddr>, options: ClientOptions) -> Self {
        Parts {
            endpoints,
            options,
            pool: PoolConfig::default(),
            node_pool: PoolConfig::per_node(),
            deadlines: Deadlines::default(),
            read_options: SendOptions::default(),
            streams: StreamConfig::default(),
            routing: Routing::default(),
            cancel_abandoned: true,
            presented: None,
            object_congestion: None,
        }
    }
}

impl<S: QuerySupport> Shoal<S> {
    /// Start describing a client rather than naming one
    ///
    /// This is the way to reach anything the three constructors below do not take: several
    /// endpoints, a pool sized for this caller, or a deadline. Those constructors remain the
    /// shorthand for the common case, and each is this builder with everything left at its
    /// default.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn example<S: shoal_proto::shared::traits::QuerySupport>() -> Result<(), shoal_client::client::Errors>
    /// # where for<'a> <<S as shoal_proto::shared::traits::QuerySupport>::ResponseKinds as rkyv::Archive>::Archived:
    /// #     rkyv::bytecheck::CheckBytes<rkyv::rancor::Strategy<rkyv::validation::Validator<
    /// #         rkyv::validation::archive::ArchiveValidator<'a>,
    /// #         rkyv::validation::shared::SharedValidator>, rkyv::rancor::Error>> {
    /// use shoal_client::client::Shoal;
    ///
    /// let client = Shoal::<S>::builder()
    ///     .endpoints(["10.0.0.1:12000", "10.0.0.2:12000"])
    ///     .build()
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn builder() -> ShoalBuilder<S> {
        ShoalBuilder::new()
    }

    /// Resolve one address into every address it stands for
    ///
    /// The three constructors take a single `A: ToSocketAddrs` and this is what they turn it into.
    /// **Every** answer is kept rather than the first, so a name with several records behind it
    /// produces a client that has somewhere else to go when one of them stops answering. Before
    /// this the client called `.next()` on the same iterator and threw the rest away.
    ///
    /// # Arguments
    ///
    /// * `addr` - The address of the server to connect too
    async fn resolve<A: ToSocketAddrs>(addr: A) -> Result<Vec<SocketAddr>, Errors> {
        // ask the resolver what this address is
        let resolved: Vec<SocketAddr> = tokio::net::lookup_host(addr)
            .await
            .map_err(|e| Errors::DnsResolution(format!("failed to resolve host: {e}")))?
            .collect();
        // an address that resolved to nothing leaves us with nowhere to go
        if resolved.is_empty() {
            return Err(Errors::DnsResolution("no addresses found for host".into()));
        }
        Ok(resolved)
    }

    /// Create a new shoal client
    ///
    /// This offers no credentials, which is what a server with no `auth` section wants and what
    /// every client did before there was authentication. Against a server that requires proof this
    /// fails at connect time with [`ConnectError::AuthRequired`] — use
    /// [`Shoal::with_credentials`] instead.
    ///
    /// # Arguments
    ///
    /// * `addr` - The address of the server to connect too
    pub async fn new<A: ToSocketAddrs>(addr: A) -> Result<Self, Errors>
    where
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        Shoal::connect(Parts::new(
            Shoal::<S>::resolve(addr).await?,
            ClientOptions::new(),
        ))
        .await
    }

    /// Create a new shoal client that can prove who it is
    ///
    /// The credentials are used on every connection the pool opens, including the ones it opens to
    /// replace a connection that died, because they live on the connection manager and `bb8`
    /// already treats making a connection as the place one becomes usable.
    ///
    /// # Arguments
    ///
    /// * `addr` - The address of the server to connect too
    /// * `credentials` - What to prove this client's identity with
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn example<S: shoal_proto::shared::traits::QuerySupport>() -> Result<(), shoal_client::client::Errors>
    /// # where for<'a> <<S as shoal_proto::shared::traits::QuerySupport>::ResponseKinds as rkyv::Archive>::Archived:
    /// #     rkyv::bytecheck::CheckBytes<rkyv::rancor::Strategy<rkyv::validation::Validator<
    /// #         rkyv::validation::archive::ArchiveValidator<'a>,
    /// #         rkyv::validation::shared::SharedValidator>, rkyv::rancor::Error>> {
    /// use shoal_client::client::Shoal;
    /// use shoal_proto::shared::auth::Credentials;
    ///
    /// let client = Shoal::<S>::with_credentials(
    ///     "127.0.0.1:12000",
    ///     Credentials::scram("reader", "hunter2"),
    /// )
    /// .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn with_credentials<A: ToSocketAddrs>(
        addr: A,
        credentials: Credentials,
    ) -> Result<Self, Errors>
    where
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        let options = ClientOptions::new().credentials(credentials);
        Shoal::connect(Parts::new(Shoal::<S>::resolve(addr).await?, options)).await
    }

    /// Create a new shoal client from a full set of options
    ///
    /// This is what [`Shoal::new`] and [`Shoal::with_credentials`] both are, spelled out. Reach for
    /// it when a connection needs more than one thing said about it — encryption, credentials, or
    /// both — rather than for a fourth constructor naming the combination.
    ///
    /// # Arguments
    ///
    /// * `addr` - The address of the server to connect too
    /// * `options` - What to prove this client's identity with and what to encrypt with
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn example<S: shoal_proto::shared::traits::QuerySupport>() -> Result<(), shoal_client::client::Errors>
    /// # where for<'a> <<S as shoal_proto::shared::traits::QuerySupport>::ResponseKinds as rkyv::Archive>::Archived:
    /// #     rkyv::bytecheck::CheckBytes<rkyv::rancor::Strategy<rkyv::validation::Validator<
    /// #         rkyv::validation::archive::ArchiveValidator<'a>,
    /// #         rkyv::validation::shared::SharedValidator>, rkyv::rancor::Error>> {
    /// use shoal_client::client::{ClientOptions, Shoal};
    /// use shoal_proto::shared::auth::Credentials;
    /// use shoal_proto::shared::tls::TlsClientOptions;
    ///
    /// let client = Shoal::<S>::with_options(
    ///     "127.0.0.1:12000",
    ///     ClientOptions::new()
    ///         .credentials(Credentials::scram("reader", "hunter2"))
    ///         .tls(TlsClientOptions::new("/etc/shoal/ca.pem")),
    /// )
    /// .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn with_options<A: ToSocketAddrs>(
        addr: A,
        options: ClientOptions,
    ) -> Result<Self, Errors>
    where
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        Shoal::connect(Parts::new(Shoal::<S>::resolve(addr).await?, options)).await
    }

    /// Build a client and its pool
    ///
    /// Every public constructor lands here rather than one calling the other, so that the ten line
    /// `where` clause each of them carries exists once.
    ///
    /// # Arguments
    ///
    /// * `parts` - Everything the client is built from
    pub(crate) async fn connect(parts: Parts) -> Result<Self, Errors>
    where
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // kept whole, since a client pinned to one member is built from the same
        let kept = Arc::new(parts.clone());
        let Parts {
            endpoints,
            options,
            pool: pool_config,
            node_pool,
            deadlines,
            read_options,
            streams,
            routing,
            cancel_abandoned,
            presented,
            object_congestion,
        } = parts;
        // create a channel for our connection pool and our tcp proxy
        let (proxy_tx, proxy_rx) = kanal::unbounded_async();
        // assume the server accepts what we do until it tells us otherwise when we connect
        let peer_max_frame_bytes = Arc::new(AtomicU32::new(protocol::DEFAULT_MAX_FRAME_BYTES));
        // and that it assembles no stream until a connection's ack says it does (F73)
        let peer_max_body = Arc::new(AtomicU64::new(0));
        // track which connections have stopped being read, so the pool stops handing them out
        let dead_conns = Arc::new(HashMap::with_capacity(16));
        // every open connection's shared write half, which a cancel finds its connections in,
        // and the bundles cancelled lately, whose late frames are expected (F75)
        let writers: Writers = Arc::new(HashMap::with_capacity(16));
        let recent = Arc::new(RecentCancels::default());
        // the endpoints a router compares its members against, kept before the manager takes them
        let seeds = endpoints.clone();
        // whether this client is shutting down, which the manager reads before every dial so a
        // pool this client left behind opens nothing (Resolved #303)
        let is_shutting_down = Arc::new(AtomicBool::new(false));
        // Create a new shoal connection manager
        let manager = ShoalConnectionManager::new(
            endpoints,
            deadlines.handshake,
            proxy_tx,
            &dead_conns,
            &writers,
            &peer_max_frame_bytes,
            &peer_max_body,
            presented.unwrap_or(S::SCHEMA_FINGERPRINT),
            options,
            streams,
            &is_shutting_down,
        )?;
        // the connections set apart for long streams, opened only when one is needed, sharing
        // the manager's ids, proxy and dead connections with the pool every other send uses
        // ([F73](../../../docs/src/features/bodies-across-frames.md))
        let set_apart = |size: u32| {
            (size > 0).then(|| {
                bb8::Pool::builder()
                    .min_idle(0)
                    .max_size(size)
                    .connection_timeout(pool_config.connection_timeout)
                    .idle_timeout(pool_config.idle_timeout)
                    .max_lifetime(pool_config.max_lifetime)
                    .build_unchecked(manager.clone())
            })
        };
        let bulk_pool = set_apart(streams.dedicated_connections);
        // and connections of their own for a scan's pages, which a node paces to Bulk's share of the
        // link they leave by, so no object's answer shares one (F147), a Bulk page's apart from the
        // others' (F177), as many a level as hold a scan's pages at its node's eight a connection (item 386)
        let scan_pools = scans::ScanPools::new(streams.scan_connections, pool_config.max_size, &set_apart);
        // and connections of their own for Critical bundles, which a node reads and writes in its shard's Critical
        // queue, so no other connection's frames are ahead of theirs on either end (F174)
        let critical_pool = (streams.critical_connections > 0).then(|| {
            bb8::Pool::builder()
                .min_idle(0)
                .max_size(streams.critical_connections)
                .connection_timeout(pool_config.connection_timeout)
                .idle_timeout(pool_config.idle_timeout)
                .max_lifetime(pool_config.max_lifetime)
                .build_unchecked(manager.critical())
        });
        // the template every node's pool is made from, before the endpoint pool takes the manager
        let template = manager.clone();
        // and where the endpoints' connections are counted, for whoever follows them
        let links = manager.links.clone();
        // build our connection pool
        let pool = bb8::Pool::builder()
            .min_idle(pool_config.min_idle)
            .max_size(pool_config.max_size)
            .connection_timeout(pool_config.connection_timeout)
            .idle_timeout(pool_config.idle_timeout)
            .max_lifetime(pool_config.max_lifetime)
            .build(manager)
            .await
            .map_err(Errors::Handshake)?;
        // build a channel for sending and recieving response streams on
        let (channel_queue_tx, channel_queue_rx) = kanal::bounded_async(8192);
        // create a map for storing what channels to send response streams on
        let channel_map = Arc::new(HashMap::with_capacity(1024));
        // the topology every connection's reader installs into
        let topology = Arc::new(TopologyState::new());
        // the nodes a connection died on owing answers, which the readers mark and nothing is
        // routed to for a moment (F74)
        let suspects = Arc::new(Suspects::default());
        // the leaders the client's writes are told of, which the readers fill and the router
        // aims each group's next writes at (F74)
        let hints = Arc::new(LeaderHints::default());
        // what picks the node each query goes to, unless this client sends through its endpoints
        let router = match routing {
            Routing::Topology => Some(Arc::new(Router::new(
                topology.clone(),
                template,
                node_pool,
                streams.dedicated_connections,
                streams.scan_connections,
                streams.critical_connections,
                &seeds,
                suspects.clone(),
                hints.clone(),
            ))),
            Routing::Endpoints => None,
        };
        // create the response proxy for this client
        let proxy = ShoalTcpProxy::<S::QueryKinds, S::ResponseKinds>::new(
            proxy_rx,
            &channel_map,
            &dead_conns,
            &is_shutting_down,
            &topology,
            &suspects,
            &hints,
            streams,
        )
        .with_cancels(&recent);
        // start our proxy
        let proxy_handle = tokio::spawn(async move { proxy.start().await });
        // build our client
        let shoal = Shoal {
            pool,
            bulk_pool,
            scan_pools,
            critical_pool,
            channel_map,
            channel_queue_tx,
            channel_queue_rx,
            is_shutting_down,
            dead_conns,
            peer_max_frame_bytes,
            peer_max_body,
            streams,
            proxy_handle,
            topology,
            read_options,
            router,
            canceller: cancel_abandoned.then(|| Canceller::new(&writers, &recent)),
            writers,
            presented,
            // the bound an object attempt's progress is held to (item 308)
            object_attempt: deadlines.object_attempt,
            // and the congestion control a connection takes once it carries an object (F112)
            object_congestion,
            totals_served: AtomicBool::new(false),
            parts: kept,
            links,
            phantom: PhantomData,
        };
        Ok(shoal)
    }

    /// Build a client that sends everything it is asked to one member of this client's cluster
    ///
    /// It proves and encrypts what this client does, and is told the same of its deadlines, its streams and its reads,
    /// so a tool that was handed a client needs nothing else to ask one node. It sends through that member alone
    /// ([`Routing::Endpoints`]): the member answers a read it holds a copy for, and forwards what it does not. So it
    /// scans no cluster, whose scan reads every member's copies
    /// ([F74](../../../docs/src/features/client-routing.md)).
    ///
    /// # Arguments
    ///
    /// * `node` - The member
    ///
    /// # Errors
    ///
    /// Fails if this client's topology, as it was last pushed, has no such member, if its address resolves to none this
    /// client could dial, or if it cannot be connected to.
    #[instrument(name = "Shoal::pinned", skip_all, err(Debug))]
    pub async fn pinned(&self, node: NodeId) -> Result<Self, Errors>
    where
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // where the topology says clients reach it
        let members = self.topology().map(|topology| topology.members).unwrap_or_default();
        let Some(member) = members.into_iter().find(|member| member.node == node) else {
            return Err(Errors::Config(format!("node {} is no member of the cluster this client knows", node.0)));
        };
        let resolved = tokio::net::lookup_host(&member.client)
            .await
            .map_err(|error| Errors::DnsResolution(format!("failed to resolve {}: {error}", member.client)))?;
        // an address that would reach another host, this one for a start, is never dialled for it
        let loopback = self.parts.endpoints.iter().all(|seed| seed.ip().is_loopback());
        let endpoints: Vec<SocketAddr> = resolved.filter(|addr| routing::dialable(addr, loopback)).collect();
        if endpoints.is_empty() {
            return Err(Errors::Config(format!(
                "node {} is advertised at {}, which this client cannot dial",
                node.0, member.client
            )));
        }
        let mut parts = Parts::clone(&self.parts);
        // its certificate is asked for the name it advertises, unless the caller named one
        if let Some(tls) = parts.options.tls.as_mut().filter(|tls| tls.server_name.is_none()) {
            tls.server_name = routing::advertised_name(&member.client);
        }
        parts.endpoints = endpoints;
        // it is one node's pool, sized as those this client keeps to each node are
        parts.pool = parts.node_pool;
        parts.routing = Routing::Endpoints;
        Self::connect(parts).await
    }

    /// Follow the connections this client holds through its endpoints
    ///
    /// It is told as each opens and as each is lost, whether or not anything is being asked of this client, which a send
    /// alone would find out only by failing. Those to the members its queries are routed to are not counted. A pool lets go
    /// of a connection that is old or idle and opens another, so for a moment none may be open while the server is well.
    #[must_use]
    pub fn link(&self) -> tokio::sync::watch::Receiver<LinkState> {
        self.links.subscribe()
    }

    /// Connect through the endpoints again now, rather than as the next send asks for a connection
    ///
    /// The pool lets go of the connections that were lost as it is asked for one, and this leaves it with one that works.
    /// Nothing that was sent before is sent again.
    ///
    /// # Errors
    ///
    /// Why no endpoint could be connected to, as the last of them said, where a send is only told that the pool had no
    /// connection to give.
    #[instrument(name = "Shoal::redial", skip_all, err(Debug, level = "debug"))]
    pub async fn redial(&self) -> Result<(), Errors> {
        // one dialled outside the pool first, whose refusal is the server's own, given up on where the pool would
        let patience = self.parts.pool.connection_timeout;
        let dialled = tokio::time::timeout(patience, self.pool.dedicated_connection()).await;
        let _held = dialled
            .unwrap_or_else(|_| {
                let said = format!("no answer within {patience:?}");
                Err(ConnectError::Io(std::io::Error::new(ErrorKind::TimedOut, said)))
            })
            .map_err(Errors::Handshake)?;
        // then the pool is asked for one, held beside the first so there is no moment with none open
        self.pool
            .get()
            .await
            .map_err(|error| Errors::ConnectionPool(format!("failed to get connection from pool: {error}")))?;
        Ok(())
    }

    /// Refuse a query or an object operation on a client that presents an ancestor's fingerprint
    ///
    /// Such a client is built for admin requests alone (F93): a node of the ancestor's build
    /// would read a query of a table the ancestor lacks as one it cannot validate, and a client
    /// that says so here names why.
    pub(crate) fn refuse_queries(&self) -> Result<(), Errors> {
        match self.presented {
            Some(ancestor) => Err(Errors::Config(format!(
                "this client presents the fingerprint of an ancestor schema, {ancestor:#018x}, \
                 and sends admin requests alone"
            ))),
            None => Ok(()),
        }
    }

    /// Build a new query object
    #[allow(clippy::unused_self)]
    pub fn query(&self) -> Queries<S> {
        Queries::default()
    }

    /// How many connections this client holds open: the shared pool's and those set apart for
    /// long streams
    #[must_use]
    pub fn connections(&self) -> (u32, u32) {
        let bulk = self
            .bulk_pool
            .as_ref()
            .map_or(0, |pool| pool.state().connections);
        (self.pool.state().connections, bulk)
    }

    /// How many connections this client holds open for its scans' pages, apart from those set
    /// apart for long streams ([F147](../../../docs/src/features/scan-link-pace.md)), every level's
    #[must_use]
    pub fn scan_connections(&self) -> u32 {
        // a Bulk page's and the others' together
        let (bulk, foreground) = self.scan_pools.connections();
        bulk + foreground
    }

    /// How many of its scan connections this client holds open for Standard and Critical pages, apart
    /// from the Bulk pages' ([F177](../../../docs/src/features/latency-levels-at-a-link.md))
    #[must_use]
    pub fn foreground_scan_connections(&self) -> u32 {
        self.scan_pools.connections().1
    }

    /// How many connections this client holds open for its Critical bundles, apart from every other connection
    /// ([F174](../../../docs/src/features/latency-levels-in-the-shard.md))
    #[must_use]
    pub fn critical_connections(&self) -> u32 {
        self.critical_pool.as_ref().map_or(0, |pool| pool.state().connections)
    }

    /// How many of this client's scan pages are asked and not yet answered, each holding a place
    /// on the connection it was written to, eight a connection at most
    /// ([item 386](../../../docs/src/appendix/resolved/scan-pages-held-to-the-bound.md))
    #[must_use]
    pub fn scan_pages_owed(&self) -> usize {
        // every open connection's count, a connection being dropped counting nothing
        self.writers
            .pin()
            .values()
            .filter_map(std::sync::Weak::upgrade)
            .map(|shared| shared.scan_pages())
            .sum()
    }

    /// How many slots this client keeps for answers it is owed or waits for, every query's and every
    /// scan page's, for the tests that hold a client to forgetting what nothing will answer
    /// ([Resolved #412](../../../docs/src/appendix/resolved/left-page-slot-forgotten.md))
    #[doc(hidden)]
    #[must_use]
    pub fn channel_slots(&self) -> usize {
        self.channel_map.pin().len()
    }

    /// Where this client sends its queries
    /// ([F74](../../../docs/src/features/client-routing.md))
    #[must_use]
    pub fn routing(&self) -> Routing {
        if self.router.is_some() {
            Routing::Topology
        } else {
            Routing::Endpoints
        }
    }

    /// Where a query would be sent if it were sent now, and what holds the partitions it names, with nothing sent
    /// ([F74](../../../docs/src/features/client-routing.md))
    ///
    /// None where there is nothing to route by: a standalone node, a client told of no topology yet, or one that
    /// sends through its endpoints alone ([`Routing::Endpoints`]). It is what the next query would do, so for a read
    /// at `One` that no endpoint of the client's holds it names the member whose turn it is, and takes no turn.
    ///
    /// # Arguments
    ///
    /// * `query` - The query
    /// * `read` - The level it would be read at, or none for its table's own policy
    #[must_use]
    pub fn route_of(&self, query: &S::QueryKinds, read: Option<ReadLevel>) -> Option<QueryPath> {
        self.router.as_ref()?.path_of::<S>(query, read)
    }

    /// The connections this client holds to each node it has routed a query to, shared and set
    /// apart for long streams, by node
    ///
    /// Empty for a client that sends through its endpoints, or has routed nothing yet. A node that
    /// is the client's one endpoint shares the endpoint pools and is not listed
    /// ([F74](../../../docs/src/features/client-routing.md)).
    #[must_use]
    pub fn node_connections(&self) -> Vec<(NodeId, u32, u32)> {
        self.router
            .as_ref()
            .map(|router| router.connections())
            .unwrap_or_default()
    }

    /// The cluster's topology as the servers last pushed it, if any connection has read one
    ///
    /// Every connection subscribes as it opens, so this is populated soon after the client is,
    /// and moves whenever a member joins, leaves, changes role or health, or the placement is
    /// initialized ([F39](../../../../docs/src/features/membership.md)).
    #[must_use]
    pub fn topology(&self) -> Option<TopologyFrame> {
        self.topology
            .frame
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    /// The routes a scan of a cluster reads by, once any connection has heard what its node pushes:
    /// none for a standalone node, whose topology places nothing
    /// ([F153](../../../docs/src/features/cluster-scan-driver.md))
    ///
    /// Every connection subscribes as it opens and is answered with its node's map at once, a
    /// standalone node's of version zero, so this waits only until the first answer is read.
    ///
    /// # Arguments
    ///
    /// * `within` - How long to wait for a first answer, past which the node is taken to be alone
    pub(crate) async fn scan_routes(&self, within: Duration) -> Option<Arc<RouteTable>> {
        let deadline = Instant::now() + within;
        // a frame of any version says the node answered its subscription
        loop {
            let heard = self
                .topology
                .frame
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_some();
            if heard || Instant::now() >= deadline {
                return self.topology.routes();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// The routes as they stand, newer than those a scan read by if a map arrived since
    ///
    /// # Arguments
    ///
    /// * `since` - The version the scan holds
    pub(crate) fn newer_routes(&self, since: u64) -> Option<Arc<RouteTable>> {
        self.topology.routes().filter(|routes| routes.version > since)
    }

    /// Wait until the topology is newer than a version, and say which version it reached
    ///
    /// # Arguments
    ///
    /// * `since` - The version already seen; zero waits for the first frame
    ///
    /// # Errors
    ///
    /// Fails if the client is dropped while waiting.
    pub async fn topology_changed(&self, since: u64) -> Result<u64, Errors> {
        let mut watch = self.topology.version.subscribe();
        let reached = watch
            .wait_for(|version| *version > since)
            .await
            .map_err(|_| Errors::ConnectionPool("the client was dropped".to_string()))?;
        Ok(*reached)
    }

    /// Send an admin request over a connection and wait for the cluster's answer
    ///
    /// A read is answered by whichever node the connection reached; a mutation is authorized
    /// against the committed admins by this connection's principal, versioned by the request's
    /// expected topology version, made idempotent by its operation id, and committed by the
    /// control leader ([F39](../../../../docs/src/features/membership.md)).
    ///
    /// # Arguments
    ///
    /// * `request` - What is asked
    ///
    /// # Errors
    ///
    /// Fails if no connection could be had, the request could not be written or the server
    /// answered with a frame level error; a refusal is an `Err` inside the response.
    #[instrument(name = "Shoal::admin", skip_all, err(Debug))]
    pub async fn admin(&self, request: &AdminRequest) -> Result<AdminResponse, Errors> {
        self.admin_over(&self.pool, request).await
    }

    /// Send an admin request to one node, over the connections this client keeps to it
    ///
    /// Those prove and encrypt what the client's own do, so a node reached so needs no second client: only the control
    /// leader holds every member's figures, say, and a follower names it
    /// ([Resolved #562](../../../docs/src/appendix/resolved/cluster-tab-leader-signed-in.md)).
    ///
    /// Like [`Shoal::admin`] it has no deadline of its own.
    ///
    /// # Arguments
    ///
    /// * `node` - The node to ask, which is never swapped for another
    /// * `request` - What is asked
    ///
    /// # Errors
    ///
    /// Fails if this client sends through its endpoints alone ([`Routing::Endpoints`]), if the node is no member it
    /// knows of or cannot be reached, and as [`Shoal::admin`] does.
    #[instrument(name = "Shoal::admin_on", skip_all, err(Debug))]
    pub async fn admin_on(&self, node: NodeId, request: &AdminRequest) -> Result<AdminResponse, Errors> {
        // only a client that routes by the topology keeps connections to each node
        let Some(router) = &self.router else {
            return Err(Errors::Config(format!(
                "this client sends through its endpoints alone, so it cannot ask node {}",
                node.0
            )));
        };
        let Some(pools) = router.pools(node).await else {
            return Err(Errors::ConnectionPool(format!(
                "node {} is not a member this client can reach",
                node.0
            )));
        };
        // the one endpoint this client was given is asked over the pool it has already
        let pool = match &pools {
            routing::NodePools::Endpoints => &self.pool,
            routing::NodePools::Own { pool, .. } => pool,
        };
        self.admin_over(pool, request).await
    }

    /// Send an admin request over a pool's connection and wait for the answer
    ///
    /// # Arguments
    ///
    /// * `pool` - The pool whose node is asked
    /// * `request` - What is asked
    ///
    /// # Errors
    ///
    /// As [`Shoal::admin`] does.
    async fn admin_over(
        &self,
        pool: &bb8::Pool<ShoalConnectionManager>,
        request: &AdminRequest,
    ) -> Result<AdminResponse, Errors> {
        // an id for the answer to come back under, tracked like a query's
        let mut id = Uuid::new_v4();
        let (response_tx, response_rx) = self.track_response(&mut id, false)?;
        // its slot goes with it however this ends, a caller that gave up waiting included (F192)
        let _slot = Untrack {
            channel_map: &self.channel_map,
            id,
        };
        // the body, then the header that announces it
        let body = proto_admin::encode_body(&id, request)
            .map_err(|error| Errors::Config(format!("encoding an admin request: {error}")))?;
        let preamble =
            protocol::client_preamble(MessageType::Admin, body.len(), self.peer_max_frame_bytes())?;
        // write it over a pooled connection
        let outcome = async {
            let conn = pool.get().await.map_err(|e| {
                Errors::ConnectionPool(format!("failed to get connection from pool: {e}"))
            })?;
            // through the connection's shared half, behind any cancel queued on it (F75)
            let mut bufs = [IoSlice::new(&preamble), IoSlice::new(&body)];
            conn.shared.write(&mut bufs[..]).await?;
            // the answer is owed by this connection, so a dead one fails it
            self.owe(&id, &conn, 1, &response_tx);
            if self.dead_conns.pin().contains_key(&conn.id) {
                return Err(Errors::Server {
                    query_id: Some(id),
                    index: None,
                    code: ErrorCode::ConnectionLost,
                    msg: "the connection this request was written to had already stopped"
                        .to_owned(),
                });
            }
            // wait for the answer, whichever shape it takes
            match response_rx.recv().await.map_err(receive_failed)? {
                ClientMsg::Admin(json) => proto_admin::decode_rest::<AdminResponse>(&json)
                    .map_err(|error| Errors::Config(format!("decoding an admin answer: {error}"))),
                ClientMsg::ServerError(code, msg, _) => Err(Errors::Server {
                    query_id: Some(id),
                    index: None,
                    code,
                    msg,
                }),
                ClientMsg::Response(..) | ClientMsg::Object(..) | ClientMsg::Scan(..) | ClientMsg::End(_) => {
                    Err(Errors::Config(
                        "the server answered an admin request with another kind of answer"
                            .to_string(),
                    ))
                }
            }
        }
        .await;
        // whatever happened, this id is done and its channel pair goes back to the queue
        forget_slot(&self.channel_map, &id);
        let _ = self.channel_queue_tx.send((response_tx, response_rx)).await;
        outcome
    }

    /// Get the largest frame the server on the other end of this client will accept
    fn peer_max_frame_bytes(&self) -> u32 {
        self.peer_max_frame_bytes.load(Ordering::Relaxed)
    }

    /// How many query ids this client is tracking an answer for
    ///
    /// Every bundle, stream and admin request in flight holds one, and gives it back when its
    /// answer ends or it is dropped. A count that grows while nothing is in flight is a leak.
    #[must_use]
    pub fn tracked(&self) -> usize {
        self.channel_map.len()
    }

    /// Record that a tracked id's bundle was written to a connection and is owed answers there
    ///
    /// The connection's write half is held until its last answer is read, so the pool letting the
    /// connection go closes nothing still owed ([Resolved #317](../../../docs/src/appendix/resolved/owed-connection-kept.md)).
    ///
    /// # Arguments
    ///
    /// * `id` - The tracked id
    /// * `conn` - The connection the bundle was written to
    /// * `queries` - How many answers it is owed
    /// * `tx` - The id's channel, to register it again if its slot is gone
    fn owe(&self, id: &Uuid, conn: &ShoalConnection, queries: usize, tx: &AsyncSender<ClientMsg>) {
        // the client's map of slots, as a scan page's front written off its scan's task says it too
        owe_in(&self.channel_map, id, conn, queries, tx);
    }

    /// Add a response stream to our channel map
    ///
    /// A pinned id is the caller's identity for the bundle and is never re-minted: a collision
    /// means the same bundle is still in flight on this client, and the send is refused
    /// rather than sent under a different name ([F42](../../../docs/src/features/primary-failover.md)).
    ///
    /// # Arguments
    ///
    /// * `query_id` - The bundle id, re-minted on a collision unless pinned
    /// * `pinned` - Whether the id is the caller's and must stay what it is
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    fn track_response(
        &self,
        query_id: &mut Uuid,
        pinned: bool,
    ) -> Result<(AsyncSender<ClientMsg>, AsyncReceiver<ClientMsg>), Errors> {
        // a query's slot, which no body of a scan's is assembled for
        self.track_slot(query_id, pinned, None)
    }

    /// Add a slot to our channel map, a scan page's with what its page holds
    ///
    /// # Arguments
    ///
    /// * `query_id` - The bundle or page id, re-minted on a collision unless pinned
    /// * `pinned` - Whether the id is the caller's and must stay what it is
    /// * `page` - What a scan page's slot holds, for a page's slot
    fn track_slot(
        &self,
        query_id: &mut Uuid,
        pinned: bool,
        page: Option<PageSlot>,
    ) -> Result<(AsyncSender<ClientMsg>, AsyncReceiver<ClientMsg>), Errors> {
        // the client's map of slots and its queue of channel pairs, as a scan page's front written
        // off its scan's task tracks its slot too (item 394)
        track_slot_in(&self.channel_map, &self.channel_queue_rx, &self.channel_queue_tx, query_id, pinned, page)
    }

    /// Send a query to our server
    ///
    /// The stamps this bundle cost on the way out are dropped. A caller that wants them - which
    /// is the stage profiler and nothing else - calls [`Shoal::send_stamped`] instead.
    #[instrument(name = "Shoal::send", skip_all, err(Debug))]
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub async fn send(&self, queries: Queries<S>) -> Result<ShoalResultStream<S>, Errors> {
        // the stamps are a zero sized type unless this is a profiling build, so dropping them
        // here costs nothing
        self.send_stamped(queries).await.map(|(stream, _)| stream)
    }

    /// Send a bundle of queries, saying how its reads are to be served
    ///
    /// The options override the client's defaults for this bundle alone: a read level, a
    /// deadline shorter than the server's, and the tokens earlier writes handed back
    /// ([F41](../../../docs/src/features/read-consistency.md)). A server that does not read
    /// the section is sent none and serves the bundle as it always has.
    ///
    /// # Arguments
    ///
    /// * `queries` - The queries to execute
    /// * `options` - How the bundle's reads are served
    #[instrument(name = "Shoal::send_with", skip_all, err(Debug))]
    pub async fn send_with(
        &self,
        queries: Queries<S>,
        options: &SendOptions,
    ) -> Result<ShoalResultStream<S>, Errors> {
        self.send_stamped_with(queries, options)
            .await
            .map(|(stream, _)| stream)
    }

    /// Send a query to our server, keeping what sending it cost
    ///
    /// The four stamps returned beside the stream are batch level costs shared by every query in
    /// the bundle, the same ones [`ShoalQueryStream::send`] hands back. They are a zero sized type
    /// unless the `stage-profile` feature is on, which is what lets [`Shoal::send`] delegate here
    /// without paying for anything.
    ///
    /// This exists because the one shot path could not be stage profiled at all: every driver
    /// that sends a query at a time went through [`Shoal::send_one`], and no client side stamp
    /// survived it
    /// ([Resolved #76](../../../docs/src/appendix/resolved/stage-join.md)).
    ///
    /// # Arguments
    ///
    /// * `queries` - The queries to execute
    #[instrument(name = "Shoal::send_stamped", skip_all, err(Debug))]
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub async fn send_stamped(
        &self,
        queries: Queries<S>,
    ) -> Result<(ShoalResultStream<S>, BatchStamps), Errors> {
        self.send_stamped_with(queries, &self.read_options).await
    }

    /// Send a bundle with options and keep what sending it cost
    ///
    /// [`Shoal::send_stamped`] with the client's default options, and [`Shoal::send_with`]
    /// with the stamps kept, are both this.
    ///
    /// # Arguments
    ///
    /// * `queries` - The queries to execute
    /// * `options` - How the bundle's reads are served
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub async fn send_stamped_with(
        &self,
        mut queries: Queries<S>,
        options: &SendOptions,
    ) -> Result<(ShoalResultStream<S>, BatchStamps), Errors> {
        // start timing this bundle
        let mut stamps = BatchStamps::entered_now();
        // a pinned identity is the bundle's id; the id is tracked before the bundle is
        // serialized, since the id is inside the bytes and a collision may re-mint it
        if let Some(identity) = options.identity {
            queries.id = identity;
        }
        let (response_tx, response_rx) =
            {
                // a client presenting an ancestor's fingerprint sends no query
                self.refuse_queries()?;
                self.track_response(&mut queries.id, options.identity.is_some())?
            };
        // where each run of the bundle goes, and the runs' bytes (F74)
        let id = queries.id;
        let count = queries.queries.len();
        let (_, plan) = self.plan(&queries.queries, options);
        let runs = match serialize_runs(queries, &plan) {
            Ok(runs) => runs,
            Err(error) => {
                // nothing will be written, so the waiter goes and the channels go back
                forget_slot(&self.channel_map, &id);
                let _ = self.channel_queue_tx.send((response_tx, response_rx)).await;
                return Err(error);
            }
        };
        // record what serializing this bundle cost
        stamps.mark_serialized();
        self.send_planned(id, &runs, count, options, stamps, response_tx, response_rx)
            .await
    }

    /// Plan a bundle into runs, each with the node it goes to
    ///
    /// One run through the endpoints when this client does not route, or has no topology to
    /// route by yet. Returns the route table version it was planned at, zero for none
    /// ([F74](../../../docs/src/features/client-routing.md)).
    ///
    /// # Arguments
    ///
    /// * `queries` - The bundle's queries
    /// * `options` - How the bundle's reads are served, which says where its reads may go
    fn plan(
        &self,
        queries: &[S::QueryKinds],
        options: &SendOptions,
    ) -> (u64, Vec<(Option<NodeId>, usize, usize)>) {
        match &self.router {
            Some(router) => router.plan::<S>(queries, options.read),
            None => (0, vec![(None, 0, queries.len())]),
        }
    }

    /// Send a planned bundle whose id is tracked and whose runs are serialized
    ///
    /// The half of a send that a retry repeats: the same bytes under the same id. A connection is
    /// taken for every node the runs go to before anything is written - a node that cannot give
    /// one has its runs sent through the endpoints instead - and each connection's runs are then
    /// written in the bundle's order. Every failure before the first write gives the waiter
    /// back, so a pinned id can be tracked again for the next try
    /// ([F42](../../../docs/src/features/primary-failover.md)).
    ///
    /// **Once a run is on a socket, a later failure of the send is `ConnectionLost`**: the runs
    /// written may have applied, and a retry under the same identity is answered as they were
    /// ([F74](../../../docs/src/features/client-routing.md)). A bundle sent as several runs is
    /// read as an unbounded stream that ends once every index has been answered, since each run's
    /// frame flags its own last answer as the end.
    ///
    /// # Arguments
    ///
    /// * `id` - The bundle id, already tracked
    /// * `runs` - The bundle's runs, serialized, with where each goes
    /// * `queries` - How many queries are in the bundle, each owed one answer
    /// * `options` - How the bundle's reads are served
    /// * `stamps` - What the bundle has cost so far
    /// * `response_tx` - The tracked waiter's sender
    /// * `response_rx` - Its receiver
    #[allow(clippy::too_many_arguments)]
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    async fn send_planned(
        &self,
        id: Uuid,
        runs: &[RunBytes],
        queries: usize,
        options: &SendOptions,
        mut stamps: BatchStamps,
        response_tx: AsyncSender<ClientMsg>,
        response_rx: AsyncReceiver<ClientMsg>,
    ) -> Result<(ShoalResultStream<S>, BatchStamps), Errors> {
        // everything before the write, so a failure there gives the waiter back
        let before_write = async {
            // decide how each run is framed before we take a connection from the pool, so a
            // bundle too large for one frame and for a stream fails without ever consuming a pool
            // slot. the context names this send's own span, so the server's root hangs off it;
            // resolving it here rather than at the socket keeps it inside the span it is naming
            let trace = current_trace_context();
            let framed = runs
                .iter()
                .map(|run| {
                    plan_bundle(
                        trace.as_ref(),
                        run.bytes.len(),
                        self.peer_max_frame_bytes(),
                        self.peer_max_body.load(Ordering::Relaxed),
                    )
                })
                .collect::<Result<Vec<Framed>, Errors>>()?;
            // a connection for every target, one set apart where a run is a stream or the
            // caller marked the bundle bulk
            let wanted: Vec<(Option<NodeId>, bool)> = runs
                .iter()
                .zip(&framed)
                .map(|(run, framed)| (run.target, *framed == Framed::Streamed))
                .collect();
            let (targets, conns) = checkout(
                &self.pool,
                self.bulk_pool.as_ref(),
                self.critical_pool.as_ref(),
                self.router.as_deref(),
                &wanted,
                options.bulk,
                // a Critical bundle on the connections set apart for Critical's (F174)
                options.latency == Some(LatencyLevel::Critical),
            )
            .await?;
            Ok::<_, Errors>((trace, framed, targets, conns))
        };
        let (trace, framed, targets, mut conns) = match before_write.await {
            Ok(ready) => ready,
            Err(error) => {
                forget_slot(&self.channel_map, &id);
                let _ = self.channel_queue_tx.send((response_tx, response_rx)).await;
                return Err(error);
            }
        };
        // record what waiting on the connection pool cost
        //
        // this is where client side backpressure shows up once enough queries are in flight
        stamps.mark_pooled();
        // write each connection's runs, in the bundle's order, and record each as owed by the
        // connection it was written to once it is: a run that never reached the socket is not
        // owed anything by that connection
        let written = write_runs(
            &mut conns,
            &targets,
            runs,
            &framed,
            trace.as_ref(),
            options,
            &id,
            self.peer_max_frame_bytes(),
            self.streams.request_frame_bytes,
            |conn, run, _| self.owe(&id, conn, run.len, &response_tx),
        )
        .await;
        // a socket that failed mid-write may or may not have delivered its run, so the waiter
        // goes; a bundle part of which is already on a socket is an unknown outcome
        if let Err((error, any_written, start)) = written {
            forget_slot(&self.channel_map, &id);
            let _ = self.channel_queue_tx.send((response_tx, response_rx)).await;
            return Err(if any_written {
                partly_written(id, start, &error)
            } else {
                error
            });
        }
        // record that this bundle is now the sockets problem
        stamps.mark_written();
        // check that no connection died between being handed to us and being written to
        //
        // the read loop marks itself dead before it fails what it owed, so a sweep that ran
        // before a run was owed found nothing to fail. checking after registering is what closes
        // that window from the other side: one of the two always sees the other
        if conns
            .iter()
            .any(|(_, conn)| self.dead_conns.pin().contains_key(&conn.id))
        {
            // this stream is over before it started, so give its slot straight back
            forget_slot(&self.channel_map, &id);
            let _ = self.channel_queue_tx.send((response_tx, response_rx)).await;
            return Err(Errors::Server {
                query_id: Some(id),
                index: None,
                code: ErrorCode::ConnectionLost,
                msg: "a connection this query was written to had already stopped".to_owned(),
            });
        }
        // a bundle sent as several runs ends once every index is answered: each run's frame
        // flags its own last answer as the end, so the stream is read as an unbounded one and
        // its end is said here
        let split = runs.len() > 1;
        if split {
            response_tx
                .send(ClientMsg::End(queries))
                .await
                .map_err(send_failed)?;
        }
        // the client stops waiting a little after the bundle's own deadline, if it named one
        let deadline = options
            .deadline
            .map(|budget| tokio::time::Instant::now() + budget + DEADLINE_SLACK);
        // build a new shoal result stream
        let result_stream = ShoalResultStream {
            id,
            response_tx: Some(response_tx),
            response_rx: Some(KeptReceiver::new(response_rx)),
            channel_map: self.channel_map.clone(),
            channel_queue_tx: self.channel_queue_tx.clone(),
            next_index: 0,
            unbounded_queries: split,
            pending: BTreeMap::default(),
            phantom: PhantomData,
            span: Span::current(),
            deadline,
            open: Arc::new(AtomicBool::new(true)),
            canceller: self.canceller.clone(),
        };
        Ok((result_stream, stamps))
    }

    /// Point a retried bundle's runs at where they go now
    ///
    /// A bundle of one run is planned again under the newest topology; one of several keeps its
    /// runs, each still going to its node while that node can be routed to and through the
    /// endpoints otherwise. A try refused as routed by a stale map is not sent the same way
    /// again before the map moves: its runs go through the endpoints, whose node routes by its
    /// own newer map ([F74](../../../docs/src/features/client-routing.md)).
    ///
    /// # Arguments
    ///
    /// * `runs` - The runs, re-aimed in place
    /// * `queries` - The bundle's queries, kept when it is one run
    /// * `options` - How the bundle's reads are served
    /// * `planned_at` - The route table version the runs were last aimed by, moved on here
    /// * `stale` - Whether the last try was refused as routed by a stale map
    fn reaim(
        &self,
        runs: &mut [RunBytes],
        queries: Option<&Queries<S>>,
        options: &SendOptions,
        planned_at: &mut u64,
        stale: bool,
    ) {
        let Some(router) = &self.router else {
            return;
        };
        // the version the newest map is at, which a stale refusal waits to move
        let now = router.routes().map_or(0, |routes| routes.version);
        let stuck = stale && now == *planned_at;
        match (queries, runs) {
            // one run: wherever its first query goes now, through the endpoints while stuck
            (Some(queries), [run]) => {
                let (version, plan) = self.plan(&queries.queries, options);
                run.target = if stuck {
                    None
                } else {
                    plan.first().and_then(|(target, _, _)| *target)
                };
                *planned_at = version;
            }
            // several: each to its node while it can be routed to
            (_, runs) => {
                for run in runs.iter_mut() {
                    if stuck || run.target.is_some_and(|node| !router.node_usable(node)) {
                        run.target = None;
                    }
                }
                *planned_at = now;
            }
        }
    }

    /// Send a bundle and collect every answer, trying again under one identity while told to
    ///
    /// The bundle is serialized once under its identity - the caller's, or one minted here -
    /// and sent as the same bytes on every try, so the server sees one request however many
    /// times it was asked: a write a group applied answers its first result, never a second
    /// effect. A try ends in the answers, or in a failure; a failure that says to try again
    /// (`NotLeader`, `Unavailable`, `QuorumUnavailable`, `StaleTopology`, `ConnectionLost`,
    /// `OutcomeUnknown`, `Timeout`, a lost connection or an empty pool) is tried again after a
    /// pause that doubles from twenty milliseconds to half a second, while `retry`'s budget
    /// lasts; anything else, and the last failure once the budget is gone, is the caller's. With
    /// no `retry` there is one try ([F42](../../../docs/src/features/primary-failover.md)).
    ///
    /// A bundle routed by topology is serialized once as the runs it was planned into, and every
    /// try sends those runs again, each re-aimed at where it goes now
    /// ([F74](../../../docs/src/features/client-routing.md)).
    ///
    /// A try whose outcome was unknown (`OutcomeUnknown`, `ConnectionLost`) may have applied,
    /// and a later try refused by name says nothing about it. So once one has, whatever stops
    /// the loop is returned as `OutcomeUnknown`, carrying the last failure in its message: a
    /// caller can always tell "never applied" from "may have applied, and then a retry was
    /// refused" ([Resolved #125](../../../docs/src/appendix/resolved/retry-unknown-outcome.md)).
    ///
    /// # Arguments
    ///
    /// * `queries` - The queries to execute
    /// * `options` - How the bundle is served, and whether and how long to retry
    #[instrument(name = "Shoal::exec_with", skip_all, err(Debug))]
    pub async fn exec_with(
        &self,
        mut queries: Queries<S>,
        options: &SendOptions,
    ) -> Result<Vec<ShoalResponse<S>>, Errors>
    where
        <S::ResponseKinds as Archive>::Archived:
            rkyv::Deserialize<S::ResponseKinds, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // one identity for every try, serialized once: time-ordered, so a group that forgot it
        // can say so by its age ([F45](../../../docs/src/features/replica-migration.md))
        let mut identity = options.identity.unwrap_or_else(Uuid::now_v7);
        queries.id = identity;
        let count = queries.queries.len();
        // where each run goes, and its bytes; a bundle of one run keeps its queries, so a lone
        // write can be sent again under a new identity (F74)
        let (mut planned_at, plan) = self.plan(&queries.queries, options);
        let (mut kept, mut runs) = if plan.len() <= 1 {
            let runs = vec![RunBytes {
                target: plan.first().and_then(|(target, _, _)| *target),
                start: 0,
                len: count,
                bytes: rkyv::to_bytes::<_>(&queries)?,
            }];
            (Some(queries), runs)
        } else {
            (None, serialize_runs(queries, &plan)?)
        };
        let budget = options.retry;
        let started = Instant::now();
        let mut pause = RETRY_BACKOFF_MIN;
        let mut attempts = 0u32;
        // whether an earlier try may have applied, which no later refusal can take back
        let mut unknown = false;
        loop {
            attempts += 1;
            // one try: track the identity, send the bytes, collect every answer
            let outcome = async {
                let mut id = identity;
                let stamps = BatchStamps::entered_now();
                // a client presenting an ancestor's fingerprint sends no query
                self.refuse_queries()?;
                let (response_tx, response_rx) = self.track_response(&mut id, true)?;
                let (mut stream, _) = self
                    .send_planned(
                        identity,
                        &runs,
                        count,
                        options,
                        stamps,
                        response_tx,
                        response_rx,
                    )
                    .await?;
                let mut responses = Vec::with_capacity(count);
                while let Some(response) = stream.next().await? {
                    // a failure the server wrote as a response rather than as an error frame
                    // is a failure of this try all the same; a query that worked and found
                    // nothing is an answer
                    if let Err(error @ Errors::Server { .. }) =
                        response.suceeded(QuerySuceededOpts::default())
                    {
                        return Err(error);
                    }
                    responses.push(response);
                }
                Ok::<_, Errors>(responses)
            }
            .await;
            match outcome {
                Ok(mut responses) => {
                    // every answer says how many tries it took
                    for response in &mut responses {
                        response.attempts = attempts;
                    }
                    return Ok(responses);
                }
                Err(error) => {
                    // only what says to try again is tried again, and only within the budget
                    let again = retriable(&error)
                        && budget.is_some_and(|within| started.elapsed() + pause < within);
                    if !again {
                        // a refusal after a try that may have applied is still a bundle that
                        // may have applied ([Resolved #125](../../../docs/src/appendix/resolved/retry-unknown-outcome.md))
                        return Err(settle(error, unknown));
                    }
                    // remember a try that may have applied before this one is sent again
                    unknown |= outcome_unknown(&error);
                    // a single write no try can have applied is sent again as a new write: a
                    // group that forgot identities minted after its own while it queued refuses
                    // it retriably, and the same identity would only be refused again
                    // ([#180](../../../docs/src/appendix/resolved/first-write-past-identity-memory.md)).
                    // a bundle of several may have applied some of its queries, and a pinned
                    // identity is the caller's, so neither is ever minted again
                    if sent_again_as_new(unknown, options.identity.is_some(), count) {
                        if let Some(queries) = kept.as_mut() {
                            identity = Uuid::now_v7();
                            queries.id = identity;
                            runs[0].bytes = rkyv::to_bytes::<_>(&*queries)?;
                        }
                    }
                    // and every run aimed at where it goes now (F74)
                    let stale = matches!(
                        &error,
                        Errors::Server {
                            code: ErrorCode::StaleTopology,
                            ..
                        }
                    );
                    self.reaim(&mut runs, kept.as_ref(), options, &mut planned_at, stale);
                    event!(Level::DEBUG, msg = "trying a bundle again", id = %identity, attempts, ?error, ?pause);
                    tokio::time::sleep(pause).await;
                    pause = (pause * 2).min(RETRY_BACKOFF_MAX);
                }
            }
        }
    }

    /// Execute a query and wait for all responses.
    ///
    /// If any errors occur then all valid responses are lost. This will
    /// collect all errors into an Errors::BulkError.
    ///
    /// # Arguments
    ///
    /// * `queries` - The queries to execute
    ///
    /// # Returns
    ///
    /// * `Ok(())` - All queries succeeded
    /// * `Err(Vec<Errors>)` - One or more queries failed, with all failures collected
    pub async fn exec(&self, queries: Queries<S>) -> Result<Vec<ShoalResponse<S>>, Errors>
    where
        <S::ResponseKinds as Archive>::Archived:
            rkyv::Deserialize<S::ResponseKinds, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // get the number of queries
        let query_count = queries.len();
        // send our queries
        let mut stream = self.send(queries).await.map_err(|e| vec![e])?;
        // collect all responses and failures
        let mut responses = Vec::with_capacity(query_count);
        let mut failures = Vec::new();
        // process all responses
        while let Some(response) = stream.next().await.map_err(|e| vec![e])? {
            // check if this response succeeded or failed
            match response.suceeded(QuerySuceededOpts::default()) {
                Ok(()) => responses.push(response),
                Err(error) => failures.push(error),
            }
        }
        // return any failures or success
        if failures.is_empty() {
            Ok(responses)
        } else {
            Err(Errors::from(failures))
        }
    }

    /// Send a single query and wait for the response.
    ///
    /// The stamps this query cost on the way out are dropped. A caller that wants them - which is
    /// the stage profiler and nothing else - calls [`Shoal::send_one_stamped`] instead.
    ///
    /// # Arguments
    ///
    /// * `query` - The query to execute
    ///
    /// # Returns
    ///
    /// * `Ok(ShoalResponse)` - The query succeeded
    /// * `Err(Errors)` - The query failed
    pub async fn send_one<Q: Into<S::QueryKinds>>(
        &self,
        query: Q,
    ) -> Result<ShoalResponse<S>, Errors>
    where
        <S::ResponseKinds as Archive>::Archived:
            rkyv::Deserialize<S::ResponseKinds, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // the stamps are a zero sized type unless this is a profiling build, so dropping them
        // here costs nothing
        self.send_one_stamped(query)
            .await
            .map(|(response, _)| response)
    }

    /// Send a single query with options and wait for the response
    ///
    /// [`Shoal::send_one`] with the reads served as the options say
    /// ([F41](../../../docs/src/features/read-consistency.md)).
    ///
    /// # Arguments
    ///
    /// * `query` - The query to execute
    /// * `options` - How the query is served, if it is a read
    pub async fn send_one_with<Q: Into<S::QueryKinds>>(
        &self,
        query: Q,
        options: &SendOptions,
    ) -> Result<ShoalResponse<S>, Errors>
    where
        <S::ResponseKinds as Archive>::Archived:
            rkyv::Deserialize<S::ResponseKinds, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // build a query bundle with our single query
        let queries = self.query().add(query);
        // a send that may be tried again is collected; one that may not streams as before
        let response = if options.retry.is_some() {
            self.exec_with(queries, options)
                .await?
                .into_iter()
                .next()
                .ok_or(Errors::StreamAlreadyTerminated)?
        } else {
            // send it, with the options
            let (mut stream, _) = self.send_stamped_with(queries, options).await?;
            // wait for our single response
            stream
                .next()
                .await?
                .ok_or(Errors::StreamAlreadyTerminated)?
        };
        // check if this query succeeded
        response.suceeded(QuerySuceededOpts::default())?;
        Ok(response)
    }

    /// Send a single query with options and wait for the response, keeping what sending it cost
    ///
    /// [`Shoal::send_one_stamped`] with the reads served as the options say, which is what a
    /// benchmark arm that stamps its reads and serves them at a level uses
    /// ([F41](../../../docs/src/features/read-consistency.md)).
    ///
    /// # Arguments
    ///
    /// * `query` - The query to execute
    /// * `options` - How the query is served, if it is a read
    pub async fn send_one_stamped_with<Q: Into<S::QueryKinds>>(
        &self,
        query: Q,
        options: &SendOptions,
    ) -> Result<(ShoalResponse<S>, BatchStamps), Errors>
    where
        <S::ResponseKinds as Archive>::Archived:
            rkyv::Deserialize<S::ResponseKinds, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // build a query bundle with our single query
        let queries = self.query().add(query);
        // send it, with the options, keeping what it cost
        let (mut stream, stamps) = self.send_stamped_with(queries, options).await?;
        // wait for our single response
        let response = stream
            .next()
            .await?
            .ok_or(Errors::StreamAlreadyTerminated)?;
        // check if this query succeeded
        response.suceeded(QuerySuceededOpts::default())?;
        Ok((response, stamps))
    }

    /// Send a single query and wait for the response, keeping what sending it cost
    ///
    /// The stamps come back beside the response rather than on it, because they describe the
    /// bundle on its way out and the response knows only about its own arrival. Together with
    /// [`ShoalResponse::stamps`] they are the whole client side of one query's journey, which is
    /// what the stage report joins against the server's half.
    ///
    /// A bundle of one is still a bundle: its query id is minted inside the send and its index is
    /// always zero, so [`ShoalResponse::get_query_id`] and [`ShoalResponse::get_index`] are how a
    /// caller learns the key to file these stamps under.
    ///
    /// # Arguments
    ///
    /// * `query` - The query to execute
    ///
    /// # Returns
    ///
    /// * `Ok((ShoalResponse, BatchStamps))` - The query succeeded
    /// * `Err(Errors)` - The query failed
    pub async fn send_one_stamped<Q: Into<S::QueryKinds>>(
        &self,
        query: Q,
    ) -> Result<(ShoalResponse<S>, BatchStamps), Errors>
    where
        <S::ResponseKinds as Archive>::Archived:
            rkyv::Deserialize<S::ResponseKinds, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // build a query bundle with our single query
        let queries = self.query().add(query);
        // send our query, keeping what sending it cost
        let (mut stream, stamps) = self.send_stamped(queries).await?;
        // wait for our single response
        let response = stream
            .next()
            .await?
            .ok_or(Errors::StreamAlreadyTerminated)?;
        // check if this query succeeded
        response.suceeded(QuerySuceededOpts::default())?;
        // return our response and what it cost to send
        Ok((response, stamps))
    }

    /// Check if data exists in the database
    ///
    /// This method sends an exists query and returns a boolean indicating
    /// whether any matching data was found. Missing data is not an error.
    ///
    /// # Arguments
    ///
    /// * `query` - An exists query (e.g., `TableNameExists::new(...)`)
    ///
    /// # Returns
    ///
    /// * `Ok(true)` - Data matching the query exists
    /// * `Ok(false)` - No matching data exists
    /// * `Err(Errors)` - An error occurred while executing the query
    pub async fn exists<Q: ExistsQuery + Into<S::QueryKinds>>(
        &self,
        query: Q,
    ) -> Result<bool, Errors>
    where
        <S::ResponseKinds as Archive>::Archived:
            rkyv::Deserialize<S::ResponseKinds, Strategy<Pool, rkyv::rancor::Error>>,
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // build a query bundle with our single query
        let queries = self.query().add(query);
        // send our query
        let mut stream = self.send(queries).await?;
        // wait for our single response
        let response = stream
            .next()
            .await?
            .ok_or(Errors::StreamAlreadyTerminated)?;
        // a query that failed is a failure rather than a yes or a no
        //
        // without this an unreadable partition comes back as "we expected an exists and got an
        // error", which names the wrong problem entirely
        if let Some(error) = response.error() {
            return Err(Errors::Server {
                query_id: Some(response.get_query_id()),
                index: Some(response.get_index()),
                code: error.code(),
                msg: error.msg().to_owned(),
            });
        }
        // extract the exists result
        match response.get_exists() {
            Some(exists) => Ok(exists),
            // we somehow got the wrong response kind
            None => {
                // build the error to return
                let error = Errors::UnexpectedResponseKind {
                    expected: ResponseActionNames::Exists,
                    actual: response.kind(),
                };
                // return this error
                Err(error)
            }
        }
    }

    /// Create a new stream to send and receive results on
    pub fn stream(&self) -> Result<(ShoalQueryStream<S>, ShoalResultStream<S>), Errors> {
        self.stream_with(self.read_options.clone())
    }

    /// Create a new stream whose every bundle says how its reads are served
    ///
    /// # Arguments
    ///
    /// * `options` - How the stream's reads are served
    pub fn stream_with(
        &self,
        options: SendOptions,
    ) -> Result<(ShoalQueryStream<S>, ShoalResultStream<S>), Errors> {
        // a client presenting an ancestor's fingerprint sends no query
        self.refuse_queries()?;
        // generate a time-ordered ID to override all of the ids used in our queries
        let mut id = Uuid::now_v7();
        // start tracking this response
        let (response_tx, response_rx) = self.track_response(&mut id, false)?;
        // whether the result half still reads, which every bundle slot checks
        let open = Arc::new(AtomicBool::new(true));
        // build a new shoal result stream
        let result_stream = ShoalResultStream {
            id,
            response_tx: Some(response_tx.clone()),
            response_rx: Some(KeptReceiver::new(response_rx)),
            channel_map: self.channel_map.clone(),
            channel_queue_tx: self.channel_queue_tx.clone(),
            next_index: 0,
            unbounded_queries: true,
            pending: BTreeMap::default(),
            phantom: PhantomData,
            span: Span::current(),
            // a stream never stops waiting on its own: its queries keep coming
            deadline: None,
            open: open.clone(),
            canceller: self.canceller.clone(),
        };
        // wraap our result in a stream that supports queries and results
        let query_stream = ShoalQueryStream {
            bytes_sent: 0,
            id,
            queries_sent: 0,
            pool: self.pool.clone(),
            response_tx,
            channel_map: self.channel_map.clone(),
            data_kind: PhantomData,
            base_index: 0,
            peer_max_frame_bytes: self.peer_max_frame_bytes.clone(),
            peer_max_body: self.peer_max_body.clone(),
            request_frame_bytes: self.streams.request_frame_bytes,
            bulk_pool: self.bulk_pool.clone(),
            critical_pool: self.critical_pool.clone(),
            dead_conns: self.dead_conns.clone(),
            open,
            options,
            router: self.router.clone(),
        };
        Ok((query_stream, result_stream))
    }

    /// Create a new stream to send and receive results on
    pub fn stream_unordered(
        &self,
    ) -> Result<(ShoalQueryStream<S>, ShoalUnorderedResultStream<S>), Errors> {
        // the client's own defaults for how reads are served
        self.stream_unordered_with(self.read_options.clone())
    }

    /// Create a new unordered stream whose every bundle says how its reads are served
    ///
    /// # Arguments
    ///
    /// * `options` - How the stream's reads are served
    pub fn stream_unordered_with(
        &self,
        options: SendOptions,
    ) -> Result<(ShoalQueryStream<S>, ShoalUnorderedResultStream<S>), Errors> {
        // a client presenting an ancestor's fingerprint sends no query
        self.refuse_queries()?;
        // generate a time-ordered ID to override all of the ids used in our queries
        let mut id = Uuid::now_v7();
        // start tracking this response
        let (response_tx, response_rx) = self.track_response(&mut id, false)?;
        // whether the result half still reads, which every bundle slot checks
        let open = Arc::new(AtomicBool::new(true));
        // build a new shoal result stream
        let result_stream = ShoalUnorderedResultStream {
            id,
            response_tx: Some(response_tx.clone()),
            response_rx: Some(KeptReceiver::new(response_rx)),
            channel_map: self.channel_map.clone(),
            channel_queue_tx: self.channel_queue_tx.clone(),
            next_index: 0,
            unbounded_queries: true,
            pending: BTreeSet::default(),
            phantom: PhantomData,
            end: None,
            span: Span::current(),
            open: open.clone(),
            canceller: self.canceller.clone(),
        };
        // wraap our result in a stream that supports queries and results
        let query_stream = ShoalQueryStream {
            bytes_sent: 0,
            id,
            queries_sent: 0,
            pool: self.pool.clone(),
            response_tx,
            channel_map: self.channel_map.clone(),
            data_kind: PhantomData,
            base_index: 0,
            peer_max_frame_bytes: self.peer_max_frame_bytes.clone(),
            peer_max_body: self.peer_max_body.clone(),
            request_frame_bytes: self.streams.request_frame_bytes,
            bulk_pool: self.bulk_pool.clone(),
            critical_pool: self.critical_pool.clone(),
            dead_conns: self.dead_conns.clone(),
            open,
            options,
            router: self.router.clone(),
        };
        Ok((query_stream, result_stream))
    }
}

impl<S: QuerySupport> Drop for Shoal<S> {
    fn drop(&mut self) {
        // set a flag that we are shutting down
        self.is_shutting_down.store(true, Ordering::Relaxed);
        // stop our proxy
        self.proxy_handle.abort();
    }
}

/// What one frame off a connection turned out to be
///
/// The two kinds a server sends share a header and a query id and diverge after that, so they are
/// read by the same function and told apart here rather than by the caller.
#[derive(Debug)]
enum Frame {
    /// A response to a query, as the aligned bytes of its archive, the token it carried, and how
    /// many frames carried it
    Response(Uuid, AlignedVec<16>, Option<SessionToken>, Framing),
    /// An opener or a data frame of a stream that has not ended, which hands nobody anything
    /// ([F73](../../../docs/src/features/bodies-across-frames.md))
    Progress,
    /// A failure, for the query it names or for the connection if that id is nil
    Error(Uuid, ErrorCode, String),
    /// A topology frame the server pushed, as its JSON
    Topology(Vec<u8>),
    /// The answer to an admin request, as its JSON
    Admin(Uuid, Vec<u8>),
    /// The answer to an object operation, and a read's range once all of it is in
    /// ([F80](../../../docs/src/features/object-wire.md))
    Object(Uuid, Box<ObjectAnswer>, Vec<u8>),
    /// The answer to a page of a scan, its body once all of it is in, and the longest data frame
    /// the body came in ([F145](../../../docs/src/features/scan-driver.md))
    Scan(Uuid, Box<ScanAnswer>, AlignedVec<16>, u32),
}

/// Read a response payload of a known length into an aligned buffer
///
/// The buffer is **not** zeroed first. The old shape allocated it and then wrote zeroes over
/// every byte of it with `resize(len, 0)`, all of which the read on the next line overwrote -
/// a second full pass over the largest payload a round trip carries, for nothing.
///
/// Removing that means handing the reader memory Rust considers uninitialized, which is sound
/// here because tokio's [`ReadBuf`] tracks how much of it a reader has actually written. That is
/// the difference between this and the server's half of the same fix: `futures::io::AsyncRead`
/// reports nothing about what it wrote, so `shoal-core`'s `RequestBody` has to make the read its
/// only constructor instead of checking one.
///
/// # Arguments
///
/// * `reader` - The connection to read this payload from
/// * `len` - How many bytes this payload is, from its already checked frame header
///
/// # Errors
///
/// Returns whatever the read failed with. A stream that ends mid payload is an `UnexpectedEof`
/// rather than a shorter payload, because a partly filled buffer is never handed back.
async fn read_payload(reader: &mut OwnedReadHalf, len: usize) -> Result<AlignedVec<16>, Errors> {
    // an empty payload has nothing to read and no allocation to make
    if len == 0 {
        return Ok(AlignedVec::<16>::new());
    }
    // take exactly the bytes this payload needs, without writing any of them
    let mut buff = AlignedVec::<16>::with_capacity(len);
    // view the allocation we just took as the uninitialized memory it really is
    //
    // SAFETY: `with_capacity` reserved at least `len` bytes at this pointer, and this vec's
    // length is still zero, so nothing else can be reading them. `MaybeUninit<u8>` is the type
    // those bytes actually have, which is what makes handing them to a reader legal at all.
    let spare =
        unsafe { std::slice::from_raw_parts_mut(buff.as_mut_ptr().cast::<MaybeUninit<u8>>(), len) };
    // fill it from the connection, a read at a time
    //
    // this is scoped so that the borrow of the allocation ends before the length below moves
    {
        let mut read_buf = ReadBuf::uninit(spare);
        // a socket hands over whatever it has rather than whatever was asked for, so this loops
        while read_buf.filled().len() < len {
            // note how much had arrived before this read
            let before = read_buf.filled().len();
            // ask the connection for the rest of it
            std::future::poll_fn(|cx| Pin::new(&mut *reader).poll_read(cx, &mut read_buf)).await?;
            // a read that delivered nothing is the end of the stream, not a shorter payload
            if read_buf.filled().len() == before {
                return Err(Errors::IO(std::io::Error::from(ErrorKind::UnexpectedEof)));
            }
        }
    }
    // claim what the reader filled as the payload
    //
    // SAFETY: the loop above only ends once `ReadBuf` reports `len` filled bytes, and a byte is
    // filled only once a reader has written it, so every byte of this allocation is initialized.
    unsafe { buff.set_len(len) };
    Ok(buff)
}

/// How a bundle goes on the wire
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Framed {
    /// In one frame, as every bundle was before streams
    Whole,
    /// As an opener and data frames, since it is longer than the server's frame
    /// ([F73](../../../docs/src/features/bodies-across-frames.md))
    Streamed,
}

/// Decide how a bundle goes on the wire, before a connection is taken for it
///
/// A bundle that fits the server's frame goes in one, exactly as before streams. One that does
/// not is streamed when the server granted streams and assembles bundles that long, and refused
/// otherwise: by the frame, as it always was, when the server takes no stream, and by the body
/// bound when it takes streams shorter than this one.
///
/// # Arguments
///
/// * `trace` - The trace context the bundle carries, which counts towards its frame
/// * `len` - The archive's length
/// * `peer_max_frame` - The server's frame bound
/// * `peer_max_body` - The longest bundle the server assembles, zero if it granted no streams
///
/// # Errors
///
/// [`ProtocolError::PayloadTooLarge`] past the frame when the server takes no stream, and
/// [`ProtocolError::BodyTooLarge`] past what it assembles when it does.
fn plan_bundle(
    trace: Option<&TraceContext>,
    len: usize,
    peer_max_frame: u32,
    peer_max_body: u64,
) -> Result<Framed, Errors> {
    match protocol::request_preamble_traced(trace, len, peer_max_frame) {
        Ok(_) => Ok(Framed::Whole),
        // a server that takes no stream refuses this as it always did
        Err(error) if peer_max_body == 0 => Err(error.into()),
        Err(_) if len as u64 > peer_max_body => Err(ProtocolError::BodyTooLarge {
            len: len as u64,
            max: peer_max_body,
        }
        .into()),
        Err(_) => Ok(Framed::Streamed),
    }
}

/// Write every byte of some buffers to a connection
///
/// Through the connection's shared write half, so a cancel queued on it goes first and none is
/// written into the middle of these ([F75](../../../docs/src/features/client-cancel.md)).
///
/// # Arguments
///
/// * `conn` - The connection
/// * `bufs` - What to write, in order
async fn write_all_slices(
    conn: &mut ShoalConnection,
    bufs: &mut [IoSlice<'_>],
) -> Result<(), Errors> {
    conn.shared.write(bufs).await
}

/// Write a bundle to a connection: its head and archive in one frame, or an opener and data
/// frames, returning the bytes it took on the wire
///
/// # Arguments
///
/// * `conn` - The connection the pool handed out
/// * `framed` - How the bundle goes
/// * `trace` - The trace context it carries, if any
/// * `options` - What it says about its reads, if this connection reads the section
/// * `latency` - The latency level it asks for, if any, which its head's flags carry to any server (F173)
/// * `id` - The bundle's id, which a stream's frames carry
/// * `archived` - The bundle
/// * `peer_max_frame` - The server's frame bound
/// * `frame_bytes` - The payload bytes of a data frame
///
/// # Errors
///
/// A frame that could not be built, a stream on a connection whose server granted none, or a
/// write that failed.
#[allow(clippy::too_many_arguments)]
async fn write_bundle(
    conn: &mut ShoalConnection,
    framed: Framed,
    trace: Option<&TraceContext>,
    options: Option<&read::ReadOptions>,
    latency: Option<LatencyLevel>,
    id: &Uuid,
    archived: &[u8],
    peer_max_frame: u32,
    frame_bytes: u32,
) -> Result<u64, Errors> {
    match framed {
        // the head and the archive, two buffers in one write as they always were
        Framed::Whole => {
            let head = protocol::request_preamble_with(trace, options, archived.len(), peer_max_frame)?
                .with_latency(latency);
            let mut bufs = [IoSlice::new(head.as_bytes()), IoSlice::new(archived)];
            write_all_slices(conn, &mut bufs[..]).await?;
            Ok((head.as_bytes().len() + archived.len()) as u64)
        }
        // the opener, then the archive cut into data frames written straight from it
        Framed::Streamed => {
            if conn.caps & stream::CLIENT_CAP_STREAMS == 0 {
                return Err(Errors::Config(
                    "a bundle past the server's frame was handed a connection whose server takes no stream".to_owned(),
                ));
            }
            let opener = stream::queries_opener(trace, options, id, archived.len() as u64, peer_max_frame)?
                .with_latency(latency);
            let mut bufs = [IoSlice::new(opener.as_bytes())];
            write_all_slices(conn, &mut bufs[..]).await?;
            let mut sent = opener.as_bytes().len() as u64;
            let mut splitter = stream::Splitter::new(
                archived.len() as u64,
                stream::data_body(frame_bytes, peer_max_frame),
            );
            while let Some(piece) = splitter.next_piece() {
                let preamble =
                    stream::data_preamble(id, piece.offset, piece.len, piece.last, peer_max_frame)?;
                let start = piece.offset as usize;
                let mut bufs = [
                    IoSlice::new(&preamble),
                    IoSlice::new(&archived[start..start + piece.len]),
                ];
                write_all_slices(conn, &mut bufs[..]).await?;
                sent += (preamble.len() + piece.len) as u64;
            }
            Ok(sent)
        }
    }
}

/// One run of a planned bundle, serialized, with where it goes
///
/// A run is a bundle of its own on the wire: the bundle's id, its queries, and a base index at
/// its first query's offset, so every answer comes back under the bundle's own index and every
/// write keeps the identity a retry repeats ([F74](../../../docs/src/features/client-routing.md)).
struct RunBytes {
    /// The node it goes to, or none for the endpoints
    target: Option<NodeId>,
    /// The offset of its first query in the bundle
    start: usize,
    /// How many queries it holds
    len: usize,
    /// Its bytes
    bytes: AlignedVec,
}

/// Serialize a bundle as the runs it was planned into
///
/// A bundle of one run is serialized whole, as every bundle was before routing. One of several
/// is cut by moving each run's queries out of the bundle, from the last run back, so no row is
/// copied to do it.
///
/// # Arguments
///
/// * `queries` - The bundle
/// * `plan` - Its runs, as (target, offset, length), in order
fn serialize_runs<S: QuerySupport>(
    queries: Queries<S>,
    plan: &[(Option<NodeId>, usize, usize)],
) -> Result<Vec<RunBytes>, Errors> {
    // one run is the whole bundle, byte for byte what a client that does not route sends
    if plan.len() <= 1 {
        let len = queries.queries.len();
        return Ok(vec![RunBytes {
            target: plan.first().and_then(|(target, _, _)| *target),
            start: 0,
            len,
            bytes: rkyv::to_bytes::<_>(&queries)?,
        }]);
    }
    // several: each run's queries moved out, from the back so every offset still holds
    let Queries {
        id,
        queries: mut list,
        base_index,
    } = queries;
    let mut runs = Vec::with_capacity(plan.len());
    for (target, start, len) in plan.iter().rev() {
        let part = Queries::<S> {
            id,
            queries: list.split_off(*start),
            base_index: base_index + start,
        };
        runs.push(RunBytes {
            target: *target,
            start: *start,
            len: *len,
            bytes: rkyv::to_bytes::<_>(&part)?,
        });
    }
    runs.reverse();
    Ok(runs)
}

/// A connection checked out for one target of a planned bundle
type Checked = bb8::PooledConnection<'static, ShoalConnectionManager>;

/// A connection to a node: from its own pools, or from the endpoints' when it is the client's
/// one endpoint
///
/// None when the node cannot be reached - its address did not resolve or cannot be dialled, or
/// its pool gave no connection in time - and a node whose pool failed is routed around for a
/// moment ([F74](../../../docs/src/features/client-routing.md)).
///
/// # Arguments
///
/// * `router` - The router holding the node's pools
/// * `node` - The node
/// * `apart` - Whether the connection is one set apart for long streams
/// * `critical` - Whether the bundle is Critical, for the connections set apart for Critical's (F174)
/// * `pool` - The client's endpoint pool
/// * `bulk_pool` - The client's endpoint connections set apart for long streams
/// * `critical_pool` - The client's endpoint connections set apart for Critical bundles
async fn node_conn(
    router: &Router,
    node: NodeId,
    apart: bool,
    critical: bool,
    pool: &bb8::Pool<ShoalConnectionManager>,
    bulk_pool: Option<&bb8::Pool<ShoalConnectionManager>>,
    critical_pool: Option<&bb8::Pool<ShoalConnectionManager>>,
) -> Option<Checked> {
    let pools = router.pools(node).await?;
    // the pool this run is taken from: set apart for a stream, then for a Critical bundle, shared otherwise
    let chosen = match &pools {
        NodePools::Endpoints => match (bulk_pool, critical_pool) {
            (Some(bulk), _) if apart => bulk,
            (_, Some(critical_pool)) if critical => critical_pool,
            _ => pool,
        },
        NodePools::Own {
            pool,
            bulk,
            critical: critical_pool,
            ..
        } => match (bulk, critical_pool) {
            (Some(bulk), _) if apart => bulk,
            (_, Some(critical_pool)) if critical => critical_pool,
            _ => pool,
        },
    };
    match chosen.get_owned().await {
        Ok(conn) => Some(conn),
        Err(error) => {
            router.mark_suspect(node, &format!("no connection to it could be had: {error}"));
            None
        }
    }
}

/// Take a connection for every target a planned bundle's runs go to
///
/// Every node first; a node that cannot give one has its runs sent through the endpoints
/// instead, so a guess that a node can be reached never fails a bundle. Then one connection
/// through the endpoints, if any run goes that way. A target's connection is one set apart for
/// long streams when any of its runs is a stream or the caller marked the bundle bulk, so a long
/// stream never shares a connection small answers wait on
/// ([F73](../../../docs/src/features/bodies-across-frames.md)).
///
/// Returns where each run goes now, and one connection a target.
///
/// # Arguments
///
/// * `pool` - The client's endpoint pool
/// * `bulk_pool` - The client's endpoint connections set apart for long streams
/// * `critical_pool` - The client's endpoint connections set apart for Critical bundles (F174)
/// * `router` - The router, if the client routes by topology
/// * `wanted` - Each run's target and whether it is a stream
/// * `bulk` - Whether the caller marked the bundle bulk
/// * `critical` - Whether the bundle is Critical, whose runs go on connections set apart for Critical's where no
///   stream wants one set apart for long streams (F174)
#[allow(clippy::too_many_arguments)]
async fn checkout(
    pool: &bb8::Pool<ShoalConnectionManager>,
    bulk_pool: Option<&bb8::Pool<ShoalConnectionManager>>,
    critical_pool: Option<&bb8::Pool<ShoalConnectionManager>>,
    router: Option<&Router>,
    wanted: &[(Option<NodeId>, bool)],
    bulk: bool,
    critical: bool,
) -> Result<(Vec<Option<NodeId>>, Vec<(Option<NodeId>, Checked)>), Errors> {
    let mut targets: Vec<Option<NodeId>> = wanted.iter().map(|(target, _)| *target).collect();
    let mut conns: Vec<(Option<NodeId>, Checked)> = Vec::with_capacity(1);
    // whether a target's runs want a connection set apart
    let apart = |targets: &[Option<NodeId>], target: Option<NodeId>| {
        bulk || wanted
            .iter()
            .zip(targets)
            .any(|((_, streamed), at)| *at == target && *streamed)
    };
    // every node a run goes to, once each, ~~in the bundle's order~~ in node order, so two bundles that reach the same
    // nodes never each hold a connection the other waits for, as two Critical bundles on pools of two did
    // ([Resolved #531](../../../docs/src/appendix/resolved/critical-checkout-in-order.md))
    let mut nodes: Vec<NodeId> = targets.iter().flatten().copied().collect();
    nodes.sort_unstable();
    nodes.dedup();
    for node in nodes {
        let set_apart = apart(&targets, Some(node));
        let conn = match router {
            Some(router) => node_conn(router, node, set_apart, critical, pool, bulk_pool, critical_pool).await,
            None => None,
        };
        match conn {
            Some(conn) => conns.push((Some(node), conn)),
            // a node that cannot be reached has its runs sent through the endpoints
            None => {
                for target in &mut targets {
                    if *target == Some(node) {
                        *target = None;
                    }
                }
            }
        }
    }
    // then the endpoints, if any run goes through them
    if targets.iter().any(Option::is_none) {
        let chosen = match (bulk_pool, critical_pool) {
            (Some(bulk), _) if apart(&targets, None) => bulk,
            (_, Some(critical_pool)) if critical => critical_pool,
            _ => pool,
        };
        let conn = chosen.get_owned().await.map_err(routing::pool_failed)?;
        conns.push((None, conn));
    }
    Ok((targets, conns))
}

/// Write every run of a planned bundle on its target's connection, each connection's runs in
/// the bundle's order
///
/// `written` is told of each run once it is on its socket, with the connection's id and the
/// bytes it took. A failure names whether any run was written before it, and the offset of the
/// run that failed.
///
/// # Arguments
///
/// * `conns` - One connection a target
/// * `targets` - Where each run goes
/// * `runs` - The runs
/// * `framed` - How each run goes on the wire
/// * `trace` - The trace context every run carries, if any
/// * `options` - How the bundle's reads are served
/// * `id` - The bundle's id, which a stream's frames carry
/// * `peer_max_frame` - The server's frame bound
/// * `frame_bytes` - The payload bytes of a data frame
/// * `written` - Told of each run once it is written
#[allow(clippy::too_many_arguments)]
async fn write_runs(
    conns: &mut [(Option<NodeId>, Checked)],
    targets: &[Option<NodeId>],
    runs: &[RunBytes],
    framed: &[Framed],
    trace: Option<&TraceContext>,
    options: &SendOptions,
    id: &Uuid,
    peer_max_frame: u32,
    frame_bytes: u32,
    mut written: impl FnMut(&ShoalConnection, &RunBytes, u64),
) -> Result<(), (Errors, bool, usize)> {
    let mut any = false;
    for (target, conn) in conns.iter_mut() {
        // a bundle with something to say about its reads says it, but only down a connection
        // whose server reads the section ([F41](../../../docs/src/features/read-consistency.md))
        let wire_options = (!options.is_empty() && conn.caps & read::CLIENT_CAP_READ_OPTIONS != 0)
            .then(|| options.to_wire());
        for (at, run) in runs.iter().enumerate() {
            if targets[at] != *target {
                continue;
            }
            match write_bundle(
                &mut *conn,
                framed[at],
                trace,
                wire_options.as_ref(),
                options.latency,
                id,
                &run.bytes,
                peer_max_frame,
                frame_bytes,
            )
            .await
            {
                Ok(bytes) => {
                    any = true;
                    written(conn, run, bytes);
                }
                Err(error) => return Err((error, any, run.start)),
            }
        }
    }
    Ok(())
}

/// The failure of a bundle part of which was written before a later part failed
///
/// The parts written may have applied, so this is `ConnectionLost`, an unknown outcome a retry
/// under the same identity answers as it was ([F74](../../../docs/src/features/client-routing.md)).
///
/// # Arguments
///
/// * `id` - The bundle
/// * `start` - The offset of the run that failed
/// * `error` - What failed it
fn partly_written(id: Uuid, start: usize, error: &Errors) -> Errors {
    Errors::Server {
        query_id: Some(id),
        index: Some(start),
        code: ErrorCode::ConnectionLost,
        msg: format!(
            "the run of this bundle from index {start} failed after an earlier run was written, so what was written may have applied: {error}"
        ),
    }
}

/// Read the next part of a streamed answer onto the end of its buffer
///
/// The bytes are read into the buffer's spare capacity without being zeroed first, for the
/// reason [`read_payload`] gives, and the buffer's length grows only by what the reader filled.
///
/// # Arguments
///
/// * `reader` - The connection to read from
/// * `buff` - The answer so far, with room for the rest
/// * `len` - How many bytes this part is, already judged to fit
///
/// # Errors
///
/// Returns whatever the read failed with; a stream that ends mid part is an `UnexpectedEof`.
async fn read_payload_into(
    reader: &mut OwnedReadHalf,
    buff: &mut AlignedVec<16>,
    len: usize,
    declared: usize,
) -> Result<(), Errors> {
    // room for the part: a body reserved short of its length doubles as it grows, so it is copied
    // few times, and never past the length its opener declared, which `reserve` would round up to a
    // power of two (item 399)
    let filled = buff.len();
    if buff.capacity() - filled < len {
        let want = buff
            .capacity()
            .saturating_mul(2)
            .max(filled + len)
            .min(declared.max(filled + len));
        buff.reserve_exact(want - filled);
    }
    // view the spare capacity as the uninitialized memory it is
    //
    // SAFETY: `reserve` left at least `len` bytes of capacity past `filled`, and nothing else can
    // be reading them, since the length still ends at `filled`. `MaybeUninit<u8>` is the type
    // those bytes have, which is what makes handing them to a reader legal.
    let spare = unsafe {
        std::slice::from_raw_parts_mut(buff.as_mut_ptr().add(filled).cast::<MaybeUninit<u8>>(), len)
    };
    {
        let mut read_buf = ReadBuf::uninit(spare);
        // a socket hands over whatever it has rather than whatever was asked for, so this loops
        while read_buf.filled().len() < len {
            let before = read_buf.filled().len();
            std::future::poll_fn(|cx| Pin::new(&mut *reader).poll_read(cx, &mut read_buf)).await?;
            // a read that delivered nothing is the end of the stream, not a shorter part
            if read_buf.filled().len() == before {
                return Err(Errors::IO(std::io::Error::from(ErrorKind::UnexpectedEof)));
            }
        }
    }
    // claim what the reader filled as part of the answer
    //
    // SAFETY: the loop above only ends once `ReadBuf` reports `len` filled bytes, so every byte
    // from `filled` to `filled + len` was written by the reader.
    unsafe { buff.set_len(filled + len) };
    Ok(())
}

struct TcpProxy {
    /// The reader to read messages from the shoal server from
    reader: OwnedReadHalf,
    /// Which connection this is reading, so it can fail the queries written to it and no others
    conn_id: u64,
    /// The node this connection was opened to, if it belongs to one node's pool
    node: Option<NodeId>,
    /// The nodes nothing is routed to for a moment, which this marks its node if it dies owing
    /// answers ([F74](../../../docs/src/features/client-routing.md))
    suspects: Arc<Suspects>,
    /// The leaders the client's writes are told of, which this fills from the hints it reads
    hints: Arc<LeaderHints>,
    /// A map of channels to send messages to stream readers on
    channel_map: Arc<HashMap<Uuid, Waiter>>,
    /// Where to record that this connection has stopped, so the pool stops handing it out
    dead_conns: Arc<HashMap<u64, ()>>,
    /// Whether shoal or the client is shutting down
    is_shutting_down: Arc<AtomicBool>,
    /// Where the topology frames this connection reads are installed
    topology: Arc<TopologyState>,
    /// The largest frame this client will read before it refuses the connection
    max_frame_bytes: u32,
    /// The answers this connection is streaming, by their query ids
    /// ([F73](../../../docs/src/features/bodies-across-frames.md))
    inbound: Inbound<Assembling>,
    /// The bundles this client cancelled lately, whose frames arrive with nobody waiting
    /// ([F75](../../../docs/src/features/client-cancel.md))
    recent: Arc<RecentCancels>,
}

/// An answer being assembled from its stream
struct Assembling {
    /// The bytes read so far, in an allocation of the answer's declared length
    buff: AlignedVec<16>,
    /// The session token its opener carried
    token: Option<SessionToken>,
    /// How many data frames have carried it
    frames: u32,
    /// The object answer the bytes are a read's range of, when they are not a query's answer
    /// ([F80](../../../docs/src/features/object-wire.md))
    object: Option<Box<ObjectAnswer>>,
    /// The scan answer the bytes are the body of, when they are a page's
    /// ([F145](../../../docs/src/features/scan-driver.md))
    scan: Option<(Box<ScanAnswer>, u32)>,
    /// The length its opener declared, which its bytes never grow past (item 399)
    declared: usize,
}

impl TcpProxy {
    /// Create a new tcp proxy
    ///
    /// # Arguments
    ///
    /// * `reader` - The read half of the connection to relay from
    /// * `conn_id` - Which connection that read half belongs to
    /// * `channel_map` - A distributed map of channels to relay messages with
    /// * `dead_conns` - Where to record that this connection has stopped
    /// * `is_shutting_down` - A flag used to tell the proxy to shutdown
    /// * `topology` - Where the topology frames this connection reads are installed
    pub fn new(
        reader: OwnedReadHalf,
        conn_id: u64,
        channel_map: &Arc<HashMap<Uuid, Waiter>>,
        dead_conns: &Arc<HashMap<u64, ()>>,
        is_shutting_down: &Arc<AtomicBool>,
        topology: &Arc<TopologyState>,
    ) -> Self {
        // Create a new tcp proxy
        TcpProxy {
            reader,
            conn_id,
            node: None,
            suspects: Arc::new(Suspects::default()),
            hints: Arc::new(LeaderHints::default()),
            channel_map: channel_map.clone(),
            dead_conns: dead_conns.clone(),
            is_shutting_down: is_shutting_down.clone(),
            topology: topology.clone(),
            max_frame_bytes: protocol::DEFAULT_MAX_FRAME_BYTES,
            inbound: Inbound::new(0),
            recent: Arc::new(RecentCancels::default()),
        }
    }

    /// Say which bundles this client cancelled lately, so this reader expects their late frames
    /// ([F75](../../../docs/src/features/client-cancel.md))
    ///
    /// # Arguments
    ///
    /// * `recent` - The bundles cancelled lately
    #[must_use]
    fn with_cancels(mut self, recent: &Arc<RecentCancels>) -> Self {
        self.recent = recent.clone();
        self
    }

    /// Say which node this connection was opened to, where to mark it if it dies owing answers,
    /// and where to keep the leader hints it reads
    ///
    /// # Arguments
    ///
    /// * `node` - The node, if the connection belongs to one node's pool
    /// * `suspects` - The nodes nothing is routed to for a moment
    /// * `hints` - The leaders the client's writes are told of
    #[must_use]
    pub fn with_routing(
        mut self,
        node: Option<NodeId>,
        suspects: &Arc<Suspects>,
        hints: &Arc<LeaderHints>,
    ) -> Self {
        self.node = node;
        self.suspects = suspects.clone();
        self.hints = hints.clone();
        self
    }

    /// Read frames up to this client's frame bound, and streams up to its body bound
    ///
    /// # Arguments
    ///
    /// * `streams` - What this client said it takes at the hello
    #[must_use]
    pub fn with_streams(mut self, streams: StreamConfig) -> Self {
        self.max_frame_bytes = streams.max_frame_bytes;
        self.inbound = Inbound::new(stream::body_bound(stream::log2_floor(
            streams.max_body_bytes,
        )));
        self
    }

    /// Read a single frame off of this connection, of whichever kind it turns out to be
    ///
    /// # Invariants
    ///
    /// **The preamble and the payload are read by two separate `read_exact` calls, and the payload
    /// is read into a freshly allocated `AlignedVec<16>`.** That is what puts the archive at offset
    /// zero of a sixteen byte aligned allocation, which is what makes turning it into a response a
    /// pointer cast rather than a parse. Merging the two reads into one buffer would land the
    /// payload at offset 24, and offset 24 of a sixteen byte aligned allocation is never itself
    /// sixteen byte aligned, so the zero copy read would end silently.
    /// `the_response_payload_lands_on_a_sixteen_byte_boundary` is the test that catches that.
    ///
    /// **The type dispatch sits between those two reads, and must stay there.** One fixed size
    /// preamble is read for every kind of frame a server sends, because both kinds put their query
    /// id in the same sixteen bytes after the header. Sizing the first read by message type would
    /// need the type before the read that carries it, and reading the body first would put a
    /// response payload at the wrong offset.
    /// `an_error_frame_does_not_disturb_the_response_read` is the test that catches that.
    ///
    /// **The length is checked against our own frame bound before the allocation happens**, not
    /// after. A decoder that returned the length and left the check to the caller would be one
    /// forgotten call site away from letting a peer name its own allocation size.
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    async fn read_frame(&mut self) -> Result<Option<Frame>, Errors> {
        // have a buffer for the header and the query id that follows it
        let mut preamble = [0u8; protocol::RESPONSE_PREAMBLE_LEN];
        // try to read from our tcp socket
        if let Err(error) = self.reader.read_exact(&mut preamble).await {
            // if we are shutting down then ignore EOF errors
            if self.is_shutting_down.load(Ordering::Relaxed)
                && error.kind() == ErrorKind::UnexpectedEof
            {
                return Ok(None);
            }
            return Err(Errors::IO(error));
        }
        // check the header and pull out the fields every frame a server sends carries
        //
        // this stops short of deciding what the frame is, because both kinds put their query id
        // in the same sixteen bytes and only the type byte separates them
        let frame = protocol::decode_server_frame(&preamble, self.max_frame_bytes)?;
        // read the rest of this frame according to what it turned out to be
        match frame.header.kind {
            MessageType::Response => {
                // a session token sits between the id and the payload when the flags say so,
                // and is read into its own buffer so the payload still lands at the start of
                // an aligned allocation ([F41](../../../docs/src/features/read-consistency.md))
                let payload_len = frame.payload_len()?;
                let token = if frame.token_len() > 0 {
                    let mut raw = [0u8; read::SESSION_TOKEN_LEN];
                    self.reader.read_exact(&mut raw).await?;
                    Some(SessionToken::decode(&raw)?)
                } else {
                    None
                };
                // and the leader a hopped write went through, which the group's next writes are
                // sent to ([F74](../../../docs/src/features/client-routing.md))
                if frame.hint_len() > 0 {
                    let mut raw = [0u8; read::LEADER_HINT_LEN];
                    self.reader.read_exact(&mut raw).await?;
                    if let Some(token) = &token {
                        self.hints.note(token.group, NodeId(Uuid::from_bytes(raw)));
                    }
                }
                // an opener: the answer follows in data frames, into a buffer of its declared
                // length ([F73](../../../docs/src/features/bodies-across-frames.md))
                if frame.header.flags.contains(Flags::STREAMED) {
                    if payload_len != stream::DECLARED_LEN {
                        return Err(Errors::Protocol(ProtocolError::BodyTooShort {
                            need: protocol::QUERY_ID_LEN
                                + frame.token_len()
                                + frame.hint_len()
                                + stream::DECLARED_LEN,
                            got: frame.header.len,
                        }));
                    }
                    let mut raw = [0u8; stream::DECLARED_LEN];
                    self.reader.read_exact(&mut raw).await?;
                    let declared = u64::from_le_bytes(raw);
                    let fault = |fault| Errors::Protocol(ProtocolError::Stream(fault));
                    // whether a query waits for it, and whether that query is a scan's page
                    let waiting = self
                        .channel_map
                        .pin()
                        .get(&frame.query_id)
                        .map(|waiter| waiter.page.is_some());
                    // an answer nobody waits for any more is read and dropped, not assembled
                    let Some(page) = waiting else {
                        self.inbound
                            .refuse(frame.query_id, declared)
                            .map_err(fault)?;
                        return Ok(Some(Frame::Progress));
                    };
                    // nor one under a scan page's id, which a scan's answer alone is: read and
                    // dropped, and the page handed an empty one of this kind, which it refuses by
                    // name, so no other kind's body is ever reserved for a page (item 388)
                    if page {
                        self.inbound
                            .refuse(frame.query_id, declared)
                            .map_err(fault)?;
                        return Ok(Some(Frame::Response(
                            frame.query_id,
                            AlignedVec::new(),
                            token,
                            Framing { data_frames: 0 },
                        )));
                    }
                    // judged against what this client said it takes before a byte is allocated
                    if declared > self.inbound.bound() {
                        return Err(fault(stream::StreamFault::OverBound {
                            id: frame.query_id,
                            declared,
                            bound: self.inbound.bound(),
                        }));
                    }
                    let buff = AlignedVec::<16>::with_capacity(declared as usize);
                    let assembling = Assembling {
                        buff,
                        token,
                        frames: 0,
                        object: None,
                        scan: None,
                        declared: declared as usize,
                    };
                    self.inbound
                        .open(frame.query_id, declared, Hold::Reserved, assembling)
                        .map_err(fault)?;
                    return Ok(Some(Frame::Progress));
                }
                // read the payload into an aligned buffer that is never written twice
                //
                // this used to `resize(rest_len, 0)` first, which is a full write of zeroes over
                // a buffer whose every byte the read on the next line overwrote
                let aligned_buff = read_payload(&mut self.reader, payload_len).await?;
                Ok(Some(Frame::Response(
                    frame.query_id,
                    aligned_buff,
                    token,
                    Framing::default(),
                )))
            }
            // a data frame of an answer being streamed: its id is the opener's, and its offset
            // sits where a response's token would
            MessageType::Data => {
                let mut raw = [0u8; 8];
                self.reader.read_exact(&mut raw).await?;
                let offset = u64::from_le_bytes(raw);
                let len = stream::data_payload_len(&frame.header)?;
                let last = frame.header.flags.contains(Flags::LAST);
                let step = self
                    .inbound
                    .data(frame.query_id, offset, len as u64, last)
                    .map_err(|fault| Errors::Protocol(ProtocolError::Stream(fault)))?;
                match step {
                    Step::Keep { sink, finished, .. } => {
                        // onto the end of the answer, never zeroed first, as a whole one is read
                        read_payload_into(&mut self.reader, &mut sink.buff, len, sink.declared).await?;
                        sink.frames += 1;
                        // the longest data frame a page's body came in, which its scan keeps (F145)
                        if let Some((_, longest)) = sink.scan.as_mut() {
                            *longest = (*longest).max(u32::try_from(len).unwrap_or(u32::MAX));
                        }
                        if finished {
                            let done = self
                                .inbound
                                .finish(&frame.query_id)
                                .expect("a finished stream is open");
                            // a page's body is its chunks, handed on with its answer where it
                            // landed, aligned as their roots need (F145)
                            if let Some((answer, longest)) = done.scan {
                                return Ok(Some(Frame::Scan(frame.query_id, answer, done.buff, longest)));
                            }
                            // an object read's range is bytes, handed on with its answer (F80)
                            if let Some(answer) = done.object {
                                return Ok(Some(Frame::Object(
                                    frame.query_id,
                                    answer,
                                    done.buff.to_vec(),
                                )));
                            }
                            let framing = Framing {
                                data_frames: done.frames,
                            };
                            return Ok(Some(Frame::Response(
                                frame.query_id,
                                done.buff,
                                done.token,
                                framing,
                            )));
                        }
                    }
                    // an answer nobody waits for is read and dropped
                    Step::Discard { .. } => {
                        let mut scratch = vec![0u8; len.min(64 << 10)];
                        let mut left = len;
                        while left > 0 {
                            let take = left.min(scratch.len());
                            self.reader.read_exact(&mut scratch[..take]).await?;
                            left -= take;
                        }
                    }
                }
                Ok(Some(Frame::Progress))
            }
            MessageType::Error => {
                // size this frame's message before anything allocates for it
                //
                // the message bound is far tighter than the frame bound, so a frame that got
                // past the check above can still be refused here
                let msg_len = error::msg_len(frame.header)?;
                // an error body is fixed bytes rather than an archive, so a plain vec is enough
                // - there is nothing in it with an alignment requirement to protect
                let mut rest =
                    vec![0u8; msg_len + (error::ERROR_BODY_MIN - protocol::QUERY_ID_LEN)];
                self.reader.read_exact(&mut rest).await?;
                // pull the code and the message out of what we read
                let (code, msg) = error::decode_error_tail(&rest)?;
                Ok(Some(Frame::Error(frame.query_id, code, msg.into_owned())))
            }
            // a page of a scan's answer: whole, or the opener of its body (F145)
            MessageType::ScanAnswer => {
                // an answer's head and sections are bounded, whatever its header says
                if frame.rest_len > scan::MAX_SCAN_ANSWER_FRAME {
                    return Err(Errors::Protocol(ProtocolError::MalformedScan(
                        "a scan's answer is longer than an answer may be",
                    )));
                }
                let mut rest = vec![0u8; frame.rest_len];
                self.reader.read_exact(&mut rest).await?;
                let answer = ScanAnswer::decode(&frame.header, frame.query_id, &rest)?;
                if !answer.streams() {
                    return Ok(Some(Frame::Scan(
                        frame.query_id,
                        Box::new(answer),
                        AlignedVec::new(),
                        0,
                    )));
                }
                let fault = |fault| Errors::Protocol(ProtocolError::Stream(fault));
                let declared = answer.body_len;
                // the most the page this answers may be answered with, if a page waits for it
                let page_body = self
                    .channel_map
                    .pin()
                    .get(&frame.query_id)
                    .map(|waiter| waiter.page.as_ref().map(|page| (page.body, page.reserve)));
                // a body nobody waits for any more is read and dropped, not assembled
                let Some(page_body) = page_body else {
                    self.inbound
                        .refuse(frame.query_id, declared)
                        .map_err(fault)?;
                    return Ok(Some(Frame::Progress));
                };
                // judged before a byte is allocated, against the most any page's body may be: a
                // page's answer bytes and the largest row a node admits past them, never the
                // bound a bundle's answer is held to. Past it no frame of this build can be right
                let bound = self.inbound.bound().min(scan::SCAN_BODY_BOUND);
                if declared > bound {
                    return Err(fault(stream::StreamFault::OverBound {
                        id: frame.query_id,
                        declared,
                        bound,
                    }));
                }
                // and against the page's own, which a slot that asked no page has none of: past
                // it the body is read and dropped unassembled, and the page's scan is handed the
                // head alone, which it holds to its page and refuses by name (item 388)
                let (page_bound, reserve) = page_body.unwrap_or((0, 0));
                if declared > page_bound {
                    self.inbound
                        .refuse(frame.query_id, declared)
                        .map_err(fault)?;
                    return Ok(Some(Frame::Scan(
                        frame.query_id,
                        Box::new(answer),
                        AlignedVec::new(),
                        0,
                    )));
                }
                // reserved no further than a page is answered with, the rest as its bytes come
                let assembling = Assembling {
                    buff: AlignedVec::<16>::with_capacity(declared.min(reserve) as usize),
                    token: None,
                    frames: 0,
                    object: None,
                    scan: Some((Box::new(answer), 0)),
                    declared: declared as usize,
                };
                self.inbound
                    .open(frame.query_id, declared, Hold::Reserved, assembling)
                    .map_err(fault)?;
                Ok(Some(Frame::Progress))
            }
            // an object operation's answer: whole, or the opener of a read's range (F80)
            MessageType::ObjectAnswer => {
                let mut rest = vec![0u8; frame.rest_len];
                self.reader.read_exact(&mut rest).await?;
                let answer =
                    ObjectAnswer::decode(frame.query_id, frame.header.flags, &rest)?;
                if !answer.streams() {
                    return Ok(Some(Frame::Object(
                        frame.query_id,
                        Box::new(answer),
                        Vec::new(),
                    )));
                }
                let fault = |fault| Errors::Protocol(ProtocolError::Stream(fault));
                let declared = answer.length;
                // whether an operation waits for it, and whether that is a scan's page
                let waiting = self
                    .channel_map
                    .pin()
                    .get(&frame.query_id)
                    .map(|waiter| waiter.page.is_some());
                // a range nobody waits for any more is read and dropped, not assembled
                let Some(page) = waiting else {
                    self.inbound
                        .refuse(frame.query_id, declared)
                        .map_err(fault)?;
                    return Ok(Some(Frame::Progress));
                };
                // nor one under a scan page's id: read and dropped, and the page handed the
                // answer without its range, which it refuses by name (item 388)
                if page {
                    self.inbound
                        .refuse(frame.query_id, declared)
                        .map_err(fault)?;
                    return Ok(Some(Frame::Object(frame.query_id, Box::new(answer), Vec::new())));
                }
                // judged against what this client said it takes before a byte is allocated
                if declared > self.inbound.bound() {
                    return Err(fault(stream::StreamFault::OverBound {
                        id: frame.query_id,
                        declared,
                        bound: self.inbound.bound(),
                    }));
                }
                let assembling = Assembling {
                    buff: AlignedVec::<16>::with_capacity(declared as usize),
                    token: None,
                    frames: 0,
                    object: Some(Box::new(answer)),
                    scan: None,
                    declared: declared as usize,
                };
                self.inbound
                    .open(frame.query_id, declared, Hold::Reserved, assembling)
                    .map_err(fault)?;
                Ok(Some(Frame::Progress))
            }
            // a topology frame and an admin answer are json after the id, read whole
            // ([F39](../../../../docs/src/features/membership.md))
            MessageType::Topology => {
                let mut rest = vec![0u8; frame.rest_len];
                self.reader.read_exact(&mut rest).await?;
                Ok(Some(Frame::Topology(rest)))
            }
            MessageType::AdminResponse => {
                let mut rest = vec![0u8; frame.rest_len];
                self.reader.read_exact(&mut rest).await?;
                Ok(Some(Frame::Admin(frame.query_id, rest)))
            }
            // a server only ever sends these four down a connection, so anything else is a peer
            // that is out of step with us rather than a frame we can act on
            got => Err(Errors::Protocol(ProtocolError::UnexpectedMessageType {
                expected: MessageType::Response,
                got,
            })),
        }
    }

    /// Tell every query written to this connection that it will not be answered
    ///
    /// Without this a caller waiting on a connection that died waits forever. A result stream
    /// holds a clone of its own sender, so the channel never closes and the receiver never
    /// observes that nothing is coming — the only way it can learn is to be told.
    ///
    /// Only the queries written to *this* connection are failed. The channel map is shared by
    /// every connection in the pool, so a sweep of all of it would fail up to forty nine other
    /// connections worth of healthy queries, and would do so on every ordinary idle reap.
    ///
    /// Returns how many queries were waiting on it.
    ///
    /// # Arguments
    ///
    /// * `code` - What class of failure ended this connection
    /// * `msg` - What to tell the queries that were waiting on it
    fn fail_waiting(&self, code: ErrorCode, msg: &str) -> usize {
        // say that this connection is finished before failing anything on it
        //
        // the order matters. a query written after this sweep has run would otherwise be
        // registered on a connection nobody is reading and never be failed by anything, so the
        // mark goes down first and every send checks it after it registers
        self.dead_conns.pin().insert(self.conn_id, ());
        // collect the queries this connection owes an answer to before telling any of them
        //
        // papaya's guard is bound to the thread that took it, so nothing may be awaited while
        // it is held. collecting first keeps the guard and the sends strictly apart
        let (waiting, bundles): (Vec<AsyncSender<ClientMsg>>, Vec<Uuid>) = {
            let map = self.channel_map.pin();
            // a closed stream's bundle is owed nothing anyone is reading, so it is not failed,
            // only forgotten below with the others
            let owing: Vec<(Uuid, &Waiter)> = map
                .iter()
                .filter(|(_, waiter)| waiter.owed.owes(self.conn_id))
                .map(|(id, waiter)| (*id, waiter))
                .collect();
            // a scan page this connection owes gives its place back with it (item 386)
            for (_, waiter) in &owing {
                if let Some(page) = &waiter.page {
                    page.place.release();
                }
            }
            (
                owing
                    .iter()
                    .filter(|(_, waiter)| {
                        waiter
                            .open
                            .as_ref()
                            .is_none_or(|open| open.load(Ordering::Acquire))
                    })
                    .map(|(_, waiter)| waiter.tx.clone())
                    .collect(),
                // a stream bundle's slot is released by nobody else, so it goes with the failure, as
                // does a scan page's its client left to this reader without a cancel, which nothing
                // will answer now (Resolved #412)
                owing
                    .iter()
                    .filter(|(_, waiter)| {
                        waiter.bundle
                            || (waiter.page.is_some()
                                && waiter
                                    .open
                                    .as_ref()
                                    .is_some_and(|open| !open.load(Ordering::Acquire)))
                    })
                    .map(|(id, _)| *id)
                    .collect(),
            )
        };
        for id in &bundles {
            forget_slot(&self.channel_map, id);
        }
        // an idle connection has nobody to tell, but is still marked dead above so that the
        // pool discards it rather than handing it to the next query
        if waiting.is_empty() {
            return 0;
        }
        let count = waiting.len();
        event!(
            Level::ERROR,
            msg = "failing the queries a dead connection owed",
            conn = self.conn_id,
            queries = waiting.len(),
            %code,
            reason = msg,
        );
        // tell each of them, without blocking on any of them
        //
        // these channels are unbounded, so a synchronous try_send can only fail if the receiver
        // is gone - in which case there is nobody left to tell
        for tx in waiting {
            let failure = ClientMsg::ServerError(code, msg.to_owned(), ClientStamps::arrived_now());
            let _ = tx.as_sync().try_send(failure);
        }
        count
    }

    /// Start relaying messages from this tcp stream, failing what it owed if it stops
    pub async fn start(mut self) -> Result<(), Errors> {
        // relay until this connection ends, however it ends
        let outcome = self.relay().await;
        // whatever ended it, the queries written to it are never going to be answered
        //
        // this runs on every exit path on purpose. a clean shutdown has no waiters left to
        // fail, and every other way out of the relay loop has some
        let failed = match &outcome {
            // the server named a reason, so pass that on rather than inventing one
            Ok(Some((code, msg))) => self.fail_waiting(*code, msg),
            Ok(None) => self.fail_waiting(
                ErrorCode::ConnectionLost,
                "the connection to the server closed",
            ),
            Err(error) => self.fail_waiting(
                ErrorCode::ConnectionLost,
                &format!("the connection to the server failed: {error}"),
            ),
        };
        // a node's connection that died owing answers is a node nothing is routed to for a
        // moment; one reaped idle owed nothing and says nothing about its node (F74)
        if failed > 0 && !self.is_shutting_down.load(Ordering::Relaxed) {
            if let Some(node) = self.node {
                self.suspects
                    .mark(node, "a connection to it ended owing answers");
            }
        }
        // the reason a server gave is for the queries, not for the caller
        outcome.map(|_| ())
    }

    /// Hand one frame to the stream waiting for it, in the trace the query was sent in
    ///
    /// A send fails only when the stream's reader is gone: a result stream dropped before its
    /// end. That is one caller's leak, and it must not end this loop and fail every other query
    /// on this connection ([Resolved #130](../../../docs/src/appendix/resolved/stream-connection-accounting.md)),
    /// so the slot goes and no later frame for it is sent into the closed channel again.
    ///
    /// # Arguments
    ///
    /// * `query_id` - The id the frame named
    /// * `waiter` - The stream waiting for it
    /// * `msg` - What to hand it
    async fn deliver(&self, query_id: Uuid, waiter: &Waiter, msg: ClientMsg) {
        // a scan page is answered once, so its place on its connection is given back as its
        // answer is delivered, whether or not its scan is polled again soon (item 386)
        if let Some(page) = &waiter.page {
            page.place.release();
        }
        // a late answer for a stream that has ended goes nowhere: its channel may belong to
        // another stream by now ([Resolved #141](../../../docs/src/appendix/resolved/recycled-stream-channels.md))
        if waiter
            .open
            .as_ref()
            .is_some_and(|open| !open.load(Ordering::Acquire))
        {
            forget_slot(&self.channel_map, &query_id);
            return;
        }
        // rejoin the trace the query was sent in
        //
        // this reader is shared by every query on one connection and inherits nothing from any
        // of them, so the parent comes out of the waiter rather than out of the ambient context -
        // which belongs to whatever the last frame was for. instrumented rather than entered
        // around: a guard held across the await would leave this span current while another
        // connection's task runs on this worker, and `tracing-opentelemetry` timestamps a span
        // when it is exited, so one that is never entered exports with no duration
        let span = info_span!(parent: &waiter.span, "Shoal::response", %query_id);
        if waiter.tx.send(msg).instrument(span).await.is_err() {
            forget_slot(&self.channel_map, &query_id);
            event!(
                Level::WARN,
                msg = "dropped a frame for a stream whose reader is gone",
                %query_id,
            );
        }
    }

    /// Relay messages from this tcp stream until it ends
    ///
    /// Returns the reason the server gave for ending this connection, if it gave one.
    async fn relay(&mut self) -> Result<Option<(ErrorCode, String)>, Errors> {
        // keep reading from our tcp socket
        loop {
            // read the next frame, or stop if this connection is shutting down
            //
            // a HelloAck can never reach here, because the handshake completes before this
            // connections read half is handed to the proxy. moving it after the split would
            // send the ack down this path, where it would decode as a frame with a garbage
            // query id and be dropped by the unknown query arm below
            let frame = match self.read_frame().await? {
                Some(frame) => frame,
                None => return Ok(None),
            };
            // note when this frames last byte arrived
            //
            // the servers own record ends when it hands these bytes to its socket, so this
            // is what closes the loop on the wire time between the two
            let stamps = ClientStamps::arrived_now();
            // work out which query this frame belongs to and what to hand that query
            let (query_id, wrapped) = match frame {
                // part of a stream, which hands nobody anything until its last frame
                Frame::Progress => continue,
                Frame::Response(query_id, aligned_buff, token, framing) => {
                    // a response is one answer this connection no longer owes its query, and a
                    // stream bundle whose last answer this is gives its slot back now, since
                    // nothing else would ([Resolved #138](../../../docs/src/appendix/resolved/stream-bundle-identity.md))
                    let found = self.channel_map.pin().get(&query_id).cloned();
                    if let Some(waiter) = found {
                        waiter.owed.answered(self.conn_id);
                        if waiter.bundle && waiter.owed.settled() {
                            forget_slot(&self.channel_map, &query_id);
                            let msg = ClientMsg::Response(aligned_buff, stamps, token, framing);
                            self.deliver(query_id, &waiter, msg).await;
                            continue;
                        }
                    }
                    (
                        query_id,
                        ClientMsg::Response(aligned_buff, stamps, token, framing),
                    )
                }
                Frame::Error(query_id, code, msg) => {
                    // a failure naming a stream this connection is assembling ends that stream
                    // ([F73](../../../docs/src/features/bodies-across-frames.md))
                    self.inbound.abandon(&query_id);
                    // a cancel's acknowledgement is the last frame its cancelled arrivals send,
                    // and never an answer: a retry may hold the id by now (F75)
                    if code == ErrorCode::Cancelled && !query_id.is_nil() {
                        event!(Level::TRACE, msg = "a cancel was acknowledged", %query_id, conn = self.conn_id);
                        continue;
                    }
                    // a failure with no query to attach it to is about the connection itself,
                    // so it ends this read loop rather than being routed anywhere
                    if query_id.is_nil() {
                        event!(
                            Level::ERROR,
                            msg = "the server failed this connection",
                            %code,
                            reason = msg,
                        );
                        return Ok(Some((code, msg)));
                    }
                    // a failure ends the stream a bundle belongs to, so its slot goes with it
                    let found = self.channel_map.pin().get(&query_id).cloned();
                    if let Some(waiter) = found.filter(|waiter| waiter.bundle) {
                        forget_slot(&self.channel_map, &query_id);
                        let failure = ClientMsg::ServerError(code, msg, stamps);
                        self.deliver(query_id, &waiter, failure).await;
                        continue;
                    }
                    (query_id, ClientMsg::ServerError(code, msg, stamps))
                }
                // a topology frame answers no query: it is installed if newer and that is all
                Frame::Topology(json) => {
                    match proto_admin::decode_rest::<TopologyFrame>(&json) {
                        Ok(topology) => self.topology.install(topology),
                        Err(error) => event!(
                            Level::WARN,
                            msg = "a topology frame did not decode",
                            conn = self.conn_id,
                            %error,
                        ),
                    }
                    continue;
                }
                Frame::Admin(query_id, json) => (query_id, ClientMsg::Admin(json)),
                Frame::Object(query_id, answer, bytes) => {
                    (query_id, ClientMsg::Object(answer, bytes))
                }
                // a page's answer goes to the scan waiting on its id (F145), with when it came, since the
                // scan may be read again only after a pause (Resolved #561)
                Frame::Scan(query_id, answer, body, longest) => {
                    (query_id, ClientMsg::Scan(answer, body, longest, Instant::now()))
                }
            };
            // get the channel for this query
            let waiter = self.channel_map.pin().get(&query_id).cloned();
            match waiter {
                // send our message to the right shoal stream
                Some(waiter) => self.deliver(query_id, &waiter, wrapped).await,
                // a frame for a query nobody is waiting on is dropped, and this loop goes on
                //
                // that happens when a result stream was dropped before it was drained, which
                // leaks its slot in the channel map. ending the read loop over it would take
                // every other query multiplexed on this connection down with it, which is a
                // far worse answer to one caller's leak than losing the frame is
                //
                // a frame for a bundle this client cancelled is expected until the cancel is
                // acknowledged, and is no sign of a leak (F75)
                None if self.recent.contains(&query_id) => event!(
                    Level::DEBUG,
                    msg = "dropped a frame for a cancelled bundle",
                    %query_id,
                ),
                None => event!(
                    Level::WARN,
                    msg = "dropped a frame for a query nobody is waiting on",
                    %query_id,
                ),
            }
        }
    }
}

struct ShoalTcpProxy<S: ShoalQuerySupport, R: ShoalResponseSupport> {
    /// The channel to listen for new tcp readers on, with the connection each one belongs to, the
    /// node it was opened to, if any, and what counts it among the endpoints' connections
    proxy_rx: AsyncReceiver<(u64, Option<NodeId>, OwnedReadHalf, Option<OpenLink>)>,
    /// The nodes nothing is routed to for a moment, which a reader marks its node in
    suspects: Arc<Suspects>,
    /// The leaders the client's writes are told of, which every reader fills
    hints: Arc<LeaderHints>,
    /// A concurrent map of what channel to send streaming results too
    channel_map: Arc<HashMap<Uuid, Waiter>>,
    /// Where read loops record that their connection has stopped
    dead_conns: Arc<HashMap<u64, ()>>,
    /// Whether this client is shutting down
    is_shutting_down: Arc<AtomicBool>,
    /// Where every connection's topology frames are installed
    topology: Arc<TopologyState>,
    /// The frame and body bounds every connection reads under
    streams: StreamConfig,
    /// The bundles this client cancelled lately, whose late frames every reader expects
    recent: Arc<RecentCancels>,
    /// The database we are getting responses from
    phantom_query: PhantomData<S>,
    /// The database we are getting responses from
    phantom_response: PhantomData<R>,
}

impl<S: ShoalQuerySupport, R: ShoalResponseSupport + 'static> ShoalTcpProxy<S, R> {
    /// Create a new udp proxy
    ///
    /// # Arguments
    ///
    /// * `socket` - The socket to listen on
    /// * `channel_map` - A distributed map of channels to relay messages with
    /// * `shutdown` - A flag used to tell the proxy to shutdown
    /// * `topology` - Where every connection's topology frames are installed
    /// * `suspects` - The nodes nothing is routed to for a moment
    /// * `hints` - The leaders the client's writes are told of
    /// * `streams` - The frame and body bounds every connection reads under
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        proxy_rx: AsyncReceiver<(u64, Option<NodeId>, OwnedReadHalf, Option<OpenLink>)>,
        channel_map: &Arc<HashMap<Uuid, Waiter>>,
        dead_conns: &Arc<HashMap<u64, ()>>,
        is_shutting_down: &Arc<AtomicBool>,
        topology: &Arc<TopologyState>,
        suspects: &Arc<Suspects>,
        hints: &Arc<LeaderHints>,
        streams: StreamConfig,
    ) -> Self {
        // create our proxy
        ShoalTcpProxy {
            proxy_rx,
            suspects: suspects.clone(),
            hints: hints.clone(),
            channel_map: channel_map.clone(),
            dead_conns: dead_conns.clone(),
            is_shutting_down: is_shutting_down.clone(),
            topology: topology.clone(),
            streams,
            recent: Arc::new(RecentCancels::default()),
            phantom_query: PhantomData,
            phantom_response: PhantomData,
        }
    }

    /// Say which bundles this client cancelled lately, so every reader expects their late frames
    /// ([F75](../../../docs/src/features/client-cancel.md))
    ///
    /// # Arguments
    ///
    /// * `recent` - The bundles cancelled lately
    #[must_use]
    pub fn with_cancels(mut self, recent: &Arc<RecentCancels>) -> Self {
        self.recent = recent.clone();
        self
    }

    /// Continuously proxy responses from shoal to the correct client channel
    pub async fn start(self)
    where
        for<'a> <R as Archive>::Archived: rkyv::bytecheck::CheckBytes<
            Strategy<
                rkyv::validation::Validator<
                    rkyv::validation::archive::ArchiveValidator<'a>,
                    rkyv::validation::shared::SharedValidator,
                >,
                rkyv::rancor::Error,
            >,
        >,
    {
        // Wait for new tcp readers to read from
        loop {
            // wait for a new tcp reader to watch
            let (conn_id, node, reader, open) = match self.proxy_rx.recv().await {
                Ok(reader) => reader,
                Err(_) => return,
            };
            // build a new tcp proxy
            let tcp_proxy = TcpProxy::new(
                reader,
                conn_id,
                &self.channel_map,
                &self.dead_conns,
                &self.is_shutting_down,
                &self.topology,
            )
            .with_routing(node, &self.suspects, &self.hints)
            .with_streams(self.streams)
            .with_cancels(&self.recent);
            // spawn a task to watch this tcp reader for results, saying so if it gives up
            //
            // this handle used to be dropped, which meant every failure in the read loop - a
            // refused frame, a dead socket, a closed channel - was discarded with nothing
            // written down anywhere and every caller on that connection left waiting
            tokio::task::spawn(async move {
                // counted out once it is no longer read, by which time its reader has marked it dead
                let _open = open;
                if let Err(error) = tcp_proxy.start().await {
                    event!(
                        Level::ERROR,
                        msg = "a connection to the server stopped being read",
                        conn = conn_id,
                        %error,
                    );
                }
            });
        }
    }
}

/// A accessable or deserializable ShoalResponse
pub struct ShoalResponse<S: QuerySupport> {
    /// The underlying buffer containing our serialized data
    _buff: AlignedVec,
    /// The archived type backed by this vec
    archived: *const <S::ResponseKinds as Archive>::Archived,
    /// When this response arrived on the client side
    stamps: ClientStamps,
    /// The session token the server sent with this response, if it answered a committed write
    ///
    /// A committed lower bound on the tablet the write named; a later read carrying it is
    /// served past the write ([F41](../../../docs/src/features/read-consistency.md)).
    token: Option<SessionToken>,
    /// The bundle this response answers, which is the identity a retry repeats
    bundle: Uuid,
    /// How it arrived on the wire: one frame, or an opener and data frames
    framing: Framing,
    /// How many tries the bundle took, which is one unless it was retried
    /// ([F42](../../../docs/src/features/primary-failover.md))
    attempts: u32,
    /// The type of data this is a response for
    phantom: PhantomData<S>,
}

impl<S: QuerySupport> std::fmt::Debug for ShoalResponse<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}", self.archived)
    }
}

// SAFETY: AlignedVec is Send, and our pointer points into our own buffer
// which we own and control. As long as we never expose &mut access to _buff,
// this is safe to send across threads.
unsafe impl<S: QuerySupport> Send for ShoalResponse<S>
where
    S: Send,
    <S::ResponseKinds as Archive>::Archived: Send,
{
}

// SAFETY: We never mutate the buffer after construction, and references
// obtained from get() are safe to share across threads as long as
// Archived<T> is Sync.
unsafe impl<S: QuerySupport> Sync for ShoalResponse<S>
where
    S: Sync,
    <S::ResponseKinds as Archive>::Archived: Sync,
{
}

impl<S: QuerySupport> ShoalResponse<S> {
    /// How many bytes this response took on the wire, frame header included
    ///
    /// The preamble, the session token when one came with it, and the payload, which is exactly
    /// what the frame's header counted; and for an answer that was streamed, its declared length
    /// and every data frame's preamble too. What a driver counts as received
    /// ([F69](../../../docs/src/features/driver-operation-kinds.md),
    /// [F73](../../../docs/src/features/bodies-across-frames.md)).
    #[must_use]
    pub fn wire_bytes(&self) -> u64 {
        // the preamble every response frame starts with, the token if there was one, the archive
        let token = if self.token.is_some() {
            read::SESSION_TOKEN_LEN
        } else {
            0
        };
        (protocol::RESPONSE_PREAMBLE_LEN + token + self._buff.len() + self.framing.overhead())
            as u64
    }

    /// Wrap a response's bytes
    ///
    /// # Arguments
    ///
    /// * `buff` - The bytes, aligned
    /// * `stamps` - When they arrived
    /// * `token` - The session token they carried, if any
    /// * `bundle` - The bundle they answer
    /// * `framing` - How they arrived on the wire
    pub(super) fn new(
        buff: AlignedVec,
        stamps: ClientStamps,
        token: Option<SessionToken>,
        bundle: Uuid,
        framing: Framing,
    ) -> Result<Self, Errors>
    where
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived: CheckBytes<
            Strategy<Validator<ArchiveValidator<'a>, SharedValidator>, rkyv::rancor::Error>,
        >,
    {
        // access our response
        let archived = S::ResponseKinds::access(&buff)?;
        // This is safe as we own our backing aligned vec
        let const_archived = archived as *const _;
        Ok(ShoalResponse {
            _buff: buff,
            archived: const_archived,
            stamps,
            token,
            bundle,
            framing,
            attempts: 1,
            phantom: PhantomData,
        })
    }

    /// The bundle this response answers: the identity a retry of it would repeat
    #[must_use]
    pub fn bundle(&self) -> Uuid {
        self.bundle
    }

    /// How many tries the bundle took: one, unless [`Shoal::exec_with`] tried it again
    #[must_use]
    pub fn attempts(&self) -> u32 {
        self.attempts
    }

    /// Get the session token this response carried, if the server sent one
    ///
    /// Only a committed write's answer carries one, and only down a connection that asked for
    /// the section, which every client built with this method does. Hand it back on a later
    /// read through [`SendOptions`](crate::client::SendOptions) to be served past the write.
    #[must_use]
    pub fn session_token(&self) -> Option<SessionToken> {
        self.token
    }

    /// Where the buffer backing this response starts in memory
    ///
    /// This exists so the zero copy property can be asserted from outside this crate, which is
    /// where the only test that can establish it under encryption lives — `shoal/tests/tls.rs`
    /// needs a real server, a real socket and a real kernel to say anything, and none of those are
    /// reachable from a unit test in here.
    ///
    /// The number is only ever interesting modulo sixteen, and it is deliberately the *buffer*
    /// rather than the archive root: rkyv puts the root at the end of the buffer, so its address
    /// carries the archived type's own alignment and not this path's. What matters here is that
    /// the socket's bytes landed at the start of an allocation this client aligned, which is the
    /// same thing `the_response_payload_lands_on_a_sixteen_byte_boundary` asserts on the plaintext
    /// path. A response whose buffer is unaligned means the read path has started copying, and
    /// that failure is otherwise completely silent — a copied response is correct in every
    /// observable way.
    pub fn buffer_address(&self) -> usize {
        self._buff.as_ptr() as usize
    }

    /// Get the inner aligned vec and the stamps that came with it
    ///
    /// Both halves are handed back together on purpose. The reorder buffer takes a response
    /// apart and puts it back together, and a version of this that returned only the buffer
    /// would silently drop the stamps on every out of order response.
    pub(super) fn inner(self) -> (AlignedVec, ClientStamps, Option<SessionToken>, Framing) {
        (self._buff, self.stamps, self.token, self.framing)
    }

    /// Get when this response arrived on the client side
    #[must_use]
    pub fn stamps(&self) -> ClientStamps {
        self.stamps
    }

    /// Get whether this is the last response in a response stream
    fn is_end_of_stream(&self) -> bool {
        // get a refernce to our archived response
        let archived = unsafe { &*self.archived };
        // check if this is the end of our stream
        S::ResponseKinds::is_end_of_stream(archived)
    }

    /// Get the id of the query bundle this response belongs to
    pub fn get_query_id(&self) -> Uuid {
        // get a refernce to our archived response
        let archived = unsafe { &*self.archived };
        // get the id of the bundle this response belongs to
        S::ResponseKinds::get_query_id(archived)
    }

    /// Get the index for this response
    pub fn get_index(&self) -> usize {
        // get a refernce to our archived response
        let archived = unsafe { &*self.archived };
        // get the index for this response
        S::ResponseKinds::get_index_archived(archived)
    }

    /// Get an Archived version of this response from the DB
    ///
    /// A get's answer carries an index naming which partition each run of its rows came from,
    /// and this hands back the rows alone, which is what a caller almost always wants. Reach for
    /// [`Self::groups`] on the rare occasion the index itself is the question.
    pub fn access<'a, T: FromShoal<S> + 'a>(
        &'a self,
    ) -> Result<Option<&'a ArchivedVec<<T as Archive>::Archived>>, Errors> {
        // get a reference to our archived data
        let archived = unsafe { &*self.archived };
        // retrieve our rows type
        match T::retrieve(archived)? {
            ArchivedOption::Some(accessed) => Ok(Some(&accessed.rows)),
            ArchivedOption::None => Ok(None),
        }
    }

    /// Get which partitions the rows of this response came from, in the order they were named
    ///
    /// Each entry covers a run of the rows [`Self::access`] hands back: the first group covers
    /// the first `len` of them, the second the `len` after those, and so on. A response whose
    /// get found nothing has no groups, and neither does one that answered anything but a get.
    pub fn groups<'a, T: FromShoal<S> + 'a>(
        &'a self,
    ) -> Result<Option<&'a ArchivedVec<ArchivedRowGroup>>, Errors> {
        // get a reference to our archived data
        let archived = unsafe { &*self.archived };
        // retrieve the index beside the rows it describes
        match T::retrieve(archived)? {
            ArchivedOption::Some(accessed) => Ok(Some(&accessed.groups)),
            ArchivedOption::None => Ok(None),
        }
    }

    /// Check if this query succeeded
    pub fn suceeded(&self, opts: QuerySuceededOpts) -> Result<(), Errors> {
        // get a reference to our archived data
        let archived = unsafe { &*self.archived };
        // check if this query succeeded
        <S as QuerySupport>::succeeded(archived, opts)
    }

    /// Get the kind of query this is a response to
    pub fn kind(&self) -> ResponseActionNames {
        // get a reference to our archived data
        let archived = unsafe { &*self.archived };
        // check if this query succeeded
        <S as QuerySupport>::kind(archived)
    }

    /// Get the exists result if this is an Exists response
    ///
    /// Returns `Some(bool)` if this is an Exists response, `None` otherwise
    pub fn get_exists(&self) -> Option<bool> {
        // get a reference to our archived data
        let archived = unsafe { &*self.archived };
        // get the exists result
        <S as QuerySupport>::get_exists(archived)
    }

    /// Get the totals if this is a Total response, still as its node answered them
    /// ([F195](../../../docs/src/features/partition-totals.md))
    ///
    /// Returns `Some` if this is a Total response, `None` otherwise. [`Shoal::total`] holds one to what it asked.
    pub fn get_total(&self) -> Option<&shoal_proto::shared::totals::ArchivedTotalAnswer> {
        // get a reference to our archived data
        let archived = unsafe { &*self.archived };
        // get the totals
        <S as QuerySupport>::get_total(archived)
    }

    /// Get the failure this query answered with, if it failed
    ///
    /// Returns `Some` only for a query the server could not run. A query that ran and found
    /// nothing is not a failure and answers `None` here, which is the distinction the whole error
    /// channel exists to make — before it, both were an empty get.
    pub fn error(&self) -> Option<&ArchivedResponseError> {
        // get a reference to our archived data
        let archived = unsafe { &*self.archived };
        // get the failure this query answered with, if there was one
        <S as QuerySupport>::error(archived)
    }

    /// Get why this conditional write was refused, if it was
    ///
    /// Returns `Some` only for a conditional write whose condition did not hold, which was not
    /// applied ([F68](../../../docs/src/features/conditional-writes.md)). A refused write fails
    /// [`ShoalResponse::suceeded`] whatever its options say, as [`Errors::Refused`].
    pub fn refusal(&self) -> Option<shoal_proto::shared::queries::ConditionRefusal> {
        // get a reference to our archived data
        let archived = unsafe { &*self.archived };
        // get why this write was refused, if it was
        <S as QuerySupport>::refusal(archived)
    }

    /// Format this response as column headers and row values
    ///
    /// Returns `Some((headers, rows))` for Get responses with data,
    /// `None` for non-Get responses or empty results.
    pub fn format_response(&self) -> Option<(Vec<&'static str>, Vec<Vec<String>>)> {
        // get a reference to our archived data
        let archived = unsafe { &*self.archived };
        // format the response
        <S as QuerySupport>::format_response(archived)
    }
}

/// The reponses from our queries in a stream
pub struct ShoalResultStream<S: QuerySupport> {
    /// Our query/response channel id
    pub id: Uuid,
    /// The transmission side of the response stream channel
    response_tx: Option<AsyncSender<ClientMsg>>,
    /// the receive side of the response stream channel
    ///
    /// Kept, so a caller that races `next` against a timer and drops it loses no answer: a bare
    /// kanal receive dropped after an answer was handed to it drops the answer
    /// ([Resolved #152](../../../docs/src/appendix/resolved/kanal-receive-races.md)).
    response_rx: Option<KeptReceiver<ClientMsg>>,
    /// A concurrent map of what channel to send streaming results too
    channel_map: Arc<HashMap<Uuid, Waiter>>,
    /// The channel to add unused response streams too
    channel_queue_tx: AsyncSender<(AsyncSender<ClientMsg>, AsyncReceiver<ClientMsg>)>,
    /// The next message to be returned
    next_index: usize,
    /// Whether this result stream is tied to an unbounded query stream
    pub unbounded_queries: bool,
    /// The messages that are to be returned later to ensure the correct order of receipt
    pending: BTreeMap<usize, ClientMsg>,
    /// The database kind we are streaming response for
    phantom: PhantomData<S>,
    /// The span this stream's own work hangs off
    ///
    /// Taken where the stream is built rather than read from the ambient context in `next`,
    /// because a caller polls a stream from wherever it likes - often a `select!` in a task that
    /// never sent anything. This is the same span the query's `Waiter` parked, so a response and
    /// the delivery of it are siblings under the send that asked for them.
    span: Span,
    /// When this client stops waiting for the next answer, if the bundle named a deadline
    ///
    /// The bundle's deadline plus a slack for the server's own `Timeout` to arrive; past it
    /// the stream ends with `Timeout` and the outcome is unknown
    /// ([F42](../../../docs/src/features/primary-failover.md)).
    deadline: Option<tokio::time::Instant>,
    /// Whether this stream is still reading, which its bundles' slots check before delivering
    open: Arc<AtomicBool>,
    /// What cancels what this stream is still owed when it ends early, unless the client was
    /// built not to ([F75](../../../docs/src/features/client-cancel.md))
    canceller: Option<Canceller>,
}

/// Give a result stream's slot back, cancelling whatever it is still owed
///
/// The stream's own slot goes whatever happens. When the client cancels, a slot still owed answers
/// is cancelled on every connection that owes them, and so is every unsettled bundle of a query
/// stream, each a slot of its own under the stream's flag; when it does not, a query stream's
/// bundles are left for their late answers to retire, as they always were
/// ([F75](../../../docs/src/features/client-cancel.md)).
///
/// # Arguments
///
/// * `channel_map` - Every query in flight, by id
/// * `canceller` - What cancels, unless the client was built not to
/// * `id` - The stream's own id
/// * `bundles` - The stream's flag, when its bundles may hold slots of their own
fn cancel_owed(
    channel_map: &HashMap<Uuid, Waiter>,
    canceller: Option<&Canceller>,
    id: Uuid,
    bundles: Option<&Arc<AtomicBool>>,
) {
    let map = channel_map.pin();
    // the stream's own slot, which a sent bundle's runs are all owed under, read where it lies
    // rather than copied, since this is every early end's path
    let slot = map.remove(&id);
    let owing = slot.and_then(|waiter| {
        (canceller.is_some() && !waiter.owed.settled()).then(|| waiter.owed.owing())
    });
    if let (Some(canceller), Some(owing)) = (canceller, owing) {
        canceller.cancel(id, &owing);
    }
    // its connections are let go of once the cancel is queued on them, since the map keeps the slot (item 565)
    if let Some(waiter) = slot {
        waiter.owed.let_go();
    }
    let Some(canceller) = canceller else {
        return;
    };
    // and a query stream's bundles still owed answers, found by the flag they share
    let Some(open) = bundles else {
        return;
    };
    let owed: Vec<(Uuid, Waiter)> = map
        .iter()
        .filter(|(_, waiter)| {
            waiter.bundle
                && waiter
                    .open
                    .as_ref()
                    .is_some_and(|flag| Arc::ptr_eq(flag, open))
                && !waiter.owed.settled()
        })
        .map(|(bundle, waiter)| (*bundle, waiter.clone()))
        .collect();
    for (bundle, waiter) in owed {
        map.remove(&bundle);
        canceller.cancel(bundle, &waiter.owed.owing());
        waiter.owed.let_go();
    }
}

/// A stream dropped before its end gives its slot in the channel map back
///
/// Without this a caller that stops reading early leaves the slot pointing at a channel with no
/// reader, and every frame the server still sends for it is routed there
/// ([Resolved #60, 130, 131](../../../docs/src/appendix/resolved/stream-connection-accounting.md)).
/// Only the slot is removed: returning the channel pair to the reuse queue is an async send,
/// which `drop` cannot await, and a lost pair is a missed reuse rather than a leak.
impl<S: QuerySupport> Drop for ShoalResultStream<S> {
    fn drop(&mut self) {
        // a stream that reached its end or failed was released already and has nothing to give
        // no bundle slot delivers to a stream that is gone
        self.open.store(false, Ordering::Release);
        if self.response_rx.is_some() {
            // and what it is still owed is cancelled, so the server stops working on it (F75)
            let bundles = self.unbounded_queries.then_some(&self.open);
            cancel_owed(&self.channel_map, self.canceller.as_ref(), self.id, bundles);
        }
    }
}

impl<S: QuerySupport> ShoalResultStream<S>
where
    <S::ResponseKinds as Archive>::Archived:
        rkyv::Deserialize<S::ResponseKinds, Strategy<Pool, rkyv::rancor::Error>>,
{
    async fn wait_for_next_response(&mut self) -> Result<(bool, Option<ShoalResponse<S>>), Errors>
    where
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // get our response channel if one exists or
        let response_rx = match self.response_rx.as_mut() {
            Some(response_rx) => response_rx,
            None => return Err(Errors::StreamAlreadyTerminated),
        };
        // loop over our responses until we get the next one
        loop {
            // get the next pending row
            if let Some((first_index, _)) = self.pending.first_key_value() {
                // check if we already have the next response
                if self.next_index == *first_index {
                    // pop and return the next response to return
                    if let Some((_, msg)) = self.pending.pop_first() {
                        // increment our index
                        self.next_index += 1;
                        // handle the different client messages
                        match msg {
                            // get this responses message
                            ClientMsg::Response(response, stamps, token, framing) => {
                                // wrap our response so we don't have to keep repaying access costs
                                let response =
                                    ShoalResponse::<S>::new(response, stamps, token, self.id, framing)?;
                                // only bother to check our server sent end of stream if our queries are bounded
                                let end = if self.unbounded_queries {
                                    // we have unbounded queries so set end to false
                                    false
                                } else {
                                    // check if this response is the last one in this stream
                                    response.is_end_of_stream()
                                };
                                // build our shoal response
                                return Ok((end, Some(response)));
                            }
                            // a failure ends this stream where it lands, since it names the
                            // bundle rather than a position in it
                            // an admin answer belongs to no query stream, so one here is a server out of step
                            ClientMsg::Admin(_) | ClientMsg::Object(..) | ClientMsg::Scan(..) => {
                                return Err(Errors::Config(
                                    "an admin or object answer arrived on a query stream".to_string(),
                                ));
                            }
                            ClientMsg::ServerError(code, msg, _) => {
                                return Err(Errors::Server {
                                    query_id: Some(self.id),
                                    index: None,
                                    code,
                                    msg,
                                })
                            }
                            ClientMsg::End(_) => return Ok((true, None)),
                        };
                    }
                }
            }
            // get the next response from our query, for as long as this client will wait
            let msg = match self.deadline {
                Some(deadline) => match tokio::time::timeout_at(deadline, response_rx.next()).await {
                    Ok(received) => received.map_err(receive_failed)?,
                    // nothing came in time: the outcome is unknown, and the stream is over
                    Err(_) => {
                        return Err(Errors::Server {
                            query_id: Some(self.id),
                            index: None,
                            code: ErrorCode::Timeout,
                            msg: "no answer arrived within the deadline the client set; the outcome is unknown".to_owned(),
                        })
                    }
                },
                None => response_rx.next().await.map_err(receive_failed)?,
            };
            // handle the different client messages
            match msg {
                // get this responses message
                ClientMsg::Response(response, stamps, token, framing) => {
                    // wrap our response so we don't have to keep repaying access costs
                    let response =
                        ShoalResponse::<S>::new(response, stamps, token, self.id, framing)?;
                    // get the index for this message
                    let index = response.get_index();
                    // a duplicate would sit in the reorder buffer below the next index forever
                    // ([Resolved #141](../../../docs/src/appendix/resolved/recycled-stream-channels.md))
                    if index < self.next_index || self.pending.contains_key(&index) {
                        event!(Level::WARN, msg = "dropped a second answer for one index", stream = %self.id, index);
                        continue;
                    }
                    // if this is the next row then return it
                    if self.next_index == index {
                        // increment the index of our next response
                        self.next_index += 1;
                        // only bother to check our server sent end of stream if our queries are bounded
                        let end = if self.unbounded_queries {
                            // we have unbounded queries so set end to false
                            false
                        } else {
                            // check if this response is the last one in this stream
                            response.is_end_of_stream()
                        };
                        // this is the next response so just return it
                        return Ok((end, Some(response)));
                    }
                    // rewrap our response in a client message
                    //
                    // the stamps come back apart with the buffer here, so a response that has
                    // to wait in the reorder buffer keeps the arrival time it was read with
                    // rather than picking up a new one when it is finally returned
                    let (buff, stamps, token, framing) = response.inner();
                    let rewrapped = ClientMsg::Response(buff, stamps, token, framing);
                    // push this into our pending responses and wait for the next response
                    self.pending.insert(index, rewrapped);
                }
                // a failure ends this stream where it lands, since it names the bundle rather
                // than a position in it - there is no index to buffer it at
                // an admin answer belongs to no query stream, so one here is a server out of step
                ClientMsg::Admin(_) | ClientMsg::Object(..) | ClientMsg::Scan(..) => {
                    return Err(Errors::Config(
                        "an admin or object answer arrived on a query stream".to_string(),
                    ));
                }
                ClientMsg::ServerError(code, msg, _) => {
                    return Err(Errors::Server {
                        query_id: Some(self.id),
                        index: None,
                        code,
                        msg,
                    })
                }
                ClientMsg::End(index) => {
                    // if this is the next row then return it
                    if self.next_index == index {
                        // this stream ended so return None
                        return Ok((true, None));
                    }
                    // rewrap our response in a client message
                    let rewrapped = ClientMsg::End(index);
                    // push this into our pending responses and wait for the next response
                    self.pending.insert(index, rewrapped);
                }
            };
        }
    }

    /// Skip some number of responses
    ///
    /// If there are less responses then the requested number of skips this will
    /// skip up to that.
    ///
    /// # Arguments
    ///
    /// * `skip` - The number of responses to skip
    pub async fn skip(&mut self, mut skip: usize) -> Result<(), Errors>
    where
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // get the next message and throw it away
        while let Some(_) = self.next().await? {
            // decrement our skip
            skip -= 1;
            // if skip is 0 then we can return
            if skip == 0 {
                break;
            }
        }
        Ok(())
    }

    /// Give this streams slot in the channel map and its channel pair back
    ///
    /// The entry in the channel map is what the proxy routes a response through, so a stream that
    /// ended without removing it leaves every later response for that id being delivered into a
    /// channel with no reader.
    ///
    /// # Arguments
    ///
    /// * `clean` - Whether the stream reached its end, rather than failing on the way
    async fn release(&mut self, clean: bool) -> Result<(), Errors> {
        // no bundle slot delivers to this stream from here on
        self.open.store(false, Ordering::Release);
        // remove this stream id from our channel map; a stream that ends early on its deadline or
        // an error cancels what it is still owed, while one that reached its end is owed nothing
        // and keeps the cancel's bookkeeping off every ordinary query's path (F75)
        if clean {
            forget_slot(&self.channel_map, &self.id);
        } else {
            let bundles = self.unbounded_queries.then_some(&self.open);
            cancel_owed(&self.channel_map, self.canceller.as_ref(), self.id, bundles);
        }
        // take the ends of our channel, and hand them to the next stream only after a clean end:
        // a stream that failed may still have answers queued in it or on their way to it
        // ([Resolved #141](../../../docs/src/appendix/resolved/recycled-stream-channels.md))
        if let (Some(tx), Some(rx)) = (self.response_tx.take(), self.response_rx.take()) {
            if clean {
                self.channel_queue_tx
                    .send((tx, rx.into_receiver()))
                    .await
                    .map_err(send_failed)?;
            }
        }
        Ok(())
    }

    /// Get the next response to our query
    ///
    /// Parented off the span this stream was built in rather than off the ambient one, since a
    /// caller can poll a stream from a task that never sent anything.
    #[instrument(name = "ShoalResultStream::next", parent = &self.span, skip_all, err(Debug))]
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub async fn next(&mut self) -> Result<Option<ShoalResponse<S>>, Errors>
    where
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // try to get our receive channels
        if self.response_rx.is_some() {
            // wait for the next response
            let outcome = self.wait_for_next_response().await;
            // release this stream whichever way that went
            //
            // a stream that failed has ended just as surely as one that reached its last
            // response, so leaving the release to the end arm alone is what made a failed
            // query leak the channel map entry its responses are routed through
            if matches!(outcome, Err(_) | Ok((true, _))) {
                self.release(outcome.is_ok()).await?;
            }
            // return our accessable response, or the failure that ended this stream
            let (_, resp) = outcome?;
            Ok(resp)
        } else {
            // this stream has already ended
            Ok(None)
        }
    }

    ///// Get the next response to our query and cast it to a specific type
    //pub async fn next_typed<T: FromShoal<S>>(&mut self) -> Result<Option<Vec<T>>, Errors>
    //where
    //    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
    //        rkyv::bytecheck::CheckBytes<
    //            Strategy<
    //                rkyv::validation::Validator<
    //                    rkyv::validation::archive::ArchiveValidator<'a>,
    //                    rkyv::validation::shared::SharedValidator,
    //                >,
    //                rkyv::rancor::Error,
    //            >,
    //        >,
    //{
    //    // try to get our receive channels
    //    if self.response_rx.is_some() {
    //        // wait for the next response
    //        let (end, resp) = self.wait_for_next_response().await?;
    //        // if this is the final response then take return our channels
    //        if end {
    //            // remove this stream id from our channel map
    //            self.channel_map.pin().remove(&self.id);
    //            // take the ends of our channel
    //            if let (Some(tx), Some(rx)) = (self.response_tx.take(), self.response_rx.take()) {
    //                self.channel_queue_tx.send((tx, rx)).await?;
    //            }
    //        }
    //        // try to cast to the correct type
    //        Ok(T::retrieve(resp)?)
    //    } else {
    //        // this stream has already ended
    //        Ok(None)
    //    }
    //}

    ///// Get the next response to our query and get the first row returned and cast it to our specific type
    /////
    ///// This will ignore any remaining rows in the next response.
    //pub async fn next_typed_first<T: FromShoal<S>>(&mut self) -> Result<Option<Option<T>>, Errors>
    //where
    //    for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
    //        rkyv::bytecheck::CheckBytes<
    //            Strategy<
    //                rkyv::validation::Validator<
    //                    rkyv::validation::archive::ArchiveValidator<'a>,
    //                    rkyv::validation::shared::SharedValidator,
    //                >,
    //                rkyv::rancor::Error,
    //            >,
    //        >,
    //{
    //    // try to get the next response
    //    match self.next_typed().await? {
    //        Some(mut rows) => {
    //            // check how may rows we found
    //            if rows.len() == 1 {
    //                // if we only have a single row then just remove it
    //                Ok(Some(Some(rows.remove(0))))
    //            } else {
    //                // we have more then 1 row so do a swap remove to avoid moving the items in the vec forward
    //                Ok(Some(Some(rows.swap_remove(1))))
    //            }
    //        }
    //        //Some(None) => Ok(Some(None)),
    //        None => Ok(None),
    //    }
    //}
}

/// The reponses from our queries in a stream
pub struct ShoalUnorderedResultStream<S: QuerySupport> {
    /// Our query/response channel id
    pub id: Uuid,
    /// The transmission side of the response stream channel
    response_tx: Option<AsyncSender<ClientMsg>>,
    /// the receive side of the response stream channel
    ///
    /// Kept, so a caller that races `next` against a timer and drops it loses no answer: a bare
    /// kanal receive dropped after an answer was handed to it drops the answer
    /// ([Resolved #152](../../../docs/src/appendix/resolved/kanal-receive-races.md)).
    response_rx: Option<KeptReceiver<ClientMsg>>,
    /// A concurrent map of what channel to send streaming results too
    channel_map: Arc<HashMap<Uuid, Waiter>>,
    /// The channel to add unused response streams too
    channel_queue_tx: AsyncSender<(AsyncSender<ClientMsg>, AsyncReceiver<ClientMsg>)>,
    /// The next message to be returned
    next_index: usize,
    /// Whether this result stream is tied to an unbounded query stream
    pub unbounded_queries: bool,
    /// The response indexes that we have received but have not yet reached
    pending: BTreeSet<usize>,
    /// The final message if one was set
    end: Option<usize>,
    /// The database kind we are streaming response for
    phantom: PhantomData<S>,
    /// The span this stream's own work hangs off
    ///
    /// Taken where the stream is built rather than read from the ambient context in `next`,
    /// because a caller polls a stream from wherever it likes - often a `select!` in a task that
    /// never sent anything. This is the same span the query's `Waiter` parked, so a response and
    /// the delivery of it are siblings under the send that asked for them.
    span: Span,
    /// Whether this stream is still reading, which its bundles' slots check before delivering
    open: Arc<AtomicBool>,
    /// What cancels what this stream is still owed when it ends early, unless the client was
    /// built not to ([F75](../../../docs/src/features/client-cancel.md))
    canceller: Option<Canceller>,
}

/// A stream dropped before its end gives its slot in the channel map back
///
/// Without this a caller that stops reading early leaves the slot pointing at a channel with no
/// reader, and every frame the server still sends for it is routed there
/// ([Resolved #60, 130, 131](../../../docs/src/appendix/resolved/stream-connection-accounting.md)).
/// Only the slot is removed: returning the channel pair to the reuse queue is an async send,
/// which `drop` cannot await, and a lost pair is a missed reuse rather than a leak.
impl<S: QuerySupport> Drop for ShoalUnorderedResultStream<S> {
    fn drop(&mut self) {
        // a stream that reached its end or failed was released already and has nothing to give
        // no bundle slot delivers to a stream that is gone
        self.open.store(false, Ordering::Release);
        if self.response_rx.is_some() {
            // and what it is still owed is cancelled, so the server stops working on it (F75)
            let bundles = self.unbounded_queries.then_some(&self.open);
            cancel_owed(&self.channel_map, self.canceller.as_ref(), self.id, bundles);
        }
    }
}

impl<S: QuerySupport> ShoalUnorderedResultStream<S>
where
    <S::ResponseKinds as Archive>::Archived:
        rkyv::Deserialize<S::ResponseKinds, Strategy<Pool, rkyv::rancor::Error>>,
{
    async fn wait_for_next_response(&mut self) -> Result<(bool, Option<ShoalResponse<S>>), Errors>
    where
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // get our response channel if one exists or
        let response_rx = match self.response_rx.as_mut() {
            Some(response_rx) => response_rx,
            None => return Err(Errors::StreamAlreadyTerminated),
        };
        // keep looping until we have a message to return
        loop {
            // wait for the next message to return
            match response_rx.next().await.map_err(receive_failed)? {
                ClientMsg::Response(archived, stamps, token, framing) => {
                    // wrap our response so we don't have to keep repaying access costs
                    let response =
                        ShoalResponse::<S>::new(archived, stamps, token, self.id, framing)?;
                    // get the index for this message
                    let index = response.get_index();
                    // an index answered already is a duplicate: kept, it would sit ahead of every
                    // gap forever and the stream would never reach its end
                    // ([Resolved #141](../../../docs/src/appendix/resolved/recycled-stream-channels.md))
                    if index < self.next_index || self.pending.contains(&index) {
                        event!(Level::WARN, msg = "dropped a second answer for one index", stream = %self.id, index);
                        continue;
                    }
                    // if this is our next index then increment next as far as we can
                    if self.next_index == index {
                        // increment our next index since we are returning the next item
                        self.next_index += 1;
                        // this is our next index so increment our index as far as possible
                        while let Some(first_index) = self.pending.first() {
                            // if this is also our next index then pop pending
                            if self.next_index == *first_index {
                                // pop pending
                                self.pending.pop_first();
                                // increment our next index
                                self.next_index += 1;
                            } else {
                                // we are still waiting on our next index
                                break;
                            }
                        }
                    } else {
                        // add this index to our pending set
                        self.pending.insert(index);
                    }
                    // get if this is the last response
                    let is_end = Some(self.next_index) == self.end;
                    // return this response
                    return Ok((is_end, Some(response)));
                }
                // a failure ends this stream where it lands, since it names the bundle rather
                // than a position in it
                // an admin answer belongs to no query stream, so one here is a server out of step
                ClientMsg::Admin(_) | ClientMsg::Object(..) | ClientMsg::Scan(..) => {
                    return Err(Errors::Config(
                        "an admin or object answer arrived on a query stream".to_string(),
                    ));
                }
                ClientMsg::ServerError(code, msg, _) => {
                    return Err(Errors::Server {
                        query_id: Some(self.id),
                        index: None,
                        code,
                        msg,
                    })
                }
                ClientMsg::End(end_index) => {
                    // check if the last return message was the end
                    if self.next_index == end_index {
                        // the last returned message was the end
                        return Ok((true, None));
                    }
                    // update our end index
                    self.end = Some(end_index)
                }
            }
        }
    }

    /// Give this streams slot in the channel map and its channel pair back
    ///
    /// The entry in the channel map is what the proxy routes a response through, so a stream that
    /// ended without removing it leaves every later response for that id being delivered into a
    /// channel with no reader.
    ///
    /// # Arguments
    ///
    /// * `clean` - Whether the stream reached its end, rather than failing on the way
    async fn release(&mut self, clean: bool) -> Result<(), Errors> {
        // no bundle slot delivers to this stream from here on
        self.open.store(false, Ordering::Release);
        // remove this stream id from our channel map; a stream that ends early on its deadline or
        // an error cancels what it is still owed, while one that reached its end is owed nothing
        // and keeps the cancel's bookkeeping off every ordinary query's path (F75)
        if clean {
            forget_slot(&self.channel_map, &self.id);
        } else {
            let bundles = self.unbounded_queries.then_some(&self.open);
            cancel_owed(&self.channel_map, self.canceller.as_ref(), self.id, bundles);
        }
        // take the ends of our channel, and hand them to the next stream only after a clean end:
        // a stream that failed may still have answers queued in it or on their way to it
        // ([Resolved #141](../../../docs/src/appendix/resolved/recycled-stream-channels.md))
        if let (Some(tx), Some(rx)) = (self.response_tx.take(), self.response_rx.take()) {
            if clean {
                self.channel_queue_tx
                    .send((tx, rx.into_receiver()))
                    .await
                    .map_err(send_failed)?;
            }
        }
        Ok(())
    }

    /// Where this stream stands: the next index it waits for, the end it was told of, and the
    /// indexes it has received past a gap
    ///
    /// For a caller that wants to say why a stream has not ended.
    #[must_use]
    pub fn progress(&self) -> (usize, Option<usize>, Vec<usize>) {
        (self.next_index, self.end, self.pending.iter().copied().take(8).collect())
    }

    /// Get the next available response to our query
    ///
    /// Parented off the span this stream was built in, the same way the ordered stream's is.
    #[instrument(name = "ShoalUnorderedResultStream::next", parent = &self.span, skip_all, err(Debug))]
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub async fn next(&mut self) -> Result<Option<ShoalResponse<S>>, Errors>
    where
        for<'a> <<S as QuerySupport>::ResponseKinds as Archive>::Archived:
            rkyv::bytecheck::CheckBytes<
                Strategy<
                    rkyv::validation::Validator<
                        rkyv::validation::archive::ArchiveValidator<'a>,
                        rkyv::validation::shared::SharedValidator,
                    >,
                    rkyv::rancor::Error,
                >,
            >,
    {
        // try to get our receive channels
        if self.response_rx.is_some() {
            // wait for the next response
            let outcome = self.wait_for_next_response().await;
            // release this stream whichever way that went, for the same reason the ordered
            // stream does - a stream that failed has ended and owes its slot back
            if matches!(outcome, Err(_) | Ok((true, _))) {
                self.release(outcome.is_ok()).await?;
            }
            // return our accessable response, or the failure that ended this stream
            let (_, resp) = outcome?;
            Ok(resp)
        } else {
            // this stream has already ended
            Ok(None)
        }
    }
}

/// A Stream in shoal where you can add queries and get back results in order
///
/// This is different then a `ShoalResultStream` as you can continue to add queries
/// to it.
pub struct ShoalQueryStream<Q: QuerySupport> {
    /// Our query/response channel id
    pub id: Uuid,
    /// The number of messages that have been sent
    pub queries_sent: usize,
    /// How many bytes every bundle sent on this stream took on the wire, frame header included
    ///
    /// What a driver counts as sent ([F69](../../../docs/src/features/driver-operation-kinds.md));
    /// a bundle whose write failed is not counted.
    pub bytes_sent: u64,
    // A pool of tcp connections to send messages over
    pool: bb8::Pool<ShoalConnectionManager>,
    /// The transmission side of the response stream channel
    response_tx: AsyncSender<ClientMsg>,
    /// A concurrent map of what channel to send streaming results too
    channel_map: Arc<HashMap<Uuid, Waiter>>,
    /// The data we are sending queries for
    data_kind: PhantomData<Q>,
    /// The base index to set in queries
    pub base_index: usize,
    /// The largest frame the server will accept, which it told us when a connection opened
    peer_max_frame_bytes: Arc<AtomicU32>,
    /// The longest bundle the server assembles from a stream, zero if it granted none
    peer_max_body: Arc<AtomicU64>,
    /// The payload bytes of each data frame of a bundle this stream streams
    request_frame_bytes: u32,
    /// The connections set apart for long streams, if any are
    bulk_pool: Option<bb8::Pool<ShoalConnectionManager>>,
    /// The connections set apart for Critical bundles, if any are (F174)
    critical_pool: Option<bb8::Pool<ShoalConnectionManager>>,
    /// How every bundle on this stream says its reads are served
    options: SendOptions,
    /// Where read loops record that their connection has stopped, checked after each write
    dead_conns: Arc<HashMap<u64, ()>>,
    /// Whether the result stream this sends for is still reading, shared with every bundle slot
    open: Arc<AtomicBool>,
    /// What picks the node each query goes to, unless the client sends through its endpoints
    /// ([F74](../../../docs/src/features/client-routing.md))
    router: Option<Arc<Router>>,
}

impl<Q: QuerySupport> ShoalQueryStream<Q> {
    /// Build a new query object
    #[allow(clippy::unused_self)]
    pub fn query(&self) -> Queries<Q> {
        Queries {
            id: self.id,
            queries: Vec::with_capacity(1),
            base_index: 0,
        }
    }

    /// Build a new query object
    #[allow(clippy::unused_self)]
    pub fn query_with_capacity(&self, capacity: usize) -> Queries<Q> {
        Queries {
            id: self.id,
            queries: Vec::with_capacity(capacity),
            base_index: 0,
        }
    }

    /// Some queries to this stream without ending it
    ///
    /// # Arguments
    ///
    /// * `queries` - The queries to send
    ///
    /// Returns what this send cost, broken into serialize, pool acquire, and socket write.
    /// Those are batch level costs shared by every query in the bundle, and are a zero sized
    /// type unless the `stage-profile` feature is on, so a caller that ignores them pays
    /// nothing for them.
    #[instrument(name = "ShoalQueryStream::send", skip_all, err(Debug))]
    #[cfg_attr(feature = "hotpath", hotpath::measure)]
    pub async fn send(&mut self, mut queries: Queries<Q>) -> Result<BatchStamps, Errors> {
        // start timing this bundle
        let mut stamps = BatchStamps::entered_now();
        // every bundle is its own identity, time-ordered at the moment it is sent: a stream
        // lives for minutes or hours, and a write under the stream's own id would be judged as
        // old as the stream by every group's retry window and forgotten-identity watermark
        // ([Resolved #138](../../../docs/src/appendix/resolved/stream-bundle-identity.md))
        let bundle = Uuid::now_v7();
        queries.id = bundle;
        // update the base index for this query bundle correctly
        queries.base_index = self.base_index;
        let count = queries.queries.len();
        // where each run of the bundle goes, and the runs' bytes (F74)
        let plan = match &self.router {
            Some(router) => router.plan::<Q>(&queries.queries, self.options.read).1,
            None => vec![(None, 0, count)],
        };
        let runs = serialize_runs(queries, &plan)?;
        // record what serializing this bundle cost
        stamps.mark_serialized();
        // decide how each run is framed: in one frame, or as a stream when the server granted
        // streams and the run is past its frame
        //
        // this is attributed to serialization rather than to the pool wait, since it is the last
        // thing done to the bytes before a connection is asked for
        let trace = current_trace_context();
        let peer_max_frame = self.peer_max_frame_bytes.load(Ordering::Relaxed);
        let framed = runs
            .iter()
            .map(|run| {
                plan_bundle(
                    trace.as_ref(),
                    run.bytes.len(),
                    peer_max_frame,
                    self.peer_max_body.load(Ordering::Relaxed),
                )
            })
            .collect::<Result<Vec<Framed>, Errors>>()?;
        // a connection for every target: one set apart when a run is a stream or the stream's
        // options mark it bulk
        let wanted: Vec<(Option<NodeId>, bool)> = runs
            .iter()
            .zip(&framed)
            .map(|(run, framed)| (run.target, *framed == Framed::Streamed))
            .collect();
        let (targets, mut conns) = checkout(
            &self.pool,
            self.bulk_pool.as_ref(),
            self.critical_pool.as_ref(),
            self.router.as_deref(),
            &wanted,
            self.options.bulk,
            // a Critical bundle on the connections set apart for Critical's (F174)
            self.options.latency == Some(LatencyLevel::Critical),
        )
        .await?;
        // record what waiting on the connection pool cost
        //
        // this is where client side backpressure shows up once enough queries are in flight
        stamps.mark_pooled();
        // the bundle's own slot, routed to this stream's channel, registered before the write
        // so an answer that arrives at once finds it, and owed by every run's connection before
        // any run is written, so neither the first run's answers settle a slot a later run is
        // still owed on nor a connection's death misses it
        // ([Resolved #131](../../../docs/src/appendix/resolved/stream-connection-accounting.md))
        let owed = Arc::new(Owed::default());
        for (at, run) in runs.iter().enumerate() {
            if let Some((_, conn)) = conns.iter().find(|(target, _)| *target == targets[at]) {
                owed.written(conn.id, run.len, Some(&conn.shared));
            }
        }
        self.channel_map.pin().insert(
            bundle,
            Waiter {
                owed,
                bundle: true,
                open: Some(self.open.clone()),
                tx: self.response_tx.clone(),
                span: Span::current(),
                // a bundle asks no scan page, so no body of a scan's is assembled for it
                page: None,
            },
        );
        // write each connection's runs in the bundle's order, counting what each took
        let mut sent = 0u64;
        let written = write_runs(
            &mut conns,
            &targets,
            &runs,
            &framed,
            trace.as_ref(),
            &self.options,
            &bundle,
            peer_max_frame,
            self.request_frame_bytes,
            |_, _, bytes| sent += bytes,
        )
        .await;
        // and what they took on the wire, every header and all
        self.bytes_sent += sent;
        if let Err((error, any, start)) = written {
            forget_slot(&self.channel_map, &bundle);
            // nothing written: the bundle never happened, and its indexes are the next one's
            if !any {
                return Err(error);
            }
            // part written: its indexes are spent, so the next bundle starts past them, and the
            // stream is told, since the answers it waits on in order will never all come
            self.queries_sent += 1;
            self.base_index += count;
            let failure = partly_written(bundle, start, &error);
            let _ = self
                .response_tx
                .send(ClientMsg::ServerError(
                    ErrorCode::ConnectionLost,
                    failure.to_string(),
                    ClientStamps::arrived_now(),
                ))
                .await;
            return Err(failure);
        }
        // record that this bundle is now the sockets problem
        stamps.mark_written();
        // a connection that died between being handed out and being written to swept its
        // waiters before this bundle's was there to be failed; the read loop marks itself dead
        // before it sweeps, so checking after the write is what closes that window
        if conns
            .iter()
            .any(|(_, conn)| self.dead_conns.pin().contains_key(&conn.id))
        {
            forget_slot(&self.channel_map, &bundle);
            return Err(Errors::Server {
                query_id: Some(bundle),
                index: None,
                code: ErrorCode::ConnectionLost,
                msg: "a connection this bundle was written to had already stopped".to_owned(),
            });
        }
        // increment the number of queries sent and our base index
        self.queries_sent += 1;
        self.base_index += count;
        Ok(stamps)
    }

    /// Close this query stream
    pub async fn close(self) -> Result<(), Errors> {
        self.response_tx
            .send(ClientMsg::End(self.base_index))
            .await
            .map_err(send_failed)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{sent_again_as_new, SendOptions};
    use shoal_channel::KeptReceiver;
    use super::{
        endpoint_order, error, outcome_unknown, protocol, retriable, settle, ClientMsg, ErrorCode,
        Errors, Frame, Span, TcpProxy, TopologyState, Waiter,
    };
    use papaya::HashMap;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::AsyncWriteExt;
    use tokio::net::{TcpListener, TcpStream};
    use uuid::Uuid;

    /// A retry repeats only what says to try again, and the options carry the identity and the budget (F42)
    ///
    /// The codes a retried bundle is sent again on are the definite refusals and the unknown
    /// outcomes a repeat under one identity is safe against; a query that worked and found
    /// nothing, a caller's mistake and a payload that does not serialize are not tried again.
    /// Only a lone write no try can have applied, under an identity nobody pinned, is minted again
    #[test]
    fn only_a_lone_unapplied_write_is_sent_under_a_new_identity() {
        assert!(sent_again_as_new(false, false, 1));
        // a try that may have applied keeps its identity, so a retry is answered as it was
        assert!(!sent_again_as_new(true, false, 1));
        // an identity the caller chose is the caller's
        assert!(!sent_again_as_new(false, true, 1));
        // a bundle of several may have applied some of its queries under the old identity
        assert!(!sent_again_as_new(false, false, 2));
    }

    #[test]
    fn a_retry_repeats_only_what_says_to_try_again() {
        let server = |code: ErrorCode| Errors::Server {
            query_id: None,
            index: None,
            code,
            msg: String::new(),
        };
        for code in [
            ErrorCode::NotLeader,
            ErrorCode::Unavailable,
            ErrorCode::QuorumUnavailable,
            ErrorCode::ConnectionLost,
            ErrorCode::OutcomeUnknown,
            ErrorCode::Timeout,
            // shed before anything ran, so a repeat is a first try
            // ([Resolved #15](../../../docs/src/appendix/resolved/shard-mesh-admission.md))
            ErrorCode::Shedding,
        ] {
            assert!(retriable(&server(code)), "{code:?} is not tried again");
        }
        for code in [
            ErrorCode::Internal,
            ErrorCode::WrongCluster,
            ErrorCode::UnknownLineage,
            ErrorCode::Unauthorized,
            ErrorCode::NotInitialized,
            ErrorCode::StorageRead,
            // a bucket's table is refused whoever asks, so a retry is refused the same way (F79)
            ErrorCode::GeneratedTable,
            // a table the cluster has not committed is refused until it does (F93)
            ErrorCode::UncommittedTable,
        ] {
            assert!(!retriable(&server(code)), "{code:?} is tried again");
        }
        assert!(retriable(&Errors::IO(std::io::Error::other(
            "the socket went"
        ))));
        assert!(retriable(&Errors::ConnectionPool("empty".to_string())));
        assert!(!retriable(&Errors::Config(
            "a caller's mistake".to_string()
        )));
        assert!(!retriable(&Errors::StreamAlreadyTerminated));
        // the options carry the identity and the budget, and neither is a wire section
        let id = uuid::Uuid::new_v4();
        let options = SendOptions::new()
            .identity(id)
            .retry(Duration::from_secs(3));
        assert_eq!(options.identity, Some(id));
        assert_eq!(options.retry, Some(Duration::from_secs(3)));
        assert!(
            options.is_empty(),
            "an identity or a budget is not a read options section"
        );
        assert_eq!(options.to_wire(), SendOptions::new().to_wire());
    }

    /// A query refused as routed by an old map is tried again under its identity (item 220)
    ///
    /// `StaleTopology` is a definite refusal: the node asked no longer serves the tablet and
    /// nothing accepted the query, so a repeat is a first try wherever it lands. The code's own
    /// documentation says a client retries it, and a client that routes by topology meets it
    /// whenever its map is older than a move ([F74](../../../docs/src/features/client-routing.md))
    #[test]
    fn a_stale_topology_refusal_is_tried_again() {
        let stale = Errors::Server {
            query_id: None,
            index: None,
            code: ErrorCode::StaleTopology,
            msg: "tablet 7 of notes is not served on this node at map version 12".to_string(),
        };
        assert!(retriable(&stale), "a stale route is not tried again");
        // and nothing about it says the bundle may have applied
        assert!(!outcome_unknown(&stale));
    }

    /// A refusal after a try that may have applied is reported as an unknown outcome (item 125)
    ///
    /// Only the two codes that say a try may have applied are remembered, and only a failure
    /// that does not say so itself is relabelled; the last failure's bundle, query and words are
    /// kept.
    #[test]
    fn a_refusal_after_an_unknown_outcome_stays_unknown() {
        let query_id = uuid::Uuid::new_v4();
        let server = |code: ErrorCode| Errors::Server {
            query_id: Some(query_id),
            index: Some(2),
            code,
            msg: "said the server".to_owned(),
        };
        // the codes that may have applied are exactly these two
        assert!(outcome_unknown(&server(ErrorCode::OutcomeUnknown)));
        assert!(outcome_unknown(&server(ErrorCode::ConnectionLost)));
        for code in [
            ErrorCode::Timeout,
            ErrorCode::Shedding,
            ErrorCode::StorageWrite,
            ErrorCode::NotLeader,
            ErrorCode::Unavailable,
        ] {
            assert!(!outcome_unknown(&server(code)), "{code:?} may have applied");
        }
        // with nothing unknown before it, a refusal is returned as itself
        let alone = settle(server(ErrorCode::StorageWrite), false);
        assert!(matches!(
            alone,
            Errors::Server {
                code: ErrorCode::StorageWrite,
                ..
            }
        ));
        // after an unknown outcome it is one, naming what the refusal named and quoting it
        let after = settle(server(ErrorCode::StorageWrite), true);
        match &after {
            Errors::Server {
                query_id: found,
                index,
                code,
                msg,
            } => {
                assert_eq!(code, &ErrorCode::OutcomeUnknown);
                assert_eq!(found, &Some(query_id));
                assert_eq!(index, &Some(2));
                assert!(msg.contains("StorageWrite"), "{msg}");
                assert!(msg.contains("said the server"), "{msg}");
            }
            other => panic!("a refusal after an unknown outcome came back as {other:?}"),
        }
        // a last failure that is itself unknown is left exactly as it was
        let unknown = settle(server(ErrorCode::ConnectionLost), true);
        assert!(matches!(
            unknown,
            Errors::Server {
                code: ErrorCode::ConnectionLost,
                ..
            }
        ));
        // and a failure that is not the server's is relabelled with no bundle or query to name
        let pooled = settle(
            Errors::ConnectionPool("no connection to be had".to_owned()),
            true,
        );
        assert!(matches!(
            pooled,
            Errors::Server {
                query_id: None,
                index: None,
                code: ErrorCode::OutcomeUnknown,
                ..
            }
        ));
    }

    /// Build the whole of an error frame, preamble and message together
    ///
    /// # Arguments
    ///
    /// * `query_id` - The query this failure belongs to, or nil for the connection itself
    /// * `code` - What class of failure this is
    /// * `msg` - What to say about it
    fn error_frame(query_id: &Uuid, code: ErrorCode, msg: &str) -> Vec<u8> {
        // build the preamble that goes ahead of the message
        let preamble =
            error::error_preamble(query_id, code, msg.len(), protocol::DEFAULT_MAX_FRAME_BYTES)
                .expect("failed to build an error preamble");
        // lay the message down behind it
        let mut frame = Vec::from(preamble);
        frame.extend_from_slice(msg.as_bytes());
        frame
    }

    /// The payload lengths a response frame is read at
    ///
    /// These are deliberately awkward. A single length that happened to be a multiple of sixteen
    /// would pass an alignment check by luck, so the list runs either side of the preamble length
    /// and either side of the alignment itself.
    const PAYLOAD_LENS: [usize; 7] = [0, 1, 17, 23, 25, 31, 4095];

    /// The response payload lands at the start of a sixteen byte aligned allocation
    ///
    /// This is the test that catches the two `read_exact` calls in `TcpProxy::read_frame` being
    /// merged into one. A single read of preamble plus payload puts the payload at offset 24 of
    /// the buffer, and offset 24 of a sixteen byte aligned allocation is never itself sixteen byte
    /// aligned — so the archive would stop being readable by a pointer cast and would either fail
    /// `bytecheck` or, worse, be read unaligned. Merging those reads looks like an obvious
    /// optimization, which is exactly why it needs a test standing in front of it.
    /// A streamed answer is assembled across its data frames, with whole frames of other queries
    /// read between them, and lands at the start of a sixteen byte aligned buffer as a whole one
    /// does ([F73](../../../docs/src/features/bodies-across-frames.md))
    #[tokio::test]
    async fn a_streamed_answer_is_assembled_between_other_frames() {
        use shoal_proto::shared::protocol::{stream, Flags, MessageType};
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind a listener");
        let addr = listener.local_addr().expect("listener had no address");
        let (streamed, whole) = (Uuid::new_v4(), Uuid::new_v4());
        let payload: Vec<u8> = (0..10_000u32).map(|i| (i % 251) as u8).collect();
        let max = protocol::DEFAULT_MAX_FRAME_BYTES;
        // an opener, a whole answer of another query, then the stream's three data frames
        let mut wire = Vec::new();
        let opener = protocol::server_preamble(
            MessageType::Response,
            Flags::STREAMED,
            &streamed,
            stream::DECLARED_LEN,
            max,
        )
        .expect("an opener frames");
        wire.extend_from_slice(&opener);
        wire.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        wire.extend_from_slice(
            &protocol::response_preamble(&whole, 3, max).expect("a response frames"),
        );
        wire.extend_from_slice(&[1, 2, 3]);
        let mut splitter = stream::Splitter::new(payload.len() as u64, 4096);
        while let Some(piece) = splitter.next_piece() {
            let start = piece.offset as usize;
            wire.extend_from_slice(
                &stream::data_preamble(&streamed, piece.offset, piece.len, piece.last, max)
                    .expect("a data frame frames"),
            );
            wire.extend_from_slice(&payload[start..start + piece.len]);
        }
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("failed to accept");
            sock.write_all(&wire).await.expect("failed to write");
        });
        let stream = TcpStream::connect(addr).await.expect("failed to connect");
        let (reader, _writer) = stream.into_split();
        // the streamed query has a waiter, as one a client sent always does
        let channel_map = Arc::new(HashMap::with_capacity(1));
        let (tx, _rx) = kanal::unbounded_async();
        channel_map.pin().insert(streamed, Waiter::unwritten(tx));
        let mut proxy = TcpProxy::new(
            reader,
            1,
            &channel_map,
            &Arc::new(HashMap::with_capacity(1)),
            &Arc::new(AtomicBool::new(false)),
            &Arc::new(TopologyState::new()),
        )
        .with_streams(super::StreamConfig::default());
        // the opener hands nobody anything, the whole answer comes out whole
        assert!(matches!(
            proxy.read_frame().await.expect("a frame reads"),
            Some(Frame::Progress)
        ));
        let Some(Frame::Response(id, buff, _, framing)) =
            proxy.read_frame().await.expect("a frame reads")
        else {
            panic!("the whole answer between the stream's frames did not read as one");
        };
        assert_eq!(
            (id, &buff[..], framing.data_frames),
            (whole, &[1u8, 2, 3][..], 0)
        );
        // and the stream's data frames read as progress until the last hands its answer over
        let mut frames = 0;
        let assembled = loop {
            match proxy.read_frame().await.expect("a frame reads") {
                Some(Frame::Progress) => frames += 1,
                Some(Frame::Response(id, buff, _, framing)) => {
                    assert_eq!(id, streamed);
                    assert_eq!(framing.data_frames, frames + 1);
                    break buff;
                }
                other => panic!("a data frame read as {:?}", other.map(|_| "something else")),
            }
        };
        server.await.expect("the writer task panicked");
        assert_eq!(&assembled[..], &payload[..]);
        assert_eq!(
            assembled.as_ptr() as usize % 16,
            0,
            "a streamed answer did not land on a sixteen byte boundary"
        );
    }

    #[tokio::test]
    async fn the_response_payload_lands_on_a_sixteen_byte_boundary() {
        // walk a set of payload lengths so that no single one can pass by luck
        for len in PAYLOAD_LENS {
            // stand up a socket pair, letting the kernel pick the port
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("failed to bind a listener");
            let addr = listener.local_addr().expect("listener had no address");
            // build the frame a server would write for a response of this size
            let query_id = Uuid::new_v4();
            let payload: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            let preamble =
                protocol::response_preamble(&query_id, len, protocol::DEFAULT_MAX_FRAME_BYTES)
                    .expect("failed to build a response preamble");
            // write that frame from the server side of the pair
            let written = payload.clone();
            let server = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.expect("failed to accept");
                sock.write_all(&preamble).await.expect("failed to write");
                sock.write_all(&written).await.expect("failed to write");
                sock.flush().await.expect("failed to flush");
            });
            // read it back through the same path a real response takes
            let stream = TcpStream::connect(addr).await.expect("failed to connect");
            let (reader, _writer) = stream.into_split();
            let channel_map = Arc::new(HashMap::with_capacity(1));
            let dead_conns = Arc::new(HashMap::with_capacity(1));
            let is_shutting_down = Arc::new(AtomicBool::new(false));
            let mut proxy = TcpProxy::new(
                reader,
                1,
                &channel_map,
                &dead_conns,
                &is_shutting_down,
                &Arc::new(TopologyState::new()),
            );
            let frame = proxy
                .read_frame()
                .await
                .expect("failed to read a frame")
                .expect("the connection closed instead of yielding a frame");
            server.await.expect("the writer task panicked");
            // a response frame has to read back as one and not as anything else
            let super::Frame::Response(read_id, buff, _, _) = frame else {
                panic!("a response frame read back as something else for len {len}");
            };
            // the routing field and the payload both survived
            assert_eq!(read_id, query_id);
            assert_eq!(buff.len(), len, "payload length changed for len {len}");
            assert_eq!(&buff[..], &payload[..], "payload changed for len {len}");
            // and the payload starts on a sixteen byte boundary, which is the point
            //
            // an empty payload is skipped because there is no allocation to align: an
            // `AlignedVec` that never allocated hands back a dangling pointer, and asserting
            // anything about it would be asserting something about `AlignedVec` rather than
            // about this read path
            if len > 0 {
                assert_eq!(
                    buff.as_ptr() as usize % 16,
                    0,
                    "a payload of {len} bytes did not land on a sixteen byte boundary"
                );
            }
        }
    }

    /// A payload that arrives in pieces is still read whole
    ///
    /// The read that fills the payload buffer no longer zeroes it first, so every byte of it has
    /// to come from the socket. A socket hands over whatever it has rather than whatever was
    /// asked for, and a fill loop that took the first read for the whole payload would leave a
    /// tail nobody wrote - which is uninitialized memory reaching `rkyv::access`, not a short
    /// buffer. This writes the payload in pieces with a flush between them so the loop really
    /// loops.
    #[tokio::test]
    async fn a_payload_that_arrives_in_pieces_is_read_whole() {
        // stand up a socket pair, letting the kernel pick the port
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind a listener");
        let addr = listener.local_addr().expect("listener had no address");
        // build a payload with no zero byte in it, so an unwritten tail is visible rather than
        // plausible - a byte the read never wrote reads back as a zero far more often than not
        let len = 64 * 1024;
        let query_id = Uuid::new_v4();
        let payload: Vec<u8> = (0..len).map(|index| ((index % 255) + 1) as u8).collect();
        let preamble =
            protocol::response_preamble(&query_id, len, protocol::DEFAULT_MAX_FRAME_BYTES)
                .expect("failed to build a response preamble");
        // write it a few kibibytes at a time, flushing between the pieces
        let written = payload.clone();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("failed to accept");
            sock.write_all(&preamble).await.expect("failed to write");
            for piece in written.chunks(4096) {
                sock.write_all(piece).await.expect("failed to write");
                sock.flush().await.expect("failed to flush");
                tokio::task::yield_now().await;
            }
        });
        // read it back through the same path a real response takes
        let stream = TcpStream::connect(addr).await.expect("failed to connect");
        let (reader, _writer) = stream.into_split();
        let channel_map = Arc::new(HashMap::with_capacity(1));
        let dead_conns = Arc::new(HashMap::with_capacity(1));
        let is_shutting_down = Arc::new(AtomicBool::new(false));
        let mut proxy = TcpProxy::new(
            reader,
            1,
            &channel_map,
            &dead_conns,
            &is_shutting_down,
            &Arc::new(TopologyState::new()),
        );
        let frame = proxy
            .read_frame()
            .await
            .expect("failed to read a frame")
            .expect("the connection closed instead of yielding a frame");
        server.await.expect("the writer task panicked");
        // every byte of it is the byte that was sent, in the order it was sent
        let super::Frame::Response(read_id, buff, _, _) = frame else {
            panic!("a response frame read back as something else");
        };
        assert_eq!(read_id, query_id);
        assert_eq!(
            buff.len(),
            len,
            "a payload delivered in pieces changed length"
        );
        assert_eq!(
            &buff[..],
            &payload[..],
            "a payload delivered in pieces changed content"
        );
    }

    /// A connection that closes mid payload fails rather than handing back what arrived
    ///
    /// The buffer the payload is read into is uninitialized until the reader fills it, so a
    /// partly filled one must never leave the read. This is the case that would hand a caller
    /// bytes the allocator left behind if the fill loop treated a closed socket as the end of a
    /// shorter payload.
    #[tokio::test]
    async fn a_connection_that_closes_mid_payload_is_an_error() {
        // stand up a socket pair, letting the kernel pick the port
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind a listener");
        let addr = listener.local_addr().expect("listener had no address");
        // promise a payload and then send half of it before hanging up
        let len = 8192;
        let preamble =
            protocol::response_preamble(&Uuid::new_v4(), len, protocol::DEFAULT_MAX_FRAME_BYTES)
                .expect("failed to build a response preamble");
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("failed to accept");
            sock.write_all(&preamble).await.expect("failed to write");
            sock.write_all(&vec![7u8; len / 2])
                .await
                .expect("failed to write");
            sock.flush().await.expect("failed to flush");
        });
        // the read has to fail rather than yield a frame carrying half a payload
        let stream = TcpStream::connect(addr).await.expect("failed to connect");
        let (reader, _writer) = stream.into_split();
        let channel_map = Arc::new(HashMap::with_capacity(1));
        let dead_conns = Arc::new(HashMap::with_capacity(1));
        let is_shutting_down = Arc::new(AtomicBool::new(false));
        let mut proxy = TcpProxy::new(
            reader,
            1,
            &channel_map,
            &dead_conns,
            &is_shutting_down,
            &Arc::new(TopologyState::new()),
        );
        let error = proxy
            .read_frame()
            .await
            .expect_err("a truncated payload read back as a whole frame");
        server.await.expect("the writer task panicked");
        // and it says the stream ended, which is what a half written payload is
        let super::Errors::IO(io) = error else {
            panic!("a truncated payload failed with the wrong error");
        };
        assert_eq!(io.kind(), std::io::ErrorKind::UnexpectedEof);
    }

    /// A frame larger than this client will accept is refused instead of allocated for
    #[tokio::test]
    async fn a_frame_over_our_bound_is_refused_before_it_is_allocated_for() {
        // stand up a socket pair
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind a listener");
        let addr = listener.local_addr().expect("listener had no address");
        // build a preamble claiming far more than the client will accept, and send nothing else
        let mut preamble =
            protocol::response_preamble(&Uuid::new_v4(), 0, protocol::DEFAULT_MAX_FRAME_BYTES)
                .expect("failed to build a response preamble");
        preamble[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("failed to accept");
            sock.write_all(&preamble).await.expect("failed to write");
            sock.flush().await.expect("failed to flush");
        });
        // the read has to fail on the header rather than block waiting for bytes that never come
        let stream = TcpStream::connect(addr).await.expect("failed to connect");
        let (reader, _writer) = stream.into_split();
        let channel_map = Arc::new(HashMap::with_capacity(1));
        let dead_conns = Arc::new(HashMap::with_capacity(1));
        let is_shutting_down = Arc::new(AtomicBool::new(false));
        let mut proxy = TcpProxy::new(
            reader,
            1,
            &channel_map,
            &dead_conns,
            &is_shutting_down,
            &Arc::new(TopologyState::new()),
        );
        let error = proxy
            .read_frame()
            .await
            .expect_err("an oversize frame was accepted");
        server.await.expect("the writer task panicked");
        // and the error names the bound rather than being an out of memory abort
        assert!(
            matches!(
                error,
                super::Errors::Protocol(protocol::ProtocolError::FrameTooLarge { .. })
            ),
            "an oversize frame failed with the wrong error: {error:?}"
        );
    }

    /// An error frame ahead of a response leaves the response's payload aligned
    ///
    /// The dispatch between the two frame kinds sits between the preamble read and the body read,
    /// which is exactly where a change could collapse them into one. This walks an error frame
    /// through first so that the response behind it is read at a socket offset the response path
    /// never sees on its own, and then asserts the alignment invariant still holds.
    #[tokio::test]
    async fn an_error_frame_does_not_disturb_the_response_read() {
        // walk the same awkward payload lengths, since the offset the error frame leaves behind
        // interacts with each of them differently
        for len in PAYLOAD_LENS {
            // stand up a socket pair, letting the kernel pick the port
            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .expect("failed to bind a listener");
            let addr = listener.local_addr().expect("listener had no address");
            // build an error frame and a response frame for two different queries
            let failed_id = Uuid::new_v4();
            let ok_id = Uuid::new_v4();
            let payload: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            let failure = error_frame(&failed_id, ErrorCode::StorageRead, "partition 7 is gone");
            let preamble =
                protocol::response_preamble(&ok_id, len, protocol::DEFAULT_MAX_FRAME_BYTES)
                    .expect("failed to build a response preamble");
            // write the error frame first and the response behind it
            let written = payload.clone();
            let server = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.expect("failed to accept");
                sock.write_all(&failure).await.expect("failed to write");
                sock.write_all(&preamble).await.expect("failed to write");
                sock.write_all(&written).await.expect("failed to write");
                sock.flush().await.expect("failed to flush");
            });
            // read both back through the same path a real connection takes
            let stream = TcpStream::connect(addr).await.expect("failed to connect");
            let (reader, _writer) = stream.into_split();
            let channel_map = Arc::new(HashMap::with_capacity(1));
            let dead_conns = Arc::new(HashMap::with_capacity(1));
            let is_shutting_down = Arc::new(AtomicBool::new(false));
            let mut proxy = TcpProxy::new(
                reader,
                1,
                &channel_map,
                &dead_conns,
                &is_shutting_down,
                &Arc::new(TopologyState::new()),
            );
            // the error frame reads back whole, naming its query and its code
            let first = proxy
                .read_frame()
                .await
                .expect("failed to read the error frame")
                .expect("the connection closed instead of yielding the error frame");
            let Frame::Error(read_id, code, msg) = first else {
                panic!("an error frame read back as a response for len {len}");
            };
            assert_eq!(read_id, failed_id);
            assert_eq!(code, ErrorCode::StorageRead);
            assert_eq!(msg, "partition 7 is gone");
            // and the response behind it is still exactly what was written
            let second = proxy
                .read_frame()
                .await
                .expect("failed to read the response frame")
                .expect("the connection closed instead of yielding the response frame");
            let Frame::Response(read_id, buff, _, _) = second else {
                panic!("a response frame read back as an error for len {len}");
            };
            server.await.expect("the writer task panicked");
            assert_eq!(read_id, ok_id);
            assert_eq!(&buff[..], &payload[..], "payload changed for len {len}");
            // and it still lands on a sixteen byte boundary, which is what the dispatch had to
            // not break - an empty payload never allocated, so there is nothing to align
            if len > 0 {
                assert_eq!(
                    buff.as_ptr() as usize % 16,
                    0,
                    "a payload of {len} bytes behind an error frame lost its alignment"
                );
            }
        }
    }

    /// An error frame is delivered to the query it names
    #[tokio::test]
    async fn an_error_frame_is_delivered_to_the_query_it_names() {
        // stand up a socket pair
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind a listener");
        let addr = listener.local_addr().expect("listener had no address");
        // write one error frame for a query we are about to register
        let query_id = Uuid::new_v4();
        let frame = error_frame(&query_id, ErrorCode::ArchiveMissing, "archive is gone");
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("failed to accept");
            sock.write_all(&frame).await.expect("failed to write");
            sock.flush().await.expect("failed to flush");
            // hold the socket open so the read loop ends on our frame rather than on EOF
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        });
        // register a channel for that query, the way sending a bundle would
        let stream = TcpStream::connect(addr).await.expect("failed to connect");
        let (reader, _writer) = stream.into_split();
        let channel_map = Arc::new(HashMap::with_capacity(1));
        let (tx, rx) = kanal::unbounded_async();
        channel_map.pin().insert(
            query_id,
            Waiter::written(1, 1, tx),
        );
        let dead_conns = Arc::new(HashMap::with_capacity(1));
        let is_shutting_down = Arc::new(AtomicBool::new(false));
        let proxy = TcpProxy::new(
            reader,
            1,
            &channel_map,
            &dead_conns,
            &is_shutting_down,
            &Arc::new(TopologyState::new()),
        );
        tokio::spawn(proxy.start());
        // the failure arrives on that query's channel, with the code and message it was sent with
        let msg = tokio::time::timeout(std::time::Duration::from_secs(5), KeptReceiver::new(rx.clone()).next())
            .await
            .expect("the failure never arrived")
            .expect("the channel closed instead of delivering the failure");
        server.await.expect("the writer task panicked");
        match msg {
            ClientMsg::ServerError(code, msg, _) => {
                assert_eq!(code, ErrorCode::ArchiveMissing);
                assert_eq!(msg, "archive is gone");
            }
            other => panic!("an error frame was delivered as something else: {other:?}"),
        }
    }

    /// A frame for a query nobody is waiting on does not end the read loop
    ///
    /// A result stream dropped before it was drained leaves its id in the channel map, and every
    /// response the server still sends for it arrives here with nowhere to go. Ending the loop
    /// over that would take every other query multiplexed on the same connection down with it.
    #[tokio::test]
    async fn an_error_frame_for_an_unknown_query_does_not_end_the_read_loop() {
        // stand up a socket pair
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind a listener");
        let addr = listener.local_addr().expect("listener had no address");
        // write a frame for a query nobody knows about, then one for a query somebody does
        let unknown_id = Uuid::new_v4();
        let known_id = Uuid::new_v4();
        let orphan = error_frame(&unknown_id, ErrorCode::StorageRead, "nobody is listening");
        let wanted = error_frame(&known_id, ErrorCode::Internal, "somebody is");
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("failed to accept");
            sock.write_all(&orphan).await.expect("failed to write");
            sock.write_all(&wanted).await.expect("failed to write");
            sock.flush().await.expect("failed to flush");
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        });
        // only register the second query
        let stream = TcpStream::connect(addr).await.expect("failed to connect");
        let (reader, _writer) = stream.into_split();
        let channel_map = Arc::new(HashMap::with_capacity(1));
        let (tx, rx) = kanal::unbounded_async();
        channel_map.pin().insert(
            known_id,
            Waiter::written(1, 1, tx),
        );
        let dead_conns = Arc::new(HashMap::with_capacity(1));
        let is_shutting_down = Arc::new(AtomicBool::new(false));
        let proxy = TcpProxy::new(
            reader,
            1,
            &channel_map,
            &dead_conns,
            &is_shutting_down,
            &Arc::new(TopologyState::new()),
        );
        tokio::spawn(proxy.start());
        // the second frame still arrives, which it could not do if the first had ended the loop
        let msg = tokio::time::timeout(std::time::Duration::from_secs(5), KeptReceiver::new(rx.clone()).next())
            .await
            .expect("the read loop died on a frame nobody was waiting on")
            .expect("the channel closed instead of delivering the failure");
        server.await.expect("the writer task panicked");
        match msg {
            ClientMsg::ServerError(code, msg, _) => {
                assert_eq!(code, ErrorCode::Internal);
                assert_eq!(msg, "somebody is");
            }
            other => panic!("an error frame was delivered as something else: {other:?}"),
        }
    }

    /// A connection that dies fails the queries written to it, and only those
    ///
    /// A result stream holds a clone of its own sender, so a dropped connection never closes the
    /// channel a caller is parked on — before the sweep, a query whose connection died waited
    /// forever with the failure discarded along with the read task's join handle. The second
    /// query here is the other half of the test: the channel map is shared by the whole pool, so
    /// a sweep that failed everything would break every healthy connection alongside the dead one.
    #[tokio::test]
    async fn a_dead_connection_fails_the_queries_it_owed_and_no_others() {
        // stand up a socket pair whose server side hangs up without answering
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind a listener");
        let addr = listener.local_addr().expect("listener had no address");
        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.expect("failed to accept");
            drop(sock);
        });
        // register one query on the connection that is about to die, and one on another
        let stream = TcpStream::connect(addr).await.expect("failed to connect");
        let (reader, _writer) = stream.into_split();
        let channel_map = Arc::new(HashMap::with_capacity(2));
        let (doomed_tx, doomed_rx) = kanal::unbounded_async();
        let (other_tx, other_rx) = kanal::unbounded_async();
        channel_map.pin().insert(
            Uuid::new_v4(),
            Waiter::written(1, 1, doomed_tx),
        );
        channel_map.pin().insert(
            Uuid::new_v4(),
            Waiter::written(2, 1, other_tx),
        );
        // read that connection until it ends
        let dead_conns = Arc::new(HashMap::with_capacity(1));
        let is_shutting_down = Arc::new(AtomicBool::new(false));
        let proxy = TcpProxy::new(
            reader,
            1,
            &channel_map,
            &dead_conns,
            &is_shutting_down,
            &Arc::new(TopologyState::new()),
        );
        let _ = proxy.start().await;
        server.await.expect("the listener task panicked");
        // the query on the dead connection was told, rather than left waiting
        let msg = doomed_rx
            .try_recv()
            .expect("the channel closed")
            .expect("a query on a dead connection was not told about it");
        match msg {
            ClientMsg::ServerError(code, _, _) => assert_eq!(code, ErrorCode::ConnectionLost),
            other => panic!("a dead connection delivered something else: {other:?}"),
        }
        // and the query on the other connection was left entirely alone
        assert!(
            other_rx.try_recv().expect("the channel closed").is_none(),
            "one dead connection failed a query belonging to another"
        );
    }

    /// A frame for a stream whose reader was dropped does not end the read loop (item 130)
    ///
    /// A result stream dropped before its end leaves its slot in the channel map pointing at a
    /// channel whose receiver is gone. The next frame for it fails the send, and before the fix
    /// that failure ended the read loop, failing every other query on the connection with it.
    #[tokio::test]
    async fn a_frame_for_a_dropped_stream_does_not_end_the_read_loop() {
        // stand up a socket pair
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind a listener");
        let addr = listener.local_addr().expect("listener had no address");
        // a response frame for a dropped stream, then one for a live one
        let dropped_id = Uuid::new_v4();
        let live_id = Uuid::new_v4();
        let payload = vec![7u8; 32];
        let mut frames = Vec::new();
        for id in [&dropped_id, &live_id] {
            frames.extend_from_slice(
                &protocol::response_preamble(id, payload.len(), protocol::DEFAULT_MAX_FRAME_BYTES)
                    .expect("failed to build a response preamble"),
            );
            frames.extend_from_slice(&payload);
        }
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("failed to accept");
            sock.write_all(&frames).await.expect("failed to write");
            sock.flush().await.expect("failed to flush");
            // hold the socket open so the loop can only end on a frame, not on EOF
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        });
        let stream = TcpStream::connect(addr).await.expect("failed to connect");
        let (reader, _writer) = stream.into_split();
        let channel_map = Arc::new(HashMap::with_capacity(2));
        // the dropped stream: its slot is still in the map, its receiver is gone
        let (dropped_tx, dropped_rx) = kanal::unbounded_async();
        drop(dropped_rx);
        channel_map.pin().insert(dropped_id, Waiter::written(1, 1, dropped_tx));
        // the live stream on the same connection
        let (live_tx, live_rx) = kanal::unbounded_async();
        channel_map.pin().insert(live_id, Waiter::written(1, 1, live_tx));
        let dead_conns = Arc::new(HashMap::with_capacity(1));
        let is_shutting_down = Arc::new(AtomicBool::new(false));
        let proxy = TcpProxy::new(
            reader,
            1,
            &channel_map,
            &dead_conns,
            &is_shutting_down,
            &Arc::new(TopologyState::new()),
        );
        tokio::spawn(proxy.start());
        // the live stream gets its response rather than a failure
        let msg = tokio::time::timeout(std::time::Duration::from_secs(5), KeptReceiver::new(live_rx.clone()).next())
            .await
            .expect("the live stream was never answered")
            .expect("the live stream's channel closed");
        server.await.expect("the writer task panicked");
        match msg {
            ClientMsg::Response(buff, _, _, _) => assert_eq!(&buff[..], &payload[..]),
            other => panic!("the live stream was answered with {other:?}, not its response"),
        }
        // and the dropped stream's slot is gone, so no later frame is sent into it again
        assert!(
            channel_map.pin().get(&dropped_id).is_none(),
            "the dropped stream's slot was left in the channel map"
        );
    }

    /// A late answer for a stream that has ended never reaches the channel it used (item 141)
    ///
    /// A bundle's slot outlives its stream until the bundle's answers are in, and a stream that
    /// ended used to hand its channel pair to the next stream at once. A late answer for the
    /// old stream's bundle was then delivered into the new stream's channel, where its index
    /// collided with the new stream's own: on the lab, hundreds of answers a second arrived
    /// for indexes nobody had asked about, and some streams never reached their end.
    #[tokio::test]
    async fn a_late_answer_for_a_closed_stream_is_dropped() {
        // stand up a socket pair
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind a listener");
        let addr = listener.local_addr().expect("listener had no address");
        // a response frame for the closed stream's bundle
        let bundle = Uuid::new_v4();
        let payload = vec![9u8; 16];
        let mut frame = protocol::response_preamble(&bundle, payload.len(), protocol::DEFAULT_MAX_FRAME_BYTES)
            .expect("failed to build a response preamble")
            .to_vec();
        frame.extend_from_slice(&payload);
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("failed to accept");
            sock.write_all(&frame).await.expect("failed to write");
            sock.flush().await.expect("failed to flush");
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        });
        let stream = TcpStream::connect(addr).await.expect("failed to connect");
        let (reader, _writer) = stream.into_split();
        let channel_map = Arc::new(HashMap::with_capacity(1));
        // the bundle's slot, owed one answer, for a stream that has since ended; its channel
        // is the one the next stream would be handed
        let (tx, rx) = kanal::unbounded_async();
        let mut waiter = Waiter::written(1, 1, tx);
        waiter.bundle = true;
        waiter.open = Some(Arc::new(AtomicBool::new(false)));
        channel_map.pin().insert(bundle, waiter);
        let dead_conns = Arc::new(HashMap::with_capacity(1));
        let is_shutting_down = Arc::new(AtomicBool::new(false));
        let proxy = TcpProxy::new(
            reader,
            1,
            &channel_map,
            &dead_conns,
            &is_shutting_down,
            &Arc::new(TopologyState::new()),
        );
        tokio::spawn(proxy.start());
        server.await.expect("the writer task panicked");
        // nothing reached the channel, and the slot is gone
        assert!(
            rx.try_recv().expect("the channel closed").is_none(),
            "a late answer for a closed stream was delivered into its channel"
        );
        assert!(
            channel_map.pin().get(&bundle).is_none(),
            "a closed stream's bundle kept its slot"
        );
    }

    /// A stream is failed by any connection that still owes it answers, not only its last (item 131)
    ///
    /// A query stream takes whatever connection the pool hands it per bundle. Before the fix its
    /// waiter named only the last one, so a stream whose first bundle went out on connection 1
    /// and whose second went out on connection 2 was never told when connection 1 died with the
    /// first bundle's answers still owed, and its `next()` waited forever.
    #[tokio::test]
    async fn a_stream_is_failed_by_every_connection_that_owes_it() {
        // stand up a socket pair whose server side hangs up without answering
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind a listener");
        let addr = listener.local_addr().expect("listener had no address");
        let server = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.expect("failed to accept");
            drop(sock);
        });
        let stream = TcpStream::connect(addr).await.expect("failed to connect");
        let (reader, _writer) = stream.into_split();
        let channel_map = Arc::new(HashMap::with_capacity(2));
        // a stream that wrote a bundle of three on connection 1 and then one of two on 2
        let (tx, rx) = kanal::unbounded_async();
        let waiter = Waiter::written(1, 3, tx);
        waiter.owed.written(2, 2, None);
        channel_map.pin().insert(Uuid::new_v4(), waiter);
        // and a stream whose one bundle on connection 1 was fully answered already
        let (done_tx, done_rx) = kanal::unbounded_async();
        let done = Waiter::written(1, 1, done_tx);
        done.owed.answered(1);
        done.owed.written(2, 1, None);
        channel_map.pin().insert(Uuid::new_v4(), done);
        let dead_conns = Arc::new(HashMap::with_capacity(1));
        let is_shutting_down = Arc::new(AtomicBool::new(false));
        let proxy = TcpProxy::new(
            reader,
            1,
            &channel_map,
            &dead_conns,
            &is_shutting_down,
            &Arc::new(TopologyState::new()),
        );
        let _ = proxy.start().await;
        server.await.expect("the listener task panicked");
        // connection 1 died owing the first stream three answers, so that stream is told
        let msg = rx
            .try_recv()
            .expect("the channel closed")
            .expect("a stream owed answers on a dead connection was not told");
        match msg {
            ClientMsg::ServerError(code, _, _) => assert_eq!(code, ErrorCode::ConnectionLost),
            other => panic!("a dead connection delivered something else: {other:?}"),
        }
        // the second stream was owed nothing on it, so it is left alone
        assert!(
            done_rx.try_recv().expect("the channel closed").is_none(),
            "a stream owed nothing on the dead connection was failed by it"
        );
    }

    /// A server side of a socket pair, and the client's shared write half on it
    ///
    /// # Arguments
    ///
    /// * `id` - The connection's id
    /// * `caps` - What its server granted
    /// * `writers` - Where the connection is entered
    async fn shared_pair(
        id: u64,
        caps: u8,
        writers: &super::Writers,
    ) -> (TcpStream, Arc<super::ConnShared>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind a listener");
        let addr = listener.local_addr().expect("listener had no address");
        let client = TcpStream::connect(addr).await.expect("failed to connect");
        let (server, _) = listener.accept().await.expect("failed to accept");
        let (_reader, writer) = client.into_split();
        (server, super::ConnShared::enter(id, caps, writer, writers))
    }

    /// Read the next cancel a server side was sent, if one comes within a moment
    ///
    /// # Arguments
    ///
    /// * `server` - The server side of the connection
    async fn next_cancel(server: &mut TcpStream) -> Option<Uuid> {
        use tokio::io::AsyncReadExt;
        let mut frame = [0u8; super::cancel_proto::CANCEL_FRAME_LEN];
        let read = tokio::time::timeout(Duration::from_millis(300), server.read_exact(&mut frame));
        match read.await {
            Ok(Ok(_)) => {
                let mut raw = [0u8; protocol::HEADER_LEN];
                raw.copy_from_slice(&frame[..protocol::HEADER_LEN]);
                let header = protocol::RawHeader::decode(&raw)
                    .validate(protocol::DEFAULT_MAX_FRAME_BYTES)
                    .expect("a valid header");
                assert_eq!(header.kind, protocol::MessageType::Cancel);
                let mut body = [0u8; super::cancel_proto::CANCEL_BODY_LEN];
                body.copy_from_slice(&frame[protocol::HEADER_LEN..]);
                Some(super::cancel_proto::decode_cancel(&body))
            }
            _ => None,
        }
    }

    /// A stream given back with answers owed cancels them on each connection that owes any, and
    /// on no other ([F75](../../../docs/src/features/client-cancel.md))
    #[tokio::test]
    async fn a_dropped_stream_cancels_on_every_connection_that_owes_it() {
        let writers: super::Writers = Arc::new(HashMap::new());
        let canceller = super::Canceller::new(&writers, &Arc::new(super::RecentCancels::default()));
        let granted = super::cancel_proto::CLIENT_CAP_CANCEL;
        let (mut first, _one) = shared_pair(1, granted, &writers).await;
        let (mut second, _two) = shared_pair(2, granted, &writers).await;
        let (mut third, _three) = shared_pair(3, granted, &writers).await;
        // a bundle owed two answers on the first connection and one on the third, the second
        // already having answered all it was sent
        let channel_map = Arc::new(HashMap::new());
        let (tx, _rx) = kanal::unbounded_async();
        let bundle = Uuid::now_v7();
        let waiter = Waiter::written(1, 2, tx);
        waiter.owed.written(2, 1, None);
        waiter.owed.answered(2);
        waiter.owed.written(3, 1, None);
        channel_map.pin().insert(bundle, waiter);
        super::cancel_owed(&channel_map, Some(&canceller), bundle, None);
        // the slot is gone, and the cancel went to the two connections that owe answers
        assert!(channel_map.pin().get(&bundle).is_none());
        assert_eq!(next_cancel(&mut first).await, Some(bundle));
        assert_eq!(next_cancel(&mut third).await, Some(bundle));
        assert_eq!(
            next_cancel(&mut second).await,
            None,
            "a settled connection was sent a cancel"
        );
        // a stream that was owed nothing sends nothing
        let (tx, _rx) = kanal::unbounded_async();
        let settled = Uuid::now_v7();
        let waiter = Waiter::written(1, 1, tx);
        waiter.owed.answered(1);
        channel_map.pin().insert(settled, waiter);
        super::cancel_owed(&channel_map, Some(&canceller), settled, None);
        assert_eq!(next_cancel(&mut first).await, None);
        // and a client built not to cancel only gives the slot back
        let (tx, _rx) = kanal::unbounded_async();
        let forgotten = Uuid::now_v7();
        channel_map
            .pin()
            .insert(forgotten, Waiter::written(1, 1, tx));
        super::cancel_owed(&channel_map, None, forgotten, None);
        assert!(channel_map.pin().get(&forgotten).is_none());
        assert_eq!(next_cancel(&mut first).await, None);
    }

    /// A connection whose server granted no cancels is sent none, since one would end it
    #[tokio::test]
    async fn a_connection_without_the_capability_is_sent_no_cancel() {
        let writers: super::Writers = Arc::new(HashMap::new());
        let canceller = super::Canceller::new(&writers, &Arc::new(super::RecentCancels::default()));
        let (mut server, _shared) = shared_pair(1, 0, &writers).await;
        canceller.cancel(Uuid::now_v7(), &[1]);
        assert_eq!(next_cancel(&mut server).await, None);
        // and a connection the pool let go is left out of the registry altogether
        drop(_shared);
        assert!(writers.pin().get(&1).is_none());
    }

    /// A cancel queued on a connection is written ahead of the next frame written on it
    ///
    /// What puts a retry under a cancelled id behind its cancel on every connection they share.
    #[tokio::test]
    async fn a_queued_cancel_goes_ahead_of_the_next_bundle() {
        use tokio::io::AsyncReadExt;
        let writers: super::Writers = Arc::new(HashMap::new());
        let granted = super::cancel_proto::CLIENT_CAP_CANCEL;
        let (mut server, shared) = shared_pair(1, granted, &writers).await;
        let bundle = Uuid::now_v7();
        shared.queue(bundle);
        // the next frame written on the connection, the retry
        let retry = b"retry";
        let mut bufs = [std::io::IoSlice::new(retry)];
        shared
            .write(&mut bufs[..])
            .await
            .expect("the write went out");
        // the cancel came first, then the retry
        assert_eq!(next_cancel(&mut server).await, Some(bundle));
        let mut after = [0u8; 5];
        server
            .read_exact(&mut after)
            .await
            .expect("the retry arrived");
        assert_eq!(&after, retry);
        // and nothing is left queued
        shared.flush().await.expect("a flush of nothing");
        assert_eq!(next_cancel(&mut server).await, None);
    }

    /// A cancel's acknowledgement is never handed to a waiter, which may be a retry of the bundle
    #[tokio::test]
    async fn a_cancelled_error_frame_is_never_delivered() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("failed to bind a listener");
        let addr = listener.local_addr().expect("listener had no address");
        // the acknowledgement of a cancel of a bundle a retry now waits on, then another answer
        let retried = Uuid::now_v7();
        let other = Uuid::now_v7();
        let ack = error_frame(&retried, ErrorCode::Cancelled, "the bundle was cancelled");
        let wanted = error_frame(&other, ErrorCode::Internal, "somebody is");
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("failed to accept");
            sock.write_all(&ack).await.expect("failed to write");
            sock.write_all(&wanted).await.expect("failed to write");
            sock.flush().await.expect("failed to flush");
            tokio::time::sleep(Duration::from_millis(200)).await;
        });
        let stream = TcpStream::connect(addr).await.expect("failed to connect");
        let (reader, _writer) = stream.into_split();
        let channel_map = Arc::new(HashMap::with_capacity(2));
        let (retry_tx, retry_rx) = kanal::unbounded_async();
        channel_map
            .pin()
            .insert(retried, Waiter::written(1, 1, retry_tx));
        let (tx, rx) = kanal::unbounded_async();
        channel_map.pin().insert(other, Waiter::written(1, 1, tx));
        let proxy = TcpProxy::new(
            reader,
            1,
            &channel_map,
            &Arc::new(HashMap::with_capacity(1)),
            &Arc::new(AtomicBool::new(false)),
            &Arc::new(TopologyState::new()),
        );
        tokio::spawn(proxy.start());
        // the other answer arrives, so the loop read past the acknowledgement
        let msg =
            tokio::time::timeout(Duration::from_secs(5), KeptReceiver::new(rx.clone()).next())
                .await
                .expect("the read loop stopped at the acknowledgement")
                .expect("the channel closed");
        assert!(matches!(
            msg,
            ClientMsg::ServerError(ErrorCode::Internal, _, _)
        ));
        // and the retry's waiter was handed nothing
        assert!(
            retry_rx.try_recv().expect("the channel closed").is_none(),
            "a cancel's acknowledgement was delivered as an answer"
        );
        assert!(channel_map.pin().get(&retried).is_some());
        server.await.expect("the writer task panicked");
    }

    /// A query stream given back cancels each of its bundles still owed answers, and no bundle of
    /// another stream
    #[tokio::test]
    async fn a_query_streams_unsettled_bundles_are_cancelled() {
        use std::sync::atomic::AtomicBool as Flag;
        let writers: super::Writers = Arc::new(HashMap::new());
        let canceller = super::Canceller::new(&writers, &Arc::new(super::RecentCancels::default()));
        let granted = super::cancel_proto::CLIENT_CAP_CANCEL;
        let (mut server, _shared) = shared_pair(1, granted, &writers).await;
        let channel_map = Arc::new(HashMap::new());
        let (tx, _rx) = kanal::unbounded_async();
        // the stream's own slot, owed nothing, and its flag
        let stream_id = Uuid::now_v7();
        let flag = Arc::new(Flag::new(false));
        channel_map
            .pin()
            .insert(stream_id, Waiter::unwritten(tx.clone()));
        // a bundle of it owed answers, and a bundle of another stream owed answers too
        let bundle = |open: &Arc<Flag>| {
            let mut waiter = Waiter::written(1, 2, tx.clone());
            waiter.bundle = true;
            waiter.open = Some(open.clone());
            waiter
        };
        let ours = Uuid::now_v7();
        channel_map.pin().insert(ours, bundle(&flag));
        let theirs = Uuid::now_v7();
        channel_map
            .pin()
            .insert(theirs, bundle(&Arc::new(Flag::new(true))));
        super::cancel_owed(&channel_map, Some(&canceller), stream_id, Some(&flag));
        // its bundle was cancelled and given back, the other stream's was left alone
        assert_eq!(next_cancel(&mut server).await, Some(ours));
        assert_eq!(next_cancel(&mut server).await, None);
        assert!(channel_map.pin().get(&ours).is_none());
        assert!(channel_map.pin().get(&theirs).is_some());
        assert!(channel_map.pin().get(&stream_id).is_none());
    }
}

#[cfg(test)]
mod endpoint_tests {
    use super::endpoint_order;

    /// One attempt to connect tries every endpoint, and tries none of them twice
    ///
    /// This is what the loop in `ManageConnection::connect` buys over the round robin counter on
    /// its own. The counter alone would find a live endpoint eventually, across enough of `bb8`'s
    /// retries — but those retries are bounded by the pool's connection timeout, so a client whose
    /// first endpoints are all down would spend that budget backing off rather than reaching the
    /// one address that would have answered it.
    #[test]
    fn one_attempt_tries_every_endpoint_exactly_once() {
        let visited: Vec<usize> = endpoint_order(0, 4).collect();
        assert_eq!(visited, vec![0, 1, 2, 3]);
    }

    /// Each connection starts at its own endpoint, so a pool spreads across them
    ///
    /// Without this every connection a pool opens would begin at the same server, and a pool of
    /// ten would be ten connections to one endpoint with the rest held in reserve for a failure.
    #[test]
    fn each_connection_starts_where_its_turn_says() {
        assert_eq!(endpoint_order(1, 4).collect::<Vec<_>>(), vec![1, 2, 3, 0]);
        assert_eq!(endpoint_order(3, 4).collect::<Vec<_>>(), vec![3, 0, 1, 2]);
    }

    /// The counter only ever increases, so the order has to keep working past the endpoint count
    ///
    /// `next_endpoint` is a `fetch_add` that is never reset. A client that has opened five
    /// connections to two endpoints asks for a turn of five, which is not an index.
    #[test]
    fn a_turn_past_the_endpoint_count_still_names_an_endpoint() {
        assert_eq!(endpoint_order(5, 2).collect::<Vec<_>>(), vec![1, 0]);
        assert_eq!(
            endpoint_order(usize::MAX, 2).collect::<Vec<_>>(),
            vec![1, 0]
        );
    }

    /// A client with one endpoint tries it once rather than looping on it
    #[test]
    fn a_single_endpoint_is_tried_once() {
        assert_eq!(endpoint_order(7, 1).collect::<Vec<_>>(), vec![0]);
    }

    /// A client with no endpoints has nothing to try, and does not divide by zero finding that out
    ///
    /// The builder refuses this before a manager is ever made, so this is about the arithmetic
    /// holding on its own rather than about a reachable state.
    #[test]
    fn no_endpoints_yields_nothing() {
        assert_eq!(endpoint_order(3, 0).count(), 0);
    }
}

/// Whether a failed try of a bundle may have applied it
///
/// An `OutcomeUnknown` says so by name, and a connection that ended before the answer came
/// back may have carried the bundle to a group that committed it. `Timeout` is not one: it is
/// only answered to reads, and a write past its deadline is answered `OutcomeUnknown`. A lost
/// connection the client saw for itself (`Errors::IO`) is not either, since it cannot tell a
/// bundle that was never written from one that was
/// ([Resolved #125](../../../docs/src/appendix/resolved/retry-unknown-outcome.md)).
///
/// # Arguments
///
/// * `error` - What the try came to
fn outcome_unknown(error: &Errors) -> bool {
    matches!(
        error,
        Errors::Server {
            code: ErrorCode::OutcomeUnknown | ErrorCode::ConnectionLost,
            ..
        }
    )
}

/// Decide what a retried bundle reports once its loop stops on a failure
///
/// The failure that stopped the loop is returned as it is, unless an earlier try may have
/// applied the bundle and this one does not say so itself; then it is `OutcomeUnknown`,
/// naming the bundle and the query the last failure did and quoting that failure
/// ([Resolved #125](../../../docs/src/appendix/resolved/retry-unknown-outcome.md)).
///
/// # Arguments
///
/// * `error` - The failure that stopped the loop
/// * `unknown` - Whether an earlier try's outcome was unknown
fn settle(error: Errors, unknown: bool) -> Errors {
    // nothing earlier may have applied, or this failure already says it may have
    if !unknown || outcome_unknown(&error) {
        return error;
    }
    // keep the bundle and the query the last failure named, if it named them
    let (query_id, index) = match &error {
        Errors::Server {
            query_id, index, ..
        } => (*query_id, *index),
        _ => (None, None),
    };
    Errors::Server {
        query_id,
        index,
        code: ErrorCode::OutcomeUnknown,
        msg: format!(
            "an earlier try's outcome is unknown and it may have applied; the last try failed with {error}"
        ),
    }
}

/// Whether a refused bundle is sent again under a new identity rather than its own
///
/// Only a bundle of one query, with no identity the caller pinned, that no try can have applied:
/// a group may refuse an identity it forgot while the write queued, and would refuse it again,
/// while a new identity is a new write
/// ([#180](../../../docs/src/appendix/resolved/first-write-past-identity-memory.md)). A bundle
/// of several may have applied some of its queries under the old identity, and sending those
/// again under a new one would apply them twice.
///
/// # Arguments
///
/// * `unknown` - Whether an earlier try may have applied
/// * `pinned` - Whether the caller chose the identity
/// * `queries` - How many queries the bundle holds
fn sent_again_as_new(unknown: bool, pinned: bool, queries: usize) -> bool {
    !unknown && !pinned && queries == 1
}

/// Whether a failed try of a bundle says to try again under the same identity
///
/// A refusal before admission, a leader that is not one, a quorum that is not there, a route
/// by a map older than the tablet's configuration, a lost connection, an unknown outcome and a
/// deadline are all answered again by the same request: nothing was applied, or whatever was
/// applied answers its first result to a repeat. A server's other failures, a bundle that does
/// not serialize, and a caller's mistake are not
/// ([F42](../../../docs/src/features/primary-failover.md),
/// [Resolved #220](../../../docs/src/appendix/resolved/stale-topology-retried.md)).
///
/// # Arguments
///
/// * `error` - What the try came to
fn retriable(error: &Errors) -> bool {
    match error {
        // a shed query was turned away before anything ran, so asking again is safe
        // ([Resolved #15](../../../docs/src/appendix/resolved/shard-mesh-admission.md))
        Errors::Server { code, .. } => matches!(
            code,
            ErrorCode::NotLeader
                | ErrorCode::Unavailable
                | ErrorCode::QuorumUnavailable
                | ErrorCode::ConnectionLost
                | ErrorCode::OutcomeUnknown
                | ErrorCode::Timeout
                | ErrorCode::Shedding
                // a stale route was refused before anything accepted it, and the next try is
                // routed by a newer map ([Resolved #220](../../../docs/src/appendix/resolved/stale-topology-retried.md))
                | ErrorCode::StaleTopology
        ),
        Errors::IO(_) | Errors::ConnectionPool(_) => true,
        _ => false,
    }
}

#[cfg(test)]
mod reused_pair_tests {
    use super::{reused_pair, ClientMsg, ClientStamps};
    use shoal_proto::shared::protocol::error::ErrorCode;

    /// A pair given back with a message its last query never read hands its next query none of it:
    /// a failure a dead connection sent after the last query's answer, before its slot went, is
    /// that query's and no later one's ([item 400](../../../docs/src/appendix/resolved/reused-channel-drained.md))
    #[tokio::test]
    async fn a_reused_pair_holds_nothing_of_its_last_query() {
        let (queue_tx, queue_rx) = kanal::unbounded_async();
        // a pair whose last query was answered, and then told its connection was lost
        let (tx, rx) = kanal::unbounded_async::<ClientMsg>();
        tx.send(ClientMsg::ServerError(ErrorCode::ConnectionLost, "the connection was lost".to_owned(), ClientStamps::arrived_now()))
            .await
            .expect("the pair is open");
        queue_tx.send((tx, rx)).await.expect("the queue is open");
        // the next query takes it, and finds nothing waiting in it
        let (_tx, rx) = reused_pair(&queue_rx).expect("a pair");
        assert!(
            rx.try_recv().expect("the pair is open").is_none(),
            "a reused pair handed its next query its last query's message"
        );
    }
}

#[cfg(test)]
mod page_reader_tests {
    use super::cancel::{ConnShared, Writers};
    use super::{Frame, PageSlot, TcpProxy, TopologyState, Waiter};
    use papaya::HashMap;
    use shoal_proto::shared::protocol::scan::{ScanAnswer, ScanBody, ScanEnded};
    use shoal_proto::shared::protocol::DEFAULT_MAX_FRAME_BYTES;
    use std::sync::atomic::AtomicBool;
    use std::sync::Arc;
    use tokio::io::AsyncWriteExt;
    use tokio::net::{TcpListener, TcpStream};
    use uuid::Uuid;

    /// A page's body of an odd length past its reservation, sent whole in data frames, holds no more
    /// room once read than its length, rounded to its alignment
    /// ([item 399](../../../docs/src/appendix/resolved/scan-body-grows-to-its-length.md))
    #[tokio::test]
    async fn a_pages_body_grows_no_further_than_its_length() {
        use shoal_proto::shared::protocol::stream::data_preamble;
        // a body of three mebibytes and a kibibyte, past its 128 KiB reservation, in data frames
        let declared: usize = (3 << 20) + 1024;
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("failed to bind a listener");
        let addr = listener.local_addr().expect("listener had no address");
        let page = Uuid::now_v7();
        let mut answer = ScanAnswer::empty(page, ScanBody::Rows, ScanEnded::AnswerBytes);
        answer.chunks = 1;
        answer.body_len = declared as u64;
        answer.reached = Some(7);
        answer.rows_out = 1;
        let opener = answer.encode(DEFAULT_MAX_FRAME_BYTES).expect("the answer encodes");
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("failed to accept");
            sock.write_all(&opener).await.expect("failed to write");
            let mut offset = 0usize;
            while offset < declared {
                let len = (256 << 10).min(declared - offset);
                let last = offset + len == declared;
                let head = data_preamble(&page, offset as u64, len, last, DEFAULT_MAX_FRAME_BYTES).expect("a data frame");
                sock.write_all(&head).await.expect("failed to write");
                sock.write_all(&vec![7u8; len]).await.expect("failed to write");
                offset += len;
            }
            sock.flush().await.expect("failed to flush");
            sock
        });
        let stream = TcpStream::connect(addr).await.expect("failed to connect");
        let (reader, writer) = stream.into_split();
        let writers: Writers = Arc::new(HashMap::new());
        let shared = ConnShared::enter(1, 0, writer, &writers);
        let place = shared
            .take_scan_place(&Arc::new(tokio::sync::Notify::new()))
            .expect("an empty connection has room");
        let (tx, _rx) = kanal::unbounded_async();
        let mut waiter = Waiter::unwritten(tx);
        waiter.page = Some(PageSlot {
            body: 66 << 20,
            reserve: 128 << 10,
            place,
        });
        let channel_map = Arc::new(HashMap::with_capacity(1));
        channel_map.pin().insert(page, waiter);
        let dead_conns = Arc::new(HashMap::with_capacity(1));
        let is_shutting_down = Arc::new(AtomicBool::new(false));
        let mut proxy = TcpProxy::new(
            reader,
            1,
            &channel_map,
            &dead_conns,
            &is_shutting_down,
            &Arc::new(TopologyState::new()),
        )
        .with_streams(super::StreamConfig::default());
        // the opener and every data frame read, the last handing the body on whole
        let body = loop {
            match proxy.read_frame().await.expect("a frame was read") {
                Some(Frame::Progress) => continue,
                Some(Frame::Scan(_, _, body, _)) => break body,
                _ => panic!("the page's body was not handed on"),
            }
        };
        assert_eq!(body.len(), declared);
        assert!(
            body.capacity() <= declared.next_multiple_of(16),
            "a body of {declared} bytes held {} bytes of room",
            body.capacity()
        );
        drop(server.await.expect("the node's task panicked"));
    }

    /// A page's body is reserved no further than its page is answered with before its bytes
    /// arrive, however long the body its node declares within the page's bound
    /// ([item 388](../../../docs/src/appendix/resolved/scan-body-held-to-its-page.md))
    #[tokio::test]
    async fn a_pages_body_is_reserved_no_further_than_it_is_answered_with() {
        // a node that opens a page's body of 60 MiB and sends none of it
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("failed to bind a listener");
        let addr = listener.local_addr().expect("listener had no address");
        let page = Uuid::now_v7();
        let mut answer = ScanAnswer::empty(page, ScanBody::Rows, ScanEnded::AnswerBytes);
        answer.chunks = 1;
        answer.body_len = 60 << 20;
        answer.reached = Some(7);
        answer.rows_out = 1;
        let frame = answer.encode(DEFAULT_MAX_FRAME_BYTES).expect("the answer encodes");
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("failed to accept");
            sock.write_all(&frame).await.expect("failed to write");
            sock.flush().await.expect("failed to flush");
            sock
        });
        let stream = TcpStream::connect(addr).await.expect("failed to connect");
        let (reader, writer) = stream.into_split();
        // the page's slot: a body of at most 66 MiB, 128 KiB of it reserved before its bytes
        let writers: Writers = Arc::new(HashMap::new());
        let shared = ConnShared::enter(1, 0, writer, &writers);
        let place = shared
            .take_scan_place(&Arc::new(tokio::sync::Notify::new()))
            .expect("an empty connection has room");
        let (tx, _rx) = kanal::unbounded_async();
        let mut waiter = Waiter::unwritten(tx);
        waiter.page = Some(PageSlot {
            body: 66 << 20,
            reserve: 128 << 10,
            place,
        });
        let channel_map = Arc::new(HashMap::with_capacity(1));
        channel_map.pin().insert(page, waiter);
        let dead_conns = Arc::new(HashMap::with_capacity(1));
        let is_shutting_down = Arc::new(AtomicBool::new(false));
        let mut proxy = TcpProxy::new(
            reader,
            1,
            &channel_map,
            &dead_conns,
            &is_shutting_down,
            &Arc::new(TopologyState::new()),
        )
        .with_streams(super::StreamConfig::default());
        // the opener is read and its body opened, reserved at what a page is answered with
        let read = proxy.read_frame().await.expect("the opener was read");
        assert!(matches!(read, Some(Frame::Progress)), "the opener was not taken as a body's");
        let assembling = proxy.inbound.abandon(&page).expect("the body was opened");
        assert!(
            assembling.buff.capacity() <= 256 << 10,
            "the reader reserved {} bytes for a body none of which had come",
            assembling.buff.capacity()
        );
        drop(server.await.expect("the node's task panicked"));
    }
}
