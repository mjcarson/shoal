//! Accepting data and bulk lanes from peers, on every shard
//!
//! Every shard binds the node's peer port beside its client port, with `SO_REUSEPORT` the way
//! the client listeners do, so the kernel spreads incoming lanes over the shards and no shard is
//! the node's one door. A lane that lands on a shard is served by that shard: it validates every
//! forwarded bundle - this is a process boundary, and nothing that arrived over a socket is ever
//! accessed unchecked - and hands each entry to the shard it names over the same mesh a client's
//! query takes.
//!
//! Answers go back the way a client's do. The connection is announced to every shard as a client
//! with a channel of its own, so the shard that executes a forwarded query replies into that
//! channel exactly as it would to a client, and the write relay here frames what it is handed as
//! a `Forwarded` instead of a `Response`. That is the whole reason a peer connection is a
//! "client" to the shards: one reply path, not two.
//!
//! **In-flight bytes are bounded.** A forwarded bundle counts against the connection until every
//! entry of it has been answered, and a connection at its bound stops reading. The peer's queue
//! then fills and sheds at its own bound, which is how one peer's appetite becomes that peer's
//! problem rather than this node's memory.
//!
//! **A replication lane is served by the executor hosting its slot.** Its hello names the one
//! slot every request on it is for, so a shard that accepts a lane for a slot another executor
//! hosts gives the connection to that executor whole, before it reads a request, rather than
//! reading every append and handing it across as a buffer
//! ([F84](../../../../docs/src/features/replication-lane-handoff.md), [`super::handoff`]). A lane
//! from a build that names no slot is served where it landed, and every request is still
//! dispatched by the slot its own head names, so nothing depends on where a lane is read.
//!
//! **An object lane is served by the object executor owning its slice**, never by a shard: its
//! hello names the slice, and the shard that accepted it gives the connection to that executor
//! before it reads a request ([F86](../../../../docs/src/features/replicated-pools.md)). One that
//! cannot be handed - no store yet, a slice this node does not serve, a peer that did not agree
//! the object lane's capability - is closed, and the peer dials again.

use futures::io::{ReadHalf, WriteHalf};
use futures::AsyncReadExt;
use glommio::net::{TcpListener, TcpStream};
use kanal::{AsyncReceiver, AsyncSender};
use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;
use tracing::{event, Level};
use uuid::Uuid;

use super::codec;
use super::handoff::{self, Destination, HandedLane, LaneCounters};
use super::handshake::{self, Local, Negotiated};
use super::Lane;
use crate::server::comms::Comms;
use crate::server::database::ShoalDatabase;
use crate::server::map::MapCell;
use crate::server::messages::{Reply, ReplyKind, ServerMsg};
use crate::server::request_body::RequestBody;
use crate::server::stage_profile::{self, Stamp};
use crate::server::ServerError;
use crate::shared::identity::NodeId;
use crate::shared::protocol::peer::{
    self, ForwardPreamble, ForwardedKind, ForwardedPreamble, PeerCancel, ReplicateRequestHead,
    ReplicateResponseHead, ReplicateStatus, SnapshotBegin, SnapshotChunk, SnapshotEnd,
    FORWARD_PREAMBLE_LEN, PEER_CANCEL_LEN, REPLICATE_HEAD_LEN, SNAPSHOT_BEGIN_LEN,
    SNAPSHOT_CHUNK_LEN, SNAPSHOT_END_LEN,
};
use crate::shared::protocol::{MessageType, ProtocolError};
use crate::shared::tls::{PeerIdentity, PeerTlsHolder};

/// What every accepted lane on a shard shares
pub struct ListenerContext<S: ShoalDatabase> {
    /// The channels to every shard on this node
    pub comms: Comms<S>,
    /// The channel to hand this shard's own work on
    pub node_local_tx: AsyncSender<ServerMsg<S>>,
    /// What this node says about itself
    pub local: Rc<std::cell::RefCell<Local>>,
    /// The map this shard holds, which is what a hello is judged against
    pub map: MapCell,
    /// What to take the wire with, if the lanes are encrypted
    pub tls: PeerTlsHolder,
    /// How long a peer has to finish its handshake
    pub handshake_timeout: Duration,
    /// How long sent data may go unacknowledged before the kernel aborts the connection
    pub unacked_timeout: Duration,
    /// How long a connection carries nothing before the kernel probes its peer (item 310)
    pub keepalive: Duration,
    /// The least a connection waits before it sends lost data again
    pub rto_min: Duration,
    /// The congestion control an object lane runs under, if one is named
    /// ([F112](../../../../docs/src/features/object-congestion.md))
    pub object_congestion: Option<Rc<str>>,
    /// The most forwarded bytes one connection may hold unanswered
    pub inflight_bound: usize,
    /// How many slots this node has, which every entry's shard is checked against
    pub shard_count: usize,
    /// Which executor hosts each slot, which every entry's shard is dispatched through
    /// ([F47](../../../../docs/src/features/local-rehome.md))
    pub hosting: Arc<crate::server::hosting::Hosting>,
    /// Bytes received on bulk lanes, for the transport view
    pub bulk_received: Rc<std::cell::Cell<u64>>,
    /// The executor this listener runs on, which a lane's slot is judged against
    pub shard: usize,
    /// Where this executor's replication lanes were read
    /// ([F84](../../../../docs/src/features/replication-lane-handoff.md))
    pub lanes: Rc<LaneCounters>,
    /// The node's object executors once they run, which every object lane is handed to
    /// ([F86](../../../../docs/src/features/replicated-pools.md))
    pub objects: Arc<std::sync::OnceLock<crate::server::objects::ObjectStore>>,
}

impl<S: ShoalDatabase> Clone for ListenerContext<S> {
    fn clone(&self) -> Self {
        ListenerContext {
            comms: self.comms.clone(),
            node_local_tx: self.node_local_tx.clone(),
            local: self.local.clone(),
            map: self.map.clone(),
            tls: self.tls.clone(),
            handshake_timeout: self.handshake_timeout,
            unacked_timeout: self.unacked_timeout,
            keepalive: self.keepalive,
            rto_min: self.rto_min,
            object_congestion: self.object_congestion.clone(),
            inflight_bound: self.inflight_bound,
            shard_count: self.shard_count,
            hosting: self.hosting.clone(),
            bulk_received: self.bulk_received.clone(),
            shard: self.shard,
            lanes: self.lanes.clone(),
            objects: self.objects.clone(),
        }
    }
}

/// What one connection has taken in and not yet answered
struct Inflight {
    /// Bytes across every bundle with an entry still unanswered
    bytes: usize,
    /// The most bytes this connection holds before it stops reading
    bound: usize,
    /// Per bundle, how many entries are still unanswered and how many bytes it took
    bundles: HashMap<Uuid, (usize, usize)>,
    /// Who to wake when a bundle is fully answered
    waker: Option<Waker>,
}

impl Inflight {
    /// Note that a bundle with this many entries has been taken in
    fn taken(&mut self, bundle: Uuid, entries: usize, bytes: usize) {
        // a bundle forwarded twice under one id is counted once, its entries added up
        let slot = self.bundles.entry(bundle).or_insert((0, 0));
        if slot.0 == 0 {
            self.bytes += bytes;
            slot.1 = bytes;
        }
        slot.0 += entries;
    }

    /// Note that one entry of a bundle has been answered
    fn answered(&mut self, bundle: Uuid) {
        let Some(slot) = self.bundles.get_mut(&bundle) else {
            return;
        };
        slot.0 = slot.0.saturating_sub(1);
        // the last answer releases the bundle's bytes
        if slot.0 == 0 {
            self.bytes = self.bytes.saturating_sub(slot.1);
            self.bundles.remove(&bundle);
            if let Some(waker) = self.waker.take() {
                waker.wake();
            }
        }
    }
}

/// A future that resolves once a connection has room for this many more bytes
struct Room {
    /// The connection's in-flight record
    inflight: Rc<RefCell<Inflight>>,
    /// How many bytes are wanted
    wanted: usize,
}

impl Future for Room {
    type Output = ();

    /// Resolve when the bytes fit under the bound
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut inflight = self.inflight.borrow_mut();
        // a bundle larger than the whole bound is admitted alone, or nothing ever would be
        if inflight.bytes == 0 || inflight.bytes + self.wanted <= inflight.bound {
            return Poll::Ready(());
        }
        inflight.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// The executor a frame naming a slot is dispatched to, or a refusal for a slot this node does not have
///
/// A peer names slots, since the slots are what the map records for this node; which executor
/// hosts one is the hosting's to say and never crosses the wire
/// ([F47](../../../../docs/src/features/local-rehome.md)). A slot past the count is malformed
/// and ends the connection, as it always did.
///
/// # Arguments
///
/// * `hosting` - Which executor hosts each slot
/// * `slot` - The slot the frame names
/// * `refusal` - What to say when the slot is not one this node has
///
/// # Errors
///
/// Refuses a slot past the node's count.
pub fn dispatch_target(
    hosting: &crate::server::hosting::Hosting,
    slot: u16,
    refusal: &'static str,
) -> Result<crate::server::shard::ShardContact, ServerError> {
    if usize::from(slot) >= hosting.slots {
        return Err(ProtocolError::MalformedForward(refusal).into());
    }
    Ok(crate::server::shard::ShardContact::Local(
        hosting.host_of_slot(slot),
    ))
}

/// Accept peer lanes and serve each one in a task of its own
///
/// The accept loop never waits on a peer: the handshake and everything after it happen in the
/// connection's own task, for the same reason the client acceptor's do.
///
/// # Arguments
///
/// * `listener` - The bound peer socket
/// * `ctx` - What every lane shares
#[allow(clippy::future_not_send)]
pub async fn peer_acceptor<S: ShoalDatabase>(
    listener: TcpListener,
    ctx: ListenerContext<S>,
) -> Result<(), ServerError> {
    loop {
        // a per-connection error must never close the listener: a peer that connects and
        // immediately resets used to make `accept` or `set_nodelay` return an error the `?`
        // propagated, dropping the listener and the port with it
        // ([F38](../../../../docs/src/features/inter-node-transport.md))
        let mut stream = match listener.accept().await {
            Ok(stream) => stream,
            Err(error) => {
                event!(
                    Level::WARN,
                    msg = "a peer connection could not be accepted",
                    ?error
                );
                continue;
            }
        };
        let mut ctx = ctx.clone();
        glommio::spawn_local(async move {
            // nodelay's error is this connection's alone, not the listener's, and so is the
            // abort of a connection whose data goes unacknowledged
            // ([Resolved #181](../../../../docs/src/appendix/resolved/partition-retransmit-backoff.md))
            let _ = stream.set_nodelay(true);
            let _ = super::set_unacked_timeout(&stream, ctx.unacked_timeout);
            // and one whose peer vanished while it owed nothing is probed and noticed (item 310)
            let _ = super::set_keepalive(&stream, ctx.keepalive);
            // take the wire and shake hands under one deadline
            let accepted = glommio::timer::timeout(ctx.handshake_timeout, async {
                // the material as it is right now, and what the peer's certificate said
                let certified = match ctx.tls.server() {
                    Some(config) => match crate::server::tls::accept(&mut stream, &config).await {
                        Ok(established) => established.peer,
                        Err(error) => return Ok(Err(error)),
                    },
                    None => PeerIdentity::Plaintext,
                };
                let local = ctx.local.borrow().clone();
                Ok(handshake::accept(
                    &mut stream,
                    &local,
                    &[Lane::Data, Lane::Bulk, Lane::Replication, Lane::Object],
                    &ctx.map,
                    &certified,
                    ctx.tls.binds_identity(),
                )
                .await)
            })
            .await;
            let accepted = match accepted {
                Ok(Ok(accepted)) => accepted,
                Ok(Err(error)) => {
                    event!(Level::WARN, msg = "refused a peer", ?error);
                    return;
                }
                Err(error) => {
                    event!(
                        Level::WARN,
                        msg = "a peer never finished its handshake",
                        ?error
                    );
                    return;
                }
            };
            event!(
                Level::INFO,
                msg = "accepted a peer lane",
                node = %accepted.node,
                lane = %accepted.lane,
                slot = ?accepted.slot,
                incarnation = accepted.incarnation
            );
            // a lane of rounds probes a lost frame, one segment, after the transport's minimum RTO,
            // not the kernel's 200 ms; a lane of bulk keeps the kernel's
            // ([Resolved #304](../../../../docs/src/appendix/resolved/lone-frame-loss-probe.md))
            if super::lane_takes_rto_min(accepted.lane) {
                let _ = super::set_rto_min(&stream, ctx.rto_min);
            }
            // an object lane runs under the transport's congestion control, BBR unless named, which
            // keeps its window through the idles between a put's chunks and a get's answers
            // ([F112](../../../../docs/src/features/object-congestion.md))
            if super::lane_takes_object_congestion(accepted.lane) {
                if let Some(name) = &ctx.object_congestion {
                    let _ = super::set_object_congestion(&stream, name);
                }
            }
            // an object lane is the object executor's that owns its slice, whole and before a
            // request is read off it (F86)
            if accepted.lane == Lane::Object {
                hand_to_objects(&ctx, stream, &accepted);
                return;
            }
            // a replication lane for a slot another executor hosts is that executor's to serve,
            // whole and before a request is read off it (F84)
            if accepted.lane == Lane::Replication {
                match handoff::destination(&ctx.hosting, ctx.shard, accepted.lane, accepted.slot) {
                    Destination::Host(host) => {
                        hand_off(&mut ctx, stream, &accepted, host).await;
                        return;
                    }
                    Destination::Here => {
                        // named and hosted here, or named nothing this node can act on
                        let named = accepted
                            .slot
                            .is_some_and(|slot| usize::from(slot) < ctx.hosting.slots);
                        ctx.lanes.served_here(named);
                    }
                }
            }
            let (rx, tx) = stream.split();
            match accepted.lane {
                Lane::Data => serve_data(ctx, accepted.node, accepted.negotiated, rx, tx).await,
                Lane::Bulk => serve_bulk(ctx, accepted.node, accepted.negotiated, rx).await,
                Lane::Replication => {
                    serve_replication(ctx, accepted.node, accepted.negotiated, rx, tx).await
                }
                // the handshake refused it already
                Lane::Control | Lane::Object => (),
            }
        })
        .detach();
    }
}

/// Give an accepted replication lane to the executor hosting the slot its hello named
///
/// The stream is given up whole: nothing has been read past its hello, so the peer's first
/// request is still in the socket for the executor that adopts it. A lane the message cannot
/// reach is dropped, which closes it, and the peer dials again.
///
/// # Arguments
///
/// * `ctx` - What every lane on this executor shares
/// * `stream` - The connection, whole
/// * `accepted` - What its hello said and agreed
/// * `host` - The executor hosting its slot
async fn hand_off<S: ShoalDatabase>(
    ctx: &mut ListenerContext<S>,
    stream: TcpStream,
    accepted: &handshake::Accepted,
    host: usize,
) {
    // the slot is named, since only a named lane has a host elsewhere
    let Some(slot) = accepted.slot else {
        return;
    };
    // the connection leaves this executor without being closed
    let lane = HandedLane::release(stream, accepted.node, accepted.negotiated, Some(slot), None);
    let target = crate::server::shard::ShardContact::Local(host);
    match ctx.comms.send(&target, ServerMsg::AdoptLane(lane)).await {
        Ok(()) => {
            ctx.lanes.handed_out();
            event!(
                Level::INFO,
                msg = "handed a replication lane to the executor hosting its slot",
                node = %accepted.node,
                slot,
                from = ctx.shard,
                to = host
            );
        }
        Err(error) => {
            event!(
                Level::WARN,
                msg = "a replication lane could not be handed to its slot's executor",
                node = %accepted.node,
                slot,
                to = host,
                ?error
            );
        }
    }
}

/// Give an accepted object lane to the object executor owning the slice its hello named
///
/// A lane that cannot be handed is dropped, which closes it, and the peer dials again: before the
/// node's object executors run, for a slice this node does not serve, or from a peer that did not
/// agree the object lane's capability.
///
/// # Arguments
///
/// * `ctx` - What every lane on this executor shares
/// * `stream` - The connection, whole
/// * `accepted` - What its hello said and agreed
fn hand_to_objects<S: ShoalDatabase>(
    ctx: &ListenerContext<S>,
    stream: TcpStream,
    accepted: &handshake::Accepted,
) {
    // a peer that did not agree the lane sends frames this end would not read
    if !accepted
        .negotiated
        .has(crate::shared::protocol::peer::CAP_OBJECT_LANE_V1)
    {
        event!(Level::WARN, msg = "an object lane from a peer that did not agree its capability", node = %accepted.node);
        return;
    }
    let Some(store) = ctx.objects.get() else {
        event!(Level::INFO, msg = "an object lane arrived before the object executors run", node = %accepted.node);
        return;
    };
    // the connection leaves this shard without being closed, for the slice's own executor
    let lane = HandedLane::release(stream, accepted.node, accepted.negotiated, None, accepted.slice);
    if !store.adopt(lane) {
        event!(
            Level::WARN,
            msg = "an object lane named a slice this node does not serve",
            node = %accepted.node,
            slice = ?accepted.slice
        );
    }
}

/// Serve a replication lane another executor accepted and handed to this one
///
/// Called on the executor hosting the lane's slot, which adopts the connection and serves it
/// exactly as its own listener would have.
///
/// # Arguments
///
/// * `ctx` - What every lane on this executor shares
/// * `lane` - The lane, as the executor that accepted it gave it up
pub async fn serve_handed<S: ShoalDatabase>(ctx: ListenerContext<S>, lane: HandedLane) {
    let origin = lane.origin;
    let negotiated = lane.negotiated;
    // the connection becomes a stream on this executor's reactor
    let stream = lane.adopt();
    let (rx, tx) = stream.split();
    serve_replication(ctx, origin, negotiated, rx, tx).await;
}

/// Serve one data lane: announce it as a client, relay forwards in and answers out
///
/// # Arguments
///
/// * `ctx` - What every lane shares
/// * `origin` - The peer this lane comes from
/// * `negotiated` - What the hello agreed: the peer's frame bound and the wire version
/// * `rx` - The read half of the connection
/// * `tx` - The write half of the connection
async fn serve_data<S: ShoalDatabase>(
    ctx: ListenerContext<S>,
    origin: NodeId,
    negotiated: Negotiated,
    rx: ReadHalf<TcpStream>,
    tx: WriteHalf<TcpStream>,
) {
    // this connection is a client to every shard, with a channel of its own
    let conn = Uuid::new_v4();
    let (client_tx, client_rx) = kanal::unbounded_async();
    if let Err(error) = ctx
        .comms
        .broadcast(&ServerMsg::NewClient {
            client: conn,
            client_tx,
            // a peer is not held to the grants: the coordinator that forwarded to it already
            // held its client to them ([F77](../../../../docs/src/features/authorization.md))
            principal: None,
            // and a forward is ordered by the level its client named, which its coordinator judged, never by its
            // lane's principal ([F174](../../../../docs/src/features/latency-levels-in-the-shard.md))
            critical: false,
        })
        .await
    {
        event!(Level::ERROR, msg = "failed to announce a peer lane", %origin, ?error);
        return;
    }
    let inflight = Rc::new(RefCell::new(Inflight {
        bytes: 0,
        bound: ctx.inflight_bound,
        bundles: HashMap::new(),
        waker: None,
    }));
    // answers go out on their own task, bounded by what the peer accepts
    let tx_task = glommio::spawn_local(peer_tx_relay(client_rx, tx, negotiated, inflight.clone()));
    // forwards come in on this one, until the peer goes away or sends something refused; and
    // its cancels, from a peer that negotiated them (F75)
    let cancel = negotiated.has(peer::CAP_CANCEL_V1);
    // and whether its bundles are this build's, their keys named beside their identities (item 453)
    let named = negotiated.has(peer::CAP_NAMED_BUNDLES_V1);
    if let Err(error) = peer_rx_relay(
        &ctx,
        origin,
        conn,
        negotiated.version,
        cancel,
        named,
        rx,
        &inflight,
    )
    .await
    {
        event!(Level::WARN, msg = "a peer lane ended", %origin, ?error);
    }
    // stop answering a peer that is gone, and tell every shard the client is gone with it
    tx_task.cancel().await;
    // fenced behind every level, since a lane carries forwards of every level (F174)
    let gone = ServerMsg::ClientGone {
        client: conn,
        behind: crate::shared::levels::LatencyLevel::Bulk,
    };
    if let Err(error) = ctx.comms.broadcast(&gone).await {
        event!(Level::ERROR, msg = "failed to retire a peer lane", %origin, ?error);
    }
}

/// Relay forwarded bundles from one peer into this node
///
/// Every frame is read in three pieces - preamble, entries, bundle - each into a buffer of its
/// own, and every length is judged before anything is sized by it. What it cannot judge, the
/// shard does once the bundle is validated: offsets against the bundle, shards against the
/// count. A refusal at either place ends this connection and nothing else.
///
/// # Arguments
///
/// * `ctx` - What every lane shares
/// * `origin` - The peer this lane comes from
/// * `conn` - The client id this lane answers under
/// * `version` - The wire version the hello negotiated, which a frame above is refused by
/// * `cancel` - Whether the hello negotiated cancels, without which a cancel is refused
/// * `named` - Whether the hello granted named bundles, without which every forward is refused by the
///   shard it reaches ([item 453](../../../../docs/src/appendix/resolved/key-named-for-every-table.md))
/// * `rx` - The read half of the connection
/// * `inflight` - What this connection has taken in and not yet answered
#[allow(clippy::too_many_arguments)]
async fn peer_rx_relay<S: ShoalDatabase>(
    ctx: &ListenerContext<S>,
    origin: NodeId,
    conn: Uuid,
    version: u8,
    cancel: bool,
    named: bool,
    mut rx: ReadHalf<TcpStream>,
    inflight: &Rc<RefCell<Inflight>>,
) -> Result<(), ServerError> {
    loop {
        // the header, or a clean end
        let max_frame_bytes = ctx.local.borrow().max_frame_bytes;
        let Some(header) = codec::read_header(&mut rx, max_frame_bytes, version).await? else {
            return Ok(());
        };
        // a cancel of shares this lane carried, behind the forwards it names on this shard's
        // own queue; the shares are still answered, a share not yet run as `Cancelled`
        // ([F75](../../../../docs/src/features/client-cancel.md))
        if cancel && header.kind == MessageType::Cancel {
            // exactly a bundle and a bound, judged before anything is read
            if header.body_len() != PEER_CANCEL_LEN {
                return Err(ProtocolError::MalformedCancel(
                    "a peer cancel is a bundle id and an attempt bound",
                )
                .into());
            }
            let raw: [u8; PEER_CANCEL_LEN] = codec::read_array(&mut rx).await?;
            let body = PeerCancel::decode(&raw)?;
            let msg = ServerMsg::Cancel {
                client: conn,
                bundle: Uuid::from_bytes(body.bundle),
                before: Some(body.before),
                // its bound is the attempts it names, so where it waits covers nothing more (F174)
                behind: None,
            };
            if ctx.node_local_tx.send(msg).await.is_err() {
                return Ok(());
            }
            continue;
        }
        let header = codec::expect(header, MessageType::Forward)?;
        // the fixed fields, judged against the frame they came in
        let raw: [u8; FORWARD_PREAMBLE_LEN] = codec::read_array(&mut rx).await?;
        let preamble = ForwardPreamble::decode(&raw, header.body_len())?;
        // the entries, exactly as many bytes as the preamble said
        let entries_raw = codec::read_vec(&mut rx, preamble.entries_len as usize).await?;
        let entries = peer::decode_entries(&entries_raw, preamble.entries)?;
        // every slot named has to exist here, before the bundle is even read
        for entry in &entries {
            dispatch_target(
                &ctx.hosting,
                entry.shard,
                "an entry names a shard this node does not run",
            )?;
        }
        // wait for room under the in-flight bound, which is what makes this node's memory a
        // number rather than the peer's appetite
        let bundle_len = preamble.bundle_len(header.body_len());
        Room {
            inflight: inflight.clone(),
            wanted: bundle_len,
        }
        .await;
        // the bundle, into an allocation of its own at offset zero
        let data = RequestBody::read_from(&mut rx, bundle_len).await?;
        let base = Stamp::now();
        let bundle = Uuid::from_bytes(preamble.bundle);
        inflight
            .borrow_mut()
            .taken(bundle, entries.len(), bundle_len);
        // hand it to this shard, which validates it and routes every entry
        if ctx
            .node_local_tx
            .send(ServerMsg::Forward {
                conn,
                origin,
                preamble,
                entries,
                data,
                base,
                named,
            })
            .await
            .is_err()
        {
            return Ok(());
        }
    }
}

/// Relay answers back to one peer
///
/// # Arguments
///
/// * `client_rx` - The channel this node's shards hand answers over
/// * `tx` - The write half of the connection
/// * `negotiated` - What the hello agreed: the peer's frame bound and the wire version
/// * `inflight` - What this connection has taken in and not yet answered
async fn peer_tx_relay(
    client_rx: AsyncReceiver<Reply>,
    mut tx: WriteHalf<TcpStream>,
    negotiated: Negotiated,
    inflight: Rc<RefCell<Inflight>>,
) {
    let peer_max_frame_bytes = negotiated.max_frame_bytes;
    loop {
        let Ok(reply) = client_rx.recv().await else {
            break;
        };
        let Reply {
            id,
            index,
            kind,
            span,
            mut stamps,
            archived,
            attempt,
            slot,
            token,
            ..
        } = reply;
        let guard = span.enter();
        // a peer connection is never subscribed and never sends admin requests, so neither
        // kind can be queued to it; one that is would be a bug in the shard, not a frame
        let forwarded = match kind {
            ReplyKind::Whole => ForwardedKind::Whole,
            ReplyKind::Share => ForwardedKind::Share,
            // a refusal by a node that no longer serves the tablet: the bytes are already the
            // error payload ([F45](../../../../docs/src/features/replica-migration.md))
            ReplyKind::Stale => ForwardedKind::Error,
            ReplyKind::Topology { .. }
            | ReplyKind::Admin
            | ReplyKind::Refused { .. }
            | ReplyKind::Fail { .. }
            | ReplyKind::Cancel { .. }
            | ReplyKind::Object
            | ReplyKind::Scan { .. } => {
                event!(Level::ERROR, msg = "a control reply was queued to a peer relay", %id);
                drop(guard);
                continue;
            }
        };
        // frame the answer for the origin: which bundle, which index, whole or share
        let preamble = ForwardedPreamble {
            bundle: *id.as_bytes(),
            index: index as u64,
            kind: forwarded,
            // what this node learned running it, for the origin's record of the same query
            served: stamps.served_byte(),
            // the origin judges a share by the attempt and slot it echoes
            attempt,
            slot,
            // the token a write minted rides the answer head, since the payload is sealed
            token,
        }
        .encode();
        let header = match codec::header_at(
            negotiated.version,
            MessageType::Forwarded,
            preamble.len() + archived.len(),
            peer_max_frame_bytes,
        ) {
            Ok(header) => header,
            Err(error) => {
                // an answer too large for the peer is answered as a failure it can carry
                event!(Level::ERROR, msg = "an answer is too large for the peer", %id, index, %error);
                let payload = peer::encode_error_payload(
                    crate::shared::protocol::error::ErrorCode::ResponseTooLarge.as_u16(),
                    "the answer is larger than the frame the peer accepts",
                );
                let preamble = ForwardedPreamble {
                    bundle: *id.as_bytes(),
                    index: index as u64,
                    kind: ForwardedKind::Error,
                    served: stamps.served_byte(),
                    attempt,
                    slot,
                    token: None,
                }
                .encode();
                let Ok(header) = codec::header_at(
                    negotiated.version,
                    MessageType::Forwarded,
                    preamble.len() + payload.len(),
                    peer_max_frame_bytes,
                ) else {
                    break;
                };
                if codec::write_frame(&mut tx, &header, &[&preamble, &payload])
                    .await
                    .is_err()
                {
                    break;
                }
                inflight.borrow_mut().answered(id);
                drop(guard);
                continue;
            }
        };
        if let Err(error) = codec::write_frame(&mut tx, &header, &[&preamble, &archived]).await {
            event!(Level::WARN, msg = "failed to write an answer to a peer", %id, index, ?error);
            drop(guard);
            break;
        }
        // this bundle has one fewer answer owed, which may release its bytes
        inflight.borrow_mut().answered(id);
        // the record this node made is a peer's, and says so
        stamps.set_served_for_peer(true);
        stamps.mark_socket_written();
        stage_profile::emit(id, stamps);
        drop(guard);
    }
}

/// The answer to one replication request, on its way to the connection's write relay
#[derive(Debug)]
pub struct ReplicateReply {
    /// The request's correlation id
    pub id: u64,
    /// Whether the payload is an answer or a failure
    pub status: ReplicateStatus,
    /// The answer, or the failure's message
    pub payload: Vec<u8>,
}

impl ReplicateReply {
    /// An answer
    ///
    /// # Arguments
    ///
    /// * `id` - The request's correlation id
    /// * `payload` - The answer
    #[must_use]
    pub fn ok(id: u64, payload: Vec<u8>) -> Self {
        ReplicateReply {
            id,
            status: ReplicateStatus::Ok,
            payload,
        }
    }

    /// A failure
    ///
    /// # Arguments
    ///
    /// * `id` - The request's correlation id
    /// * `msg` - What went wrong
    #[must_use]
    pub fn error(id: u64, msg: impl Into<String>) -> Self {
        ReplicateReply {
            id,
            status: ReplicateStatus::Error,
            payload: msg.into().into_bytes(),
        }
    }
}

/// Serve one replication lane: relay requests to the shards they name and answers back
///
/// Every request names the shard on this node that hosts its group, and is handed to that
/// shard over the mesh; the shard answers into this connection's channel and the relay here
/// frames the answer under the request's id. In-flight bytes are bounded the way a data lane's
/// are: past the bound the connection stops reading until answers drain it.
///
/// # Arguments
///
/// * `ctx` - What every lane shares
/// * `origin` - The peer this lane comes from
/// * `negotiated` - What the hello agreed: the peer's frame bound and the wire version
/// * `rx` - The read half of the connection
/// * `tx` - The write half of the connection
async fn serve_replication<S: ShoalDatabase>(
    mut ctx: ListenerContext<S>,
    origin: NodeId,
    negotiated: Negotiated,
    mut rx: ReadHalf<TcpStream>,
    tx: WriteHalf<TcpStream>,
) {
    let (reply_tx, reply_rx) = kanal::unbounded_async::<ReplicateReply>();
    let inflight = Rc::new(RefCell::new(Inflight {
        bytes: 0,
        bound: ctx.inflight_bound,
        bundles: HashMap::new(),
        waker: None,
    }));
    // answers go out on their own task
    let tx_task = glommio::spawn_local(replication_tx_relay(
        reply_rx,
        tx,
        negotiated,
        inflight.clone(),
    ));
    let outcome: Result<(), ServerError> = async {
        loop {
            let max_frame_bytes = ctx.local.borrow().max_frame_bytes;
            let Some(header) =
                codec::read_header(&mut rx, max_frame_bytes, negotiated.version).await?
            else {
                return Ok(());
            };
            let header = codec::expect(header, MessageType::Replicate)?;
            // the head, judged against the frame it came in
            let Some(payload_len) = header.body_len().checked_sub(REPLICATE_HEAD_LEN) else {
                return Err(ProtocolError::BodyTooShort {
                    need: REPLICATE_HEAD_LEN,
                    got: header.len,
                }
                .into());
            };
            let raw: [u8; REPLICATE_HEAD_LEN] = codec::read_array(&mut rx).await?;
            let head = ReplicateRequestHead::decode(&raw)?;
            // the slot named has to exist here, before the payload is read
            let host = dispatch_target(
                &ctx.hosting,
                head.target_shard,
                "a replication request names a shard this node does not run",
            )?;
            // wait for room under the in-flight bound, then read the payload
            Room {
                inflight: inflight.clone(),
                wanted: payload_len,
            }
            .await;
            let payload = codec::read_vec(&mut rx, payload_len).await?;
            inflight
                .borrow_mut()
                .taken(Uuid::from_u64_pair(head.id, 0), 1, payload_len);
            // read on the executor hosting its slot, or handed across to it as a buffer (F84)
            let here = host == crate::server::shard::ShardContact::Local(ctx.shard);
            ctx.lanes.request(here, payload_len);
            // hand it to the executor hosting the slot that hosts the group, with the version
            // its body is encoded at ([F48](../../../../docs/src/features/rolling-compatibility.md))
            let msg = ServerMsg::Replication {
                origin,
                head,
                payload,
                version: header.version,
                reply: reply_tx.clone(),
            };
            if ctx.comms.send(&host, msg).await.is_err() {
                return Ok(());
            }
        }
    }
    .await;
    if let Err(error) = outcome {
        event!(Level::WARN, msg = "a replication lane ended", %origin, ?error);
    }
    tx_task.cancel().await;
}

/// Relay replication answers back to one peer
///
/// # Arguments
///
/// * `reply_rx` - The channel the shards hand answers over
/// * `tx` - The write half of the connection
/// * `negotiated` - What the hello agreed: the peer's frame bound and the wire version
/// * `inflight` - What this connection has taken in and not yet answered
async fn replication_tx_relay(
    reply_rx: AsyncReceiver<ReplicateReply>,
    mut tx: WriteHalf<TcpStream>,
    negotiated: Negotiated,
    inflight: Rc<RefCell<Inflight>>,
) {
    let peer_max_frame_bytes = negotiated.max_frame_bytes;
    loop {
        let Ok(reply) = reply_rx.recv().await else {
            break;
        };
        let head = ReplicateResponseHead {
            id: reply.id,
            status: reply.status,
        }
        .encode();
        let header = match codec::header_at(
            negotiated.version,
            MessageType::ReplicateResponse,
            head.len() + reply.payload.len(),
            peer_max_frame_bytes,
        ) {
            Ok(header) => header,
            Err(error) => {
                // an answer too large for the peer is answered as a failure it can carry
                event!(Level::ERROR, msg = "a replication answer is too large for the peer", id = reply.id, %error);
                let failure = ReplicateReply::error(
                    reply.id,
                    "the answer is larger than the frame the peer accepts",
                );
                let head = ReplicateResponseHead {
                    id: failure.id,
                    status: failure.status,
                }
                .encode();
                let Ok(header) = codec::header_at(
                    negotiated.version,
                    MessageType::ReplicateResponse,
                    head.len() + failure.payload.len(),
                    peer_max_frame_bytes,
                ) else {
                    break;
                };
                if codec::write_frame(&mut tx, &header, &[&head, &failure.payload])
                    .await
                    .is_err()
                {
                    break;
                }
                inflight
                    .borrow_mut()
                    .answered(Uuid::from_u64_pair(reply.id, 0));
                continue;
            }
        };
        if let Err(error) = codec::write_frame(&mut tx, &header, &[&head, &reply.payload]).await {
            event!(
                Level::WARN,
                msg = "failed to write a replication answer to a peer",
                id = reply.id,
                ?error
            );
            break;
        }
        inflight
            .borrow_mut()
            .answered(Uuid::from_u64_pair(reply.id, 0));
    }
}

/// Serve one bulk lane: read a stream's frames, check them, count them, and hand its chunks on
///
/// The framing is read and bounded and every chunk's checksum is checked here, where the
/// bytes are counted for the transport view. A begin whose manifest is a route names the
/// shard that hosts the stream's group, and every chunk of that stream is sent to it as
/// [`ServerMsg::SnapshotBytes`] ([F43](../../../../docs/src/features/node-recovery.md)); a
/// stream with no route - the fixture's bulk probe - is counted and discarded, as at M2.
///
/// # Arguments
///
/// * `ctx` - What every lane shares
/// * `origin` - The peer this lane comes from
/// * `negotiated` - What the hello agreed, whose version a frame above is refused by
/// * `rx` - The read half of the connection
async fn serve_bulk<S: ShoalDatabase>(
    mut ctx: ListenerContext<S>,
    origin: NodeId,
    negotiated: Negotiated,
    mut rx: ReadHalf<TcpStream>,
) {
    // where each stream's chunks go, from its begin
    let mut routes: HashMap<[u8; 16], crate::server::replication::snapshot::BulkRoute> =
        HashMap::new();
    let outcome: Result<(), ServerError> = async {
        loop {
            let max_frame_bytes = ctx.local.borrow().max_frame_bytes;
            let Some(header) =
                codec::read_header(&mut rx, max_frame_bytes, negotiated.version).await?
            else {
                return Ok(());
            };
            match header.kind {
                MessageType::SnapshotBegin => {
                    let raw: [u8; SNAPSHOT_BEGIN_LEN] = codec::read_array(&mut rx).await?;
                    let begin = SnapshotBegin::decode(&raw, header.body_len())?;
                    let manifest = codec::read_vec(&mut rx, begin.manifest_len as usize).await?;
                    ctx.bulk_received
                        .set(ctx.bulk_received.get() + header.body_len() as u64);
                    // a route names the slot the stream belongs to, and it has to exist here
                    if let Ok(route) = postcard::from_bytes::<
                        crate::server::replication::snapshot::BulkRoute,
                    >(&manifest)
                    {
                        dispatch_target(
                            &ctx.hosting,
                            route.target_shard,
                            "a snapshot stream names a shard this node does not run",
                        )?;
                        routes.insert(begin.stream, route);
                    }
                }
                MessageType::SnapshotChunk => {
                    let raw: [u8; SNAPSHOT_CHUNK_LEN] = codec::read_array(&mut rx).await?;
                    let chunk = SnapshotChunk::decode(&raw, header.body_len())?;
                    let bytes = codec::read_vec(&mut rx, chunk.len as usize).await?;
                    chunk.verify(&bytes)?;
                    ctx.bulk_received
                        .set(ctx.bulk_received.get() + header.body_len() as u64);
                    // to the shard that hosts the group, if the stream has one
                    if let Some(route) = routes.get(&chunk.stream) {
                        let msg = ServerMsg::SnapshotBytes {
                            node: origin,
                            stream: chunk.stream,
                            offset: chunk.offset,
                            bytes,
                        };
                        if ctx
                            .comms
                            .send(
                                &dispatch_target(
                                    &ctx.hosting,
                                    route.target_shard,
                                    "a snapshot stream names a shard this node does not run",
                                )?,
                                msg,
                            )
                            .await
                            .is_err()
                        {
                            return Ok(());
                        }
                    }
                }
                MessageType::SnapshotEnd => {
                    let raw: [u8; SNAPSHOT_END_LEN] = codec::read_array(&mut rx).await?;
                    let end = SnapshotEnd::decode(&raw);
                    ctx.bulk_received
                        .set(ctx.bulk_received.get() + header.body_len() as u64);
                    routes.remove(&end.stream);
                }
                other => {
                    return Err(ProtocolError::UnexpectedMessageType {
                        expected: MessageType::SnapshotChunk,
                        got: other,
                    }
                    .into());
                }
            }
        }
    }
    .await;
    if let Err(error) = outcome {
        event!(Level::WARN, msg = "a bulk lane ended", %origin, ?error);
    }
    // every stream the lane carried is broken; the shards assembling one answer its end
    // with a resume offset rather than waiting for bytes that will not come
    if !routes.is_empty() {
        let _ = ctx
            .comms
            .broadcast(&ServerMsg::BulkLaneEnded { node: origin })
            .await;
    }
}

/// Keep the unused import lint honest about the read half the bulk lane splits off
#[allow(dead_code)]
async fn drain(mut rx: ReadHalf<TcpStream>) -> std::io::Result<()> {
    let mut scratch = [0u8; 64];
    while rx.read(&mut scratch).await? > 0 {}
    Ok(())
}
