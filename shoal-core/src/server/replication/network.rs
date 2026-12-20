//! A tablet group's network: `RaftNetworkV2` over the replication lane
//!
//! Every shard owns one [`ReplicationLink`] per member it hosts a group with, a slot on a peer
//! node, dialled lazily on the first RPC, and every group's [`ShardPeer`] to that member shares
//! it ([F40](../../../../docs/src/features/replication.md)). Since
//! [F84](../../../../docs/src/features/replication-lane-handoff.md) a link carries one slot's
//! requests and its hello names the slot, so the peer's listener hands the connection to the
//! executor hosting it and every append is read where it is applied; the placement rule puts a
//! tablet's copies on one slot index on every node, so with equal slot counts that is still one
//! link a peer. The lane is the data port's third lane, served by every shard's peer listener
//! beside data and bulk, and a frame on it names the group and the shard on the peer that hosts
//! it, so a listener that serves a lane where it landed can still hand each request to that
//! shard without decoding the body. The body is openraft's own RPC type in `postcard`,
//! with the command's bytes inline - the one place the workspace serializes with it, chosen
//! over the control lane's JSON because a command's payload would otherwise be an array of
//! numbers on the write path.
//!
//! Everything here runs on the shard's executor and is `Rc`/`RefCell` by construction, the way
//! the control network is on the control thread. A link's answers arrive on the shard's own
//! mesh channel as [`PeerEvent::Link`](crate::server::messages::PeerEvent) frames, and the
//! shard hands a `ReplicateResponse` to [`ShardNetwork::answered`], which completes the RPC
//! waiting under its correlation id.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::rc::Rc;
use std::time::{Duration, Instant};

use futures_channel::oneshot;
use glommio::io::BufferedFile;
use openraft::error::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{Backoff, RPCOption};
use openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, SnapshotResponse, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{SnapshotOf, VoteOf};
use openraft::{Config, OptionalSend, RaftNetworkFactory, RaftNetworkV2};
use tracing::{event, Level};
use uuid::Uuid;

use super::machine::SnapshotData;
use crate::server::devices::Ceiling;
use super::report::{ApplyWaitEnd, ApplyWaits, MemberAppends, RoundStats, SnapshotStats};
use super::snapshot::{BuiltSnapshot, BulkRoute, SnapshotAnswer, SnapshotManifest, SnapshotRpc};
use super::types::DataConfig;
use crate::server::conf::cluster::{DialOverride, Replication, Transport};
use crate::server::map::MapCell;
use crate::server::peer::handshake::PeerAddr;
use crate::server::peer::{self, Frame, FrameKey, Lane, LinkEvent, LinkView, Local};
use crate::shared::identity::{GroupId, NodeId, ShardAddr};
use crate::shared::protocol::peer::{
    checksum, ReplicateKind, ReplicateRequestHead, ReplicateResponseHead, ReplicateStatus,
    SnapshotBegin, SnapshotChunk, SnapshotEnd, SnapshotStatus, CAP_PRE_VOTE_V1,
    REPLICATE_RESPONSE_HEAD_LEN,
};
use crate::shared::protocol::MessageType;
use crate::shared::tls::PeerTlsHolder;

/// How long a sender waits before offering a shed chunk to the bulk queue again
const SNAPSHOT_SHED_BACKOFF: Duration = Duration::from_millis(10);

/// How long a sender waits before sending a snapshot RPC again after its link dropped
const SNAPSHOT_RPC_RETRY: Duration = Duration::from_millis(100);

/// What a group's network asks the shard loop for a snapshot file with
pub type SnapshotBuilder =
    Rc<dyn Fn(GroupId, u64, oneshot::Sender<Result<Rc<BuiltSnapshot>, String>>)>;

/// What a replication RPC's answer resolves to
enum Outcome {
    /// The peer answered, and this is the response payload
    Ok(Vec<u8>),
    /// The peer answered with a failure, and this is what it said
    Remote(String),
    /// The link went down before the request was written: a definite non-answer
    NotSent(String),
    /// The link went down after the request was written, before an answer arrived
    Unreachable(String),
}

/// Why a replication RPC produced no answer
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RpcFailure {
    /// The peer answered with a failure, and this is what it said
    Remote(String),
    /// The request was never written: the queue was full or the link was down
    ///
    /// A definite non-answer, which for a proposal means nothing was accepted.
    NotSent(String),
    /// The link dropped after the request was written, or the deadline passed
    ///
    /// The peer may have acted on it.
    Unreachable(String),
}

impl std::fmt::Display for RpcFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            RpcFailure::Remote(msg) => write!(f, "the peer refused the rpc: {msg}"),
            RpcFailure::NotSent(msg) | RpcFailure::Unreachable(msg) => write!(f, "{msg}"),
        }
    }
}

/// One replication connection to one member, a slot on a peer node, shared by every group's
/// peer on that member
///
/// A bounded queue and a task that dials, shakes hands and carries frames, reused from the
/// data lane; plus the RPCs in flight, keyed by the id each frame carries, each waiting on a
/// oneshot. A link that drops fails every one, because a replication RPC that cannot be
/// answered is one openraft retries.
///
/// Every frame on it names the member's slot, and so does its hello, so the peer hands the
/// connection to the executor hosting that slot and reads every append where it is applied
/// ([F84](../../../../docs/src/features/replication-lane-handoff.md)).
pub struct ReplicationLink {
    /// The connection
    link: peer::Link,
    /// The slot on the peer this link carries every request for
    slot: u16,
    /// The RPCs in flight, by correlation id
    pending: Rc<RefCell<HashMap<u64, oneshot::Sender<Outcome>>>>,
    /// The next correlation id to hand out, shared by every link of the shard's network
    ///
    /// An id names one RPC across all of them: a link replaced while an RPC on it waits keeps
    /// reading, and its late answer, routed by the member it came from, finds no RPC of the
    /// link that replaced it to complete ([item 236](../../../../docs/src/appendix/resolved/replaced-link-answers.md)).
    next_id: Rc<Cell<u64>>,
    /// The largest frame the peer accepts
    max_frame_bytes: u32,
    /// Since when RPCs have been outstanding on this link with no answer to any of them
    ///
    /// A peer cut off by dropped packets leaves the connection up and answers nothing, so every
    /// RPC to it waits its whole deadline. This is what lets a caller see that before it sends
    /// ([Resolved #143](../../../../docs/src/appendix/resolved/silent-partition-hops.md)).
    waiting_since: Rc<Cell<Option<Instant>>>,
}

impl ReplicationLink {
    /// Open a replication connection to a member
    ///
    /// # Arguments
    ///
    /// * `slot` - The member's slot on its node, which the link's hello and every frame name
    /// * `next_id` - The correlation ids the shard's every link hands out from
    /// * `entry` - Where to dial and who to expect there
    /// * `local` - What this node says about itself
    /// * `transport` - The bounds and timers
    /// * `tls` - What to dial with, read at every dial
    /// * `on_event` - Where the link delivers what it learns
    fn new<F: Fn(LinkEvent) + 'static>(
        slot: u16,
        next_id: Rc<Cell<u64>>,
        entry: PeerAddr,
        local: Rc<RefCell<Local>>,
        transport: &Transport,
        tls: PeerTlsHolder,
        on_event: F,
    ) -> Self {
        let max_frame_bytes = local.borrow().max_frame_bytes;
        // the hello names the member's slot, so the peer hands the connection to its host
        let link = peer::Link::spawn(
            Lane::Replication,
            Some(slot),
            entry,
            local,
            transport,
            tls,
            on_event,
        );
        ReplicationLink {
            link,
            slot,
            pending: Rc::new(RefCell::new(HashMap::new())),
            next_id,
            max_frame_bytes,
            waiting_since: Rc::new(Cell::new(None)),
        }
    }

    /// Whether this link has had RPCs outstanding for `after` with no answer to any of them
    ///
    /// # Arguments
    ///
    /// * `after` - How long silence has to last to count
    ///
    /// Or for less, once the kernel says the peer is cut off: a connection whose data has gone
    /// unacknowledged past a fired retransmission timer is not a slow peer, whose kernel would
    /// have acknowledged it. The kernel is asked only once requests have waited
    /// [`peer::KERNEL_SILENCE`], so a link that answers never pays for the call
    /// ([Resolved #143](../../../../docs/src/appendix/resolved/silent-partition-hops.md)).
    #[must_use]
    pub fn silent_for(&self, after: Duration) -> Option<Duration> {
        // silence as long as asked for is silence, whatever the kernel says, and shorter silence
        // counts only on the kernel's word that nothing is being acknowledged
        self.unanswered_for(after).or_else(|| self.kernel_cut())
    }

    /// How long this link's requests have waited with no answer to any of them, once that is
    /// `after` or more, whatever the kernel says
    ///
    /// A member whose requests wait this long may be cut off, stopped, or alive and slow to
    /// answer; [`ShardNetwork::member_silent_for`] tells them apart by what the member sends
    /// (item 284).
    ///
    /// # Arguments
    ///
    /// * `after` - How long the requests have to have waited
    #[must_use]
    pub fn unanswered_for(&self, after: Duration) -> Option<Duration> {
        let silent = self.waiting_since.get()?.elapsed();
        (silent >= after).then_some(silent)
    }

    /// How long this link's requests have waited, once the kernel says its peer is cut off
    ///
    /// The kernel's verdict is on the path to the peer node, which every link to that node
    /// shares, so a member is judged silent on it whichever of the node's links has seen it.
    /// Asked only once requests have waited [`peer::KERNEL_SILENCE`], as `silent_for` does.
    #[must_use]
    pub fn kernel_cut(&self) -> Option<Duration> {
        let silent = self.waiting_since.get()?.elapsed();
        (silent >= peer::KERNEL_SILENCE && self.link.cut_off()).then_some(silent)
    }

    /// The slot on the peer this link carries requests for
    #[must_use]
    pub fn slot(&self) -> u16 {
        self.slot
    }

    /// Note that the pending set changed, keeping `waiting_since` in step with it
    ///
    /// # Arguments
    ///
    /// * `progress` - Whether an answer arrived, which restarts the silence
    fn note_pending(&self, progress: bool) {
        let empty = self.pending.borrow().is_empty();
        match (empty, progress, self.waiting_since.get()) {
            // nothing outstanding is nothing to be silent about
            (true, _, _) => self.waiting_since.set(None),
            // an answer is the peer speaking, so the silence starts again from now
            (false, true, _) => self.waiting_since.set(Some(Instant::now())),
            // the first request outstanding starts the clock; later ones do not move it
            (false, false, None) => self.waiting_since.set(Some(Instant::now())),
            (false, false, Some(_)) => {}
        }
    }

    /// Complete the RPC a response frame answers
    ///
    /// # Arguments
    ///
    /// * `head` - The response's head
    /// * `payload` - Its payload
    fn answered(&self, head: &ReplicateResponseHead, payload: Vec<u8>) {
        let removed = self.pending.borrow_mut().remove(&head.id);
        // any answer is the peer speaking, known id or not
        self.note_pending(true);
        if let Some(tx) = removed {
            let outcome = match head.status {
                ReplicateStatus::Ok => Outcome::Ok(payload),
                ReplicateStatus::Error => {
                    Outcome::Remote(String::from_utf8_lossy(&payload).into_owned())
                }
            };
            let _ = tx.send(outcome);
        }
    }

    /// Fail every RPC in flight, because the link dropped
    ///
    /// A request whose frame the link still held is a definite non-answer - nothing was
    /// written, so the peer never saw it - and is failed as [`RpcFailure::NotSent`], which a
    /// proposal answers `NotLeader` at once rather than `OutcomeUnknown` at its deadline. One
    /// the link had written may have been acted on and stays unknown
    /// ([F42](../../../../docs/src/features/primary-failover.md)).
    ///
    /// # Arguments
    ///
    /// * `reason` - Why
    /// * `unsent` - Every frame the link never wrote
    fn down(&self, reason: &str, unsent: &[FrameKey]) {
        let drained: Vec<_> = self.pending.borrow_mut().drain().collect();
        self.waiting_since.set(None);
        for (id, tx) in drained {
            // never written is never seen, which is the one thing a caller can act on at once
            let outcome = if unsent.contains(&FrameKey::Replication(id)) {
                Outcome::NotSent(format!(
                    "the replication link went down before the request was written: {reason}"
                ))
            } else {
                // written is as may have been acted on, and says so: a hop that raced its
                // leader's death is unknown by right, where one never written is refused (item 289)
                Outcome::Unreachable(format!(
                    "the replication link went down after the request was written, so it may have been acted on: {reason}"
                ))
            };
            let _ = tx.send(outcome);
        }
    }

    /// Send one RPC and wait for its answer, or for the deadline
    ///
    /// # Arguments
    ///
    /// * `kind` - Which RPC this is
    /// * `group` - The group it is for
    /// * `payload` - Its serialized request
    /// * `deadline` - How long to wait before giving up
    pub async fn rpc(
        &self,
        kind: ReplicateKind,
        group: GroupId,
        payload: Vec<u8>,
        deadline: Duration,
    ) -> Result<Vec<u8>, RpcFailure> {
        self.rpc_at(kind, group, None, payload, deadline).await
    }

    /// The wire version this link negotiated, or the floor while it is not up
    ///
    /// What a body that differs between versions is encoded at before it is sent through
    /// [`ReplicationLink::rpc_at`] ([F48](../../../../docs/src/features/rolling-compatibility.md)).
    #[must_use]
    pub fn wire_version(&self) -> u8 {
        self.link.negotiated().version
    }

    /// Whether the peer answers pre-votes, or nothing while the link is not up
    ///
    /// ([Resolved #144](../../../../docs/src/appendix/resolved/post-heal-elections.md))
    #[must_use]
    pub fn answers_pre_votes(&self) -> Option<bool> {
        self.link
            .negotiated_if_up()
            .map(|negotiated| negotiated.has(CAP_PRE_VOTE_V1))
    }

    /// Send one RPC whose payload was encoded at a named version, and wait for its answer
    ///
    /// # Arguments
    ///
    /// * `kind` - Which RPC this is
    /// * `group` - The group it is for
    /// * `version` - The version the payload is encoded at, or none for a body the same at every version
    /// * `payload` - Its serialized request
    /// * `deadline` - How long to wait for an answer
    pub async fn rpc_at(
        &self,
        kind: ReplicateKind,
        group: GroupId,
        version: Option<u8>,
        payload: Vec<u8>,
        deadline: Duration,
    ) -> Result<Vec<u8>, RpcFailure> {
        // the peer is given exactly as long as this side waits
        self.rpc_budgeted(kind, group, version, payload, deadline, deadline)
            .await
    }

    /// Send one RPC telling the peer one budget, and wait for its answer for another
    ///
    /// A peer that acts on a request until its budget runs out and then answers needs this side
    /// to wait past that budget, or its answer always loses the race to this side's timer and a
    /// peer that was up and answering is reported as having timed out
    /// ([Resolved #128](../../../../docs/src/appendix/resolved/hop-deadline-margin.md)).
    ///
    /// # Arguments
    ///
    /// * `kind` - Which RPC this is
    /// * `group` - The group it is for
    /// * `version` - The version the payload is encoded at, or none for a body the same at every version
    /// * `payload` - Its serialized request
    /// * `budget` - How long the peer is told it has
    /// * `deadline` - How long to wait for an answer, no shorter than `budget`
    pub async fn rpc_budgeted(
        &self,
        kind: ReplicateKind,
        group: GroupId,
        version: Option<u8>,
        payload: Vec<u8>,
        budget: Duration,
        deadline: Duration,
    ) -> Result<Vec<u8>, RpcFailure> {
        self.rpc_watched(kind, group, version, payload, budget, deadline, || None)
            .await
    }

    /// Send one RPC with a budget of its own, and give up on it early once the peer is silent
    ///
    /// The same as [`Self::rpc_budgeted`], except that while it waits the answer it asks
    /// `silent` every [`SILENCE_POLL`], and once that says the peer has answered nothing for too
    /// long it stops waiting. What was sent may still land, so that is `Unreachable`, never
    /// `NotSent` ([Resolved #143](../../../../docs/src/appendix/resolved/silent-partition-hops.md)).
    ///
    /// # Arguments
    ///
    /// * `kind` - Which RPC this is
    /// * `group` - The group
    /// * `version` - The version the payload was encoded at, if not the link's
    /// * `payload` - Its serialized request
    /// * `budget` - How long the peer is told it has
    /// * `deadline` - How long to wait for the answer
    /// * `silent` - How long the peer has been silent, once that is too long
    #[allow(clippy::too_many_arguments)]
    pub async fn rpc_watched<F: Fn() -> Option<Duration>>(
        &self,
        kind: ReplicateKind,
        group: GroupId,
        version: Option<u8>,
        payload: Vec<u8>,
        budget: Duration,
        deadline: Duration,
        silent: F,
    ) -> Result<Vec<u8>, RpcFailure> {
        // mint an id and a oneshot for the answer
        let id = self.next_id.get();
        self.next_id.set(id.wrapping_add(1));
        let (tx, rx) = oneshot::channel();
        self.pending.borrow_mut().insert(id, tx);
        self.note_pending(false);
        // truncation cannot happen for any deadline a replication RPC uses
        #[allow(clippy::cast_possible_truncation)]
        let deadline_ms = budget.as_millis().min(u128::from(u32::MAX)) as u32;
        // every request on this link is for the slot its hello named
        let head = ReplicateRequestHead {
            id,
            group: group.0,
            target_shard: self.slot,
            kind,
            deadline_ms,
        }
        .encode();
        // a body encoded at a version of its own names it in the header; the rest go out at
        // whatever the link negotiated ([F48](../../../../docs/src/features/rolling-compatibility.md))
        let parts = vec![
            bytes::Bytes::copy_from_slice(&head),
            bytes::Bytes::from(payload),
        ];
        let frame = match version {
            Some(version) => Frame::at(
                version,
                MessageType::Replicate,
                parts,
                FrameKey::Replication(id),
                self.max_frame_bytes,
            ),
            None => Frame::new(
                MessageType::Replicate,
                parts,
                FrameKey::Replication(id),
                self.max_frame_bytes,
            ),
        }
        .map_err(|error| {
            RpcFailure::Unreachable(format!("framing a replication request: {error:?}"))
        })?;
        // a queue that is full or a link that is down is a definite non-answer
        if self.link.enqueue(frame).is_err() {
            self.pending.borrow_mut().remove(&id);
            self.note_pending(false);
            return Err(RpcFailure::NotSent(
                "the replication link's queue is full or its link is down".to_string(),
            ));
        }
        // wait for the answer, the deadline or the peer's silence, whichever comes first
        let started = Instant::now();
        let mut rx = rx;
        let answer = loop {
            let left = deadline.saturating_sub(started.elapsed());
            if left.is_zero() {
                break Err(());
            }
            match glommio::timer::timeout(left.min(SILENCE_POLL), async { Ok((&mut rx).await) })
                .await
            {
                Ok(answer) => break Ok(answer),
                // a poll with no answer: a peer silent too long is not waited on any longer
                Err(_) => {
                    if let Some(quiet) = silent() {
                        self.pending.borrow_mut().remove(&id);
                        self.note_pending(false);
                        return Err(RpcFailure::Unreachable(format!(
                            "the peer has answered nothing on the replication lane for {quiet:?}; the request was sent and may yet land"
                        )));
                    }
                }
            }
        };
        match answer {
            Ok(Ok(Outcome::Ok(payload))) => Ok(payload),
            Ok(Ok(Outcome::Remote(msg))) => Err(RpcFailure::Remote(msg)),
            Ok(Ok(Outcome::NotSent(msg))) => Err(RpcFailure::NotSent(msg)),
            Ok(Ok(Outcome::Unreachable(msg))) => Err(RpcFailure::Unreachable(msg)),
            Ok(Err(_)) => {
                self.pending.borrow_mut().remove(&id);
                self.note_pending(false);
                Err(RpcFailure::Unreachable(
                    "the replication rpc was cancelled".to_string(),
                ))
            }
            Err(_) => {
                self.pending.borrow_mut().remove(&id);
                self.note_pending(false);
                Err(RpcFailure::Unreachable(
                    "the replication rpc timed out".to_string(),
                ))
            }
        }
    }

    /// What this link looks like from outside
    #[must_use]
    pub fn view(&self) -> LinkView {
        self.link.view()
    }
}

/// The byte budget every snapshot stream a node sends draws on, one for the whole node
///
/// Built once a node from `cluster.migration.stream_bytes_per_sec` and shared by every shard's
/// network, so a node's streams together send at most its setting whichever executor sends them,
/// across every group - a move's learner, a returning member, a repair. Each shard built a bucket
/// of its own from the whole setting until
/// [Resolved #204](../../../../docs/src/appendix/resolved/stream-budget-a-nodes.md), so a node of
/// six executors could send six times it. A bucket a second deep on [`Ceiling`], which every
/// executor takes from under its lock; none is unlimited
/// ([F46](../../../../docs/src/features/capacity-rebalancing.md)). Per device is not built: a node
/// with two storage devices shares one budget.
#[derive(Debug, Default)]
pub struct StreamBudget(Option<Ceiling>);

impl StreamBudget {
    /// A node's budget at a rate, a second's worth to start
    ///
    /// # Arguments
    ///
    /// * `rate` - Bytes a second, or zero for no limit
    #[must_use]
    pub fn new(rate: u64) -> Self {
        StreamBudget((rate > 0).then(|| Ceiling::new(rate)))
    }

    /// Take a chunk's bytes, or say how long until they can be taken
    ///
    /// A chunk larger than the budget holds waits until it is full and takes all of it, so no
    /// chunk waits for ever; the configuration refuses a budget below a chunk anyway.
    ///
    /// # Arguments
    ///
    /// * `bytes` - The chunk's bytes
    pub fn take(&self, bytes: u64) -> Result<(), Duration> {
        match &self.0 {
            Some(ceiling) => ceiling.take(bytes),
            None => Ok(()),
        }
    }
}

/// The state every `ShardPeer` shares
struct Shared {
    /// The holds this shard's leaders put on their snapshot builds while a member takes a
    /// snapshot of their group ([#185](../../../../docs/src/appendix/resolved/snapshot-outrun-by-purge.md))
    holds: Rc<SnapshotHolds>,
    /// One link per member, a slot on a peer node, opened on first use
    ///
    /// Keyed by the member and not its node, so the peer can hand each connection to the
    /// executor hosting its slot ([F84](../../../../docs/src/features/replication-lane-handoff.md)).
    /// The placement rule puts a tablet's copies on one slot index on every node, so with equal
    /// slot counts a shard still opens one link a peer.
    links: RefCell<HashMap<ShardAddr, Rc<ReplicationLink>>>,
    /// The next correlation id any of the links hands out, so an id names one RPC across them
    /// ([item 236](../../../../docs/src/appendix/resolved/replaced-link-answers.md))
    next_id: Rc<Cell<u64>>,
    /// When this shard last heard anything from each peer node over the replication lane,
    /// a request it sent or an answer to one of this shard's
    ///
    /// A follower expects a heartbeat from its group's leader every tenth of the failover
    /// base, so a leader heard from not at all for seconds is cut off, whatever this shard's
    /// own link to it has outstanding ([Resolved #143](../../../../docs/src/appendix/resolved/silent-partition-hops.md)).
    heard: RefCell<HashMap<NodeId, Instant>>,
    /// When this shard last heard anything from each member over the replication lane: a request
    /// the member sent for a group this shard hosts, or an answer on this shard's link to it
    ///
    /// A member that goes on sending - its appends and heartbeats as a leader, a hop it forwards
    /// - is alive, however long its answers to this shard's own requests take. Requests
    /// unanswered are its silence only while it has also said nothing for as long (item 284).
    /// Kept by member, not node, so a slot whose executor is wedged is silent while its node's
    /// others talk ([F84](../../../../docs/src/features/replication-lane-handoff.md)).
    heard_members: RefCell<HashMap<ShardAddr, Instant>>,
    /// How long a peer may be silent before a write is not hopped to it: four heartbeats at the
    /// failover base the map carries, and never under `HOP_SILENCE`
    hop_silence: Cell<Duration>,
    /// The least an append or a heartbeat waits for its answer: the groups' election timeout
    ///
    /// openraft gives each append a heartbeat interval, a tenth of the failover base. A peer on
    /// a loaded host that answered in more than that had every answer thrown away: its leader
    /// never learned what it matched, committed nothing and let its lease lapse, and every
    /// retry added to the load (cluster testing, round 14). An answer inside the election
    /// timeout is still worth having, and a peer that answers nothing is given up on by the
    /// link's silence rather than by this.
    append_floor: Cell<Duration>,
    /// One bulk link per peer node, opened on the first snapshot sent to it, each with the
    /// number it was opened under ([F43](../../../../docs/src/features/node-recovery.md))
    bulk: RefCell<HashMap<NodeId, (u64, Rc<peer::Link>)>>,
    /// The number the next bulk link is opened under
    next_bulk: Cell<u64>,
    /// How to ask the shard loop for a snapshot file
    builder: SnapshotBuilder,
    /// The groups' bounds: the chunk size a stream is cut into
    replication: Replication,
    /// What this shard's transfers have done, as the sender
    snapshots: RefCell<SnapshotStats>,
    /// Snapshot bytes sent per group and member, which a move's record is charged with
    /// ([F45](../../../../docs/src/features/replica-migration.md))
    stream_bytes: RefCell<HashMap<(GroupId, ShardAddr), u64>>,
    /// What the appends to each member of each group came to, which a move that sees no
    /// progress reports ([Resolved #174](../../../../docs/src/appendix/resolved/snapshot-cut-queue.md))
    appends: RefCell<HashMap<(GroupId, ShardAddr), AppendStats>>,
    /// How long this shard's strong reads waited for their barriers, and how long the empty
    /// appends it sent and answered took ([F99](../../../../docs/src/features/strong-read-rounds.md))
    rounds: RefCell<RoundStats>,
    /// How long this shard's committed writes waited for its own copies to apply them (item 291)
    apply_waits: RefCell<ApplyWaits>,
    /// The byte budget every stream this shard sends draws on
    /// ([F46](../../../../docs/src/features/capacity-rebalancing.md))
    limiter: std::sync::Arc<StreamBudget>,
    /// The map this shard holds, which is where every member's address comes from
    map: MapCell,
    /// Where particular members are dialled instead of where they advertise
    dial: BTreeMap<NodeId, DialOverride>,
    /// What this node says about itself
    local: Rc<RefCell<Local>>,
    /// What to dial with, read at every dial so a reload reaches the next one
    tls: PeerTlsHolder,
    /// The bounds and timers
    transport: Transport,
    /// Where a link delivers what it learns: the shard's own mesh channel
    on_event: Rc<dyn Fn(LinkEvent)>,
}

/// A shard's replication network: the factory openraft asks for a peer, and the links it owns
#[derive(Clone)]
pub struct ShardNetwork {
    /// The shared state
    shared: Rc<Shared>,
}

/// How long a group's snapshot builds stay held after a member installed a snapshot of it
///
/// Long enough for the member to be fed the entries after the snapshot's boundary from the
/// log, which under the bench is a few seconds of writes; short enough that a member that
/// never asks for them does not keep the leader's log from being purged for long.
pub const CATCH_UP_HOLD: Duration = Duration::from_secs(30);

/// Whether the retention budget passes over a group a member is taking a snapshot of
///
/// Within `retained_bytes` nothing is forced at all; between it and `retained_bytes` plus
/// `hold_bytes` every group is forced except a held one; past both, every group is forced
/// alike, so a snapshot that never ends cannot keep a shard's WAL from being bounded.
///
/// # Arguments
///
/// * `sealed` - The sealed WAL bytes the shard holds
/// * `budget` - `retained_bytes`
/// * `hold` - `hold_bytes`
#[must_use]
pub fn retention_spares_held(sealed: u64, budget: u64, hold: u64) -> bool {
    sealed <= budget.saturating_add(hold)
}

/// The holds a shard's group leaders put on their snapshot builds while members take snapshots
///
/// A leader purges its log up to its latest snapshot less `retained_entries`, and each snapshot
/// build moves that point on. A member being sent a snapshot does not hold it back: openraft
/// counts a log range sent as in use, and a snapshot sent as not. So a member whose cut, transfer
/// and install took longer than the retention's span of writes finished the install behind the
/// purge point, and was sent another snapshot. On the lab one group was sent 16 in a row
/// ([#185](../../../../docs/src/appendix/resolved/snapshot-outrun-by-purge.md)). A hold defers
/// every unforced build of its group until it expires, so the purge stops where it was while a
/// member takes a snapshot, and for [`CATCH_UP_HOLD`] after it installs one. A forced build,
/// which is how `retained_bytes` bounds the disk, is never held; the retention sweep passes a
/// held group over instead while the WAL is within `hold_bytes` of its budget
/// ([`retention_spares_held`]).
#[derive(Debug, Default)]
pub struct SnapshotHolds {
    /// Each held group's holds, by the member taking the snapshot, until when each lasts
    holds: RefCell<HashMap<GroupId, HashMap<ShardAddr, Instant>>>,
    /// The groups a hold deferred a build of, which are built once the hold ends
    ///
    /// openraft asks for a build only as entries apply, so a group that went quiet during a
    /// hold would otherwise never build, and never purge, again until its next write.
    deferred: RefCell<std::collections::HashSet<GroupId>>,
    /// The groups the retention sweep forced a build of, until the machine takes the build
    ///
    /// openraft asks the state machine for a builder with `force` false even for a snapshot
    /// triggered by hand, so a force has to reach the machine some other way than that flag
    /// ([#192](../../../../docs/src/appendix/resolved/forced-build-deferred.md)).
    forced: RefCell<std::collections::HashSet<GroupId>>,
    /// The groups whose forced snapshot and purge are still in flight, which the sweep does not
    /// force again until they end
    forcing: RefCell<std::collections::HashSet<GroupId>>,
}

impl SnapshotHolds {
    /// Hold a group's builds for a member until a moment, replacing the member's last hold
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `member` - The member taking the snapshot
    /// * `until` - When the hold lapses
    pub fn hold(&self, group: GroupId, member: ShardAddr, until: Instant) {
        self.holds
            .borrow_mut()
            .entry(group)
            .or_default()
            .insert(member, until);
    }

    /// Lift a member's hold on a group's builds
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `member` - The member
    pub fn release(&self, group: GroupId, member: ShardAddr) {
        let mut holds = self.holds.borrow_mut();
        if let Some(members) = holds.get_mut(&group) {
            members.remove(&member);
            if members.is_empty() {
                holds.remove(&group);
            }
        }
    }

    /// Every hold, as the group and the member holding it
    #[must_use]
    pub fn members(&self) -> Vec<(GroupId, ShardAddr)> {
        self.holds
            .borrow()
            .iter()
            .flat_map(|(group, members)| members.keys().map(|member| (*group, *member)))
            .collect()
    }

    /// Note that a hold deferred a build of a group
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    pub fn defer(&self, group: GroupId) {
        self.deferred.borrow_mut().insert(group);
    }

    /// Mark a group's next build as forced, unless a force of it is already in flight
    ///
    /// Returns whether the caller should trigger the build: false while the last force of the
    /// group has not ended, so a sweep that runs every few seconds asks once and not every time.
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    pub fn force(&self, group: GroupId) -> bool {
        // one force in flight a group
        if !self.forcing.borrow_mut().insert(group) {
            return false;
        }
        self.forced.borrow_mut().insert(group);
        true
    }

    /// Note that a group's forced snapshot and purge have ended, whether or not the build ran
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    pub fn forced_done(&self, group: GroupId) {
        self.forcing.borrow_mut().remove(&group);
        self.forced.borrow_mut().remove(&group);
    }

    /// Whether the retention sweep's forced snapshot and purge of a group are in flight
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    #[must_use]
    pub fn forcing(&self, group: GroupId) -> bool {
        self.forcing.borrow().contains(&group)
    }

    /// Whether a group's snapshot may be built now, deferring it if a hold says not
    ///
    /// A forced build, by openraft's flag or by the retention sweep's [`Self::force`], is never
    /// held: that is how `retained_bytes` and `hold_bytes` bound the disk. Any other build of a
    /// held group is deferred, and built once the hold ends ([`Self::due`]).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `force` - Whether openraft asked for the build forced
    pub fn allow_build(&self, group: GroupId, force: bool) -> bool {
        // the sweep's force is taken by the build it was for
        let swept = self.forced.borrow_mut().remove(&group);
        if force || swept {
            return true;
        }
        // held: built once the hold ends, whether or not anything applies after it
        if self.held(group) {
            self.defer(group);
            return false;
        }
        true
    }

    /// Every group a hold deferred a build of whose holds have all ended, forgotten as it is named
    #[must_use]
    pub fn due(&self) -> Vec<GroupId> {
        // the deferred groups no longer held
        let deferred: Vec<GroupId> = self.deferred.borrow().iter().copied().collect();
        let due: Vec<GroupId> = deferred
            .into_iter()
            .filter(|group| !self.held(*group))
            .collect();
        let mut deferred = self.deferred.borrow_mut();
        for group in &due {
            deferred.remove(group);
        }
        due
    }

    /// Whether any member holds a group's builds now, forgetting the holds that lapsed
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    #[must_use]
    pub fn held(&self, group: GroupId) -> bool {
        let now = Instant::now();
        let mut holds = self.holds.borrow_mut();
        let Some(members) = holds.get_mut(&group) else {
            return false;
        };
        members.retain(|_, until| *until > now);
        if members.is_empty() {
            holds.remove(&group);
            return false;
        }
        true
    }
}

impl ShardNetwork {
    /// Build the network for a shard
    ///
    /// # Arguments
    ///
    /// * `map` - The map the shard holds
    /// * `dial` - Where particular members are dialled instead of where they advertise
    /// * `local` - What this node says about itself
    /// * `tls` - What to dial peers with, read at every dial
    /// * `transport` - The bounds and timers
    /// * `replication` - The groups' bounds
    /// * `on_event` - Where a link delivers what it learns
    /// * `builder` - How to ask the shard loop for a snapshot file
    /// * `stream_budget` - The node's byte budget every stream draws on, shared by every shard
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        map: MapCell,
        dial: BTreeMap<NodeId, DialOverride>,
        local: Rc<RefCell<Local>>,
        tls: PeerTlsHolder,
        transport: Transport,
        replication: Replication,
        on_event: Rc<dyn Fn(LinkEvent)>,
        builder: SnapshotBuilder,
        stream_budget: std::sync::Arc<StreamBudget>,
    ) -> Self {
        ShardNetwork {
            shared: Rc::new(Shared {
                holds: Rc::new(SnapshotHolds::default()),
                links: RefCell::new(HashMap::new()),
                next_id: Rc::new(Cell::new(1)),
                heard: RefCell::new(HashMap::new()),
                heard_members: RefCell::new(HashMap::new()),
                hop_silence: Cell::new(HOP_SILENCE),
                append_floor: Cell::new(DEFAULT_APPEND_FLOOR),
                bulk: RefCell::new(HashMap::new()),
                next_bulk: Cell::new(1),
                builder,
                replication,
                snapshots: RefCell::new(SnapshotStats::default()),
                stream_bytes: RefCell::new(HashMap::new()),
                appends: RefCell::new(HashMap::new()),
                rounds: RefCell::new(RoundStats::default()),
                apply_waits: RefCell::new(ApplyWaits::default()),
                limiter: stream_budget,
                map,
                dial,
                local,
                tls,
                transport,
                on_event,
            }),
        }
    }

    /// The holds on this shard's groups' snapshot builds, which every group's machine reads
    #[must_use]
    pub fn snapshot_holds(&self) -> Rc<SnapshotHolds> {
        self.shared.holds.clone()
    }

    /// Lift every hold whose member has been silent past the hop silence
    ///
    /// A member that answers nothing is not taking a snapshot, whatever the transfer that held
    /// for it is still waiting on: a send to a node killed mid-stream can wait out the whole
    /// transfer budget, minutes of a leader's log kept for nobody
    /// ([#185](../../../../docs/src/appendix/resolved/snapshot-outrun-by-purge.md)).
    pub fn release_silent_holds(&self) {
        let silence = self.hop_silence();
        for (group, member) in self.shared.holds.members() {
            // the same judgement a snapshot send makes before it cuts anything
            if self.member_silent_for(member, silence).is_some() {
                self.shared.holds.release(group, member);
            }
        }
    }

    /// The snapshot bytes this shard has sent one member of a group
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `target` - The member
    #[must_use]
    pub fn bytes_sent_to(&self, group: GroupId, target: ShardAddr) -> u64 {
        self.shared
            .stream_bytes
            .borrow()
            .get(&(group, target))
            .copied()
            .unwrap_or(0)
    }

    /// What the appends to a member of a group have come to so far
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `target` - The member
    #[must_use]
    pub fn appends_to(&self, group: GroupId, target: ShardAddr) -> AppendStats {
        self.shared
            .appends
            .borrow()
            .get(&(group, target))
            .cloned()
            .unwrap_or_default()
    }

    /// What the appends to each member came to, summed over every group this shard sent them for
    ///
    /// Carried by a replication report that was asked for, never a tick's, so the fixture can
    /// tell a cut member's retries carrying entries from those carrying none
    /// ([O221](../../../../docs/src/appendix/optimizations.md#o221-a-failing-members-append-reads-its-batch-of-entries-at-every-retry)).
    #[must_use]
    pub fn appends_by_member(&self) -> Vec<MemberAppends> {
        // summed by member, in member order, so a report reads the same every time
        let mut members: BTreeMap<ShardAddr, MemberAppends> = BTreeMap::new();
        for ((_, member), stats) in self.shared.appends.borrow().iter() {
            // a member's first group starts its sums
            let sums = members.entry(*member).or_insert_with(|| MemberAppends {
                member: *member,
                ..MemberAppends::default()
            });
            // and every group adds what its appends came to
            sums.sent += stats.sent;
            sums.data += stats.data;
            sums.entries += stats.entries;
            sums.failed += stats.failed;
        }
        members.into_values().collect()
    }

    /// Record one append to a member of a group, and what came of it
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `target` - The member
    /// * `entries` - How many entries it carried
    /// * `prev` - The index it was sent after, if any
    /// * `last` - The index of its last entry, if it carried any
    /// * `outcome` - What the member answered, or why nothing usable came back
    fn note_append(
        &self,
        group: GroupId,
        target: ShardAddr,
        entries: u64,
        prev: Option<u64>,
        last: Option<u64>,
        outcome: AppendOutcome,
    ) {
        let mut appends = self.shared.appends.borrow_mut();
        let stats = appends.entry((group, target)).or_default();
        // what was sent, telling a batch of entries from a heartbeat
        stats.sent += 1;
        stats.max_entries = stats.max_entries.max(entries);
        if entries > 0 {
            stats.data += 1;
            stats.entries += entries;
            stats.last_prev = prev;
        }
        // and what came of it
        match outcome {
            AppendOutcome::Matched => {
                stats.matched += 1;
                if entries > 0 {
                    stats.last_acked = last;
                    stats.highest_acked = stats.highest_acked.max(last);
                }
            }
            AppendOutcome::Conflict => stats.conflicts += 1,
            AppendOutcome::Failed(error) => {
                stats.failed += 1;
                stats.last_error = Some((error, Instant::now()));
            }
        }
    }

    /// The move a stream to a member of a group serves, if the map carries one
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `target` - The member
    #[must_use]
    pub fn transition_of(&self, group: GroupId, target: ShardAddr) -> Option<Uuid> {
        self.shared
            .map
            .get()
            .moves
            .iter()
            .find(|record| record.to == target && record.groups.contains_key(&group))
            .map(|record| record.op)
    }

    /// Get or open the bulk link to a peer node, for a snapshot stream
    ///
    /// A link that goes down forgets itself, so the next stream dials afresh: the link's own
    /// number is what it is forgotten by, since a transfer still holding an older link may
    /// see that one drop after a newer one was opened, and must not forget the newer one.
    ///
    /// # Arguments
    ///
    /// * `node` - The peer node
    pub fn bulk_link(&self, node: NodeId) -> Option<Rc<peer::Link>> {
        let entry = self.addr_of(node)?;
        if let Some((_, link)) = self.shared.bulk.borrow().get(&node) {
            if *link.target() == entry && !link.is_closed() {
                return Some(link.clone());
            }
        }
        let on_event = self.shared.on_event.clone();
        let id = self.shared.next_bulk.get();
        self.shared.next_bulk.set(id.wrapping_add(1));
        let shared = Rc::downgrade(&self.shared);
        let link = Rc::new(peer::Link::spawn(
            Lane::Bulk,
            None,
            entry,
            self.shared.local.clone(),
            &self.shared.transport,
            self.shared.tls.clone(),
            move |event| {
                // this link going down forgets this link, and no other
                if let LinkEvent::Down { node, .. } = &event {
                    if let Some(shared) = shared.upgrade() {
                        let mut bulk = shared.bulk.borrow_mut();
                        if bulk.get(node).is_some_and(|(held, _)| *held == id) {
                            bulk.remove(node);
                        }
                    }
                }
                on_event(event);
            },
        ));
        self.shared
            .bulk
            .borrow_mut()
            .insert(node, (id, link.clone()));
        Some(link)
    }

    /// What this shard's transfers have done, as the sender
    #[must_use]
    pub fn snapshot_stats(&self) -> SnapshotStats {
        *self.shared.snapshots.borrow()
    }

    /// How long this shard's strong reads waited for their barriers, and its empty appends took
    /// to be answered and to answer, so far ([F99](../../../../docs/src/features/strong-read-rounds.md))
    #[must_use]
    pub fn round_stats(&self) -> RoundStats {
        self.shared.rounds.borrow().clone()
    }

    /// How long this shard's committed writes waited for its own copies to apply them, and how
    /// each wait ended, so far (item 291)
    #[must_use]
    pub fn apply_waits(&self) -> ApplyWaits {
        self.shared.apply_waits.borrow().clone()
    }

    /// Count one committed write's wait for this shard's own copy to apply it
    ///
    /// # Arguments
    ///
    /// * `wait` - How long the write waited, from its commit to its answer
    /// * `end` - How the wait ended
    pub fn note_apply_wait(&self, wait: Duration, end: ApplyWaitEnd) {
        self.shared.apply_waits.borrow_mut().record(wait, end);
    }

    /// Whether a strong read on a group this shard leads is served inside the leader's lease,
    /// without a round ([F100](../../../../docs/src/features/lease-reads.md))
    #[must_use]
    pub fn lease_reads(&self) -> bool {
        self.shared.replication.lease_reads
    }

    /// Count how long one strong read waited for its barriers
    ///
    /// # Arguments
    ///
    /// * `wait` - How long the read waited for them, together
    pub fn note_barrier(&self, wait: Duration) {
        RoundStats::record(&mut self.shared.rounds.borrow_mut().barriers, wait);
    }

    /// Count one strong read's barrier this shard obtained as its group's leader, by how it was
    /// obtained (item 302)
    ///
    /// # Arguments
    ///
    /// * `by_lease` - Whether it was obtained inside the leader's lease, with no round
    pub fn note_leader_barrier(&self, by_lease: bool) {
        let mut rounds = self.shared.rounds.borrow_mut();
        // a count of each way, never a wait
        if by_lease {
            rounds.by_lease = rounds.by_lease.saturating_add(1);
        } else {
            rounds.by_round = rounds.by_round.saturating_add(1);
        }
    }

    /// Count how long one empty append this shard sent took to be answered
    ///
    /// # Arguments
    ///
    /// * `wait` - From its send to its answer
    pub fn note_round_sent(&self, wait: Duration) {
        RoundStats::record(&mut self.shared.rounds.borrow_mut().sent, wait);
    }

    /// Count how long this shard took to answer one empty append
    ///
    /// # Arguments
    ///
    /// * `wait` - From the append's arrival to its answer
    pub fn note_round_answered(&self, wait: Duration) {
        RoundStats::record(&mut self.shared.rounds.borrow_mut().answered, wait);
    }

    /// Ask the shard loop for a snapshot file of a group, at a boundary at least this high
    ///
    /// A file the loop holds is answered while it is at or past `at_least` and the log still
    /// holds what follows it; a cut already in flight can land below `at_least`, and is asked
    /// past again ([O71](../../../../docs/src/appendix/optimizations.md#o71-a-held-snapshot-is-cut-again-whenever-the-checkpoint-moves)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `at_least` - The lowest boundary the caller can use, or zero for any
    pub async fn build(&self, group: GroupId, at_least: u64) -> Result<Rc<BuiltSnapshot>, String> {
        // a few tries, since a cut asked for before ours may be the one that answers first
        let mut built = None;
        for _ in 0..3 {
            let (tx, rx) = oneshot::channel();
            (self.shared.builder)(group, at_least, tx);
            let answer = rx.await.unwrap_or_else(|_| {
                Err("the shard loop dropped the snapshot request".to_string())
            })?;
            if answer.manifest.boundary.index >= at_least {
                return Ok(answer);
            }
            built = Some(answer);
        }
        let boundary = built.map_or(0, |built| built.manifest.boundary.index);
        Err(format!(
            "every cut of group {group} landed at {boundary}, below the {at_least} asked for"
        ))
    }

    /// Where to dial a member, from the map and this node's overrides
    ///
    /// # Arguments
    ///
    /// * `node` - The member
    fn addr_of(&self, node: NodeId) -> Option<PeerAddr> {
        let mut entry = self.shared.map.get().peer_addr(node)?;
        if let Some(target) = self.shared.dial.get(&node) {
            if let Some(control) = &target.control {
                entry.control.clone_from(control);
            }
            if let Some(data) = &target.data {
                entry.data.clone_from(data);
            }
        }
        Some(entry)
    }

    /// Get or open the link to a member, a slot on a peer node
    ///
    /// A link to an address the member's node no longer advertises is dropped and dialled
    /// afresh. One still answering the RPCs it carried before is harmless: its answers are
    /// routed to the link that replaced it, whose RPCs have ids of their own.
    ///
    /// # Arguments
    ///
    /// * `member` - The member
    pub fn link(&self, member: ShardAddr) -> Option<Rc<ReplicationLink>> {
        let entry = self.addr_of(member.node)?;
        if let Some(link) = self.shared.links.borrow().get(&member) {
            if *link.link.target() == entry {
                return Some(link.clone());
            }
        }
        let on_event = self.shared.on_event.clone();
        // the network itself, which the link's answers reach without the shard loop
        let shared = Rc::downgrade(&self.shared);
        let link = Rc::new(ReplicationLink::new(
            member.shard,
            self.shared.next_id.clone(),
            entry,
            self.shared.local.clone(),
            &self.shared.transport,
            self.shared.tls.clone(),
            move |event| {
                // an answer reaches the request it answers from the link's own task, never from
                // behind the shard loop's queue: a burst of client queries there held a leader's
                // answers to its own appends until its lease lapsed (item 284)
                if let LinkEvent::Frame {
                    node,
                    slot: Some(slot),
                    head,
                    payload,
                    ..
                } = &event
                {
                    if let Some(shared) = shared.upgrade() {
                        ShardNetwork { shared }.answered(ShardAddr::new(*node, *slot), head, payload.to_vec());
                        return;
                    }
                }
                // what else it learns, its drop among it, the loop acts on
                on_event(event);
            },
        ));
        self.shared.links.borrow_mut().insert(member, link.clone());
        Some(link)
    }

    /// Set the silence a hop is refused after from the failover base the groups run at
    ///
    /// A group heartbeats its followers every tenth of the base, so three heartbeats is a tenth
    /// of that times three; a long base must not make a healthy leader look silent.
    ///
    /// # Arguments
    ///
    /// * `failover_ms` - The base, in milliseconds
    pub fn set_failover_base(&self, failover_ms: u64) {
        let heartbeats =
            Duration::from_millis(failover_ms.saturating_mul(HOP_SILENCE_HEARTBEATS) / 10);
        self.shared.hop_silence.set(heartbeats.max(HOP_SILENCE));
        // an append waits at least the election timeout's lower bound, the base itself
        self.shared
            .append_floor
            .set(Duration::from_millis(failover_ms.max(100)));
    }

    /// The least an append or a heartbeat waits for its answer
    #[must_use]
    pub fn append_floor(&self) -> Duration {
        self.shared.append_floor.get()
    }

    /// The silence after which a write is not hopped to a peer
    #[must_use]
    pub fn hop_silence(&self) -> Duration {
        self.shared.hop_silence.get()
    }

    /// Note that a peer node was just heard from over the replication lane
    ///
    /// # Arguments
    ///
    /// * `node` - The peer
    pub fn heard_from(&self, node: NodeId) {
        self.shared.heard.borrow_mut().insert(node, Instant::now());
    }

    /// Note that a member was just heard from over the replication lane: a request it sent for a
    /// group this shard hosts, or an answer to one of this shard's (item 284)
    ///
    /// # Arguments
    ///
    /// * `member` - The member
    pub fn heard_from_member(&self, member: ShardAddr) {
        self.shared.heard_members.borrow_mut().insert(member, Instant::now());
    }

    /// What this shard last heard from a member and from its node, which a hop given up or refused
    /// for silence says: a member that sent a moment ago was slow to answer, and one that sent
    /// nothing for as long was cut off or stopped (item 284)
    ///
    /// # Arguments
    ///
    /// * `member` - The member
    #[must_use]
    pub fn heard_of(&self, member: ShardAddr) -> String {
        // how long ago, or never
        let ago = |at: Option<Instant>| {
            at.map_or_else(|| "never".to_string(), |at| format!("{:?} ago", at.elapsed()))
        };
        let sent = ago(self.shared.heard_members.borrow().get(&member).copied());
        let node = ago(self.shared.heard.borrow().get(&member.node).copied());
        format!("the member last sent {sent}, its node {node}")
    }

    /// Whether a member has said nothing over the replication lane for `after`, or never has
    ///
    /// # Arguments
    ///
    /// * `member` - The member
    /// * `after` - How long it has to have said nothing
    #[must_use]
    fn member_quiet_for(&self, member: ShardAddr, after: Duration) -> bool {
        self.shared
            .heard_members
            .borrow()
            .get(&member)
            .is_none_or(|heard| heard.elapsed() >= after)
    }

    /// How long a peer node has been silent, if it was heard from before and not for `after`
    ///
    /// # Arguments
    ///
    /// * `node` - The peer
    /// * `after` - How long silence has to last to count
    #[must_use]
    pub fn silent_for(&self, node: NodeId, after: Duration) -> Option<Duration> {
        self.shared
            .heard
            .borrow()
            .get(&node)
            .map(|heard| heard.elapsed())
            .filter(|silent| *silent >= after)
    }

    /// How long a member has been silent on the replication lane, if it has been for `after`
    ///
    /// Silent any of three ways:
    /// - this shard's own requests over its link to the member unanswered for that long, while
    ///   the member itself has sent nothing for that long either: a member that goes on sending,
    ///   a leader its appends and heartbeats, is alive and only slow to answer, and a write
    ///   hopped to it waits for its answer or its deadline (item 284, item 215);
    /// - nothing at all heard from the member's node for that long;
    /// - the kernel saying the path to the member's node is cut off, on any link to that node
    ///   whose requests have waited past [`peer::KERNEL_SILENCE`].
    ///
    /// A member never heard from and with nothing outstanding is not silent
    /// ([Resolved #143](../../../../docs/src/appendix/resolved/silent-partition-hops.md)).
    ///
    /// The member's own link is the queue an RPC to it waits in, so its silence is judged there
    /// and not over every link to its node: one busy link
    /// ([item 215](../../../../docs/src/appendix/known-issues.md#215-a-replication-lane-busy-with-wide-rows-is-judged-silent-and-refuses-forwarded-writes))
    /// does not make every slot of its node silent, and a wedged slot is not hidden by its
    /// node's others. The kernel's verdict is about the path every link to the node shares, so
    /// it counts from any of them ([F84](../../../../docs/src/features/replication-lane-handoff.md)).
    /// Asking never dials a link.
    ///
    /// # Arguments
    ///
    /// * `member` - The member
    /// * `after` - How long silence has to last to count
    #[must_use]
    pub fn member_silent_for(&self, member: ShardAddr, after: Duration) -> Option<Duration> {
        let links = self.shared.links.borrow();
        // the member's own link, if this shard holds one, unanswered that long while the member
        // has sent nothing for as long either: one that goes on sending is alive (item 284)
        let unanswered = links
            .get(&member)
            .and_then(|link| link.unanswered_for(after))
            .filter(|_| self.member_quiet_for(member, after));
        // the kernel's word on the path to its node, from any link that has asked it, the
        // member's own among them: what a path cut one way says, whatever comes the other
        let cut = || {
            links
                .iter()
                .filter(|(addr, _)| addr.node == member.node)
                .find_map(|(_, link)| link.kernel_cut())
        };
        unanswered
            .or_else(cut)
            .or_else(|| self.silent_for(member.node, after))
    }

    /// Complete the RPC a response frame from a member answers
    ///
    /// # Arguments
    ///
    /// * `member` - The member whose link the answer came in on
    /// * `head` - The response's head
    /// * `payload` - Its payload
    pub fn answered(&self, member: ShardAddr, head: &[u8], payload: Vec<u8>) {
        // an answer is the peer speaking, its node and the member itself
        self.heard_from(member.node);
        self.heard_from_member(member);
        let Ok(raw) = <[u8; REPLICATE_RESPONSE_HEAD_LEN]>::try_from(head) else {
            return;
        };
        let head = ReplicateResponseHead::decode(&raw);
        if let Some(link) = self.shared.links.borrow().get(&member) {
            link.answered(&head, payload);
        }
    }

    /// Fail every RPC in flight to a member, because its link dropped
    ///
    /// # Arguments
    ///
    /// * `member` - The member whose link dropped
    /// * `reason` - Why
    /// * `unsent` - Every frame the link never wrote, which are failed as definite non-answers
    pub fn down(&self, member: ShardAddr, reason: &str, unsent: &[FrameKey]) {
        if let Some(link) = self.shared.links.borrow().get(&member) {
            link.down(reason, unsent);
        }
    }

    /// The bounds and timers
    #[must_use]
    pub fn transport(&self) -> &Transport {
        &self.shared.transport
    }

    /// What every link looks like from outside
    #[must_use]
    pub fn views(&self) -> Vec<LinkView> {
        self.shared
            .links
            .borrow()
            .values()
            .map(|link| link.view())
            .collect()
    }

    /// Whether this shard can reach nobody over the replication lane
    ///
    /// True when the shard has dialled at least one peer and none of its links is up. A group
    /// on such a shard has no election to win and stops standing for one
    /// ([Resolved #106](../../../../docs/src/appendix/resolved/isolated-member-term-inflation.md)).
    #[must_use]
    pub fn is_isolated(&self) -> bool {
        let links = self.shared.links.borrow();
        // a shard with no link yet has nobody to be cut off from
        !links.is_empty() && links.values().all(|link| !link.link.is_up())
    }

    /// This node's identity
    #[must_use]
    pub fn local_node(&self) -> NodeId {
        self.shared.local.borrow().node
    }
}

/// The least silence from a peer after which a write is not hopped to it
///
/// A second: a leader replicating to anyone answers something several times in that long, and
/// one that answers nothing is cut off or stopped. The failover base raises it to three of the
/// groups' heartbeats, a second and a half at the default base (`ShardNetwork::set_failover_base`).
/// It was two seconds and four heartbeats until the lab showed a silent partition holding every
/// pipelined client for those two seconds
/// ([Resolved #143](../../../../docs/src/appendix/resolved/silent-partition-hops.md)).
const HOP_SILENCE: Duration = Duration::from_secs(1);

/// How many of the groups' heartbeats a peer may miss before it is taken as silent
const HOP_SILENCE_HEARTBEATS: u64 = 3;

/// How often a request waiting on a peer asks whether the peer has fallen silent
const SILENCE_POLL: Duration = Duration::from_millis(100);

/// The least an append waits for its answer before the failover base is known
const DEFAULT_APPEND_FLOOR: Duration = Duration::from_secs(1);

/// The most a forwarded proposal holds back from the leader's budget for its answer's trip home
const HOP_MARGIN: Duration = Duration::from_millis(250);

/// How long a leader is told it has for a proposal the forwarder waits `remaining` for
///
/// A tenth of what is left, never more than [`HOP_MARGIN`], is kept back for the answer to
/// travel home, so a leader that did not commit in time says so before the forwarder's own
/// timer fires. With the whole budget handed on, the two timers were the same and the
/// forwarder's always won: a leader that was up and answering reached the client as "the
/// replication rpc timed out" ([Resolved #128](../../../../docs/src/appendix/resolved/hop-deadline-margin.md)).
///
/// # Arguments
///
/// * `remaining` - How long the forwarder will wait for the leader's answer
#[must_use]
pub fn hop_budget(remaining: Duration) -> Duration {
    // a tenth of the budget, capped, so a short deadline is not eaten by a fixed margin
    let margin = (remaining / 10).min(HOP_MARGIN);
    remaining.saturating_sub(margin)
}

/// The network to one member on one node, which a group's peer wraps
pub struct ShardPeer {
    /// Who it reaches
    target: ShardAddr,
    /// The network, whose link to the member's node this uses
    network: ShardNetwork,
}

impl ShardPeer {
    /// A peer to a member over a network
    ///
    /// # Arguments
    ///
    /// * `target` - The member
    /// * `network` - The shard's network
    #[must_use]
    pub fn new(target: ShardAddr, network: ShardNetwork) -> Self {
        ShardPeer { target, network }
    }

    /// Send a proposal to the member and wait for its answer
    ///
    /// The member is told [`hop_budget`] of `deadline`, so a leader that cannot commit in time
    /// answers why before this side gives up on it.
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `payload` - The command's bytes
    /// * `deadline` - How long to wait
    ///
    /// # Errors
    ///
    /// Says whether the peer refused it or could not be reached.
    pub async fn propose(
        &self,
        group: GroupId,
        payload: Vec<u8>,
        deadline: Duration,
    ) -> Result<Vec<u8>, RpcFailure> {
        // the member is told less than this side waits, so its answer arrives before our timer
        let Some(link) = self.network.link(self.target) else {
            return Err(RpcFailure::Unreachable(format!(
                "{} is not a member the map knows",
                self.target.node
            )));
        };
        // a leader that has answered nothing for a while is not handed a write to wait on:
        // the refusal is definite, since nothing was sent, and the caller retries elsewhere
        // rather than holding the write for its whole deadline. silent either way counts: this
        // shard's own requests unanswered, or the leader's heartbeats to this follower stopped
        // ([Resolved #143](../../../../docs/src/appendix/resolved/silent-partition-hops.md))
        if let Some(silent) = self.silent() {
            return Err(RpcFailure::NotSent(format!(
                "{} has answered nothing on the replication lane for {silent:?}; the write was not sent ({})",
                self.target.node,
                self.network.heard_of(self.target)
            )));
        }
        // and a write already sent to a leader that falls silent is not waited on for its
        // whole deadline: the client's window would fill with such writes and send nothing
        // else, reads included, until each timed out
        link.rpc_watched(
            ReplicateKind::Propose,
            group,
            None,
            payload,
            hop_budget(deadline),
            deadline,
            || self.silent(),
        )
        .await
        // a hop given up says what the member last sent, which tells a slow one from one gone
        .map_err(|failure| match failure {
            RpcFailure::Unreachable(why) => {
                RpcFailure::Unreachable(format!("{why} ({})", self.network.heard_of(self.target)))
            }
            other => other,
        })
    }

    /// How long the member has been silent on the replication lane, once that is past the hop
    /// silence: this shard's own requests on its link unanswered, the kernel saying the path to
    /// its node is cut off, or nothing heard from its node at all
    fn silent(&self) -> Option<Duration> {
        let silence = self.network.hop_silence();
        self.network.member_silent_for(self.target, silence)
    }

    /// Ask the member, which should be the group's leader, for a read barrier
    ///
    /// The answer is the leader's read log id once a heartbeat round has confirmed its term,
    /// or a hint at who leads instead ([F41](../../../../docs/src/features/read-consistency.md)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `deadline` - How long to wait
    ///
    /// # Errors
    ///
    /// Says whether the peer refused it or could not be reached.
    pub async fn read_barrier(
        &self,
        group: GroupId,
        deadline: Duration,
    ) -> Result<Vec<u8>, RpcFailure> {
        let Some(link) = self.network.link(self.target) else {
            return Err(RpcFailure::Unreachable(format!(
                "{} is not a member the map knows",
                self.target.node
            )));
        };
        // a leader that has answered nothing for a while cannot complete a heartbeat round
        // either: the read is answered now, retriably, rather than held for its deadline
        // ([Resolved #143](../../../../docs/src/appendix/resolved/silent-partition-hops.md))
        if let Some(silent) = self.silent() {
            return Err(RpcFailure::Unreachable(format!(
                "{} has answered nothing on the replication lane for {silent:?}; no barrier was asked",
                self.target.node
            )));
        }
        link.rpc_watched(
            ReplicateKind::ReadBarrier,
            group,
            None,
            Vec::new(),
            deadline,
            deadline,
            || self.silent(),
        )
        .await
    }

    /// Ask the member for its canonical digest of the group at a scrub
    ///
    /// The answer is a `DigestAnswer`: pending until the member's cut has been read, then the
    /// report ([F44](../../../../docs/src/features/repair.md)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `op` - The operation whose scrub the digest is of
    /// * `deadline` - How long to wait
    ///
    /// # Errors
    ///
    /// Says whether the peer refused it or could not be reached.
    pub async fn digest(
        &self,
        group: GroupId,
        op: uuid::Uuid,
        deadline: Duration,
    ) -> Result<Vec<u8>, RpcFailure> {
        self.rpc(
            ReplicateKind::Digest,
            group,
            op.into_bytes().to_vec(),
            deadline,
        )
        .await
    }

    /// Tell the member what to do with its copy's quarantine
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `action` - The action, serialized
    /// * `deadline` - How long to wait
    ///
    /// # Errors
    ///
    /// Says whether the peer refused it or could not be reached.
    pub async fn quarantine(
        &self,
        group: GroupId,
        action: Vec<u8>,
        deadline: Duration,
    ) -> Result<Vec<u8>, RpcFailure> {
        self.rpc(ReplicateKind::Quarantine, group, action, deadline)
            .await
    }

    /// Ask the member how far it has applied a group's log
    ///
    /// The move's activation barrier: the answer is the index the member's own apply has
    /// passed ([F45](../../../../docs/src/features/replica-migration.md)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `op` - The move
    /// * `index` - The index asked about
    /// * `deadline` - How long to wait
    ///
    /// # Errors
    ///
    /// Says whether the peer refused it or could not be reached.
    pub async fn applied(
        &self,
        group: GroupId,
        op: uuid::Uuid,
        index: u64,
        deadline: Duration,
    ) -> Result<u64, RpcFailure> {
        let payload = postcard::to_allocvec(&(op, index))
            .map_err(|error| RpcFailure::NotSent(error.to_string()))?;
        let bytes = self
            .rpc(ReplicateKind::Applied, group, payload, deadline)
            .await?;
        postcard::from_bytes::<u64>(&bytes)
            .map_err(|error| RpcFailure::Remote(format!("decoding an applied answer: {error}")))
    }

    /// Ask the member, the group's leader, for some placement groups' state as a linearizable read
    ///
    /// The answer is a `PlacementAnswer` ([F88](../../../../docs/src/features/recovery-and-moves.md)).
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `keys` - The placement groups
    /// * `deadline` - How long to wait
    ///
    /// # Errors
    ///
    /// Says whether the peer refused it or could not be reached.
    pub async fn placement(
        &self,
        group: GroupId,
        keys: &[crate::shared::placement_state::PgKey],
        deadline: Duration,
    ) -> Result<Vec<u8>, RpcFailure> {
        let payload = postcard::to_allocvec(keys)
            .map_err(|error| RpcFailure::NotSent(format!("encoding a placement read: {error}")))?;
        self.rpc(ReplicateKind::Placement, group, payload, deadline)
            .await
    }

    /// Ask the member whether it may take a group's lead now
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `deadline` - How long to wait
    ///
    /// # Errors
    ///
    /// Says whether the peer refused it or could not be reached.
    pub async fn may_lead(&self, group: GroupId, deadline: Duration) -> Result<bool, RpcFailure> {
        let bytes = self
            .rpc(ReplicateKind::MayLead, group, Vec::new(), deadline)
            .await?;
        postcard::from_bytes::<bool>(&bytes)
            .map_err(|error| RpcFailure::Remote(format!("decoding a may-lead answer: {error}")))
    }

    /// Ask the member whether its retired copy of a group is gone
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `deadline` - How long to wait
    ///
    /// # Errors
    ///
    /// Says whether the peer refused it or could not be reached.
    pub async fn retired(&self, group: GroupId, deadline: Duration) -> Result<bool, RpcFailure> {
        let bytes = self
            .rpc(ReplicateKind::Retired, group, Vec::new(), deadline)
            .await?;
        postcard::from_bytes::<bool>(&bytes)
            .map_err(|error| RpcFailure::Remote(format!("decoding a retired answer: {error}")))
    }

    /// Turn a link error into openraft's retriable unreachable
    ///
    /// # Arguments
    ///
    /// * `failure` - What went wrong
    fn unreachable(failure: RpcFailure) -> RPCError<DataConfig> {
        RPCError::Unreachable(Unreachable::new(&LinkFailed {
            msg: failure.to_string(),
        }))
    }

    /// Send a snapshot RPC, trying again after a lost link until the transfer's deadline
    ///
    /// A replication RPC fails the moment its link drops, which a proposal wants; a snapshot
    /// transfer is measured in its own deadline and a lane cut for a moment is what the
    /// resume offset exists for, so the begin and the end are sent again after a short wait
    /// rather than failing the transfer ([F43](../../../../docs/src/features/node-recovery.md)).
    /// A refusal the peer answered is not retried.
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `rpc` - The RPC, encoded afresh at the link's version on every attempt
    /// * `started` - When the transfer started
    /// * `deadline` - How long it may take in all
    async fn snapshot_rpc_until(
        &self,
        group: GroupId,
        rpc: &SnapshotRpc,
        started: Instant,
        deadline: Duration,
    ) -> Result<Vec<u8>, StreamingError<DataConfig>> {
        loop {
            let remaining = deadline.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(unreachable(
                    "the snapshot transfer ran out of time".to_string(),
                ));
            }
            // the link may have come back at another version since the last attempt, so the
            // body is encoded at what it speaks now and the frame names that version
            // ([F48](../../../../docs/src/features/rolling-compatibility.md))
            let Some(link) = self.network.link(self.target) else {
                return Err(unreachable(format!(
                    "{} is not a member the map knows",
                    self.target.node
                )));
            };
            let version = link.wire_version();
            let payload = rpc.encode_at(version).map_err(|error| {
                unreachable(format!(
                    "encoding a snapshot rpc at wire version {version}: {error}"
                ))
            })?;
            let sent = link
                .rpc_at(
                    ReplicateKind::Snapshot,
                    group,
                    Some(version),
                    payload,
                    remaining,
                )
                .await;
            match sent {
                Ok(answer) => return Ok(answer),
                Err(RpcFailure::Remote(msg)) => {
                    return Err(unreachable(format!("the peer refused the rpc: {msg}")))
                }
                // a lost link: wait for it to come back and ask again
                Err(RpcFailure::NotSent(_) | RpcFailure::Unreachable(_)) => {
                    glommio::timer::sleep(SNAPSHOT_RPC_RETRY).await;
                }
            }
        }
    }

    /// Send one RPC to the member and wait for its answer
    ///
    /// # Arguments
    ///
    /// * `kind` - Which RPC this is
    /// * `group` - The group
    /// * `payload` - Its serialized request
    /// * `deadline` - How long to wait
    async fn rpc(
        &self,
        kind: ReplicateKind,
        group: GroupId,
        payload: Vec<u8>,
        deadline: Duration,
    ) -> Result<Vec<u8>, RpcFailure> {
        let Some(link) = self.network.link(self.target) else {
            return Err(RpcFailure::Unreachable(format!(
                "{} is not a member the map knows",
                self.target.node
            )));
        };
        link.rpc(kind, group, payload, deadline).await
    }
}

/// The factory one group hands openraft: every peer it builds carries the group's identity
///
/// openraft's RPCs do not name a group, since a `Raft` is one group; the frame does, and the
/// group is what the peer's listener routes by. So the factory is per group over the shard's
/// one network, and a peer it builds knows which group it speaks for.
pub struct GroupNetwork {
    /// The group every peer this factory hands out belongs to
    pub group: GroupId,
    /// The shard's network
    pub network: ShardNetwork,
}

impl RaftNetworkFactory<DataConfig> for GroupNetwork {
    type Network = GroupPeer;

    /// A client for a member, over the link to its node, for this group
    async fn new_client(&mut self, target: ShardAddr, _node: &ShardAddr) -> Self::Network {
        GroupPeer {
            group: self.group,
            peer: ShardPeer {
                target,
                network: self.network.clone(),
            },
            snapshots: false,
        }
    }

    /// A client a snapshot is sent to a member through, which keeps openraft's own backoff
    async fn new_snapshot_client(&mut self, target: ShardAddr, _node: &ShardAddr) -> Self::Network {
        GroupPeer {
            group: self.group,
            peer: ShardPeer {
                target,
                network: self.network.clone(),
            },
            snapshots: true,
        }
    }
}

/// What the appends to one member of one group have come to
///
/// Kept per group and member by the shard network, and logged by a move whose destination
/// makes no progress, so a stalled catch-up says whether its appends are sent, answered,
/// conflicting or failing, and why ([Resolved #174](../../../../docs/src/appendix/resolved/snapshot-cut-queue.md)).
#[derive(Debug, Clone, Default)]
pub struct AppendStats {
    /// Appends sent
    pub sent: u64,
    /// Appends the member accepted
    pub matched: u64,
    /// Appends the member answered with a conflict, as a probe for a new member is
    pub conflicts: u64,
    /// Appends that brought back nothing openraft could use: not sent, timed out or refused
    pub failed: u64,
    /// The most entries one append carried
    pub max_entries: u64,
    /// Appends that carried entries, rather than a heartbeat's none
    pub data: u64,
    /// The entries those appends carried together, each read from the log before it was sent
    pub entries: u64,
    /// The index the last append carrying entries was sent after
    pub last_prev: Option<u64>,
    /// The last index of the last append carrying entries the member accepted
    pub last_acked: Option<u64>,
    /// The highest index any accepted append carried
    pub highest_acked: Option<u64>,
    /// The last failure, and when it happened
    pub last_error: Option<(String, Instant)>,
}

/// What one append came to, for the counts
enum AppendOutcome {
    /// The member accepted it
    Matched,
    /// The member's log did not match at the index it was sent after
    Conflict,
    /// Nothing usable came back, and why
    Failed(String),
}

/// The network to one member of one particular group
pub struct GroupPeer {
    /// The group
    group: GroupId,
    /// The peer
    peer: ShardPeer,
    /// Whether snapshots are sent through this peer, whose retries keep openraft's own backoff
    snapshots: bool,
}

impl RaftNetworkV2<DataConfig> for GroupPeer {
    type SnapshotData = SnapshotData;

    /// How long replication to a failing member waits before it tries again
    ///
    /// The appends wait openraft's own backoff, doubling from 200 ms to a second, except while
    /// the retention sweep's forced snapshot and purge of this group are in flight. Then they
    /// wait a heartbeat interval, a tenth of the failover base and never under 10 ms. openraft
    /// sleeps the backoff after the leader has counted the append's range as in flight, which
    /// holds back every purge into that range until the append fails. So at openraft's pace a cut
    /// member held a leader's forced purge, and its sealed WAL past `retained_bytes`, for seconds
    /// ([item 464](../../../../docs/src/appendix/resolved/cut-member-holds-forced-purge.md)).
    /// A retry sleeps first and, while the backoff holds, sends the member's matching point
    /// alone, an append with no entries that reads nothing from the log; an answer from the
    /// member clears the backoff, and the batch is read and sent after it
    /// ([O221](../../../../docs/src/appendix/optimizations.md#o221-a-failing-members-append-reads-its-batch-of-entries-at-every-retry)).
    /// The heartbeat's pace is still kept to the moments a forced purge waits on it, since each
    /// retry that fails is reported to the group's engine, which sends its task the range again.
    /// The member's link already redials at its floor for the heartbeats, so those retries add no
    /// dial.
    ///
    /// A snapshot peer keeps openraft's backoff. Each retry of a failed transfer asks the shard
    /// loop for a cut and asks the receiver to begin, and a busy receiver is asked again only
    /// once the backoff has passed (item 257).
    fn backoff(&self) -> Option<Backoff> {
        // a snapshot's retries are openraft's
        if self.snapshots {
            return None;
        }
        // a tenth of the failover base, as the groups' heartbeats are, never under 10 ms
        let heartbeat = (self.peer.network.append_floor() / 10).max(Duration::from_millis(10));
        // openraft's own pace, the groups' configuration's, which a forced purge interrupts
        // without moving it on
        let mut usual = Config::default().build_backoff();
        let holds = self.peer.network.snapshot_holds();
        let group = self.group;
        Some(Backoff::new(std::iter::from_fn(move || {
            // each retry's wait judged as it is taken: a force that began during a wait
            // shortens the next
            if holds.forcing(group) {
                Some(heartbeat)
            } else {
                usual.next()
            }
        })))
    }

    /// Append entries: serialize, send, deserialize the response
    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<DataConfig>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<DataConfig>, RPCError<DataConfig>> {
        // what this append is, for the counts a stalled move reports
        let entries = rpc.entries.len() as u64;
        let prev = rpc.prev_log_id.as_ref().map(|log_id| log_id.index);
        let last = rpc.entries.last().map(|entry| entry.log_id.index);
        let network = self.peer.network.clone();
        let (group, target) = (self.group, self.peer.target);
        // when it left, so an empty one's answer is timed: a strong read's round or a heartbeat (F99)
        let sent_at = Instant::now();
        let result = self.send_append(rpc, option).await;
        if entries == 0 && result.is_ok() {
            network.note_round_sent(sent_at.elapsed());
        }
        // count it, as matched, conflicting or failed
        let outcome = match &result {
            Ok(AppendEntriesResponse::Conflict) => AppendOutcome::Conflict,
            Ok(_) => AppendOutcome::Matched,
            Err(error) => AppendOutcome::Failed(error.to_string()),
        };
        network.note_append(group, target, entries, prev, last, outcome);
        result
    }

    /// Vote: serialize, send, deserialize the response
    async fn vote(
        &mut self,
        rpc: VoteRequest<DataConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<DataConfig>, RPCError<DataConfig>> {
        let payload = postcard::to_allocvec(&rpc).map_err(|error| {
            ShardPeer::unreachable(RpcFailure::Unreachable(format!("encoding vote: {error}")))
        })?;
        let answer = self
            .peer
            .rpc(ReplicateKind::Vote, self.group, payload, option.hard_ttl())
            .await
            .map_err(ShardPeer::unreachable)?;
        postcard::from_bytes(&answer).map_err(|error| {
            ShardPeer::unreachable(RpcFailure::Unreachable(format!("decoding vote: {error}")))
        })
    }

    /// Ask the member whether it would grant a vote at the next term, without it moving its term
    ///
    /// A member whose build does not answer pre-votes is granted locally, which is openraft's
    /// own default and what the election did before pre-vote was on; one that cannot be reached
    /// is an error, never a grant, or a node cut off from every peer would grant itself a
    /// quorum and stand at a new term anyway
    /// ([Resolved #144](../../../../docs/src/appendix/resolved/post-heal-elections.md)).
    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<DataConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<DataConfig>, RPCError<DataConfig>> {
        // whether the member's build answers a pre-vote, judged on the link it would go over
        let answers = self
            .peer
            .network
            .link(self.peer.target)
            .and_then(|link| link.answers_pre_votes());
        match answers {
            // up with an older build: grant, as openraft does for a network without pre-vote
            Some(false) => return Ok(VoteResponse::new(rpc.vote, None, true)),
            // up with a peer that answers them, or not up: ask it. a link dials only for a frame,
            // so refusing over a link that is down sent nothing, and on a cluster with nothing
            // else to say to that peer the link never came up and the group never elected
            // ([Resolved #173](../../../../docs/src/appendix/resolved/idle-pre-vote-links.md)).
            // a peer that cannot be reached still answers an error, never a grant, and an older
            // build refuses the kind once, after which the link is up and says what it speaks
            Some(true) | None => (),
        }
        let payload = postcard::to_allocvec(&rpc).map_err(|error| {
            ShardPeer::unreachable(RpcFailure::NotSent(format!("encoding pre_vote: {error}")))
        })?;
        let answer = self
            .peer
            .rpc(
                ReplicateKind::PreVote,
                self.group,
                payload,
                option.hard_ttl(),
            )
            .await
            .map_err(ShardPeer::unreachable)?;
        postcard::from_bytes(&answer).map_err(|error| {
            ShardPeer::unreachable(RpcFailure::Unreachable(format!(
                "decoding pre_vote: {error}"
            )))
        })
    }

    /// Tell the member the lead is being handed to it, or to another
    ///
    /// The library's transfer message on the lane: the member named elects at once if its
    /// log is up to date, so the lead moves before the old leader's lease lapses
    /// ([F45](../../../../docs/src/features/replica-migration.md)).
    async fn transfer_leader(
        &mut self,
        req: openraft::raft::TransferLeaderRequest<DataConfig>,
        option: RPCOption,
    ) -> Result<openraft::raft::TransferLeaderResponse<DataConfig>, RPCError<DataConfig>> {
        let payload = postcard::to_allocvec(&req).map_err(|error| {
            ShardPeer::unreachable(RpcFailure::NotSent(format!(
                "encoding transfer_leader: {error}"
            )))
        })?;
        let answer = self
            .peer
            .rpc(
                ReplicateKind::TransferLeader,
                self.group,
                payload,
                option.hard_ttl(),
            )
            .await
            .map_err(ShardPeer::unreachable)?;
        postcard::from_bytes(&answer).map_err(|error| {
            ShardPeer::unreachable(RpcFailure::Unreachable(format!(
                "decoding transfer_leader: {error}"
            )))
        })
    }

    /// Send a whole snapshot to the member: control on the replication lane, bytes on the bulk lane
    ///
    /// The file is the loop's, cut at or past the handle's checkpoint; the manifest's boundary
    /// may be newer than the handle's, which the follower's committed rule accepts. A begin RPC
    /// learns where to start, the chunks stream from there, an end RPC waits for the install,
    /// and a receiver short of bytes at the end answers where to resume from
    /// ([F43](../../../../docs/src/features/node-recovery.md)). Every failure is answered
    /// unreachable, which openraft retries with a backoff, except a cancellation.
    async fn full_snapshot(
        &mut self,
        vote: VoteOf<DataConfig>,
        snapshot: SnapshotOf<DataConfig, Self::SnapshotData>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<DataConfig>, StreamingError<DataConfig>> {
        let group = self.group;
        let network = self.peer.network.clone();
        // a member the link has heard nothing from is not cut a snapshot it cannot take: on the
        // lab a rebuilt node's old identity, down until its removal reached each group, was cut
        // two or three files of 270 MB a group, which the moves refilling its replacement then
        // queued behind ([O73](../../../../docs/src/appendix/optimizations.md#o73-a-snapshot-is-cut-for-a-member-that-cannot-be-reached))
        let target = self.peer.target.node;
        let silence = network.hop_silence();
        if let Some(silent) = network.member_silent_for(self.peer.target, silence) {
            return Err(unreachable(format!(
                "{target} has answered nothing on the replication lane for {silent:?}; no snapshot is cut for it"
            )));
        }
        // the leader builds no snapshot, and so purges nothing more, from before the cut until
        // the member has taken it and been fed from its boundary: a build between the cut and
        // the hold could purge past the boundary before anything held it
        // ([#185](../../../../docs/src/appendix/resolved/snapshot-outrun-by-purge.md))
        let holds = network.snapshot_holds();
        let member = self.peer.target;
        holds.hold(group, member, Instant::now() + option.hard_ttl());
        // the file: the loop's cut for this group's own snapshot, or a received one as it is
        let held;
        let (path, manifest): (PathBuf, SnapshotManifest) = match snapshot.snapshot {
            SnapshotData::Own { .. } => {
                held = match network.build(group, 0).await {
                    Ok(held) => held,
                    Err(msg) => {
                        // nothing was cut, so nothing waits on the log
                        holds.release(group, member);
                        return Err(unreachable(format!("cutting a snapshot: {msg}")));
                    }
                };
                (held.path.clone(), held.manifest.clone())
            }
            SnapshotData::Received { path, manifest } => (path, manifest),
        };
        let sent = self
            .send_snapshot(vote, path, manifest, None, cancel, option.hard_ttl())
            .await;
        // installed: the hold lasts while the member is fed the entries past the boundary; not
        // installed: nothing is waiting on the log, and the next try holds again
        match &sent {
            Ok(_) => holds.hold(group, member, Instant::now() + CATCH_UP_HOLD),
            Err(_) => holds.release(group, member),
        }
        match sent {
            Ok(response) => Ok(response),
            Err(SendError::Streaming(error)) => Err(error),
            // a stream that is not a repair's is never judged against a checkpoint
            Err(SendError::Behind(checkpoint)) => Err(unreachable(format!(
                "the receiver answered a checkpoint of {checkpoint} to a plain stream"
            ))),
            // a receiver at its stream budget is one openraft's backoff tries again
            Err(SendError::Busy(why)) => Err(unreachable(why)),
        }
    }
}

/// Why a snapshot stream did not complete
enum SendError {
    /// The receiver's checkpoint is at or past a repair stream's boundary
    Behind(u64),
    /// The receiver is at its stream budget: ask again once an install there ends (item 257)
    Busy(String),
    /// The transfer failed as openraft's would
    Streaming(StreamingError<DataConfig>),
}

impl From<StreamingError<DataConfig>> for SendError {
    /// A transfer failure
    fn from(error: StreamingError<DataConfig>) -> Self {
        SendError::Streaming(error)
    }
}

impl GroupPeer {
    /// Append entries: serialize, send, deserialize the response
    ///
    /// # Arguments
    ///
    /// * `rpc` - The request
    /// * `option` - Its budget
    async fn send_append(
        &mut self,
        rpc: AppendEntriesRequest<DataConfig>,
        option: RPCOption,
    ) -> Result<AppendEntriesResponse<DataConfig>, RPCError<DataConfig>> {
        let payload = postcard::to_allocvec(&rpc).map_err(|error| {
            ShardPeer::unreachable(RpcFailure::Unreachable(format!(
                "encoding append_entries: {error}"
            )))
        })?;
        // openraft's budget is a heartbeat interval; a late answer is still the member's
        // matched index, so it is waited on for at least the election timeout (item 190)
        let deadline = option.hard_ttl().max(self.peer.network.append_floor());
        let answer = self
            .peer
            .rpc(ReplicateKind::AppendEntries, self.group, payload, deadline)
            .await
            .map_err(ShardPeer::unreachable)?;
        postcard::from_bytes(&answer).map_err(|error| {
            ShardPeer::unreachable(RpcFailure::Unreachable(format!(
                "decoding append_entries: {error}"
            )))
        })
    }

    /// A peer to one member of a group, for a repair transfer outside openraft's replication
    ///
    /// # Arguments
    ///
    /// * `group` - The group
    /// * `target` - The member
    /// * `network` - The shard's network
    #[must_use]
    pub fn for_repair(group: GroupId, target: ShardAddr, network: ShardNetwork) -> Self {
        GroupPeer {
            group,
            peer: ShardPeer::new(target, network),
            snapshots: true,
        }
    }

    /// Send a repair snapshot to a quarantined member, and say what it answered
    ///
    /// The driver's transfer ([F44](../../../../docs/src/features/repair.md)): the same stream
    /// as openraft's, under the repair operation, which the receiver judges against its
    /// checkpoint and installs by restarting the group. A receiver whose checkpoint is past the
    /// boundary answers where it stands, so the driver can cut again.
    ///
    /// # Arguments
    ///
    /// * `vote` - The sender's vote
    /// * `path` - The file
    /// * `manifest` - What it is
    /// * `op` - The repair operation
    /// * `deadline` - How long the transfer may take
    ///
    /// # Errors
    ///
    /// Fails as the transfer fails: a refusal, a lost link past the deadline, or the deadline.
    pub async fn repair_snapshot(
        &mut self,
        vote: VoteOf<DataConfig>,
        path: PathBuf,
        manifest: SnapshotManifest,
        op: Uuid,
        deadline: Duration,
    ) -> Result<RepairSend, String> {
        // nothing cancels a repair transfer but its deadline
        let never = std::future::pending::<ReplicationClosed>();
        match self
            .send_snapshot(vote, path, manifest, Some(op), never, deadline)
            .await
        {
            Ok(_) => Ok(RepairSend::Installed),
            Err(SendError::Behind(checkpoint)) => Ok(RepairSend::Behind { checkpoint }),
            Err(SendError::Busy(why)) => Ok(RepairSend::Busy(why)),
            Err(SendError::Streaming(error)) => Err(error.to_string()),
        }
    }

    /// Send a snapshot to the member: control on the replication lane, bytes on the bulk lane
    ///
    /// A begin RPC learns where to start, the chunks stream from there, an end RPC waits for
    /// the install, and a receiver short of bytes at the end answers where to resume from
    /// ([F43](../../../../docs/src/features/node-recovery.md)). Every failure is answered
    /// unreachable, which openraft retries with a backoff, except a cancellation.
    ///
    /// # Arguments
    ///
    /// * `vote` - The sender's vote
    /// * `path` - The file
    /// * `manifest` - What it is
    /// * `repair` - The repair operation this stream serves, if it is one
    /// * `cancel` - Resolves when the transfer is cancelled
    /// * `deadline` - How long the transfer may take
    async fn send_snapshot(
        &mut self,
        vote: VoteOf<DataConfig>,
        path: PathBuf,
        manifest: SnapshotManifest,
        repair: Option<Uuid>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        deadline: Duration,
    ) -> Result<SnapshotResponse<DataConfig>, SendError> {
        let started = Instant::now();
        let group = self.group;
        let network = self.peer.network.clone();
        let target = self.peer.target;
        let stream = *Uuid::new_v4().as_bytes();
        // the move this stream serves, if the receiver is a move's destination
        // ([F45](../../../../docs/src/features/replica-migration.md))
        let transition = network
            .transition_of(group, target)
            .map_or([0u8; 16], |op| *op.as_bytes());
        let mut cancel = Box::pin(cancel);
        // begin: what is coming, and where the receiver wants it from, encoded at the version
        // the link speaks ([F48](../../../../docs/src/features/rolling-compatibility.md))
        let begin = SnapshotRpc::Begin {
            vote: vote.clone(),
            stream,
            manifest: manifest.clone(),
            repair,
        };
        let answer: SnapshotAnswer = decode(
            &self
                .peer
                .snapshot_rpc_until(group, &begin, started, deadline)
                .await?,
        )?;
        event!(Level::DEBUG, msg = "a snapshot stream begins", group = %group, %target, boundary = manifest.boundary.index, bytes = manifest.total, ?answer);
        let mut from = match answer {
            SnapshotAnswer::Resume { from } => from,
            SnapshotAnswer::Installed { vote } => return Ok(SnapshotResponse { vote }),
            SnapshotAnswer::Refused(msg) => {
                network.shared.snapshots.borrow_mut().aborted += 1;
                return Err(unreachable(format!("{target} refused the snapshot: {msg}")).into());
            }
            SnapshotAnswer::Behind { checkpoint } => return Err(SendError::Behind(checkpoint)),
            SnapshotAnswer::Busy(msg) => {
                return Err(SendError::Busy(format!("{target} is busy: {msg}")));
            }
        };
        let Some(link) = network.bulk_link(target.node) else {
            return Err(
                unreachable(format!("{} is not a member the map knows", target.node)).into(),
            );
        };
        let max = network.shared.local.borrow().max_frame_bytes;
        let chunk_bytes = network.shared.replication.snapshot_chunk_bytes as u64;
        let file = BufferedFile::open(&path)
            .await
            .map_err(|error| unreachable(format!("opening the snapshot file: {error}")))?;
        let outcome: Result<SnapshotResponse<DataConfig>, SendError> = async {
            loop {
                // the stream's begin, routing its chunks to the shard that hosts the group
                let route = postcard::to_allocvec(&BulkRoute {
                    group,
                    target_shard: target.shard,
                })
                .map_err(|error| unreachable(format!("encoding a bulk route: {error}")))?;
                let begin = SnapshotBegin {
                    stream,
                    transition,
                    boundary: manifest.boundary.index,
                    total: manifest.total,
                    manifest_len: u32::try_from(route.len()).unwrap_or(u32::MAX),
                }
                .encode();
                let frame = Frame::new(
                    MessageType::SnapshotBegin,
                    vec![bytes::Bytes::copy_from_slice(&begin), bytes::Bytes::from(route)],
                    FrameKey::Bulk(0),
                    max,
                )
                .map_err(|error| unreachable(format!("framing a snapshot begin: {error:?}")))?;
                enqueue_or_wait(&link, frame, &mut cancel, started, deadline).await?;
                // a test's held stream: begun on its receiver and short of its bytes there, against
                // its stream budget, for a while (item 293)
                if let Some(hold) = crate::server::objects::faults::stream_held() {
                    glommio::timer::sleep(hold).await;
                }
                // the chunks, from where the receiver wants them
                let mut offset = from;
                while offset < manifest.total {
                    // `usize` from `u64` is lossless on every target this runs on
                    let len = chunk_bytes.min(manifest.total - offset) as usize;
                    // the byte budget first: a chunk waits for its tokens, and the wait is
                    // charged to the stats ([F46](../../../../docs/src/features/capacity-rebalancing.md))
                    loop {
                        // the node's budget, which every shard's streams share (Resolved #204)
                        let Err(wait) = network.shared.limiter.take(len as u64) else {
                            break;
                        };
                        if started.elapsed() >= deadline {
                            return Err(SendError::from(unreachable("the snapshot transfer ran out of time waiting on its byte budget".to_string())));
                        }
                        network.shared.snapshots.borrow_mut().budget_wait_ns += u64::try_from(wait.as_nanos()).unwrap_or(u64::MAX);
                        glommio::timer::sleep(wait).await;
                    }
                    let read = file
                        .read_at(offset, len)
                        .await
                        .map_err(|error| unreachable(format!("reading the snapshot file: {error}")))?;
                    let head = SnapshotChunk {
                        stream,
                        offset,
                        len: u32::try_from(read.len()).unwrap_or(u32::MAX),
                        checksum: checksum(&read),
                    }
                    .encode();
                    let frame = Frame::new(
                        MessageType::SnapshotChunk,
                        vec![bytes::Bytes::copy_from_slice(&head), bytes::Bytes::copy_from_slice(&read)],
                        FrameKey::Bulk(read.len()),
                        max,
                    )
                    .map_err(|error| unreachable(format!("framing a snapshot chunk: {error:?}")))?;
                    enqueue_or_wait(&link, frame, &mut cancel, started, deadline).await?;
                    network.shared.snapshots.borrow_mut().bytes_sent += read.len() as u64;
                    *network.shared.stream_bytes.borrow_mut().entry((group, target)).or_default() += read.len() as u64;
                    offset += read.len() as u64;
                }
                event!(Level::DEBUG, msg = "a snapshot stream's chunks are queued", group = %group, %target, from, total = manifest.total);
                // the stream's end on the lane, then the end RPC that waits for the install
                let end = SnapshotEnd {
                    stream,
                    total: manifest.total,
                    // truncation is the point: the lane's field is narrower than the manifest's
                    #[allow(clippy::cast_possible_truncation)]
                    checksum: manifest.checksum as u32,
                    status: SnapshotStatus::Complete,
                    resume_from: manifest.total,
                }
                .encode();
                let frame = Frame::new(MessageType::SnapshotEnd, vec![bytes::Bytes::copy_from_slice(&end)], FrameKey::Bulk(0), max)
                    .map_err(|error| unreachable(format!("framing a snapshot end: {error:?}")))?;
                enqueue_or_wait(&link, frame, &mut cancel, started, deadline).await?;
                let end = SnapshotRpc::End {
                    stream,
                    total: manifest.total,
                    checksum: manifest.checksum,
                };
                let answer: SnapshotAnswer = decode(&self.peer.snapshot_rpc_until(group, &end, started, deadline).await?)?;
                match answer {
                    SnapshotAnswer::Installed { vote } => {
                        network.shared.snapshots.borrow_mut().sent += 1;
                        event!(Level::INFO, msg = "a snapshot was installed on a member", group = %group, %target, boundary = manifest.boundary.index, bytes = manifest.total);
                        return Ok(SnapshotResponse { vote });
                    }
                    // the receiver is short of bytes: send again from where it stands
                    SnapshotAnswer::Resume { from: resume } => {
                        event!(Level::DEBUG, msg = "resuming a snapshot stream", group = %group, %target, from = resume);
                        from = resume;
                        if started.elapsed() >= deadline {
                            return Err(SendError::from(unreachable("the snapshot transfer ran out of time resuming".to_string())));
                        }
                    }
                    SnapshotAnswer::Refused(msg) => {
                        return Err(SendError::from(unreachable(format!("{target} refused the snapshot at its end: {msg}"))));
                    }
                    SnapshotAnswer::Behind { checkpoint } => return Err(SendError::Behind(checkpoint)),
                    SnapshotAnswer::Busy(msg) => {
                        return Err(SendError::Busy(format!("{target} was busy at the end: {msg}")));
                    }
                }
            }
        }
        .await;
        let _ = file.close().await;
        if let Err(error) = &outcome {
            // a transfer that did not complete is aborted on the lane, so the receiver can
            // drop what it holds if it wants to; a cancellation is not counted as a failure,
            // and neither is a receiver saying the cut has to be taken again
            if !matches!(
                error,
                SendError::Streaming(StreamingError::Closed(_)) | SendError::Behind(_) | SendError::Busy(_)
            ) {
                network.shared.snapshots.borrow_mut().aborted += 1;
            }
            let end = SnapshotEnd {
                stream,
                total: manifest.total,
                checksum: 0,
                status: SnapshotStatus::Aborted,
                resume_from: from,
            }
            .encode();
            if let Ok(frame) = Frame::new(
                MessageType::SnapshotEnd,
                vec![bytes::Bytes::copy_from_slice(&end)],
                FrameKey::Bulk(0),
                max,
            ) {
                let _ = link.enqueue(frame);
            }
        }
        outcome
    }
}

/// What a repair transfer came to
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RepairSend {
    /// The receiver took the stream whole and is restarting the group to install it
    Installed,
    /// The receiver's checkpoint is at or past the boundary: cut again past it
    Behind {
        /// The receiver's checkpoint
        checkpoint: u64,
    },
    /// The receiver is installing as many streams as it takes at once: send again shortly
    /// ([F93](../../../../docs/src/features/operations-and-the-real-cluster.md), item 257)
    Busy(String),
}

/// Queue a frame on the bulk link, waiting out a full queue until the deadline or a cancellation
///
/// The bulk queue's bound is the flow-control window: a shed frame is offered again after a
/// short sleep rather than dropped, since the receiver's resume offset only recovers what the
/// lane lost, not what the sender never sent.
///
/// # Arguments
///
/// * `link` - The bulk link
/// * `frame` - The frame
/// * `cancel` - Resolves when openraft cancels the transfer
/// * `started` - When the transfer started
/// * `deadline` - How long it may take in all
async fn enqueue_or_wait(
    link: &peer::Link,
    mut frame: Frame,
    cancel: &mut Pin<Box<impl Future<Output = ReplicationClosed>>>,
    started: Instant,
    deadline: Duration,
) -> Result<(), StreamingError<DataConfig>> {
    let mut waited = 0u32;
    loop {
        // a link its owner let go writes nothing: fail now, and the retry dials afresh
        if link.is_closed() {
            return Err(unreachable(
                "the bulk link closed under the transfer".to_string(),
            ));
        }
        match link.enqueue(frame) {
            Ok(()) => return Ok(()),
            Err((back, _)) => frame = back,
        }
        waited += 1;
        if waited % 500 == 0 {
            event!(Level::DEBUG, msg = "a snapshot chunk is waiting for room on the bulk queue", waited, link = ?link.view());
        }
        if started.elapsed() >= deadline {
            return Err(unreachable(
                "the snapshot transfer ran out of time waiting for the bulk queue".to_string(),
            ));
        }
        // wait for room, or for the cancellation
        let sleep = glommio::timer::sleep(SNAPSHOT_SHED_BACKOFF);
        futures::pin_mut!(sleep);
        match futures::future::select(cancel.as_mut(), sleep).await {
            futures::future::Either::Left((closed, _)) => {
                return Err(StreamingError::Closed(closed))
            }
            futures::future::Either::Right(_) => {}
        }
    }
}

/// Decode an answer from the replication lane
///
/// # Arguments
///
/// * `bytes` - The answer
fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, StreamingError<DataConfig>> {
    postcard::from_bytes(bytes)
        .map_err(|error| unreachable(format!("decoding a snapshot answer: {error}")))
}

/// openraft's retriable failure for a snapshot transfer
///
/// # Arguments
///
/// * `msg` - What went wrong
fn unreachable(msg: String) -> StreamingError<DataConfig> {
    StreamingError::Unreachable(Unreachable::new(&LinkFailed { msg }))
}

/// A replication link that could not carry an RPC
#[derive(Debug)]
struct LinkFailed {
    /// What went wrong
    msg: String,
}

impl std::fmt::Display for LinkFailed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "the replication link failed: {}", self.msg)
    }
}

impl std::error::Error for LinkFailed {}

#[cfg(test)]
mod tests {
    use super::{hop_budget, retention_spares_held, SnapshotHolds, HOP_MARGIN};
    use std::time::{Duration, Instant};

    /// The retention sweep spares a held group within the allowance and forces it past it
    ///
    /// A snapshot in flight keeps its group's entries while the WAL is within `hold_bytes` of
    /// the budget, and never past it, so a transfer that never ends cannot unbound the disk.
    #[test]
    fn retention_spares_held_groups_within_the_allowance() {
        // within the budget, and within the allowance past it
        assert!(retention_spares_held(40, 40, 60));
        assert!(retention_spares_held(100, 40, 60));
        // past both
        assert!(!retention_spares_held(101, 40, 60));
        // no allowance spares nothing past the budget
        assert!(!retention_spares_held(41, 40, 0));
        // an allowance that would overflow saturates rather than wrapping
        assert!(retention_spares_held(u64::MAX, 40, u64::MAX));
    }

    /// A hold lasts until it lapses or is lifted, per member, another member's hold keeps the
    /// group held, and a build it deferred is due once it is over (#185)
    #[test]
    /// A build the retention sweep forced goes through a hold, once, and a force is asked once
    ///
    /// openraft asks the state machine for a builder with `force` false for every build, so a
    /// sweep's force that relied on the flag was deferred like any other build of a held group,
    /// and the sweep asked again every few seconds for every segment
    /// ([#192](../../../../docs/src/appendix/resolved/forced-build-deferred.md)).
    #[test]
    fn a_forced_build_goes_through_a_hold() {
        use crate::shared::identity::{GroupId, NodeId, ShardAddr};
        let holds = SnapshotHolds::default();
        let group = GroupId(1);
        let member = ShardAddr {
            node: NodeId(uuid::Uuid::new_v4()),
            shard: 0,
        };
        holds.hold(group, member, Instant::now() + Duration::from_secs(60));
        // a build of a held group as openraft asks for it is deferred
        assert!(!holds.allow_build(group, false));
        // the sweep forces it: the next build goes through, and only that one
        assert!(holds.force(group));
        assert!(holds.allow_build(group, false));
        assert!(!holds.allow_build(group, false));
        // a second force while the first is in flight is not asked for
        assert!(!holds.force(group));
        holds.forced_done(group);
        assert!(holds.force(group));
        // openraft's own flag was always enough, had it ever been set
        assert!(holds.allow_build(GroupId(2), true));
    }

    #[test]
    fn snapshot_holds_lapse_and_lift() {
        use crate::shared::identity::{GroupId, NodeId, ShardAddr};
        let holds = SnapshotHolds::default();
        let group = GroupId(1);
        let a = ShardAddr {
            node: NodeId(uuid::Uuid::new_v4()),
            shard: 0,
        };
        let b = ShardAddr {
            node: NodeId(uuid::Uuid::new_v4()),
            shard: 0,
        };
        assert!(!holds.held(group));
        // two members hold; lifting one leaves the other's
        holds.hold(group, a, Instant::now() + Duration::from_secs(60));
        holds.hold(group, b, Instant::now() + Duration::from_secs(60));
        holds.release(group, a);
        assert!(holds.held(group));
        holds.release(group, b);
        assert!(!holds.held(group));
        // a hold that lapsed holds nothing, and another group is never held by it
        holds.hold(group, a, Instant::now() - Duration::from_millis(1));
        assert!(!holds.held(group));
        holds.hold(group, a, Instant::now() + Duration::from_secs(60));
        assert!(!holds.held(GroupId(2)));
        // a build deferred under a hold is due once the hold is over, and named once
        holds.defer(group);
        assert!(holds.due().is_empty());
        holds.release(group, a);
        assert_eq!(holds.due(), vec![group]);
        assert!(holds.due().is_empty());
    }

    /// A node's budget admits a second's worth at once and then paces at its rate, the same for
    /// every thread that shares it, so threads taking together get one budget between them; zero
    /// is unlimited ([F46](../../../../docs/src/features/capacity-rebalancing.md),
    /// [Resolved #204](../../../../docs/src/appendix/resolved/stream-budget-a-nodes.md))
    #[test]
    fn a_nodes_stream_budget_is_one_for_every_shard() {
        // a full budget takes a second's worth without waiting, then waits at the rate
        let budget = super::StreamBudget::new(64 * 1024);
        assert_eq!(budget.take(32 * 1024), Ok(()));
        assert_eq!(budget.take(32 * 1024), Ok(()));
        let wait = budget.take(32 * 1024).expect_err("an empty budget waits");
        assert!((wait.as_secs_f64() - 0.5).abs() < 0.05, "{wait:?}");
        // a chunk larger than the budget holds is taken whole once it is full, never refused for ever
        let small = super::StreamBudget::new(1024);
        assert_eq!(small.take(1 << 20), Ok(()));
        // four threads taking chunks share one budget: a second's worth to begin with, then the
        // rate. Each takes for a second and then until it has been served once, for at most ten:
        // the budget serves a chunk to whichever waiter asks first, so in one second's sixteen
        // chunks past the first second's worth a thread that loses every race is about a one in a
        // hundred chance, and more under load (the workspace run of 2026-11-06 saw it), where ten
        // seconds of losing is none
        let rate = 256 * 1024u64;
        let shared = std::sync::Arc::new(super::StreamBudget::new(rate));
        let started = std::time::Instant::now();
        let threads: Vec<_> = (0..4)
            .map(|_| {
                let shared = shared.clone();
                std::thread::spawn(move || {
                    let mut taken = 0u64;
                    while (started.elapsed() < Duration::from_secs(1) || taken == 0)
                        && started.elapsed() < Duration::from_secs(10)
                    {
                        match shared.take(16 * 1024) {
                            Ok(()) => taken += 16 * 1024,
                            Err(wait) => std::thread::sleep(wait.min(Duration::from_millis(5))),
                        }
                    }
                    taken
                })
            })
            .collect();
        let taken: Vec<u64> = threads.into_iter().map(|thread| thread.join().expect("a thread")).collect();
        let elapsed = started.elapsed().as_secs_f64();
        let total: u64 = taken.iter().sum();
        // precision is not a concern for a byte bound
        #[allow(clippy::cast_precision_loss)]
        let bound = rate as f64 * (elapsed + 1.0) + 16.0 * 1024.0;
        #[allow(clippy::cast_precision_loss)]
        let within = (total as f64) <= bound;
        assert!(within, "{total} bytes taken by four threads in {elapsed:.2}s, over one budget's {bound:.0}");
        assert!(taken.iter().all(|bytes| *bytes > 0), "a thread was never served in {elapsed:.2}s: {taken:?}");
        // zero is no limit at all
        assert_eq!(super::StreamBudget::new(0).take(u64::MAX), Ok(()));
    }

    /// A map with one peer, its replication lane at an address nothing answers on
    ///
    /// # Arguments
    ///
    /// * `cluster` - The cluster
    /// * `peer` - The peer
    /// * `port` - Where the map says the peer's data port is
    /// * `version` - The map's version
    fn one_peer(
        cluster: crate::shared::identity::ClusterId,
        peer: crate::shared::identity::NodeId,
        port: u16,
        version: u64,
    ) -> crate::server::map::TabletMap {
        use crate::server::control::types::{MemberHealth, MemberPhase, MemberRole};
        let member = crate::server::map::MapMember {
            node: peer,
            client: "127.0.0.1:0".to_string(),
            data: format!("127.0.0.1:{port}"),
            control: format!("127.0.0.1:{}", port + 1),
            shards: 2,
            role: MemberRole::Voter,
            health: MemberHealth::Up,
            incarnation: 1,
            shards_failed: Vec::new(),
            quarantined: Vec::new(),
            phase: MemberPhase::Member,
            lead_weight: 0,
        };
        crate::server::map::TabletMap {
            version,
            cluster: Some(cluster),
            members: [(peer, member)].into_iter().collect(),
            placement: vec![peer],
            ..crate::server::map::TabletMap::default()
        }
    }

    /// A shard's network over a map, whose links deliver their events nowhere
    ///
    /// # Arguments
    ///
    /// * `map` - The map the shard holds
    /// * `me` - This node
    /// * `cluster` - The cluster
    fn a_network(
        map: crate::server::map::MapCell,
        me: crate::shared::identity::NodeId,
        cluster: crate::shared::identity::ClusterId,
    ) -> super::ShardNetwork {
        use crate::server::meta::{Identity, MarkerMode};
        let identity = Identity {
            node: me,
            slots: 2,
            physical: 2,
            rehome: None,
            cluster: Some(cluster),
            layout: 1,
            topology_at_claim: 0,
            fresh: false,
            mode: MarkerMode::Cluster,
            incarnation: 1,
        };
        let local = crate::server::peer::Local::new(&identity, 2, &[7], 1 << 20, None);
        super::ShardNetwork::new(
            map,
            std::collections::BTreeMap::new(),
            std::rc::Rc::new(std::cell::RefCell::new(local)),
            crate::shared::tls::PeerTlsHolder::build(None).expect("no material"),
            crate::server::conf::cluster::Transport::default(),
            crate::server::conf::cluster::Replication::default(),
            std::rc::Rc::new(|_| {}),
            std::rc::Rc::new(|_, _, _| {}),
            std::sync::Arc::new(super::StreamBudget::new(0)),
        )
    }

    /// A late answer from a link that was replaced completes no RPC of the link that replaced it
    ///
    /// A member whose address changes has its link dropped and dialled afresh, while an RPC sent
    /// on the old one still waits; the old link's task keeps reading, and its answer is routed by
    /// the member it came from. Ids that start again on every link let that answer complete the
    /// new link's RPC of the same id, which can be another group's: an append answered `Ok` for
    /// one group taken as a follower's match in another
    /// ([item 236](../../../../docs/src/appendix/resolved/replaced-link-answers.md)).
    #[test]
    fn a_late_answer_from_a_replaced_link_completes_nothing() {
        use crate::shared::identity::{ClusterId, GroupId, NodeId, ShardAddr};
        use crate::shared::protocol::peer::{
            ReplicateKind, ReplicateResponseHead, ReplicateStatus,
        };
        use openraft::AsyncRuntime as _;
        let cluster = ClusterId::mint();
        let me = NodeId::mint();
        let peer = NodeId::mint();
        let member = ShardAddr::new(peer, 0);
        let mut runtime = crate::server::control::runtime::GlommioRuntime::new(1);
        runtime.block_on(async move {
            // the peer at an address nothing answers on, so nothing real ever answers
            let map = crate::server::map::MapCell::new(std::sync::Arc::new(one_peer(
                cluster, peer, 9, 1,
            )));
            let network = a_network(map.clone(), me, cluster);
            // an RPC for group one in flight on the first link
            let old = network.link(member).expect("a link to the member");
            let first = glommio::spawn_local(async move {
                old.rpc(
                    ReplicateKind::AppendEntries,
                    GroupId(1),
                    vec![1],
                    Duration::from_secs(2),
                )
                .await
            });
            glommio::yield_if_needed().await;
            glommio::timer::sleep(Duration::from_millis(20)).await;
            // the member moves, so the next RPC goes on a link dialled afresh
            map.install(std::sync::Arc::new(one_peer(cluster, peer, 19, 2)));
            let new = network
                .link(member)
                .expect("a link to the member's new address");
            let second = glommio::spawn_local(async move {
                new.rpc(
                    ReplicateKind::AppendEntries,
                    GroupId(2),
                    vec![2],
                    Duration::from_millis(500),
                )
                .await
            });
            glommio::timer::sleep(Duration::from_millis(20)).await;
            // the first link's answer to group one's request, arriving after the switch
            let head = ReplicateResponseHead {
                id: 1,
                status: ReplicateStatus::Ok,
            }
            .encode();
            network.answered(member, &head, b"group one's answer".to_vec());
            // group two's request was never answered, so it must not have been
            let second = second.await;
            assert!(
                !matches!(&second, Ok(payload) if payload == b"group one's answer"),
                "group two's rpc was completed by group one's answer: {second:?}"
            );
            let _ = first.await;
        });
    }

    /// Two members on one node have a link each, each naming its slot, and an answer completes
    /// only the RPC of the link it came in on
    ///
    /// A shard's replication links are its members' and not its peers' nodes', so a lane's
    /// hello can name the one slot every request on it is for and the peer can hand it to that
    /// slot's executor ([F84](../../../../docs/src/features/replication-lane-handoff.md)).
    #[test]
    fn an_answer_completes_the_rpc_on_its_own_slots_link() {
        use crate::shared::identity::{ClusterId, GroupId, NodeId, ShardAddr};
        use crate::shared::protocol::peer::{
            ReplicateKind, ReplicateResponseHead, ReplicateStatus,
        };
        use openraft::AsyncRuntime as _;
        let cluster = ClusterId::mint();
        let me = NodeId::mint();
        let peer = NodeId::mint();
        let mut runtime = crate::server::control::runtime::GlommioRuntime::new(1);
        runtime.block_on(async move {
            let map = crate::server::map::MapCell::new(std::sync::Arc::new(one_peer(
                cluster, peer, 9, 1,
            )));
            let network = a_network(map, me, cluster);
            // a link to each of the peer's two slots, each its own and each naming its slot
            let zero = network
                .link(ShardAddr::new(peer, 0))
                .expect("a link to slot zero");
            let one = network
                .link(ShardAddr::new(peer, 1))
                .expect("a link to slot one");
            assert!(
                !std::rc::Rc::ptr_eq(&zero, &one),
                "a member is a link of its own"
            );
            assert_eq!((zero.slot(), one.slot()), (0, 1));
            let views = network.views();
            let mut slots: Vec<Option<u16>> = views.iter().map(|view| view.slot).collect();
            slots.sort_unstable();
            assert_eq!(slots, vec![Some(0), Some(1)], "{views:?}");
            // asking for slot zero again is the same link
            assert!(std::rc::Rc::ptr_eq(
                &zero,
                &network.link(ShardAddr::new(peer, 0)).expect("the link")
            ));
            // an RPC on each, under ids of their own
            let on_zero = glommio::spawn_local(async move {
                zero.rpc(
                    ReplicateKind::AppendEntries,
                    GroupId(1),
                    vec![0],
                    Duration::from_millis(500),
                )
                .await
            });
            glommio::timer::sleep(Duration::from_millis(10)).await;
            let on_one = glommio::spawn_local(async move {
                one.rpc(
                    ReplicateKind::AppendEntries,
                    GroupId(2),
                    vec![1],
                    Duration::from_secs(2),
                )
                .await
            });
            glommio::timer::sleep(Duration::from_millis(10)).await;
            // the second id handed out is slot one's, and its answer arrives on slot one's link
            let head = ReplicateResponseHead {
                id: 2,
                status: ReplicateStatus::Ok,
            }
            .encode();
            network.answered(ShardAddr::new(peer, 1), &head, b"slot one".to_vec());
            assert_eq!(on_one.await.expect("slot one's rpc answered"), b"slot one");
            // and slot zero's is untouched by it, waiting out its own deadline
            assert!(on_zero.await.is_err(), "slot zero's rpc was never answered");
        });
    }

    /// A hop keeps a tenth of its budget back for the answer, capped, and never underflows
    /// ([Resolved #128](../../../../docs/src/appendix/resolved/hop-deadline-margin.md))
    #[test]
    fn a_hop_leaves_the_leader_less_than_it_waits() {
        // a short budget loses a tenth, not the whole fixed margin
        assert_eq!(
            hop_budget(Duration::from_millis(500)),
            Duration::from_millis(450)
        );
        // a long one loses the cap and no more
        assert_eq!(
            hop_budget(Duration::from_secs(5)),
            Duration::from_secs(5) - HOP_MARGIN
        );
        // whatever is left, the leader is told strictly less while there is anything to tell
        for millis in [1u64, 9, 10, 100, 2_499, 2_500, 60_000] {
            let remaining = Duration::from_millis(millis);
            assert!(hop_budget(remaining) < remaining, "{remaining:?}");
        }
        // nothing left is nothing handed on, not an underflow
        assert_eq!(hop_budget(Duration::ZERO), Duration::ZERO);
    }

    /// A failing member's appends are tried again every heartbeat interval while a forced purge
    /// of their group is in flight, and at openraft's own pace otherwise, as its snapshots are
    ///
    /// openraft's own backoff doubles from 200 ms to a second, and is slept after the leader
    /// counted the append's range as in flight, which holds back every purge into it: a cut
    /// member held a leader's forced purge, and its sealed WAL, for seconds
    /// ([item 464](../../../../docs/src/appendix/resolved/cut-member-holds-forced-purge.md)).
    #[test]
    fn a_failing_members_appends_are_tried_every_heartbeat_while_forced() {
        use crate::shared::identity::{ClusterId, GroupId, NodeId, ShardAddr};
        use openraft::{AsyncRuntime as _, RaftNetworkFactory as _, RaftNetworkV2 as _};
        let cluster = ClusterId::mint();
        let me = NodeId::mint();
        let peer = NodeId::mint();
        let mut runtime = crate::server::control::runtime::GlommioRuntime::new(1);
        runtime.block_on(async move {
            // the peer at an address nothing answers on
            let map = crate::server::map::MapCell::new(std::sync::Arc::new(one_peer(
                cluster, peer, 9, 1,
            )));
            let network = a_network(map, me, cluster);
            let holds = network.snapshot_holds();
            let member = ShardAddr::new(peer, 0);
            let group = GroupId(1);
            // openraft's own pace, which the groups are configured with
            let usual: Vec<Duration> = openraft::Config::default()
                .build_backoff()
                .take(6)
                .collect();
            // a tenth of the failover base, as the heartbeats are, at the default base, a longer
            // one and one under the floor
            for (base, interval) in [(1_000u64, 100u64), (5_000, 500), (50, 10)] {
                network.set_failover_base(base);
                let mut factory = super::GroupNetwork {
                    group,
                    network: network.clone(),
                };
                // the client openraft appends through, at openraft's pace while nothing is forced
                let appends = factory.new_client(member, &member).await;
                let mut backoff = appends
                    .backoff()
                    .expect("the replication network's own backoff, not openraft's");
                let first: Vec<Duration> = backoff.by_ref().take(3).collect();
                assert_eq!(
                    first,
                    usual[..3],
                    "unforced at a failover base of {base} ms"
                );
                // a heartbeat interval every retry while the group's forced purge is in flight
                assert!(holds.force(group), "no force of the group was in flight");
                let forced: Vec<Duration> = backoff.by_ref().take(16).collect();
                assert_eq!(
                    forced,
                    vec![Duration::from_millis(interval); 16],
                    "forced at a failover base of {base} ms"
                );
                // and openraft's pace again once it ends, from where it was
                holds.forced_done(group);
                let after: Vec<Duration> = backoff.take(3).collect();
                assert_eq!(
                    after,
                    usual[3..6],
                    "after the force at a failover base of {base} ms"
                );
                // the client openraft sends snapshots through keeps openraft's backoff
                let snapshots = factory.new_snapshot_client(member, &member).await;
                assert!(
                    snapshots.backoff().is_none(),
                    "a snapshot's retries are paced as an append's at a failover base of {base} ms"
                );
            }
        });
    }
}
