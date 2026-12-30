//! The control thread: one pinned executor, one group, and the pool's handle to both
//!
//! [`ControlPlane::start`] spawns a thread, pins it to the control core, builds a glommio
//! executor on it, opens the store, and runs the group. What it does next depends on what the
//! directory is ([F39](../../../../docs/src/features/membership.md)):
//!
//! - a **fresh bootstrap** initializes the group with itself, waits to lead it, and writes the
//!   [`ControlCommand::Bootstrap`] that creates the cluster;
//! - a **joiner** dials its seeds' control lanes with no cluster, asks the leader to admit it,
//!   adopts the cluster the leader names into its marker, and waits for the leader's
//!   replication to tell it who its members are;
//! - a **member restarting** does neither: its group has a log, its peers are the committed
//!   members, and it comes up whether or not any of them answers.
//!
//! Every one of them then observes itself through the leader - where it is, and which start
//! of it this is - and is `Joined` once that commits. Readiness is reported before that, once
//! the store is open, the group built and the listener bound, so a member whose peers are all
//! gone still comes up, reports its identity and its log, and never re-initializes.
//!
//! The thread is **one loop over one channel of events**: the pool's requests, the shards'
//! admin calls, the membership RPCs the listener hands over, two timers, the group's metrics
//! and the store's applied hook all post to it. Anything that awaits - a proposal, a join, a
//! promotion, a ping - is a task spawned with clones of the handles it needs and posts what it
//! learned back as another event, so no `RefCell` is ever held across an await.
//!
//! The [`Raft`] handle never leaves this thread. The pool talks to it over a channel, and a
//! shard never waits on the control plane for an ordinary read or write
//! ([C1](../../../../docs/src/distributed/node-identity.md)).

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, TryRecvError};
use std::sync::Arc;
use std::time::{Duration, Instant};

use glommio::{LocalExecutorBuilder, Placement};
use openraft::error::{ClientWriteError, RaftError};
use openraft::metrics::RaftMetrics;
use openraft::raft::VoteRequest;
use openraft::{ChangeMembers, Config, Raft, RaftNetworkV2};
use openraft_rt::WatchReceiver as _;
use serde::{Deserialize, Serialize};
use tracing::{event, instrument, Level};
use uuid::Uuid;

use super::backup::{write_record_file, BackupRecord, BackupRecordFile, BACKUP_RECORD_FILE};
use super::cores::ControlPlacement;
use super::detector::Detector;
use super::elections::{ControlMetricsView, ElectionRecord};
use super::listener::{control_acceptor, err, ok, Inbound};
use super::network::{ControlLinksView, PeerNetwork, RpcFailure};
use super::plan::{PlanOutcome, PlanPhase, PlanRecord, PlanUpdate, StepState};
use super::planner::{self, NodeInput, PlanInput, SetInput};
use super::repair::{QuarantinedCopy, RepairMode};
use super::stats::{NodeStatsTracker, STALE_AFTER_INTERVALS, STATS_EVERY_REPORTS};
use super::store::{self, ControlStateMachine, CONTROL_DIR};
use super::schema::{SchemaBuild, SchemaRecord};
use super::types::{
    served_of, BucketRecord, ControlCommand, ControlConfig, ControlResponse, ControlState,
    MemberHealth, MemberPhase, MemberRecord, MemberRole, MemberState, RefusalKind, Tombstone,
};
use crate::server::authorize::not_an_admin;
use crate::server::conf::cluster::{
    BootstrapPolicy, DialOverride, Migration, Rebalance, Transport,
};
use crate::server::conf::Conf;
use crate::server::errors::ShoalError;
use crate::server::map::{QuorumShortfall, TabletMap};
use crate::server::meta::{Identity, MarkerMode, StorageMeta};
use crate::server::peer::handshake::PeerAddr;
use crate::server::peer::Local;
use crate::server::ServerError;
use crate::shared::capacity::{tightest, RootCapacity, RootUse};
use crate::shared::grants::{check_grant, Grants};
use crate::shared::identity::{ClusterId, NodeId, TableId};
use crate::shared::protocol::admin::{
    AdminError, AdminKind, AdminOutcome, AdminRequest, AdminResponse,
};
use crate::shared::protocol::error::ErrorCode;
use crate::shared::protocol::peer::{ControlKind, PeerHello, StatusReport, CAPABILITIES};
use crate::shared::protocol::stats::{ClusterStatsView, MemberStats, NodeStats};
use crate::shared::protocol::{
    MIN_PEER_VERSION, POOL_MAP_WIRE_VERSION, PROTOCOL_VERSION, ROTATIONAL_WIRE_VERSION, SCRUB_WIRE_VERSION,
};
use crate::shared::tls::PeerTlsHolder;

/// How long the control plane waits for a fresh group of one to elect itself
///
/// A group of one elects itself on its first tick, so this is a bound on a broken runtime
/// rather than on an election.
const LEADER_TIMEOUT: Duration = Duration::from_secs(10);

/// How many report intervals the control loop may stand still before its own silence is assumed
///
/// A loop that ran nothing for this long - a paused process, a starved executor - heard nothing
/// from anybody in that time either, so its detector's evidence is re-seeded rather than judged
/// ([Resolved #147](../../../../docs/src/appendix/resolved/paused-detector-verdicts.md)). Two
/// seconds at the default interval: a member silent for four reaches the default threshold, so
/// a longer allowance would let a stall that long call everybody down.
const PAUSED_TICKS: u64 = 4;

/// How long a proposal may take to commit, leader search included
pub const PROPOSE_TIMEOUT: Duration = Duration::from_secs(10);

/// How often a write asks its own group again while the leader's lease is being established
///
/// A leader answers a write with an empty forward hint until a quorum has acknowledged it, and
/// the metrics name it as the leader all the while. Asking again at once is a busy loop on the
/// control core that starves the links the acknowledgements ride, so a write polls at this pace.
const LEASE_POLL: Duration = Duration::from_millis(50);

/// How many leaders a proposal follows before it gives up
///
/// A hint may name a leader that has just changed, and a leader whose lease is not established
/// yet answers with no hint at all; each is one more hop.
const PROPOSE_HOPS: usize = 4;

/// How long a proposal waits for its group to name a leader when it knows of none to ask
const ELECTION_WAIT: Duration = Duration::from_secs(3);

/// How long a node's first observation of itself is held back, in milliseconds, for a test
///
/// Zero, which is the default, holds nothing. A test sets it to make the control member stand
/// for election before it has observed itself, which is the race
/// [Resolved #100](../../../../docs/src/appendix/resolved/clone-fencing-under-load.md) is about,
/// deterministically rather than under a loaded machine.
static OBSERVE_HOLD_MS: AtomicU64 = AtomicU64::new(0);

/// Hold back this process's first observation of itself, for a test
///
/// # Arguments
///
/// * `ms` - How long, or zero for no hold
pub fn hold_observe(ms: u64) {
    OBSERVE_HOLD_MS.store(ms, Ordering::SeqCst);
}

/// How long a node waits after a failed observation before it tries again
///
/// The metrics and the applied index both prompt an observation, and either can change many
/// times a second while a group is settling; without this a failure is retried on every change.
const OBSERVE_BACKOFF: Duration = Duration::from_millis(250);

/// How long a joiner keeps dialling its seeds before it gives up
pub const JOIN_TIMEOUT: Duration = Duration::from_secs(60);

/// How long one join RPC waits for the leader's answer
const JOIN_RPC_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a promotion waits for a learner to catch up
const CATCHUP_TIMEOUT: Duration = Duration::from_secs(60);

/// How long the pool waits for the thread to answer a request
const REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

/// The longest the leader goes between two commits of a grace's elapsed time
///
/// A grace is committed every eighth of itself or this, whichever is shorter, so a leader
/// change loses at most one increment ([F46](../../../../docs/src/features/capacity-rebalancing.md), Q7).
const GRACE_COMMIT_CAP: Duration = Duration::from_secs(60);

/// The shortest the leader goes between two looks at its plans, however often the state moves
const PLAN_MIN_INTERVAL: Duration = Duration::from_millis(250);

/// How many times a plan's move is proposed again after the version moved under it, before its
/// step is left pending for the next pass (item 331)
const PLAN_MOVE_RETRIES: usize = 8;

/// What the control plane tells the pool
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ControlEvent {
    /// The store is open, the group built and the listener bound
    Ready,
    /// The control plane failed, before or after it was ready
    Failed(String),
}

/// What one control node's probe learned about a peer
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VoteProbe {
    /// Whether the peer granted the vote
    pub granted: bool,
}

/// Where a node stands with its control group
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JoinStatus {
    /// A joiner that has not been admitted yet
    Joining,
    /// A member with its log, not yet observed at this incarnation through a leader
    Recovering,
    /// Observed at this incarnation; the cluster has this run on record
    Joined,
}

impl JoinStatus {
    /// The name this status is spelled as
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            JoinStatus::Joining => "joining",
            JoinStatus::Recovering => "recovering",
            JoinStatus::Joined => "joined",
        }
    }
}

/// An administrative request from a shard or the pool, with a way to answer it
pub struct AdminCall {
    /// What is asked
    pub request: AdminRequest,
    /// Who asked, if the connection authenticated
    pub principal: Option<String>,
    /// Whether the caller is the process itself, which needs no principal
    ///
    /// The pool's own seam, which the benchmark harness and the fixture use; a request off the
    /// wire never sets it.
    pub trusted: bool,
    /// Where the answer goes
    pub reply: kanal::Sender<AdminResponse>,
}

/// A shard telling the control plane it died
#[derive(Debug, Clone)]
pub struct ShardHealthEvent {
    /// Which shard
    pub shard: usize,
    /// What it said
    pub error: String,
}

/// Where a new map goes: to every shard, as one `Arc` each
pub type MapSink = Box<dyn FnMut(Arc<TabletMap>) + Send>;

/// What the pool asks the control plane
pub enum ControlRequest {
    /// Describe the cluster as this node sees it
    Topology(mpsc::Sender<TopologyView>),
    /// Say where this node stands
    Readiness(mpsc::Sender<ReadinessView>),
    /// The map as it is now
    Map(mpsc::Sender<Arc<TabletMap>>),
    /// Ping a peer over the control lane and report the round trip
    Ping {
        /// The peer
        node: NodeId,
        /// Where to send how long it took
        reply: mpsc::Sender<Result<Duration, String>>,
    },
    /// Every control link this node holds, as seen from outside
    Links(mpsc::Sender<ControlLinksView>),
    /// This member's elections and consensus answers, as it recorded them (item 432)
    Metrics(mpsc::Sender<ControlMetricsView>),
    /// Send a peer a vote for a low term and report its answer
    VoteProbe {
        /// The peer
        node: NodeId,
        /// Where to send what it answered
        reply: mpsc::Sender<Result<VoteProbe, String>>,
    },
    /// An administrative request
    Admin(AdminCall),
    /// Where new maps go from now on
    AttachSink(MapSink, mpsc::Sender<()>),
    /// A shard died
    ShardHealth(ShardHealthEvent),
    /// A shard's tablet groups, as it last reported them
    Replication(std::sync::Arc<crate::server::replication::ShardReplication>),
    /// A node's own proposal - a repair driver's progress - answered with what it came to
    /// ([F44](../../../../docs/src/features/repair.md))
    Propose {
        /// The command
        command: ControlCommand,
        /// Where its outcome goes
        reply: kanal::Sender<Result<ControlResponse, String>>,
    },
    /// Send the leader one report behind the last, as a replay would be, for a test
    StaleReport(mpsc::Sender<Result<(), String>>),
    /// Every placement group move the applied state holds a slot for (F88)
    ///
    /// Read here rather than from a pushed map: a slot moves no topology version, so a map can be
    /// any number of slots behind ([Resolved #243](../../../../docs/src/appendix/resolved/move-slots-on-the-map.md)).
    MoveSlots(kanal::Sender<Vec<crate::shared::poolmap::MoveSlot>>),
    /// Stop the group and exit the thread
    Shutdown,
}

/// How long a shard's background ask waits after the control thread's channel was full
///
/// A backoff, never an immediate retry: a full channel is a control thread behind on what every
/// shard asked, and asking again at once only adds to it
/// ([Resolved #489](../../../../docs/src/appendix/resolved/full-control-channel-read-as-sent.md)).
pub const CONTROL_BUSY_RETRY: Duration = Duration::from_secs(1);

/// Why the control thread did not take a request offered to it
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NotTaken {
    /// Its request channel was full, so the request was dropped untaken
    ///
    /// Asking again later may be taken: the control thread is behind, not gone.
    Busy,
    /// The control thread is gone, and nothing will take a request again
    Gone,
}

impl NotTaken {
    /// Whether asking again may be taken
    #[must_use]
    pub const fn is_retriable(self) -> bool {
        matches!(self, NotTaken::Busy)
    }
}

impl std::fmt::Display for NotTaken {
    /// Say why the request was not taken
    ///
    /// # Arguments
    ///
    /// * `f` - The formatter to write to
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NotTaken::Busy => f.write_str("the control thread is busy: its request channel is full"),
            NotTaken::Gone => f.write_str("the control thread is not taking requests"),
        }
    }
}

/// Offer the control thread a request without waiting for room in its channel
///
/// The channel is bounded, and kanal's `try_send` answers a full one `Ok(false)` and drops the
/// request, so only `Ok(true)` says it was taken. A shard that read `Ok` alone held a dropped
/// replication report as sent, and heard a dropped proposal's reply as a control thread gone
/// ([Resolved #489](../../../../docs/src/appendix/resolved/full-control-channel-read-as-sent.md)).
///
/// # Arguments
///
/// * `requests` - The control thread's request channel
/// * `request` - What is asked
///
/// # Errors
///
/// [`NotTaken::Busy`] if the channel was full, and [`NotTaken::Gone`] if the control thread is
/// gone.
pub fn offer(
    requests: &kanal::Sender<ControlRequest>,
    request: ControlRequest,
) -> Result<(), NotTaken> {
    match requests.try_send(request) {
        // taken: a receiver had it, or the channel had room
        Ok(true) => Ok(()),
        // full: kanal dropped it untaken, which asking again later may get taken
        Ok(false) => Err(NotTaken::Busy),
        // every receiver is gone
        Err(_) => Err(NotTaken::Gone),
    }
}

/// Propose a command through the control thread without waiting for room in its channel
///
/// # Arguments
///
/// * `requests` - The control thread's request channel
/// * `command` - The command
///
/// # Errors
///
/// Why the control thread did not take it, as [`offer`] says.
pub fn offer_proposal(
    requests: &kanal::Sender<ControlRequest>,
    command: ControlCommand,
) -> Result<kanal::Receiver<Result<ControlResponse, String>>, NotTaken> {
    // the outcome comes back on a channel of its own, which holds its one answer
    let (reply, answer) = kanal::bounded(1);
    offer(requests, ControlRequest::Propose { command, reply })?;
    Ok(answer)
}

/// A cloneable way to make administrative requests as the process, from any thread
///
/// The control thread's request channel and nothing else, so a thread that outlives no
/// handle can still ask ([F44](../../../../docs/src/features/repair.md)).
#[derive(Clone)]
pub struct AdminSender {
    /// Where requests go
    requests: kanal::Sender<ControlRequest>,
}

impl AdminSender {
    /// Make an administrative request as the process itself
    ///
    /// # Arguments
    ///
    /// * `request` - What is asked
    ///
    /// # Errors
    ///
    /// Fails if the control thread is gone or did not answer.
    pub fn admin(&self, request: AdminRequest) -> Result<AdminResponse, ServerError> {
        let (reply, rx) = kanal::bounded(1);
        self.requests
            .send(ControlRequest::Admin(AdminCall {
                request,
                principal: None,
                trusted: true,
                reply,
            }))
            .map_err(|_| ServerError::ControlFailed {
                error: "the control thread is not answering".to_string(),
            })?;
        rx.recv_timeout(PROPOSE_TIMEOUT + REQUEST_TIMEOUT)
            .map_err(|_| ServerError::ControlFailed {
                error: "the control thread did not answer an admin request".to_string(),
            })
    }
}

/// The cluster as one node sees it
///
/// Built from the applied state on request, so it is what the committed log says and never a
/// cached copy of it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TopologyView {
    /// The cluster, or the nil id on a joiner that has adopted none yet
    pub cluster: ClusterId,
    /// The node reporting
    pub node: NodeId,
    /// Which start of it this is
    pub incarnation: u64,
    /// Where it stands with its group
    pub control: JoinStatus,
    /// The control leader it knows, if any
    pub leader: Option<NodeId>,
    /// How many committed changes the topology has seen
    pub version: u64,
    /// Every member the group knows, in node order
    pub members: Vec<MemberView>,
    /// The members that vote, in node order
    pub voters: Vec<NodeId>,
    /// The members that only learn, in node order
    pub learners: Vec<NodeId>,
    /// Whether a membership change is half way through, so the voters above are a union
    pub joint: bool,
    /// The nodes tablets are placed over, once initialized
    pub initialized: Option<Vec<NodeId>>,
    /// The replication factor the policy asks for
    pub desired_rf: u32,
    /// The replication factor the placement gives
    pub active_rf: u32,
    /// How many replicas short of the policy the cluster is
    pub missing_replicas: u32,
    /// How many members are up
    pub up_members: u32,
    /// The cpu this node's control thread runs on
    pub control_core: usize,
    /// Whether that cpu's physical core is shared with a shard
    pub control_shared: bool,
    /// The policy the cluster runs under
    pub policy: Option<BootstrapPolicy>,
    /// The plans not yet done, in request order
    /// ([F46](../../../../docs/src/features/capacity-rebalancing.md))
    #[serde(default)]
    pub plans: Vec<PlanRecord>,
    /// The identities removed for good, by node
    #[serde(default)]
    pub tombstones: BTreeMap<NodeId, Tombstone>,
    /// How many replica sets hold a copy on a member the cluster has given up on
    #[serde(default)]
    pub under_replicated_sets: u32,
    /// The grace the policy removes a down member after, in milliseconds, if it removes
    #[serde(default)]
    pub auto_remove_after_ms: Option<u64>,
    /// Where the cluster stands with its wire versions
    /// ([F48](../../../../docs/src/features/rolling-compatibility.md))
    #[serde(default)]
    pub wire: WireView,
    /// The term this node's control member is at
    ///
    /// Climbs by one per election; a member electing alone climbs it alone, which is what a
    /// test of an isolated member reads
    /// ([Resolved #106](../../../../docs/src/appendix/resolved/isolated-member-term-inflation.md)).
    #[serde(default)]
    pub term: u64,
    /// The admin reads this build answers beyond the ones every cluster build does, which a
    /// client checks before sending one: a node that cannot decode a kind closes the
    /// connection ([F52](../../../../docs/src/features/cluster-stats.md))
    #[serde(default)]
    pub admin_reads: Vec<String>,
    /// The admin mutations this build answers, which a client checks before sending one, as it
    /// checks a read ([F93](../../../../docs/src/features/operations-and-the-real-cluster.md))
    #[serde(default)]
    pub admin_mutations: Vec<String>,
    /// The schema the cluster committed, by its structural id, once a placement is initialized
    ///
    /// Each member's build is its `schema_id` and `schema_lineage`; a member whose lineage holds
    /// a later id than this can be extended to it ([F93](../../../../docs/src/features/operations-and-the-real-cluster.md)).
    #[serde(default)]
    pub schema: Option<u64>,
}

/// The admin reads a `Members` frame advertises, beyond the ones every cluster build answers
pub const ADMIN_READS: &[&str] = &[
    "stats",
    "grants",
    "pools",
    "devices",
    "pool_status",
    "walk",
    "bucket_stats",
    // a walk's `class`, which an older build ignores and reads as a driver's (F116)
    "walk_class",
    // a walk's `fields`, which an older build ignores and reads whole records for (F155)
    "walk_fields",
];

/// The admin mutations a `Members` frame advertises: every one this build answers
///
/// A node that cannot decode a kind closes the connection, so a client checks a mutation is
/// listed before it sends one, as it checks a read
/// ([F93](../../../../docs/src/features/operations-and-the-real-cluster.md)).
pub const ADMIN_MUTATIONS: &[&str] = &[
    "initialize",
    "set_control_voters",
    "set_table_read_policy",
    "repair",
    "move",
    "decommission",
    "remove",
    "maintenance",
    "rebalance",
    "activate",
    "extend_schema",
    "backup",
    "restore",
    "retry_restore",
    "reload_tls",
    "grant",
    "revoke",
    "scrub",
    "fail_device",
    "drain_device",
    "remove_device",
    "reweight_device",
    "resolve_stripe",
];

/// The wire versions a cluster's members speak, and the one it has activated
///
/// What an operator reads before activating: `max_member` is the version every member could
/// be activated to, `min_member` the version the cluster is held at while any member speaks
/// less, and `activated` what has been committed.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct WireView {
    /// The version the cluster has activated
    pub activated: u8,
    /// The oldest version this build reads
    pub floor: u8,
    /// The newest version this build speaks
    pub newest: u8,
    /// The lowest newest-version any member not removed reports
    pub min_member: u8,
    /// The highest newest-version any member not removed reports
    pub max_member: u8,
}

/// One member as the topology view reports it: the committed state, and what this node adds
///
/// The committed state is flattened, so a reader of the `Members` operation from before
/// [F46](../../../../docs/src/features/capacity-rebalancing.md) finds every field where it
/// was; the rest is derived on the node answering - the one name of the six-state machine, the
/// grace remaining, and the capacity the leader last heard, which is nobody's committed fact.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemberView {
    /// What the group committed about the member
    #[serde(flatten)]
    pub state: MemberState,
    /// The one name of its state: the phase past plain membership, the health otherwise
    #[serde(default)]
    pub state_name: String,
    /// The weight the planner gives it
    #[serde(default)]
    pub weight: u32,
    /// How much of its grace is left, in milliseconds, while it is under one
    #[serde(default)]
    pub grace_remaining_ms: Option<u64>,
    /// The free bytes on its tightest storage root, as the leader last heard them
    #[serde(default)]
    pub free_bytes: Option<u64>,
    /// Every storage root it writes to, with its size, free bytes and uses, as the leader last
    /// heard them ([F82](../../../../docs/src/features/root-capacity.md))
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub roots: Vec<RootCapacity>,
    /// Every device it claimed, with its slices, figures and health, as the leader last heard them
    /// ([F85](../../../../docs/src/features/devices-and-pools.md))
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub devices: Vec<crate::shared::devices::DeviceReport>,
    /// The bytes its groups hold, as the leader last heard them
    #[serde(default)]
    pub held_bytes: Option<u64>,
}

impl std::ops::Deref for MemberView {
    type Target = MemberState;

    /// The committed state, which is what most readers of a member want
    fn deref(&self) -> &MemberState {
        &self.state
    }
}

/// What the leader last proposed of one member's devices: the failed ones, and the ones whose era
/// ended that hold nothing (F92)
#[derive(Debug, Clone, PartialEq, Eq, Default)]
struct ReportedDevices {
    /// Each failed device and why
    failed: BTreeMap<crate::shared::devices::DeviceId, String>,
    /// Each device whose era ended that holds nothing
    empty: std::collections::BTreeSet<crate::shared::devices::DeviceId>,
}

/// The grants a node's `auth` section seeds a cluster's bootstrap with, `scan` and `critical` held out
///
/// A bootstrap commits its policy below every activation, and a member built before scans cannot
/// read a committed grant naming `scan`, nor one built before levels `critical`, so the seed is held
/// to what a grant is below every wire version: `scan` and `critical` taken out of every grant, `all`
/// committed as reading and writing, and a grant of nothing else dropped. Each grant that lost one is
/// said once by name, so an operator grants it again once its version is activated, as `shoaladm`'s
/// bootstrap does itself
/// ([Resolved #404](../../../../docs/src/appendix/resolved/seeded-scan-grants.md),
/// [F173](../../../../docs/src/features/latency-levels-on-the-wire.md)).
///
/// # Arguments
///
/// * `grants` - The grants the configuration names
fn seeded_grants(grants: &crate::shared::grants::Grants) -> crate::shared::grants::Grants {
    // what is committed, and what of the configuration it does not say
    let waiting = crate::shared::grants::Privileges::held_below(0);
    let (kept, held) = grants.held_out(waiting);
    for (principal, on, name, privileges) in held {
        event!(
            Level::WARN,
            msg = "a seeded grant is committed without what a cluster grants only once its wire version is activated",
            %principal,
            %on,
            %name,
            %privileges,
            committed = %privileges.without(waiting),
        );
    }
    kept
}

/// The operation a drain the leader asks for a device's checksum failures is proposed as: one a
/// device and its node's incarnation, so a proposal repeated is answered as the first (F92)
///
/// # Arguments
///
/// * `device` - The device
/// * `incarnation` - Its node's incarnation
fn drain_op(device: crate::shared::devices::DeviceId, incarnation: u64) -> Uuid {
    let bits = device.0.as_u128();
    // both halves of the id mixed into one, beside the incarnation
    #[allow(clippy::cast_possible_truncation)]
    let (high, low) = ((bits >> 64) as u64, bits as u64);
    Uuid::from_u64_pair(crate::shared::rendezvous::mix64(low ^ crate::shared::rendezvous::mix64(high)), incarnation)
}

/// What the leader last heard about one member's capacity
///
/// Reported, never committed: the plan the leader derives from it is what goes in the log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeCapacity {
    /// Every storage root it writes to, with its size, free bytes and uses, as it read them
    /// ([F82](../../../../docs/src/features/root-capacity.md))
    pub roots: Vec<RootCapacity>,
    /// Every device it claimed, with its figures and health, as it read them
    /// ([F85](../../../../docs/src/features/devices-and-pools.md))
    pub devices: Vec<crate::shared::devices::DeviceReport>,
    /// The bytes each of its groups holds, by group number
    pub group_bytes: BTreeMap<u64, u64>,
    /// When it was heard
    pub at: Instant,
    /// The incarnation it reported at
    pub incarnation: u64,
}

/// What the leader has counted of one down member's grace since it last committed it
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct GraceLocal {
    /// The episode being counted
    episode: Uuid,
    /// When the count started: the last commit, or the first sight of the episode
    since: Instant,
    /// The elapsed time the count started from, as committed
    committed_ms: u64,
}

/// Whether the data on this node can be served under the cluster's policy
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataReadiness {
    /// Whether an operator has initialized a placement
    pub initialized: bool,
    /// Whether this node holds tablets under the placement
    pub placed: bool,
    /// Whether this node coordinates data queries, placed or not
    ///
    /// Every member does once the placement is initialized; one the placement does not name
    /// forwards every query to the tablets' holders
    /// ([Resolved #169](../../../../docs/src/appendix/resolved/unplaced-member-forwards.md)).
    #[serde(default)]
    pub routes: bool,
    /// How many members are up
    pub members_up: u32,
    /// The replication factor the policy asks for
    pub desired_rf: u32,
    /// The replication factor the placement gives
    pub active_rf: u32,
    /// Whether a default write is admitted, and if not, why
    pub default_writes: Result<(), QuorumShortfall>,
    /// The shards that have failed on this node, by index
    pub shards_failed: Vec<u16>,
    /// What the node's tablet groups look like, folded over every shard
    ///
    /// Empty before any shard reported ([F40](../../../../docs/src/features/replication.md)).
    #[serde(default)]
    pub replication: crate::server::replication::NodeReplication,
    /// Whether each storage pool can take writes, and what it is short of, by name
    /// ([F85](../../../../docs/src/features/devices-and-pools.md))
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pools: Vec<crate::shared::pool_placement::PoolReadiness>,
}

/// Where this node stands: live, with its group, and with its data
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReadinessView {
    /// Whether the process is serving
    pub process: bool,
    /// Where it stands with its group
    pub control: JoinStatus,
    /// The control leader it knows, if any
    pub leader: Option<NodeId>,
    /// Whether it is that leader
    pub is_leader: bool,
    /// How many members vote
    pub voters: usize,
    /// How many members only learn
    pub learners: usize,
    /// Whether its data can be served under the policy
    pub data: DataReadiness,
}

/// What a joiner asks the leader
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JoinRequest {
    /// What the joiner advertises, at its incarnation
    pub member: MemberRecord,
    /// The structural fingerprint of the schema it serves
    pub schema_id: u64,
}

/// What the leader, or a member the joiner reached, answers
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum JoinResponse {
    /// Admitted: the cluster, who leads it, and the topology version the admission moved it to
    Admitted {
        /// The cluster the joiner now belongs to
        cluster: ClusterId,
        /// The leader that admitted it
        leader: NodeId,
        /// The topology version after the admission
        topology_version: u64,
    },
    /// Not the leader; ask this one, or nobody if none is known
    Redirect {
        /// The leader's record, if the answering node knows one
        leader: Option<MemberRecord>,
    },
    /// Refused, and why
    Refused {
        /// Why
        reason: String,
        /// Whether asking again later may succeed
        ///
        /// A refusal of the joiner's identity or schema is final; one because the group was
        /// busy with another membership change, or had no quorum for a moment, is not.
        retry: bool,
    },
}

/// What the leader answers a proposal forwarded to it
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ProposeResponse {
    /// Applied, with what the state machine produced
    Applied(ControlResponse),
    /// Not the leader; ask this one, or nobody if none is known
    NotLeader {
        /// The leader's record, if known
        leader: Option<MemberRecord>,
    },
}

/// Why a proposal produced no answer
#[derive(Debug, Clone)]
pub enum ProposeError {
    /// No leader could be reached within the deadline, and how the search for one ended
    NoLeader(NoLeaderEnd),
    /// The group is stopped or the RPC failed in a way that is not a missing leader
    Failed(String),
}

impl std::fmt::Display for ProposeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProposeError::NoLeader(end) => write!(f, "no control leader could be reached ({end})"),
            ProposeError::Failed(msg) => write!(f, "{msg}"),
        }
    }
}

/// How a proposal's search for a leader ended with none
///
/// One refusal covered a group that named no leader, members nobody could reach, and a leader that
/// stood but committed nothing in ten seconds, so a start that failed on it could not say which
/// it had met (item 432).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoLeaderEnd {
    /// The group named no leader within the wait for one
    NoneElected,
    /// The group named a leader whose record this node holds nowhere
    LeaderUnknown(NodeId),
    /// No member left to ask could be reached
    Unreachable,
    /// It followed as many hints as it may, each naming another leader
    Hops,
    /// Its deadline passed while it waited on this
    Deadline(Waiting),
}

impl std::fmt::Display for NoLeaderEnd {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NoLeaderEnd::NoneElected => write!(f, "its group named no leader within {ELECTION_WAIT:?}"),
            NoLeaderEnd::LeaderUnknown(node) => {
                write!(f, "its group named {node} the leader, whose record it does not hold")
            }
            NoLeaderEnd::Unreachable => write!(f, "no member left to ask could be reached"),
            NoLeaderEnd::Hops => write!(f, "it followed every hint it may, each naming another leader"),
            NoLeaderEnd::Deadline(waiting) => {
                write!(f, "its {PROPOSE_TIMEOUT:?} deadline passed while {waiting}")
            }
        }
    }
}

/// What a proposal was waiting on when its deadline passed
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Waiting {
    /// Nothing yet
    Starting,
    /// This node's own group, which leads or says it does, to take the write
    OwnGroup,
    /// A member, to answer the proposal forwarded to it
    Forwarded(NodeId),
    /// The group, to name a leader
    Election,
}

impl std::fmt::Display for Waiting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Waiting::Starting => write!(f, "it had asked nobody"),
            Waiting::OwnGroup => write!(f, "this node's own group held the write"),
            Waiting::Forwarded(node) => write!(f, "{node} held the forwarded proposal"),
            Waiting::Election => write!(f, "it waited for its group to name a leader"),
        }
    }
}

/// What the control thread is started with
struct Startup {
    /// The devices this node claimed ([F85](../../../../docs/src/features/devices-and-pools.md))
    devices: Arc<crate::server::devices::NodeDevices>,
    /// Where the store lives
    root: PathBuf,
    /// Every storage root the node writes under, with what it writes there
    roots: Vec<(PathBuf, Vec<RootUse>)>,
    /// Who this node is
    identity: Identity,
    /// Where the thread runs
    placement: ControlPlacement,
    /// What this node advertises
    member: MemberRecord,
    /// The policy a bootstrap seeds
    policy: BootstrapPolicy,
    /// Whether the configuration creates the cluster
    bootstrap: bool,
    /// The control addresses a joiner discovers the cluster through
    seeds: Vec<String>,
    /// Where particular members are dialled instead of where they advertise
    dial: BTreeMap<NodeId, DialOverride>,
    /// Where events go
    events: mpsc::Sender<ControlEvent>,
    /// Where requests come from
    requests: kanal::Receiver<ControlRequest>,
    /// The schema this node's build serves, which it initializes a cluster with and extends one
    /// to ([F93](../../../../docs/src/features/operations-and-the-real-cluster.md))
    schema: SchemaRecord,
    /// The pools and bindings its configuration writes, which an extension binds new buckets by
    pools: crate::shared::pools::PoolsConf,
    /// The tables it serves, with their stable identities
    tables: Vec<(String, TableId)>,
    /// The buckets its schema declares, and the tables each generated
    buckets: Vec<BucketRecord>,
    /// The largest frame the peer lanes accept
    max_frame_bytes: u32,
    /// The certificate and authority the peer lanes use, read at every handshake, if encrypted
    tls: PeerTlsHolder,
    /// Where this node's control listener binds
    bind: SocketAddr,
    /// The bounds and timers the peer lanes use
    transport: Transport,
    /// The migration settings, for the disk reserve a plan respects
    migration: Migration,
    /// The rebalance settings, for the caps and the interval a plan is driven at
    rebalance: Rebalance,
}

/// The control plane, which is only a namespace for `start`
pub struct ControlPlane;

impl ControlPlane {
    /// Start the control thread
    ///
    /// Returns as soon as the thread is spawned; [`ControlHandle::ready`] is what waits for the
    /// group. The member record is built here from the configuration and the identity, so the
    /// thread is handed facts rather than a config to interpret.
    ///
    /// # Arguments
    ///
    /// * `placement` - Where the thread runs
    /// * `identity` - Who this node is
    /// * `conf` - The configuration, which has to carry a `cluster:` block
    /// * `client` - The address clients reach the shards at
    /// * `shards` - How many slots this node has: the shard count every peer records for it
    /// * `physical` - How many executors it runs ([F47](../../../../docs/src/features/local-rehome.md))
    /// * `schema` - The schema it serves: its record, its tables and its buckets
    /// * `tls` - The peer lanes' certificate and authority
    /// * `devices` - The devices it claimed, which it reports and commits
    ///   ([F85](../../../../docs/src/features/devices-and-pools.md))
    ///
    /// # Errors
    ///
    /// Fails if the configuration is standalone or the thread cannot be spawned.
    #[instrument(name = "ControlPlane::start", skip_all, err(Debug))]
    pub fn start(
        placement: ControlPlacement,
        identity: Identity,
        conf: &Conf,
        client: String,
        shards: usize,
        physical: usize,
        schema: SchemaBuild,
        tls: PeerTlsHolder,
        devices: Arc<crate::server::devices::NodeDevices>,
    ) -> Result<ControlHandle, ServerError> {
        let cluster = conf
            .cluster
            .as_ref()
            .ok_or(ServerError::Shoal(ShoalError::NotClustered))?;
        // the schema this build serves, apart
        let SchemaBuild {
            record: schema,
            tables,
            buckets,
        } = schema;
        let schema_id = schema.id;
        // what this node tells the group about itself
        let advertise = cluster.advertised(&conf.networking.interface)?;
        // the wire range this node advertises, which the pin bounds above
        // ([F48](../../../../docs/src/features/rolling-compatibility.md))
        let (wire_min, wire_max) = PeerHello::range(cluster.transport.wire_version);
        // where this node stands: the host it names, or the machine's own name, and the rack and
        // zone it names ([F81](../../../../docs/src/features/failure-domains.md),
        // [F83](../../../../docs/src/features/rack-and-zone-domains.md))
        let failure_domains = cluster
            .failure_domains
            .resolve(super::stats::hostname())
            .map_err(|why| ServerError::Shoal(ShoalError::InvalidConfig(why)))?;
        let member = MemberRecord {
            node: identity.node,
            client: cluster.client_advertise.clone().unwrap_or(client),
            data: format!("{advertise}:{}", cluster.port),
            control: format!("{advertise}:{}", cluster.control_port),
            control_core: placement.cpu,
            control_shared: placement.shared,
            shards,
            physical,
            incarnation: identity.incarnation,
            weight: cluster.weight.unwrap_or(0),
            lead_weight: cluster.lead_weight.unwrap_or(0),
            failure_domains,
            wire_min,
            wire_max,
            capabilities: CAPABILITIES,
            schema_id,
            schema_lineage: schema.lineage.clone(),
            // what this run requires of a client, judged against what the cluster requires
            // ([Resolved #478](../../../../docs/src/appendix/resolved/cluster-requires-authentication.md))
            requires_auth: Some(conf.auth.required),
            build: env!("CARGO_PKG_VERSION").to_string(),
        };
        // where the control listener binds
        let bind: SocketAddr = format!("{advertise}:{}", cluster.control_port)
            .parse()
            .map_err(|_| {
                ServerError::Shoal(ShoalError::InvalidConfig(format!(
                    "the control listener address {advertise}:{} is not one",
                    cluster.control_port
                )))
            })?;
        let root = conf
            .storage
            .default
            .filesystem
            .latency_sensitive
            .path
            .clone();
        // the two channels: events up to the pool, requests down to the thread
        let (events_tx, events) = mpsc::channel();
        let (requests_tx, requests_rx) = kanal::bounded(64);
        let startup = Startup {
            devices,
            root,
            // every root the capacity report measures, from the configuration once
            // ([F82](../../../../docs/src/features/root-capacity.md))
            roots: conf.storage.root_uses(),
            identity,
            placement: placement.clone(),
            member,
            // the cluster block's policy, with the grants the `auth` section seeds
            // ([F77](../../../../docs/src/features/authorization.md)), whether it requires
            // authentication of every member's clients (Resolved #478),
            // and the pools and bindings the `storage` section seeds
            // ([F80](../../../../docs/src/features/object-wire.md))
            policy: cluster
                .policy()
                .with_grants(seeded_grants(&conf.auth.grants))
                .with_authentication(conf.auth.required)
                .with_objects(&conf.storage.objects()),
            bootstrap: cluster.bootstrap,
            seeds: cluster.seeds.clone(),
            dial: cluster.dial.clone(),
            events: events_tx,
            requests: requests_rx,
            schema,
            pools: conf.storage.objects(),
            tables,
            buckets,
            max_frame_bytes: conf.networking.max_frame_bytes,
            tls,
            bind,
            transport: cluster.transport.clone(),
            migration: cluster.migration.clone(),
            rebalance: cluster.rebalance.clone(),
        };
        // the thread, pinned to its core, running the group until told to stop
        let thread = LocalExecutorBuilder::new(Placement::Fixed(placement.cpu))
            .name("shoal-control")
            .spawn(move || run(startup))?;
        Ok(ControlHandle {
            requests: requests_tx,
            events,
            thread: Some(thread),
            placement,
            ready: false,
            failed: RefCell::new(None),
        })
    }
}

/// The pool's handle to the control thread
pub struct ControlHandle {
    /// Where requests go
    requests: kanal::Sender<ControlRequest>,
    /// Where events come from
    events: Receiver<ControlEvent>,
    /// The thread, until it is joined
    thread: Option<glommio::ExecutorJoinHandle<Result<(), ServerError>>>,
    /// Where the thread runs
    placement: ControlPlacement,
    /// Whether the thread has reported ready
    ready: bool,
    /// Why the thread failed, as it said before it exited, kept once read
    ///
    /// So an ask that finds the thread gone names why rather than only that it is gone, as a
    /// joiner's start does when its admission is refused between its ready and its first ask for
    /// the map ([Resolved #478](../../../../docs/src/appendix/resolved/cluster-requires-authentication.md)).
    failed: RefCell<Option<String>>,
}

impl ControlHandle {
    /// Where the control thread runs
    pub fn placement(&self) -> &ControlPlacement {
        &self.placement
    }

    /// A sender the shards use to report their health and relay admin calls
    #[must_use]
    pub fn requests(&self) -> kanal::Sender<ControlRequest> {
        self.requests.clone()
    }

    /// Wait until the thread is serving, or report that it failed
    ///
    /// # Arguments
    ///
    /// * `deadline` - When to stop waiting
    ///
    /// # Errors
    ///
    /// Reports a control plane that failed as [`ServerError::ControlFailed`], and one that is
    /// still starting at the deadline the same way.
    pub fn ready(&mut self, deadline: Instant) -> Result<(), ServerError> {
        if self.ready {
            return Ok(());
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        match self.events.recv_timeout(remaining) {
            Ok(ControlEvent::Ready) => {
                self.ready = true;
                Ok(())
            }
            Ok(ControlEvent::Failed(error)) => Err(ServerError::ControlFailed { error }),
            Err(RecvTimeoutError::Timeout) => Err(ServerError::ControlFailed {
                error: format!("not ready after {remaining:?}"),
            }),
            Err(RecvTimeoutError::Disconnected) => Err(ServerError::ControlFailed {
                error: "exited before reporting ready".to_string(),
            }),
        }
    }

    /// Whether the control plane has failed, and why
    ///
    /// Once failed it stays failed: what the thread said is kept, so every later call, and every
    /// ask that finds the thread gone, names it.
    pub fn failure(&self) -> Option<String> {
        let mut failed = self.failed.borrow_mut();
        // the thread sends why before it drops its requests, so a failure is read before the
        // disconnection it ends in
        if failed.is_none() {
            match self.events.try_recv() {
                Ok(ControlEvent::Failed(error)) => *failed = Some(error),
                Ok(ControlEvent::Ready) | Err(TryRecvError::Empty) => {}
                Err(TryRecvError::Disconnected) => {
                    *failed = Some("the control thread exited".to_string());
                }
            }
        }
        failed.clone()
    }

    /// The error for an ask the thread did not answer: why it failed, if it said
    ///
    /// # Arguments
    ///
    /// * `otherwise` - What to say for a thread that has not said it failed
    fn unanswered(&self, otherwise: impl FnOnce() -> String) -> ServerError {
        // a failed thread's own reason, or what the caller saw
        ServerError::ControlFailed {
            error: self.failure().unwrap_or_else(otherwise),
        }
    }

    /// Ask the thread something and wait for its answer
    ///
    /// # Arguments
    ///
    /// * `build` - Builds the request around the reply channel
    /// * `what` - What was asked, for the error
    fn ask<T>(
        &self,
        build: impl FnOnce(mpsc::Sender<T>) -> ControlRequest,
        what: &str,
    ) -> Result<T, ServerError> {
        let (tx, rx) = mpsc::channel();
        // a thread that is gone has said why, which is what is reported
        self.requests
            .send(build(tx))
            .map_err(|_| self.unanswered(|| "the control thread is not answering".to_string()))?;
        rx.recv_timeout(REQUEST_TIMEOUT)
            .map_err(|_| self.unanswered(|| format!("the control thread did not answer {what}")))
    }

    /// Ping a peer over the control lane and report the round trip
    ///
    /// # Arguments
    ///
    /// * `node` - The peer to ping
    ///
    /// # Errors
    ///
    /// Fails if the control thread is gone or the peer did not answer.
    pub fn ping(&self, node: NodeId) -> Result<Duration, ServerError> {
        self.ask(|reply| ControlRequest::Ping { node, reply }, "a ping")?
            .map_err(|error| ServerError::ControlFailed { error })
    }

    /// Send a peer a vote for a low term and report its answer
    ///
    /// # Arguments
    ///
    /// * `node` - The peer to probe
    ///
    /// # Errors
    ///
    /// Fails if the control thread is gone or the peer did not answer.
    pub fn vote_probe(&self, node: NodeId) -> Result<VoteProbe, ServerError> {
        self.ask(
            |reply| ControlRequest::VoteProbe { node, reply },
            "a vote probe",
        )?
        .map_err(|error| ServerError::ControlFailed { error })
    }

    /// The cluster as this node sees it
    ///
    /// # Errors
    ///
    /// Fails if the control thread is gone.
    pub fn topology(&self) -> Result<TopologyView, ServerError> {
        self.ask(ControlRequest::Topology, "a topology request")
    }

    /// Every control link this node holds
    ///
    /// # Errors
    ///
    /// Fails if the control thread is gone.
    pub fn links(&self) -> Result<ControlLinksView, ServerError> {
        self.ask(ControlRequest::Links, "a link view request")
    }

    /// This member's elections and consensus answers, as it recorded them
    ///
    /// # Errors
    ///
    /// Fails if the control thread is gone.
    pub fn metrics(&self) -> Result<ControlMetricsView, ServerError> {
        self.ask(ControlRequest::Metrics, "a control metrics request")
    }

    /// Where this node stands
    ///
    /// # Errors
    ///
    /// Fails if the control thread is gone.
    pub fn readiness(&self) -> Result<ReadinessView, ServerError> {
        self.ask(ControlRequest::Readiness, "a readiness request")
    }

    /// The map as it is now
    ///
    /// # Errors
    ///
    /// Fails if the control thread is gone.
    pub fn map(&self) -> Result<Arc<TabletMap>, ServerError> {
        self.ask(ControlRequest::Map, "the map")
    }

    /// Hand the thread where new maps go, and wait until the current one has gone there
    ///
    /// # Arguments
    ///
    /// * `sink` - Where every map goes from now on
    ///
    /// # Errors
    ///
    /// Fails if the control thread is gone.
    pub fn attach_sink(&self, sink: MapSink) -> Result<(), ServerError> {
        self.ask(
            |ack| ControlRequest::AttachSink(sink, ack),
            "a sink attachment",
        )
    }

    /// Make an administrative request as the process itself
    ///
    /// # Arguments
    ///
    /// * `request` - What is asked
    /// * `principal` - Who is asking, if a wire principal is
    /// * `trusted` - Whether the caller is the process itself
    ///
    /// # Errors
    ///
    /// Fails if the control thread is gone or did not answer within the proposal deadline.
    pub fn admin(
        &self,
        request: AdminRequest,
        principal: Option<String>,
        trusted: bool,
    ) -> Result<AdminResponse, ServerError> {
        let (reply, rx) = kanal::bounded(1);
        // a thread that is gone has said why, which is what is reported
        self.requests
            .send(ControlRequest::Admin(AdminCall {
                request,
                principal,
                trusted,
                reply,
            }))
            .map_err(|_| self.unanswered(|| "the control thread is not answering".to_string()))?;
        rx.recv_timeout(PROPOSE_TIMEOUT + REQUEST_TIMEOUT).map_err(|_| {
            self.unanswered(|| "the control thread did not answer an admin request".to_string())
        })
    }

    /// A handle that can make administrative requests as the process, from any thread
    ///
    /// What a benchmark's background thread holds to ask for a repair mid-run
    /// ([F44](../../../../docs/src/features/repair.md)).
    #[must_use]
    pub fn admin_sender(&self) -> AdminSender {
        AdminSender {
            requests: self.requests.clone(),
        }
    }

    /// Send the leader one stale report, for a test
    ///
    /// # Errors
    ///
    /// Fails if the control thread is gone or the report could not be sent.
    pub fn stale_report(&self) -> Result<(), ServerError> {
        self.ask(ControlRequest::StaleReport, "a stale report")?
            .map_err(|error| ServerError::ControlFailed { error })
    }

    /// Stop the group and join the thread
    ///
    /// # Errors
    ///
    /// Returns whatever the thread returned.
    #[instrument(name = "ControlHandle::shutdown", skip_all, err(Debug))]
    pub fn shutdown(mut self) -> Result<(), ServerError> {
        // a thread that is already gone cannot be told anything
        let _ = self.requests.send(ControlRequest::Shutdown);
        match self.thread.take() {
            Some(thread) => thread.join()?,
            None => Ok(()),
        }
    }
}

/// Everything that can happen to the control loop
enum Event {
    /// The pool asked something
    Pool(ControlRequest),
    /// A peer sent a membership RPC
    Rpc(Inbound),
    /// The detector's report interval elapsed
    ReportTick,
    /// The ping interval elapsed
    PingTick,
    /// The group's metrics changed
    Metrics(Box<RaftMetrics<ControlConfig>>),
    /// The state machine applied more of the log
    Applied,
    /// A joiner's admission finished
    Joined(Result<(ClusterId, NodeId), String>),
    /// This node's own observation finished
    Observed(Result<ControlResponse, ProposeError>),
    /// A promotion finished
    Promoted(NodeId, Result<(), String>),
    /// A rewrite of a moved member's addresses into the membership finished
    Readdressed(NodeId, Result<(), String>),
    /// An admission finished, and the next queued joiner may be admitted
    Admitted,
    /// A report was answered, or refused
    Reported(Result<Vec<u8>, RpcFailure>),
    /// A ping was answered, or not
    Pinged(NodeId, Result<Duration, ()>),
    /// A health verdict this leader proposed finished
    HealthProposed(NodeId, Result<ControlResponse, ProposeError>),
    /// A grace count this leader proposed finished
    GraceProposed(NodeId, Result<ControlResponse, ProposeError>),
    /// A plan's progress this leader proposed finished
    PlanProposed(Uuid, Result<ControlResponse, ProposeError>),
    /// A drained member's removal from the control group finished, or not
    Finished(Uuid, NodeId, Result<(), String>),
}

/// What one ping learned about a member, this node's local view
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reachability {
    /// The last round trip, in microseconds
    pub rtt_us: u32,
    /// Consecutive pings that got no answer
    pub misses: u32,
}

/// What the loop owns
///
/// Never borrowed across an await: every handler that awaits is a task spawned with clones of
/// the handles here, posting what it learned back as an [`Event`].
struct Core {
    /// The devices this node claimed, whose figures it reports and whose identity it commits
    /// ([F85](../../../../docs/src/features/devices-and-pools.md))
    devices: Arc<crate::server::devices::NodeDevices>,
    /// When this node last proposed its devices, so a proposal in flight is not repeated
    devices_proposed: Option<Instant>,
    /// The classes of this node's devices whose journal was lost at its start, whose pools are
    /// asked a light scrub once the cluster answers, to find what the journal had not applied (F91)
    journal_scrubs: std::collections::BTreeSet<String>,
    /// When the leader last proposed a pool's pin, so one in flight is not raced (F86)
    pins_proposed: Option<Instant>,
    /// When the leader last proposed a pool's target or a device's retirement (F88)
    targets_proposed: Option<Instant>,
    /// The failed devices, and the ended ones holding nothing, this leader last proposed for each
    /// member, so a change is proposed once
    devices_reported: BTreeMap<NodeId, ReportedDevices>,
    /// The devices this leader proposed a drain of for their node's checksum failures, so each is
    /// proposed once (F92)
    drains_proposed: std::collections::BTreeSet<crate::shared::devices::DeviceId>,
    /// The sequence this leader's own device reports are proposed at
    device_seq: u64,
    /// The pool map generation the leader last fitted its pools at, and whether a fit is running
    fitted: Rc<std::cell::Cell<(u64, bool)>>,
    /// The pools and bindings that fit was of, so one an extension changed is fitted again
    fitted_objects: crate::shared::pools::ObjectPolicy,
    /// This node
    node: NodeId,
    /// Where the store lives
    root: PathBuf,
    /// Every storage root this node writes under, with what it writes there
    roots: Vec<(PathBuf, Vec<RootUse>)>,
    /// Every root as the last report tick measured it
    measured: Vec<RootCapacity>,
    /// Where the thread runs
    placement: ControlPlacement,
    /// What this node advertises
    member: MemberRecord,
    /// The policy the configuration would seed
    policy: BootstrapPolicy,
    /// The schema this node's build serves
    schema: SchemaRecord,
    /// The pools and bindings this node's configuration writes
    pools: crate::shared::pools::PoolsConf,
    /// The tables this node serves
    tables: Vec<(String, TableId)>,
    /// The buckets this node's schema declares, and the tables each generated
    buckets: Vec<BucketRecord>,
    /// The control addresses a joiner discovers the cluster through
    seeds: Vec<String>,
    /// The bounds and timers
    transport: Transport,
    /// The group
    raft: Raft<ControlConfig, ControlStateMachine>,
    /// The state machine
    machine: ControlStateMachine,
    /// The control network
    network: PeerNetwork,
    /// The peer lanes' certificate and authority, which `ReloadTls` swaps whole
    /// ([F50](../../../../docs/src/features/cluster-operations.md))
    tls: PeerTlsHolder,
    /// What this node says about itself
    local: Rc<RefCell<Local>>,
    /// Where events to the pool go
    events: mpsc::Sender<ControlEvent>,
    /// Where events to this loop go
    tx: kanal::AsyncSender<Event>,
    /// The map as last built
    map: Arc<TabletMap>,
    /// Where new maps go
    sink: Option<MapSink>,
    /// The leader the metrics last named
    leader: Option<NodeId>,
    /// Whether this node is the leader
    is_leader: bool,
    /// The last metrics seen
    metrics: Option<Box<RaftMetrics<ControlConfig>>>,
    /// What this member records about its elections and consensus answers, shared with its
    /// network, listener and log (item 432)
    record: Rc<ElectionRecord>,
    /// Where this node stands with its group
    status: JoinStatus,
    /// Whether this node's own observation is in flight
    observing: bool,
    /// When the next observation may start, after one failed
    observe_after: Option<Instant>,
    /// Whether the test hold on the first observation has been applied, so it is applied once
    observe_held: bool,
    /// Whether a promotion is in flight
    promoting: bool,
    /// Whether this member has stopped standing for election because it can reach nobody
    ///
    /// A member cut off on every lane keeps electing - it times out, votes for itself at the
    /// next term, is answered by nobody, and again - and comes back with a term far above the
    /// survivors', which disrupts their leader and once tripped an assertion in the engine.
    /// So a member whose every control link is down stops standing until one comes back
    /// ([Resolved #106](../../../../docs/src/appendix/resolved/isolated-member-term-inflation.md)).
    isolated: bool,
    /// Whether a rewrite of a moved member's addresses into the membership is in flight
    /// ([F50](../../../../docs/src/features/cluster-operations.md))
    readdressing: bool,
    /// Whether a join is in flight
    joining: bool,
    /// Whether an admission is in flight, since the group takes one membership change at a time
    admitting: bool,
    /// The joiners waiting to be admitted, in the order they asked
    join_queue: std::collections::VecDeque<(Inbound, JoinRequest)>,
    /// The shards that have failed on this node
    shards_failed: Vec<u16>,
    /// The next report's sequence
    report_seq: u64,
    /// What this node's own pings learned
    reachability: BTreeMap<NodeId, Reachability>,
    /// Every peer's smoothed round trips, which judge whether this node's own links are slow
    link_rtts: BTreeMap<NodeId, super::links::LinkRtt>,
    /// The judgement of this node's own links over time
    link_judge: super::links::LinkJudge,
    /// The shard health last proposed, so a change is proposed once
    reported_shards: Vec<u16>,
    /// The quarantined copies across this node's shards, as they last reported
    quarantined: Vec<QuarantinedCopy>,
    /// The quarantined copies last proposed, so a change is proposed once
    reported_quarantine: Vec<QuarantinedCopy>,
    /// The failure detector, which only a leader feeds
    detector: Detector,
    /// When this node last judged its members, which says whether its own loop stood still
    last_judged: Option<Instant>,
    /// The members whose health this leader is proposing, so one verdict is in flight per member
    health_in_flight: BTreeSet<NodeId>,
    /// What every shard last reported about its tablet groups, by shard
    replication: BTreeMap<usize, std::sync::Arc<crate::server::replication::ShardReplication>>,
    /// The migration settings, for the disk reserve a plan respects
    migration: Migration,
    /// The rebalance settings, for the caps and the interval a plan is driven at
    rebalance: Rebalance,
    /// What every member last reported about its capacity, as this leader heard it
    capacity: BTreeMap<NodeId, NodeCapacity>,
    /// The newest wire version every member last reported, as this leader heard it
    ///
    /// From the running builds, never from the committed records: a build from before the
    /// field persisted every record without it, so a state restored on such a build reads the
    /// floor for members that speak more. An activation carries these, so every replica
    /// judges the same claim ([F48](../../../../docs/src/features/rolling-compatibility.md)).
    wires: BTreeMap<NodeId, u8>,
    /// What this leader has counted of each down member's grace since it last committed it
    grace_seen: BTreeMap<NodeId, GraceLocal>,
    /// The members whose grace this leader is committing, so one count is in flight per member
    grace_in_flight: BTreeSet<NodeId>,
    /// The plans whose progress this leader is committing, one proposal in flight per plan
    plan_in_flight: BTreeSet<Uuid>,
    /// The plans whose member this leader is taking out of the control group
    finishing: BTreeSet<Uuid>,
    /// When the plans were last looked at
    last_plan: Option<Instant>,
    /// The topology version the plans were last looked at against
    planned_at: u64,
    /// How many reports have changed the capacity table since the plans were looked at
    capacity_moved: bool,
    /// This node's trailing rates, derived from its shards' reports on every report tick
    /// ([F52](../../../../docs/src/features/cluster-stats.md))
    stats_tracker: NodeStatsTracker,
    /// This node's figures as the last report tick derived them
    last_stats: Option<NodeStats>,
    /// Every member's figures as this leader last heard them, with when; never committed
    stats: BTreeMap<NodeId, (NodeStats, Instant)>,
    /// The records of ended backups this node wrote beside their files, and those being written
    /// (item 322)
    backup_records: Rc<RefCell<BackupRecords>>,
}

/// What a node knows of the records it writes beside ended backups' files (item 322)
#[derive(Default)]
struct BackupRecords {
    /// Whether the backups that ended before this start were looked at
    seeded: bool,
    /// The backups whose record this node wrote, or found written
    written: BTreeSet<Uuid>,
    /// The backups whose record is being written now
    writing: BTreeSet<Uuid>,
    /// The backups whose record failed to be written, with when it last failed
    failed: BTreeMap<Uuid, Instant>,
    /// The backups whose record failed to be written, warned of once each
    warned: BTreeSet<Uuid>,
}

/// How long a backup's record that failed to be written waits before it is tried again (item 322)
const RECORD_RETRY: Duration = Duration::from_secs(30);

impl Core {
    /// The topology as this node sees it
    fn topology(&self) -> TopologyView {
        let state = self.machine.state();
        let desired_rf = state.desired_rf();
        let active_rf = state.active_rf();
        let grace_ms = state
            .policy
            .as_ref()
            .and_then(|policy| policy.auto_remove_after)
            .map(|grace| u64::try_from(grace.duration().as_millis()).unwrap_or(u64::MAX));
        // what this node holds of a member's capacity, by the rule the Stats read follows: the
        // leader's table on the leader, and this node's own measurement anywhere else, since a
        // table a former leader kept is figures nobody reports to it any more
        // ([Resolved #232](../../../../docs/src/appendix/resolved/former-leader-capacity.md))
        let own = (!self.is_leader).then(|| {
            let (roots, groups) = self.own_capacity();
            NodeCapacity {
                roots,
                devices: self.devices.reports(),
                group_bytes: groups.into_iter().collect(),
                at: Instant::now(),
                incarnation: self.member.incarnation,
            }
        });
        let held = |node: NodeId| -> Option<&NodeCapacity> {
            if self.is_leader {
                self.capacity.get(&node)
            } else if node == self.node {
                own.as_ref()
            } else {
                None
            }
        };
        let members = state
            .members
            .values()
            .map(|member| {
                let capacity = held(member.record.node);
                MemberView {
                    state_name: member.state_name().to_string(),
                    weight: member.record.effective_weight(),
                    grace_remaining_ms: match (&member.grace, grace_ms) {
                        (Some(grace), Some(total)) if !grace.expired => {
                            Some(total.saturating_sub(grace.elapsed_ms))
                        }
                        _ => None,
                    },
                    free_bytes: capacity
                        .and_then(|capacity| tightest(&capacity.roots))
                        .map(|root| root.free_bytes),
                    roots: capacity
                        .map(|capacity| capacity.roots.clone())
                        .unwrap_or_default(),
                    devices: capacity
                        .map(|capacity| capacity.devices.clone())
                        .unwrap_or_default(),
                    held_bytes: capacity.map(|capacity| capacity.group_bytes.values().sum()),
                    state: member.clone(),
                }
            })
            .collect();
        TopologyView {
            cluster: state
                .cluster
                .or(self.local.borrow().cluster)
                .unwrap_or_default(),
            node: self.node,
            incarnation: self.member.incarnation,
            control: self.status,
            leader: self.leader,
            term: self
                .metrics
                .as_ref()
                .map_or(0, |metrics| metrics.current_term),
            version: state.topology_version,
            members,
            voters: state.voters(),
            learners: state.learners(),
            joint: state.joint,
            initialized: state.initialized.clone(),
            desired_rf,
            active_rf,
            missing_replicas: desired_rf.saturating_sub(active_rf),
            up_members: state.up_members(),
            control_core: self.placement.cpu,
            control_shared: self.placement.shared,
            plans: state.open_plans().into_iter().cloned().collect(),
            tombstones: state.tombstones.clone(),
            under_replicated_sets: state.under_replicated_sets(),
            auto_remove_after_ms: grace_ms,
            wire: {
                // every member not removed, by the newest version it speaks: its committed
                // record, or the report this node heard while leading if that says more,
                // since a record persisted by an older build lost the field
                let reported: Vec<u8> = state
                    .members
                    .values()
                    .filter(|member| member.phase != MemberPhase::Removed)
                    .map(|member| {
                        let node = member.record.node;
                        let reported = self.wires.get(&node).copied().unwrap_or(0);
                        let heard = self.network.wires().get(&node).copied().unwrap_or(0);
                        member.record.wire_max().max(reported).max(heard)
                    })
                    .collect();
                WireView {
                    activated: state.activated_wire(),
                    floor: MIN_PEER_VERSION,
                    newest: PROTOCOL_VERSION,
                    min_member: reported.iter().copied().min().unwrap_or(MIN_PEER_VERSION),
                    max_member: reported.iter().copied().max().unwrap_or(MIN_PEER_VERSION),
                }
            },
            schema: state.schema.as_ref().map(|schema| schema.id),
            policy: state.policy,
            admin_reads: ADMIN_READS.iter().map(|read| (*read).to_string()).collect(),
            admin_mutations: ADMIN_MUTATIONS
                .iter()
                .map(|mutation| (*mutation).to_string())
                .collect(),
        }
    }

    /// Where this node stands
    fn readiness(&self) -> ReadinessView {
        let map = &self.map;
        ReadinessView {
            process: true,
            control: self.status,
            leader: self.leader,
            is_leader: self.is_leader,
            voters: map
                .members
                .values()
                .filter(|member| member.role == MemberRole::Voter)
                .count(),
            learners: map
                .members
                .values()
                .filter(|member| member.role == MemberRole::Learner)
                .count(),
            data: DataReadiness {
                initialized: self.machine.state().initialized.is_some(),
                placed: map.places(self.node),
                routes: map.coordinates(self.node),
                members_up: map.up(),
                desired_rf: map.desired_rf,
                active_rf: map.active_rf(),
                // a write through any member of an initialized cluster is coordinated, so its
                // admission is the map's whether or not this node is placed
                default_writes: if map.coordinates(self.node) {
                    map.write_admission()
                } else {
                    Err(QuorumShortfall {
                        have: map.up(),
                        need: map.quorum_for(map.write_consistency),
                    })
                },
                shards_failed: self.shards_failed.clone(),
                // each shard's report copied out of what it shares with its shard, only when read
                replication: crate::server::replication::NodeReplication::fold(
                    self.replication.values().map(|report| (**report).clone()).collect(),
                ),
                pools: self.pool_readiness(),
            },
        }
    }

    /// Rebuild the map from the applied state and push it if its version moved
    ///
    /// Called for every applied command, most of which move no version: those cost no rebuild,
    /// since a map whose version and leader did not move is never pushed (Resolved #243).
    fn publish(&mut self) {
        let state = self.machine.state();
        if state.topology_version == self.map.version && self.leader == self.map.leader {
            return;
        }
        let map = TabletMap::from_state(&state, self.leader, &self.tables);
        // the control lane refuses a peer below the committed schema as the shards' lanes do
        self.local.borrow_mut().committed = map.schema;
        // the leader is not part of the version, so a leader change alone still goes out
        let moved = map.version != self.map.version || map.leader != self.map.leader;
        if !moved {
            return;
        }
        let map = Arc::new(map);
        self.map = map.clone();
        if let Some(sink) = &mut self.sink {
            sink(map);
        }
    }

    /// Write the record of every backup that ended beside its files on this node (item 322)
    ///
    /// Every node writes the same bytes from its committed state, so wherever a backup's files are
    /// gathered from, its record is among them, and a restore refuses a backup without one. A
    /// backup that ended before this start is written only into a directory this node holds and
    /// only where its record is missing, so a backup an operator removed is not made again; one
    /// that ends while this node runs is written whether this node wrote any of its files or not.
    /// A write that fails is tried again on a command applied later, and warned of once. Shards
    /// never see a backup once it is done, so this is the control plane's, on every node.
    fn record_backups(&mut self) {
        let records = self.backup_records.clone();
        // every ended backup not yet written or being written, read without a copy of the state
        let pending: Vec<(Uuid, PathBuf, Vec<u8>)> = self.machine.with_state(|state| {
            let Some(cluster) = state.cluster else {
                return Vec::new();
            };
            let known = records.borrow();
            state
                .backups
                .values()
                .filter(|record| !known.written.contains(&record.op) && !known.writing.contains(&record.op))
                // one that failed waits a while before it is tried again
                .filter(|record| known.failed.get(&record.op).is_none_or(|at| at.elapsed() >= RECORD_RETRY))
                .filter_map(|record| {
                    let file = BackupRecordFile::of(record, cluster, &state.tables)?;
                    let bytes = serde_json::to_vec_pretty(&file).ok()?;
                    Some((record.op, PathBuf::from(&record.path).join(record.op.to_string()), bytes))
                })
                .collect()
        });
        // whether this is the look at the backups that ended before this start
        let seeded = std::mem::replace(&mut records.borrow_mut().seeded, true);
        let node = self.node;
        for (op, dir, bytes) in pending {
            records.borrow_mut().writing.insert(op);
            let records = records.clone();
            glommio::spawn_local(async move {
                // one that ended before this start only where this node holds it, and lacks it
                let wanted = seeded || (dir.is_dir() && !dir.join(BACKUP_RECORD_FILE).exists());
                let wrote = if wanted {
                    write_record_file(&dir, node, bytes).await.map(|()| true)
                } else {
                    Ok(false)
                };
                let mut records = records.borrow_mut();
                records.writing.remove(&op);
                match wrote {
                    Ok(written) => {
                        records.failed.remove(&op);
                        records.written.insert(op);
                        if written {
                            event!(Level::INFO, msg = "wrote a backup's record beside its files", %op, dir = %dir.display());
                        }
                    }
                    // tried again on a later command, and said once
                    Err(error) => {
                        records.failed.insert(op, Instant::now());
                        if records.warned.insert(op) {
                            event!(Level::WARN, msg = "could not write a backup's record beside its files, which a restore of it needs; tried again on a later command", %op, dir = %dir.display(), %error);
                        }
                    }
                }
            })
            .detach();
        }
    }

    /// Whether a principal is one the committed policy names as an admin
    ///
    /// # Arguments
    ///
    /// * `principal` - Who asked, if the connection authenticated
    /// * `state` - The applied state
    fn is_admin(&self, principal: &Option<String>, state: &ControlState) -> bool {
        let admins = state
            .policy
            .as_ref()
            .map(|policy| policy.admins.clone())
            .unwrap_or_default();
        principal
            .as_ref()
            .is_some_and(|principal| admins.contains(principal))
    }

    /// The committed record of a member, for dialling it
    fn record_of(&self, node: NodeId) -> Option<MemberRecord> {
        self.machine
            .state()
            .members
            .get(&node)
            .map(|member| member.record.clone())
    }

    /// The leader's committed record, if one is known
    fn leader_record(&self) -> Option<MemberRecord> {
        self.leader.and_then(|leader| self.record_of(leader))
    }

    /// Fail the thread: tell the pool, and stop
    fn fail(&self, error: &ServerError) {
        let _ = self.events.send(ControlEvent::Failed(format!("{error}")));
    }
}

/// Everything the thread does, from open to shutdown
///
/// A failure anywhere is reported as [`ControlEvent::Failed`] and returned; the pool sees both,
/// one through `ready` or `failure` and one through `exit`.
///
/// # Arguments
///
/// * `startup` - What the thread was started with
async fn run(startup: Startup) -> Result<(), ServerError> {
    let events = startup.events.clone();
    match serve(startup).await {
        Ok(()) => Ok(()),
        Err(error) => {
            let _ = events.send(ControlEvent::Failed(format!("{error}")));
            Err(error)
        }
    }
}

/// Open the store, run the group, and answer events until shutdown
///
/// # Arguments
///
/// * `startup` - What the thread was started with
#[allow(clippy::too_many_lines)]
async fn serve(startup: Startup) -> Result<(), ServerError> {
    let Startup {
        devices,
        root,
        roots,
        identity,
        placement,
        member,
        policy,
        bootstrap,
        seeds,
        dial,
        events,
        requests,
        schema,
        pools,
        tables,
        buckets,
        max_frame_bytes,
        tls,
        bind,
        transport,
        migration,
        rebalance,
    } = startup;
    let node = identity.node;
    // the store, recovered from whatever the directory holds
    let dir = root.join(CONTROL_DIR);
    let (log, machine) = store::open(&dir).await?;
    // the cluster: the marker's, or none for a joiner that has not adopted one
    let recovered = machine.state();
    let cluster_name = identity
        .cluster
        .or(recovered.cluster)
        .map_or_else(|| "joining".to_string(), |cluster| cluster.to_string());
    // a node that was leading when it stopped comes back as a follower and stands for election
    // like anybody else: openraft would otherwise restore it as the leader of its old term, with
    // no lease until a quorum answers, and a directory copied from a leader would come back as a
    // second leader of that term. A member whose peers are all gone then writes nothing to its
    // log until a majority elects somebody, which is what C1's restart rule asks for
    let config = Config {
        cluster_name,
        enable_leader_restore: Some(false),
        // a member asks whether it would be granted before it stands, so one cut off by
        // dropped packets, whose links stay up and so is not isolated as #106 judges it, does
        // not come back at a term that unseats the leader
        // ([Resolved #144](../../../../docs/src/appendix/resolved/post-heal-elections.md))
        enable_pre_vote: Some(true),
        // a member that wins its identity from a copy of its directory holds a log shorter
        // than what its earlier run acknowledged - the copy was taken before those entries -
        // and the leader, which now dials the winner where it is, meets the reversion the
        // moment it appends: it resets the member's progress and feeds it again rather than
        // stopping, the same rule the data groups follow
        // ([F50](../../../../docs/src/features/cluster-operations.md),
        // [Resolved #99](../../../../docs/src/appendix/resolved/durable-log-reversion.md))
        allow_log_reversion: Some(true),
        // a follower that acknowledged replication within a heartbeat interval is not sent a
        // heartbeat as well, so a group whose appends are answered late, past the heartbeat's own
        // budget, keeps its lease on the appends it commits by, as the data groups do
        // ([O65](../../../../docs/src/appendix/optimizations.md#o65-heartbeats-to-followers-that-just-acknowledged-replication),
        // item 358); openraft needs interval + this + a tick under the election timeout, and
        // 50 + 50 + 10 is under 150
        heartbeat_min_interval: Some(50),
        ..Config::default()
    }
    .validate()
    .map_err(|error| ServerError::ControlFailed {
        error: format!("openraft config: {error}"),
    })?;
    // what this node says about itself on the control lane, and the rustls configs it uses
    let local = Rc::new(RefCell::new(Local::new(
        &identity,
        member.shards,
        &schema.lineage,
        max_frame_bytes,
        transport.wire_version,
    )));
    // a control node that asked for TLS refuses to start if the kernel cannot do kTLS, the
    // same as a shard listener; the material itself was read by the pool into the holder
    if tls.is_encrypted() && !crate::shared::tls::ktls::is_available() {
        return Err(
            crate::shared::tls::TlsError::UlpUnavailable(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "the 'tls' kernel module is not loaded",
            ))
            .into(),
        );
    }
    // the network the group drives its peers with, dialling committed records
    let network = PeerNetwork::new(local.clone(), dial, tls.clone(), transport.clone());
    // what the member records about its elections, which the log times its vote saves into
    let record = network.record();
    log.record_into(record.clone());
    let raft = Raft::<ControlConfig, ControlStateMachine>::new(
        node,
        Arc::new(config),
        network.clone(),
        log,
        machine.clone(),
    )
    .await
    .map_err(|error| ServerError::ControlFailed {
        error: format!("starting the group: {error}"),
    })?;
    // the one channel every event arrives on
    let (tx, rx) = kanal::unbounded_async::<Event>();
    // a fresh bootstrap creates its group and its cluster before anything else can see it
    let initialized = raft
        .is_initialized()
        .await
        .map_err(|error| ServerError::ControlFailed {
            error: format!("{error}"),
        })?;
    let fresh_bootstrap = bootstrap && !initialized && recovered.cluster.is_none();
    if fresh_bootstrap {
        let mut members = BTreeMap::new();
        members.insert(node, member.clone());
        raft.initialize(members)
            .await
            .map_err(|error| ServerError::ControlFailed {
                error: format!("initializing the group: {error}"),
            })?;
        // a group of one elects itself; wait for it
        raft.wait(Some(LEADER_TIMEOUT))
            .current_leader(node, "the control group elects this node")
            .await
            .map_err(|error| ServerError::ControlFailed {
                error: format!("{error}"),
            })?;
        let cluster = identity
            .cluster
            .ok_or(ServerError::Shoal(ShoalError::NotClustered))?;
        let response = raft
            .client_write(ControlCommand::Bootstrap {
                cluster,
                policy: policy.clone(),
                member: member.clone(),
            })
            .await
            .map_err(|error| ServerError::ControlFailed {
                error: format!("writing the bootstrap: {error}"),
            })?;
        match response.data {
            ControlResponse::Applied { topology_version } => {
                observe(&root, topology_version).await?
            }
            other => {
                return Err(ServerError::ControlFailed {
                    error: format!("the control group refused the bootstrap: {other:?}"),
                })
            }
        }
    } else if let (Some(marker), Some(committed)) = (identity.cluster, recovered.cluster) {
        // a member whose directory and log disagree about its cluster is a directory copied
        // between clusters
        if marker != committed {
            return Err(ServerError::Shoal(ShoalError::WrongCluster {
                found: committed,
                expected: Some(marker),
            }));
        }
    }
    // record what recovery found, before anything new is written
    let recovered = machine.state();
    if recovered.topology_version > 0 {
        observe(&root, recovered.topology_version).await?;
    }
    // a node whose own log says the cluster activated a wire version it cannot speak stops
    // here, before it serves anything: every peer would refuse it at the door, and a pin or a
    // build below the activation is the operator's to lift
    // ([F48](../../../../docs/src/features/rolling-compatibility.md))
    // and one whose build does not hold the schema its log says the cluster committed stops
    // the same way: no member rolls back past an `ExtendSchema`
    // ([F93](../../../../docs/src/features/operations-and-the-real-cluster.md))
    recovered.judge_start(node, &member).map_err(ServerError::Shoal)?;
    // the store tells the loop about every apply from here on
    {
        let hook_tx = tx.clone_sync();
        machine.on_applied(Rc::new(move |_index| {
            let _ = hook_tx.try_send(Event::Applied);
        }));
    }
    // bind the control listener and drive inbound RPCs into this node's group, on this executor
    let listener =
        crate::server::peer::bind_reusable(bind).map_err(|error| ServerError::ControlFailed {
            error: format!("binding the control listener on {bind}: {error}"),
        })?;
    let (inbound_tx, inbound_rx) = kanal::unbounded_async::<Inbound>();
    let acceptor = glommio::spawn_local(control_acceptor(
        listener,
        raft.clone(),
        machine.clone(),
        local.clone(),
        tls.clone(),
        inbound_tx,
        record.clone(),
        transport.unacked_timeout.duration(),
        transport.keepalive.duration(),
        transport.rto_min.duration(),
    ));
    // the relays: the pool's requests, the listener's RPCs, the metrics and the two timers
    let pool_relay = {
        let tx = tx.clone();
        let requests = requests.to_async();
        glommio::spawn_local(async move {
            while let Ok(request) = requests.recv().await {
                if tx.send(Event::Pool(request)).await.is_err() {
                    break;
                }
            }
            // the pool dropped its handle, which is a shutdown
            let _ = tx.send(Event::Pool(ControlRequest::Shutdown)).await;
        })
    };
    let rpc_relay = {
        let tx = tx.clone();
        glommio::spawn_local(async move {
            while let Ok(inbound) = inbound_rx.recv().await {
                if tx.send(Event::Rpc(inbound)).await.is_err() {
                    break;
                }
            }
        })
    };
    let metrics_task = {
        let tx = tx.clone();
        let mut metrics = raft.metrics();
        glommio::spawn_local(async move {
            loop {
                let current = metrics.borrow_watched().clone();
                if tx.send(Event::Metrics(Box::new(current))).await.is_err() {
                    break;
                }
                if metrics.changed().await.is_err() {
                    break;
                }
            }
        })
    };
    let report_timer = {
        let tx = tx.clone();
        let interval = Duration::from_millis(policy.failure_detector.interval_ms.max(10));
        glommio::spawn_local(async move {
            loop {
                glommio::timer::sleep(interval).await;
                if tx.send(Event::ReportTick).await.is_err() {
                    break;
                }
            }
        })
    };
    let ping_timer = {
        let tx = tx.clone();
        let interval = transport
            .ping_interval
            .duration()
            .max(Duration::from_millis(10));
        glommio::spawn_local(async move {
            loop {
                glommio::timer::sleep(interval).await;
                if tx.send(Event::PingTick).await.is_err() {
                    break;
                }
            }
        })
    };
    // where this node stands to begin with
    let status = if identity.mode == MarkerMode::Joining {
        JoinStatus::Joining
    } else {
        JoinStatus::Recovering
    };
    let journal_scrubs = devices.lost_journal_classes();
    let mut core = Core {
        record,
        devices,
        devices_proposed: None,
        journal_scrubs,
        pins_proposed: None,
        targets_proposed: None,
        devices_reported: BTreeMap::new(),
        drains_proposed: std::collections::BTreeSet::new(),
        device_seq: 0,
        fitted: Rc::new(std::cell::Cell::new((0, false))),
        fitted_objects: crate::shared::pools::ObjectPolicy::default(),
        node,
        root: root.clone(),
        roots,
        measured: Vec::new(),
        placement: placement.clone(),
        member: member.clone(),
        policy: policy.clone(),
        schema,
        pools,
        tables,
        buckets,
        seeds,
        transport,
        raft: raft.clone(),
        machine: machine.clone(),
        network: network.clone(),
        local: local.clone(),
        events: events.clone(),
        tx: tx.clone(),
        map: Arc::new(TabletMap::default()),
        sink: None,
        leader: None,
        is_leader: false,
        metrics: None,
        status,
        observing: false,
        observe_after: None,
        observe_held: false,
        promoting: false,
        isolated: false,
        readdressing: false,
        joining: false,
        admitting: false,
        join_queue: std::collections::VecDeque::new(),
        shards_failed: Vec::new(),
        report_seq: 0,
        reachability: BTreeMap::new(),
        link_rtts: BTreeMap::new(),
        link_judge: super::links::LinkJudge::default(),
        reported_shards: Vec::new(),
        quarantined: Vec::new(),
        reported_quarantine: Vec::new(),
        detector: Detector::new(&policy.failure_detector),
        last_judged: None,
        health_in_flight: BTreeSet::new(),
        replication: BTreeMap::new(),
        migration,
        rebalance,
        tls: tls.clone(),
        capacity: BTreeMap::new(),
        wires: BTreeMap::new(),
        grace_seen: BTreeMap::new(),
        grace_in_flight: BTreeSet::new(),
        plan_in_flight: BTreeSet::new(),
        finishing: BTreeSet::new(),
        last_plan: None,
        planned_at: 0,
        capacity_moved: false,
        stats_tracker: NodeStatsTracker::default(),
        last_stats: None,
        stats: BTreeMap::new(),
        backup_records: Rc::new(RefCell::new(BackupRecords::default())),
    };
    core.publish();
    core.record_backups();
    event!(
        Level::INFO,
        msg = "Control plane ready",
        node = node.to_string(),
        cluster = identity.cluster.map(|cluster| cluster.to_string()),
        status = status.name(),
        control_core = placement.cpu,
        control_shared = placement.shared,
        topology_version = machine.state().topology_version,
    );
    let _ = events.send(ControlEvent::Ready);
    // a joiner starts dialling its seeds now
    if status == JoinStatus::Joining {
        core.start_join();
    }
    // then answer events until the pool says stop
    let outcome = loop {
        let Ok(event) = rx.recv().await else {
            break Ok(());
        };
        match core.handle(event).await {
            Ok(true) => {}
            Ok(false) => break Ok(()),
            Err(error) => {
                core.fail(&error);
                break Err(error);
            }
        }
    };
    // stop answering peers before the group goes away
    acceptor.cancel().await;
    pool_relay.cancel().await;
    rpc_relay.cancel().await;
    metrics_task.cancel().await;
    report_timer.cancel().await;
    ping_timer.cancel().await;
    raft.shutdown()
        .await
        .map_err(|error| ServerError::ControlFailed {
            error: format!("stopping the group: {error}"),
        })?;
    outcome
}

impl Core {
    /// Handle one event; `Ok(false)` means shut down
    ///
    /// # Arguments
    ///
    /// * `event` - What happened
    async fn handle(&mut self, event: Event) -> Result<bool, ServerError> {
        match event {
            Event::Pool(request) => return self.handle_request(request),
            Event::Rpc(inbound) => self.handle_rpc(inbound),
            Event::Applied => self.handle_applied()?,
            Event::Metrics(metrics) => self.handle_metrics(metrics),
            Event::Joined(outcome) => self.handle_joined(outcome).await?,
            Event::Observed(outcome) => self.handle_observed(outcome)?,
            Event::Promoted(learner, outcome) => {
                self.promoting = false;
                match outcome {
                    Ok(()) => {
                        event!(Level::INFO, msg = "promoted a learner to voter", node = %learner)
                    }
                    Err(error) => {
                        event!(Level::WARN, msg = "a promotion failed", node = %learner, error)
                    }
                }
                self.maybe_promote();
            }
            Event::Readdressed(node, outcome) => {
                self.readdressing = false;
                match outcome {
                    Ok(()) => {
                        event!(Level::INFO, msg = "wrote a member's new addresses into the membership", %node)
                    }
                    Err(error) => {
                        event!(Level::WARN, msg = "a member's new addresses were not written into the membership", %node, error)
                    }
                }
                self.maybe_readdress();
            }
            Event::Admitted => {
                self.admitting = false;
                self.drain_joins();
            }
            Event::ReportTick => {
                // a peer that refused this node's hello as a removed identity has said what
                // the leader would: this run stops ([F49](../../../../docs/src/features/backup-and-recovery.md))
                if self.network.refused_as_removed() {
                    return Err(ServerError::Shoal(ShoalError::Removed { node: self.node }));
                }
                // whether this member can still reach anybody, before it would stand
                self.judge_isolation();
                // the tick is also when anything that failed for want of a leader is tried
                // again: this node's own observation, a promotion, a queued admission
                self.maybe_observe();
                self.maybe_promote();
                self.drain_joins();
                // this node's figures move on every tick, joined or not, so its rates are warm
                // by the time anybody asks ([F52](../../../../docs/src/features/cluster-stats.md))
                self.tick_stats();
                self.report();
                self.judge_members();
                self.accrue_graces();
                self.drive_plans(false);
            }
            Event::PingTick => {
                self.judge_isolation();
                self.ping_members();
            }
            Event::Reported(outcome) => self.handle_reported(outcome)?,
            Event::Pinged(node, answered) => self.handle_pinged(node, answered),
            Event::HealthProposed(node, outcome) => self.handle_health_proposed(node, outcome),
            Event::GraceProposed(node, outcome) => self.handle_grace_proposed(node, outcome),
            Event::PlanProposed(op, outcome) => self.handle_plan_proposed(op, outcome),
            Event::Finished(op, node, outcome) => self.handle_finished(op, node, outcome),
        }
        Ok(true)
    }

    /// Answer the pool
    ///
    /// # Arguments
    ///
    /// * `request` - What it asked
    fn handle_request(&mut self, request: ControlRequest) -> Result<bool, ServerError> {
        match request {
            ControlRequest::Topology(reply) => {
                let _ = reply.send(self.topology());
            }
            ControlRequest::Links(reply) => {
                let _ = reply.send(self.network.views());
            }
            ControlRequest::Metrics(reply) => {
                let _ = reply.send(self.record.view(self.node, self.metrics.as_deref()));
            }
            ControlRequest::Readiness(reply) => {
                let _ = reply.send(self.readiness());
            }
            ControlRequest::Map(reply) => {
                let _ = reply.send(self.map.clone());
            }
            ControlRequest::MoveSlots(reply) => {
                let slots = self.machine.with_state(|state| state.pool_map.moves.clone());
                let _ = reply.try_send(slots);
            }
            ControlRequest::AttachSink(mut sink, ack) => {
                sink(self.map.clone());
                self.sink = Some(sink);
                let _ = ack.send(());
            }
            ControlRequest::Ping { node, reply } => {
                let Some(record) = self.record_of(node) else {
                    let _ = reply.send(Err(format!("{node} is not a member this node knows")));
                    return Ok(true);
                };
                let network = self.network.clone();
                glommio::spawn_local(async move {
                    let mut peer = network.peer(&network.addr_of(&record));
                    let started = Instant::now();
                    let outcome = peer.ping().await.map(|_| started.elapsed());
                    let _ = reply.send(outcome);
                })
                .detach();
            }
            ControlRequest::VoteProbe { node, reply } => {
                let Some(record) = self.record_of(node) else {
                    let _ = reply.send(Err(format!("{node} is not a member this node knows")));
                    return Ok(true);
                };
                let network = self.network.clone();
                let me = self.node;
                glommio::spawn_local(async move {
                    let mut peer = network.peer(&network.addr_of(&record));
                    // a vote for term 1 from this node: a peer that holds a term at least this
                    // high and has voted does not grant it, and answering at all proves its
                    // Raft was reached over the control lane
                    let vote = openraft::vote::Vote::new(1, me);
                    let request = VoteRequest::<ControlConfig>::new(vote, None);
                    let option = openraft::network::RPCOption::new(Duration::from_secs(5));
                    let outcome = match RaftNetworkV2::vote(&mut peer, request, option).await {
                        Ok(response) => Ok(VoteProbe {
                            granted: response.vote_granted,
                        }),
                        Err(error) => Err(format!("{error}")),
                    };
                    let _ = reply.send(outcome);
                })
                .detach();
            }
            ControlRequest::Admin(call) => self.handle_admin(call),
            ControlRequest::Replication(report) => {
                // the newest report per shard is what readiness folds, kept as its shard shares it
                // (O199)
                self.replication.insert(report.shard, report);
                // the quarantined copies across every shard, for the next report
                self.quarantined = self.quarantined_copies();
            }
            ControlRequest::Propose { command, reply } => {
                // an admission this leader can see a full device refusing is refused unwritten
                if self.is_leader {
                    if let Some(refusal) = self.machine.with_state(|state| refused_before_writing(state, &command)) {
                        let _ = reply.try_send(Ok(refusal));
                        return Ok(true);
                    }
                }
                // a node's own proposal goes through whoever leads
                let raft = self.raft.clone();
                let network = self.network.clone();
                let machine = self.machine.clone();
                glommio::spawn_local(async move {
                    let outcome = propose(&raft, &network, &machine, command)
                        .await
                        .map_err(|error| format!("{error:?}"));
                    let _ = reply.send(outcome);
                })
                .detach();
            }
            ControlRequest::ShardHealth(health) => {
                // a shard runs fewer than a u16 holds
                #[allow(clippy::cast_possible_truncation)]
                let shard = health.shard as u16;
                if !self.shards_failed.contains(&shard) {
                    self.shards_failed.push(shard);
                    self.shards_failed.sort_unstable();
                }
                event!(
                    Level::WARN,
                    msg = "a shard died",
                    shard = health.shard,
                    error = health.error
                );
                // say so at once rather than on the next tick
                self.report();
            }
            ControlRequest::StaleReport(reply) => {
                // a report behind the last one, as a replay or a reordered delivery would be
                let _ = reply.send(self.send_report(
                    self.member.incarnation,
                    Some(self.report_seq.saturating_sub(1)),
                ));
            }
            ControlRequest::Shutdown => return Ok(false),
        }
        Ok(true)
    }

    /// Answer a membership RPC a peer sent
    ///
    /// # Arguments
    ///
    /// * `inbound` - The RPC and where its answer goes
    fn handle_rpc(&mut self, inbound: Inbound) {
        match inbound.kind {
            ControlKind::Join => self.handle_join(inbound),
            ControlKind::Propose => self.handle_propose(inbound),
            ControlKind::StatusReport => self.handle_report(inbound),
            _ => {
                let _ = inbound.reply.send(err(format!(
                    "{} is not a membership rpc",
                    inbound.kind.name()
                )));
            }
        }
    }

    /// Admit a joiner, or send it to the leader
    ///
    /// # Arguments
    ///
    /// * `inbound` - The join request and where its answer goes
    fn handle_join(&mut self, inbound: Inbound) {
        let request: JoinRequest = match serde_json::from_slice(&inbound.payload) {
            Ok(request) => request,
            Err(error) => {
                let _ = inbound.reply.send(err(format!("decoding a join: {error}")));
                return;
            }
        };
        // only the leader admits; anybody else says who does
        if !self.is_leader {
            let _ = inbound.reply.send(ok(&JoinResponse::Redirect {
                leader: self.leader_record(),
            }));
            return;
        }
        // built from a schema one of the two only appends to, holding what the cluster
        // committed, or never (F93): the joiner's record carries its build's lineage
        let theirs = if request.member.schema_lineage.is_empty() {
            vec![request.schema_id]
        } else {
            request.member.schema_lineage.clone()
        };
        let committed = self.machine.state().schema.as_ref().map(|schema| schema.id);
        let judged = self
            .local
            .borrow()
            .judge_schema(request.member.node, &theirs, committed);
        if let Err((_, error)) = judged {
            let _ = inbound.reply.send(ok(&JoinResponse::Refused {
                reason: error.to_string(),
                retry: false,
            }));
            return;
        }
        // a joiner whose file requires no authentication, where the cluster requires it, is
        // refused before it is a learner, so the cluster never holds a record of it (Resolved #478)
        let judged = self
            .machine
            .state()
            .judge_authentication(request.member.node, &request.member);
        if let Err(error) = judged {
            let _ = inbound.reply.send(ok(&JoinResponse::Refused {
                reason: error.to_string(),
                retry: false,
            }));
            return;
        }
        // the group takes one membership change at a time, so admissions queue
        self.join_queue.push_back((inbound, request));
        self.drain_joins();
    }

    /// Admit the next queued joiner, if none is being admitted
    fn drain_joins(&mut self) {
        if self.admitting {
            return;
        }
        let Some((inbound, request)) = self.join_queue.pop_front() else {
            return;
        };
        // the leader may have changed while this joiner waited
        if !self.is_leader {
            let _ = inbound.reply.send(ok(&JoinResponse::Redirect {
                leader: self.leader_record(),
            }));
            self.drain_joins();
            return;
        }
        let state = self.machine.state();
        let Some(cluster) = state.cluster else {
            let _ = inbound.reply.send(ok(&JoinResponse::Refused {
                reason: "this node has no cluster to admit a joiner to".to_string(),
                retry: true,
            }));
            self.drain_joins();
            return;
        };
        // a removed identity never comes back, by this door or any other: a replacement
        // joins as a new identity ([F46](../../../../docs/src/features/capacity-rebalancing.md))
        let removed = state.tombstones.contains_key(&request.member.node)
            || state
                .members
                .get(&request.member.node)
                .is_some_and(|existing| existing.phase == MemberPhase::Removed);
        if removed {
            let _ = inbound.reply.send(ok(&JoinResponse::Refused {
                reason: format!(
                    "removed identity: {} was removed from this cluster and cannot rejoin; a replacement joins as a new identity",
                    request.member.node
                ),
                retry: false,
            }));
            self.drain_joins();
            return;
        }
        // the fencing rule, before the group is told anything: a run the cluster has replaced,
        // or a second run of the same copy, is refused as a duplicate identity
        if let Some(existing) = state.members.get(&request.member.node) {
            let committed = existing.record.incarnation;
            let offered = request.member.incarnation;
            let same_run =
                offered == committed && existing.record.control == request.member.control;
            if offered < committed || (offered == committed && !same_run) {
                let _ = inbound.reply.send(ok(&JoinResponse::Refused {
                    reason: format!(
                        "duplicate identity: {} is already a member at incarnation {committed} \
                         and this joiner offers {offered}",
                        request.member.node
                    ),
                    retry: false,
                }));
                self.drain_joins();
                return;
            }
        }
        // add it as a learner, then commit its admission, then answer; the next joiner waits
        self.admitting = true;
        let raft = self.raft.clone();
        let network = self.network.clone();
        let machine = self.machine.clone();
        let tx = self.tx.clone();
        let me = self.node;
        let record = request.member;
        let reply = inbound.reply;
        glommio::spawn_local(async move {
            // a promotion may hold the group's one membership change; wait it out briefly
            let mut added = Err(String::new());
            for _ in 0..50 {
                match raft.add_learner(record.node, record.clone(), false).await {
                    Ok(_) => {
                        added = Ok(());
                        break;
                    }
                    Err(error) => {
                        added = Err(format!("adding the learner: {error}"));
                        glommio::timer::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
            let answer = match added {
                Err(reason) => JoinResponse::Refused { reason, retry: true },
                Ok(()) => match propose(&raft, &network, &machine, ControlCommand::Admit(record)).await {
                    Ok(ControlResponse::Applied { topology_version }) => JoinResponse::Admitted {
                        cluster,
                        leader: me,
                        topology_version,
                    },
                    Ok(ControlResponse::Fenced { committed, offered, .. }) => JoinResponse::Refused {
                        reason: format!(
                            "duplicate identity: the cluster holds incarnation {committed} and this \
                             joiner offers {offered}"
                        ),
                        retry: false,
                    },
                    Ok(ControlResponse::Refused { reason, .. }) => {
                        JoinResponse::Refused {
                            reason,
                            retry: false,
                        }
                    }
                    Ok(ControlResponse::Removed { node }) => JoinResponse::Refused {
                        reason: format!("removed identity: {node} was removed from this cluster and cannot rejoin"),
                        retry: false,
                    },
                    Ok(ControlResponse::Repeated { .. }) => JoinResponse::Refused {
                        reason: "an admission is not an operation".to_string(),
                        retry: false,
                    },
                    Ok(ControlResponse::RestoreAhead { .. }) => JoinResponse::Refused {
                        reason: "an admission is not a restore's drive".to_string(),
                        retry: false,
                    },
                    Err(error) => JoinResponse::Refused {
                        reason: format!("committing the admission: {error}"),
                        retry: true,
                    },
                },
            };
            let _ = reply.send(ok(&answer));
            let _ = tx.send(Event::Admitted).await;
        })
        .detach();
    }

    /// Commit a command a member proposed through this node, if it leads
    ///
    /// # Arguments
    ///
    /// * `inbound` - The proposal and where its answer goes
    fn handle_propose(&mut self, inbound: Inbound) {
        // a test holds every answer to a forwarded proposal, refusals too, as a leader establishing
        // its lease holds one (item 358): one load while nothing is held
        let held = crate::server::faults::propose_answer_hold();
        let inbound = if held.is_zero() {
            inbound
        } else {
            let (reply, answered) = futures_channel::oneshot::channel();
            let outer = inbound.reply;
            glommio::spawn_local(async move {
                if let Ok(answer) = answered.await {
                    glommio::timer::sleep(held).await;
                    let _ = outer.send(answer);
                }
            })
            .detach();
            Inbound { reply, ..inbound }
        };
        let command: ControlCommand = match serde_json::from_slice(&inbound.payload) {
            Ok(command) => command,
            Err(error) => {
                let _ = inbound
                    .reply
                    .send(err(format!("decoding a proposal: {error}")));
                return;
            }
        };
        // a bootstrap is never proposed through anybody
        if matches!(command, ControlCommand::Bootstrap { .. }) {
            let _ = inbound
                .reply
                .send(err("a bootstrap cannot be proposed".to_string()));
            return;
        }
        if !self.is_leader {
            let _ = inbound.reply.send(ok(&ProposeResponse::NotLeader {
                leader: self.leader_record(),
            }));
            return;
        }
        // an admission a full device would refuse at apply is refused before it is written
        if let Some(refusal) = self.machine.with_state(|state| refused_before_writing(state, &command)) {
            let _ = inbound.reply.send(ok(&ProposeResponse::Applied(refusal)));
            return;
        }
        // an activation is judged by what this leader knows every member's build speaks,
        // never by the proposer's claim ([F48](../../../../docs/src/features/rolling-compatibility.md))
        let command = match command {
            ControlCommand::Activate {
                op,
                principal,
                expected_version,
                wire,
                ..
            } => match self.wires_known(wire) {
                Ok(members) => ControlCommand::Activate {
                    op,
                    principal,
                    expected_version,
                    wire,
                    members,
                },
                Err(reason) => {
                    let _ = inbound.reply.send(err(reason));
                    return;
                }
            },
            other => other,
        };
        let raft = self.raft.clone();
        let me = self.node;
        let reply = inbound.reply;
        glommio::spawn_local(async move {
            // through this node's own group, waiting out a lease that is still being established
            let written = glommio::timer::timeout(PROPOSE_TIMEOUT, async {
                Ok(write_here(&raft, me, command).await)
            })
            .await;
            let answer = match written {
                Ok(Ok(response)) => ok(&ProposeResponse::Applied(response)),
                Ok(Err(LocalWrite::Forward(leader))) => ok(&ProposeResponse::NotLeader { leader }),
                Ok(Err(LocalWrite::Failed(msg))) => err(format!("writing the proposal: {msg}")),
                Err(_) => err("the proposal did not commit within the deadline".to_string()),
            };
            let _ = reply.send(answer);
        })
        .detach();
    }

    /// Take a member's status report, if this node leads
    ///
    /// # Arguments
    ///
    /// * `inbound` - The report and where its answer goes
    fn handle_report(&mut self, inbound: Inbound) {
        let report: StatusReport = match serde_json::from_slice(&inbound.payload) {
            Ok(report) => report,
            Err(error) => {
                let _ = inbound
                    .reply
                    .send(err(format!("decoding a report: {error}")));
                return;
            }
        };
        if !self.is_leader {
            let _ = inbound.reply.send(ok(&ProposeResponse::NotLeader {
                leader: self.leader_record(),
            }));
            return;
        }
        // a report about a run the cluster has replaced is answered as fenced, so the run stops
        let state = self.machine.state();
        if let Some(member) = state.members.get(&report.node) {
            // a report from a removed identity is answered as such, so the run stops
            if member.phase == MemberPhase::Removed || state.tombstones.contains_key(&report.node) {
                let _ = inbound.reply.send(err(format!(
                    "removed: {} was removed from this cluster and its reports are not taken",
                    report.node
                )));
                return;
            }
            if report.incarnation < member.record.incarnation {
                let _ = inbound.reply.send(err(format!(
                    "fenced: the cluster holds incarnation {} of {} and this report is from {}",
                    member.record.incarnation, report.node, report.incarnation
                )));
                return;
            }
            // a replayed or reordered report is counted and changes nothing
            if !self
                .detector
                .observe(report.node, report.incarnation, report.seq, Instant::now())
            {
                let _ = inbound
                    .reply
                    .send(ok(&serde_json::json!({ "seq": report.seq, "stale": true })));
                return;
            }
            // a fresh report from a member the cluster holds down is the evidence it is back
            if member.health == MemberHealth::Down {
                self.propose_health(
                    report.node,
                    MemberHealth::Up,
                    member.record.incarnation,
                    None,
                );
            }
            // what it says about its capacity is kept in memory for the planner, never committed
            // ([F46](../../../../docs/src/features/capacity-rebalancing.md)); a build from before
            // every root was reported sends one figure, which stands for everything it writes
            let roots = if report.roots.is_empty() {
                vec![RootCapacity::whole_node(report.free_bytes)]
            } else {
                report.roots.clone()
            };
            self.note_capacity(
                report.node,
                report.incarnation,
                roots,
                report.devices.clone(),
                &report.group_bytes,
            );
            // a change in which of its devices failed is committed into the pool map, in the
            // order it reported them (F85)
            self.check_devices(report.node, report.incarnation, report.seq, &report.devices);
            // and its figures, when the report carries them, for the Stats read
            // ([F52](../../../../docs/src/features/cluster-stats.md))
            if let Some(stats) = report.stats.clone() {
                self.note_stats(report.node, stats);
            }
            // and the wire version its running build speaks, which an activation is judged by
            // ([F48](../../../../docs/src/features/rolling-compatibility.md))
            self.wires
                .insert(report.node, report.wire_max.max(MIN_PEER_VERSION));
            // a change in the member's quarantined copies is committed, so every node routes
            // around them ([F44](../../../../docs/src/features/repair.md))
            let copies: Vec<QuarantinedCopy> = report
                .quarantined
                .iter()
                .map(QuarantinedCopy::from_member)
                .collect();
            if member.quarantined != copies {
                let raft = self.raft.clone();
                let network = self.network.clone();
                let machine = self.machine.clone();
                let command = ControlCommand::ReportQuarantine {
                    node: report.node,
                    incarnation: report.incarnation,
                    copies,
                };
                glommio::spawn_local(async move {
                    let _ = propose(&raft, &network, &machine, command).await;
                })
                .detach();
            }
            // a change in shard health is committed, so every node sees it
            if member.shards_failed != report.shards_failed {
                let raft = self.raft.clone();
                let network = self.network.clone();
                let machine = self.machine.clone();
                let command = ControlCommand::ReportShards {
                    node: report.node,
                    incarnation: report.incarnation,
                    failed: report.shards_failed.clone(),
                };
                glommio::spawn_local(async move {
                    let _ = propose(&raft, &network, &machine, command).await;
                })
                .detach();
            }
        }
        let _ = inbound
            .reply
            .send(ok(&serde_json::json!({ "seq": report.seq })));
    }

    /// Answer an administrative request
    ///
    /// # Arguments
    ///
    /// * `call` - The request, who made it, and where the answer goes
    fn handle_admin(&mut self, call: AdminCall) {
        let state = self.machine.state();
        let version = state.topology_version;
        let answer = |outcome: Result<AdminOutcome, AdminError>| AdminResponse {
            node: self.node,
            topology_version: version,
            outcome,
        };
        // the reads answer from the applied state
        let mutation = match &call.request.kind {
            AdminKind::Members => {
                let _ = call.reply.send(answer(Ok(AdminOutcome::Read(
                    serde_json::to_value(self.topology()).unwrap_or_default(),
                ))));
                return;
            }
            AdminKind::Readiness => {
                let _ = call.reply.send(answer(Ok(AdminOutcome::Read(
                    serde_json::to_value(self.readiness()).unwrap_or_default(),
                ))));
                return;
            }
            AdminKind::Replication => {
                // each shard's report copied out of what it shares with its shard, only when read
                let folded = crate::server::replication::NodeReplication::fold(
                    self.replication.values().map(|report| (**report).clone()).collect(),
                );
                let _ = call.reply.send(answer(Ok(AdminOutcome::Read(
                    serde_json::to_value(folded).unwrap_or_default(),
                ))));
                return;
            }
            AdminKind::Detector => {
                let _ = call
                    .reply
                    .send(answer(Ok(AdminOutcome::Read(serde_json::json!({
                        "local": self.reachability,
                        "leader": self.leader,
                        "is_leader": self.is_leader,
                        "stale_ignored": self.detector.stale_ignored,
                        "members": self.detector.view(Instant::now()),
                    })))));
                return;
            }
            AdminKind::Initialize { nodes } => ControlCommand::Initialize {
                op: call.request.op,
                principal: call
                    .principal
                    .clone()
                    .unwrap_or_else(|| "process".to_string()),
                expected_version: call.request.expected_version,
                nodes: nodes.clone(),
                tables: self.tables.clone(),
                buckets: self.buckets.clone(),
                schema: self.schema.clone(),
            },
            AdminKind::SetControlVoters { count } => ControlCommand::SetControlVoters {
                op: call.request.op,
                principal: call
                    .principal
                    .clone()
                    .unwrap_or_else(|| "process".to_string()),
                expected_version: call.request.expected_version,
                count: *count,
            },
            // the table is resolved by name against what this node serves, and the level
            // parsed, before anything is proposed
            AdminKind::SetTableReadPolicy { table, level } => {
                let (served, _) = self.served_schema();
                let Some((_, id)) = served.iter().find(|(name, _)| name == table) else {
                    let _ = call.reply.send(answer(Err(AdminError::new(
                        ErrorCode::Internal,
                        format!(
                            "no table is named {table}; the cluster serves {:?}",
                            served.iter().map(|(name, _)| name).collect::<Vec<_>>()
                        ),
                    ))));
                    return;
                };
                let level = match level.as_deref() {
                    None => None,
                    Some("one") => Some(crate::server::conf::cluster::Consistency::One),
                    Some("quorum") => Some(crate::server::conf::cluster::Consistency::Quorum),
                    Some(other) => {
                        let _ = call.reply.send(answer(Err(AdminError::new(
                            ErrorCode::UnsupportedReadLevel,
                            format!(
                                "{other} is not a read level; one or quorum, or nothing to clear"
                            ),
                        ))));
                        return;
                    }
                };
                ControlCommand::SetTableReadPolicy {
                    op: call.request.op,
                    principal: call
                        .principal
                        .clone()
                        .unwrap_or_else(|| "process".to_string()),
                    expected_version: call.request.expected_version,
                    table: *id,
                    level,
                }
            }
            // the record of a repair, as the applied state holds it
            AdminKind::RepairStatus { op } => {
                let outcome = match state.repairs.get(op) {
                    Some(record) => Ok(AdminOutcome::Read(
                        serde_json::to_value(record).unwrap_or_default(),
                    )),
                    None => Err(AdminError::new(
                        ErrorCode::Internal,
                        format!("no repair operation {op} is recorded"),
                    )),
                };
                let _ = call.reply.send(answer(outcome));
                return;
            }
            // the table and the mode are resolved before anything is proposed
            AdminKind::Repair {
                table,
                tablet,
                mode,
                source,
                release,
            } => {
                let (served, _) = self.served_schema();
                let Some((_, id)) = served.iter().find(|(name, _)| name == table) else {
                    let _ = call.reply.send(answer(Err(AdminError::new(
                        ErrorCode::Internal,
                        format!(
                            "no table is named {table}; the cluster serves {:?}",
                            served.iter().map(|(name, _)| name).collect::<Vec<_>>()
                        ),
                    ))));
                    return;
                };
                let Some(mode) = RepairMode::parse(mode) else {
                    let _ = call.reply.send(answer(Err(AdminError::new(
                        ErrorCode::Internal,
                        format!("{mode} is not a repair mode; verify or repair"),
                    ))));
                    return;
                };
                ControlCommand::Repair {
                    op: call.request.op,
                    principal: call
                        .principal
                        .clone()
                        .unwrap_or_else(|| "process".to_string()),
                    expected_version: call.request.expected_version,
                    table: *id,
                    tablet: *tablet,
                    mode,
                    source: *source,
                    release: *release,
                }
            }
            // the record of a move, as the applied state holds it
            // ([F45](../../../../docs/src/features/replica-migration.md))
            AdminKind::MoveStatus { op } => {
                let outcome = match state.moves.get(op) {
                    Some(record) => Ok(AdminOutcome::Read(
                        serde_json::to_value(record).unwrap_or_default(),
                    )),
                    None => Err(AdminError::new(
                        ErrorCode::Internal,
                        format!("no move operation {op} is recorded"),
                    )),
                };
                let _ = call.reply.send(answer(outcome));
                return;
            }
            // a move is judged whole by the state machine, against the map it derives
            AdminKind::Move { tablet, from, to } => ControlCommand::Move {
                op: call.request.op,
                principal: call
                    .principal
                    .clone()
                    .unwrap_or_else(|| "process".to_string()),
                expected_version: call.request.expected_version,
                tablet: *tablet,
                from: *from,
                to: *to,
            },
            // the placement operations, judged whole by the state machine
            // ([F46](../../../../docs/src/features/capacity-rebalancing.md))
            AdminKind::Decommission { node } => ControlCommand::Decommission {
                op: call.request.op,
                principal: call
                    .principal
                    .clone()
                    .unwrap_or_else(|| "process".to_string()),
                expected_version: call.request.expected_version,
                node: *node,
            },
            AdminKind::Remove { node, replacement } => ControlCommand::Remove {
                op: call.request.op,
                principal: call
                    .principal
                    .clone()
                    .unwrap_or_else(|| "process".to_string()),
                expected_version: call.request.expected_version,
                node: *node,
                replacement: *replacement,
            },
            // a scrub of a pool now, whatever its schedule (F89)
            AdminKind::Scrub { pool, kind, target } => ControlCommand::ScrubNow {
                op: call.request.op,
                principal: call
                    .principal
                    .clone()
                    .unwrap_or_else(|| "process".to_string()),
                expected_version: call.request.expected_version,
                pool: pool.clone(),
                kind: *kind,
                target: *target,
            },
            // an order to fail a device, which its node carries out (F88)
            AdminKind::FailDevice { device } => ControlCommand::FailDevice {
                op: call.request.op,
                principal: call
                    .principal
                    .clone()
                    .unwrap_or_else(|| "process".to_string()),
                expected_version: call.request.expected_version,
                device: *device,
                reason: format!(
                    "failed by {}",
                    call.principal.clone().unwrap_or_else(|| "an operator".to_string())
                ),
            },
            // a device drained, removed for good, or given a weight, judged by the state machine
            // (F92)
            AdminKind::DrainDevice { device } => ControlCommand::DrainDevice {
                op: call.request.op,
                principal: call
                    .principal
                    .clone()
                    .unwrap_or_else(|| "process".to_string()),
                expected_version: call.request.expected_version,
                device: *device,
                reason: format!(
                    "drained by {}",
                    call.principal.clone().unwrap_or_else(|| "an operator".to_string())
                ),
            },
            AdminKind::RemoveDevice { device, lost } => ControlCommand::RemoveDevice {
                op: call.request.op,
                principal: call
                    .principal
                    .clone()
                    .unwrap_or_else(|| "process".to_string()),
                expected_version: call.request.expected_version,
                device: *device,
                lost: *lost,
            },
            AdminKind::ReweightDevice { device, weight } => ControlCommand::ReweightDevice {
                op: call.request.op,
                principal: call
                    .principal
                    .clone()
                    .unwrap_or_else(|| "process".to_string()),
                expected_version: call.request.expected_version,
                device: *device,
                weight: *weight,
            },
            AdminKind::Maintenance { node, suspend } => ControlCommand::Maintenance {
                op: call.request.op,
                principal: call
                    .principal
                    .clone()
                    .unwrap_or_else(|| "process".to_string()),
                expected_version: call.request.expected_version,
                node: *node,
                suspend: *suspend,
            },
            AdminKind::Rebalance => ControlCommand::Rebalance {
                op: call.request.op,
                principal: call
                    .principal
                    .clone()
                    .unwrap_or_else(|| "process".to_string()),
                expected_version: call.request.expected_version,
            },
            // a backup: the table resolved by name here, the rest judged whole by the state
            // machine ([F49](../../../../docs/src/features/backup-and-recovery.md))
            AdminKind::Backup { table, path } => {
                let table = match table {
                    None => None,
                    Some(name) => match self.served_schema().0.iter().find(|(known, _)| known == name) {
                        Some((_, id)) => Some(*id),
                        None => {
                            let _ = call.reply.send(answer(Err(AdminError::new(
                                ErrorCode::Internal,
                                format!(
                                    "no table is named {name}; the cluster serves {:?}",
                                    self.served_schema().0.iter().map(|(name, _)| name.clone()).collect::<Vec<_>>()
                                ),
                            ))));
                            return;
                        }
                    },
                };
                ControlCommand::Backup {
                    op: call.request.op,
                    principal: call
                        .principal
                        .clone()
                        .unwrap_or_else(|| "process".to_string()),
                    expected_version: call.request.expected_version,
                    table,
                    path: path.clone(),
                }
            }
            AdminKind::BackupStatus { op } => {
                let outcome = match state.backups.get(op) {
                    Some(record) => Ok(AdminOutcome::Read(
                        serde_json::to_value(record).unwrap_or_default(),
                    )),
                    None => Err(AdminError::new(
                        ErrorCode::Internal,
                        format!("no backup operation {op} is recorded"),
                    )),
                };
                let _ = call.reply.send(answer(outcome));
                return;
            }
            AdminKind::Backups => {
                let mut backups: Vec<&BackupRecord> = state.backups.values().collect();
                backups.sort_by_key(|record| record.requested_at);
                let _ = call.reply.send(answer(Ok(AdminOutcome::Read(
                    serde_json::to_value(backups).unwrap_or_default(),
                ))));
                return;
            }
            // a restore: the manifests read here, on this node; every file is judged by its own
            // table against the committed schema, the coverage and the once-per-cluster rule by
            // the state machine, so a backup cut under a schema this one only appends to restores
            // (F93, item 255)
            AdminKind::Restore { path } => {
                let (source, files, archives) =
                    match crate::server::control::backup::scan_backup(Path::new(path)) {
                        Ok(scanned) => scanned,
                        Err(reason) => {
                            let _ = call
                                .reply
                                .send(answer(Err(AdminError::new(ErrorCode::InvalidRequest, reason))));
                            return;
                        }
                    };
                ControlCommand::Restore {
                    op: call.request.op,
                    principal: call
                        .principal
                        .clone()
                        .unwrap_or_else(|| "process".to_string()),
                    expected_version: call.request.expected_version,
                    path: path.clone(),
                    source,
                    files,
                    archives,
                }
            }
            // a retry of a finished restore's failed groups: judged whole by the state machine
            AdminKind::RetryRestore { restore } => ControlCommand::RetryRestore {
                op: call.request.op,
                principal: call
                    .principal
                    .clone()
                    .unwrap_or_else(|| "process".to_string()),
                expected_version: call.request.expected_version,
                restore: *restore,
            },
            AdminKind::RestoreStatus { op } => {
                let outcome = match state.restores.get(op) {
                    Some(record) => Ok(AdminOutcome::Read(
                        serde_json::to_value(record).unwrap_or_default(),
                    )),
                    None => Err(AdminError::new(
                        ErrorCode::Internal,
                        format!("no restore operation {op} is recorded"),
                    )),
                };
                let _ = call.reply.send(answer(outcome));
                return;
            }
            AdminKind::Recoveries => {
                let _ = call.reply.send(answer(Ok(AdminOutcome::Read(
                    serde_json::to_value(&state.recoveries).unwrap_or_default(),
                ))));
                return;
            }
            // a reload is this node's alone: the material read again and swapped whole, or
            // refused with nothing changed; a mutation for the principal it needs, and
            // nothing to commit ([F50](../../../../docs/src/features/cluster-operations.md))
            AdminKind::ReloadTls => {
                if !call.trusted && !self.is_admin(&call.principal, &state) {
                    // the reply names who asked, never the admins (item 422)
                    let refused = not_an_admin(call.principal.as_deref(), "change the cluster");
                    let _ = call.reply.send(answer(Err(refused)));
                    return;
                }
                // audited as every mutation is, though nothing is committed (F93)
                event!(
                    Level::INFO,
                    msg = "admin operation",
                    principal = call.principal.as_deref().unwrap_or("process"),
                    op = %call.request.op,
                    kind = call.request.kind.name(),
                    expected_version = call.request.expected_version,
                );
                let outcome = match self.tls.reload() {
                    Ok(report) => {
                        event!(Level::INFO, msg = "reloaded the peer certificate", chain = report.chain, authorities = report.authorities, own_identity = ?report.own_identity);
                        Ok(AdminOutcome::Read(
                            serde_json::to_value(report).unwrap_or_default(),
                        ))
                    }
                    Err(error) => Err(AdminError::new(
                        ErrorCode::Internal,
                        format!("the certificate was not reloaded: {error}"),
                    )),
                };
                let _ = call.reply.send(answer(outcome));
                return;
            }
            // an activation of a version this build cannot speak is refused here, before it is
            // proposed: the state machine judges the members' records, never the build, so a
            // replica on an older build applies exactly what the leader did
            // ([F48](../../../../docs/src/features/rolling-compatibility.md))
            AdminKind::Activate { wire } => {
                if *wire > PROTOCOL_VERSION || *wire < MIN_PEER_VERSION {
                    let _ = call.reply.send(answer(Err(AdminError::new(
                        ErrorCode::Internal,
                        format!("wire version {wire} is not one this build speaks; it reads {MIN_PEER_VERSION} to {PROTOCOL_VERSION}"),
                    ))));
                    return;
                }
                // what every member's running build speaks, as this node knows it; the
                // leader replaces the claim with its own knowledge before the write, so a
                // member it has not heard from is refused by name there
                let members = match self.wires_known(*wire) {
                    Ok(members) => members,
                    Err(reason) if self.is_leader => {
                        let _ = call
                            .reply
                            .send(answer(Err(AdminError::new(ErrorCode::Internal, reason))));
                        return;
                    }
                    Err(_) => self.wires_heard(),
                };
                ControlCommand::Activate {
                    op: call.request.op,
                    principal: call
                        .principal
                        .clone()
                        .unwrap_or_else(|| "process".to_string()),
                    expected_version: call.request.expected_version,
                    wire: *wire,
                    members,
                }
            }
            // a schema extended to the one this node's build serves, which the request names so
            // that one reaching a node of another build is refused rather than extending to that
            // build's; judged against the members' records by the state machine (F93)
            AdminKind::ExtendSchema { schema, pools } => {
                if *schema != self.schema.id {
                    let _ = call.reply.send(answer(Err(AdminError::new(
                        ErrorCode::InvalidRequest,
                        format!(
                            "this node runs schema {:#018x} and the request extends to {schema:#018x}; \
                             send it to a node of the build it names",
                            self.schema.id
                        ),
                    ))));
                    return;
                }
                ControlCommand::ExtendSchema {
                    op: call.request.op,
                    principal: call
                        .principal
                        .clone()
                        .unwrap_or_else(|| "process".to_string()),
                    expected_version: call.request.expected_version,
                    schema: self.schema.clone(),
                    tables: self.tables.clone(),
                    buckets: self.buckets.clone(),
                    pools: pools.clone().unwrap_or_else(|| self.pools.clone()),
                }
            }
            // the record of a plan, as the applied state holds it
            AdminKind::PlanStatus { op } => {
                let outcome = match state.plans.get(op) {
                    Some(record) => Ok(AdminOutcome::Read(
                        serde_json::to_value(record).unwrap_or_default(),
                    )),
                    None => Err(AdminError::new(
                        ErrorCode::Internal,
                        format!("no plan {op} is recorded"),
                    )),
                };
                let _ = call.reply.send(answer(outcome));
                return;
            }
            // every member's standing and figures and every plan's progress
            // ([F52](../../../../docs/src/features/cluster-stats.md))
            AdminKind::Stats { table } => {
                let outcome = self
                    .cluster_stats(table.as_deref())
                    .map(|view| AdminOutcome::Read(serde_json::to_value(view).unwrap_or_default()));
                let _ = call.reply.send(answer(outcome));
                return;
            }
            // the grants every principal is held to: whole to an admin, and where nothing is
            // authenticated; anyone else is answered its own alone, since who may read what is
            // not every principal's business ([F77](../../../../docs/src/features/authorization.md))
            AdminKind::Grants => {
                let grants = state
                    .policy
                    .as_ref()
                    .map(|policy| policy.grants.clone())
                    .unwrap_or_default();
                let visible = match &call.principal {
                    Some(principal) if !call.trusted && !self.is_admin(&call.principal, &state) => {
                        let mut own = Grants::default();
                        if let Some(held) = grants.principals.get(principal) {
                            own.principals.insert(principal.clone(), held.clone());
                        }
                        own
                    }
                    _ => grants,
                };
                let _ = call.reply.send(answer(Ok(AdminOutcome::Read(
                    serde_json::to_value(visible).unwrap_or_default(),
                ))));
                return;
            }
            // the pools and bindings this node holds, which are the committed ones whatever its
            // own file says ([F80](../../../../docs/src/features/object-wire.md))
            AdminKind::Pools => {
                let objects = state
                    .policy
                    .as_ref()
                    .map(|policy| policy.objects.clone())
                    .unwrap_or_default();
                let _ = call.reply.send(answer(Ok(AdminOutcome::Read(
                    serde_json::to_value(objects).unwrap_or_default(),
                ))));
                return;
            }
            // every member's devices as this node holds them, and the committed pool map (F85)
            AdminKind::Devices => {
                let members: Vec<serde_json::Value> = self
                    .topology()
                    .members
                    .iter()
                    .map(|member| {
                        serde_json::json!({
                            "node": member.record.node,
                            "state": member.state_name,
                            "devices": member.devices,
                        })
                    })
                    .collect();
                let view = serde_json::json!({
                    "generation": state.pool_map.generation,
                    "pool_map": state.pool_map,
                    "members": members,
                });
                let _ = call.reply.send(answer(Ok(AdminOutcome::Read(view))));
                return;
            }
            // whether each pool can take writes, and what it is short of (F85)
            AdminKind::PoolStatus => {
                let _ = call.reply.send(answer(Ok(AdminOutcome::Read(
                    serde_json::to_value(self.pool_readiness()).unwrap_or_default(),
                ))));
                return;
            }
            // what each bucket holds and what its clients were answered, summed over every
            // member this node holds the figures of (F93)
            AdminKind::BucketStats { bucket } => {
                let outcome = self.cluster_stats(None).map(|view| {
                    let mut buckets: BTreeMap<String, crate::shared::protocol::stats::BucketFigures> = BTreeMap::new();
                    let mut members = 0u32;
                    for member in &view.members {
                        let Some(stats) = &member.stats else {
                            continue;
                        };
                        members += 1;
                        for (name, figures) in &stats.buckets {
                            if bucket.as_ref().is_none_or(|wanted| wanted == name) {
                                buckets.entry(name.clone()).or_default().absorb(figures);
                            }
                        }
                    }
                    AdminOutcome::Read(
                        serde_json::to_value(crate::shared::protocol::admin::BucketStatsAnswer {
                            source: view.source.clone(),
                            members,
                            buckets,
                        })
                        .unwrap_or_default(),
                    )
                });
                let _ = call.reply.send(answer(outcome));
                return;
            }
            // a walk is a shard's to answer, from the copy it hosts, and is intercepted where the
            // client's connection reached it; nothing routes one here
            // ([F87](../../../../docs/src/features/tablet-walk.md))
            AdminKind::Walk { .. } => {
                let _ = call.reply.send(answer(Err(AdminError::new(
                    ErrorCode::InvalidRequest,
                    "a walk is answered by the shard hosting the tablet, through a client \
                     connection or ShoalPool::walk, never by the control thread",
                ))));
                return;
            }
            // what is running is the shards' to say and to stop, on the connection's own (F192)
            AdminKind::Running | AdminKind::Stop { .. } => {
                let _ = call.reply.send(answer(Err(AdminError::new(
                    ErrorCode::InvalidRequest,
                    "what is running is listed and stopped by the shard a client connection reached, \
                     never by the control thread",
                ))));
                return;
            }
            // and a table's partitions are the shards' to size and count (F193)
            AdminKind::Partitions(_) => {
                let _ = call.reply.send(answer(Err(AdminError::new(
                    ErrorCode::InvalidRequest,
                    "a table's largest and busiest partitions are said by the shard a client connection \
                     reached, never by the control thread",
                ))));
                return;
            }
            // a stripe's resolution is a commit to its row, made by the shard the client's
            // connection reached as an object operation is; nothing routes one here (F93)
            AdminKind::ResolveStripe { .. } => {
                let _ = call.reply.send(answer(Err(AdminError::new(
                    ErrorCode::InvalidRequest,
                    "a stripe is resolved by the shard a client connection reached, never by the \
                     control thread",
                ))));
                return;
            }
            // a grant names a table or bucket this node serves, or every one, before anything is
            // proposed; the applied state checks it again against what initialization recorded
            AdminKind::Grant {
                principal: grantee,
                on,
                name,
                privileges,
            }
            | AdminKind::Revoke {
                principal: grantee,
                on,
                name,
                privileges,
            } => {
                // a cluster commits no `scan` before its scans' wire version is activated, nor
                // `critical` before its levels': a member built before either cannot read the name.
                // A grant or a revoke naming either below its version is refused `WireVersion` by
                // name and commits nothing, never lowered to the rest, so the operator is told; `all`
                // below scans' is committed as reading and writing, as it always was, since its scan
                // comes from `all` and is not named. Every replica's apply refuses the same grants,
                // so this passes nothing it would refuse (F151, F173, Resolved #540)
                let privileges = &match privileges.committed_at(state.activated_wire()) {
                    Ok(privileges) => privileges,
                    Err(error) => {
                        // name each privilege held out and the version it waits on
                        let _ = call.reply.send(answer(Err(AdminError::new(
                            ErrorCode::WireVersion,
                            error.to_string(),
                        ))));
                        return;
                    }
                };
                let (tables, buckets) = self.served_schema();
                let served = served_of(&tables, &buckets);
                if let Err(error) = check_grant(grantee, *on, name, &served) {
                    let _ = call.reply.send(answer(Err(AdminError::new(
                        ErrorCode::UnknownOperation,
                        error.to_string(),
                    ))));
                    return;
                }
                let principal = call
                    .principal
                    .clone()
                    .unwrap_or_else(|| "process".to_string());
                if matches!(call.request.kind, AdminKind::Grant { .. }) {
                    ControlCommand::Grant {
                        op: call.request.op,
                        principal,
                        expected_version: call.request.expected_version,
                        grantee: grantee.clone(),
                        on: *on,
                        name: name.clone(),
                        privileges: *privileges,
                    }
                } else {
                    ControlCommand::Revoke {
                        op: call.request.op,
                        principal,
                        expected_version: call.request.expected_version,
                        grantee: grantee.clone(),
                        on: *on,
                        name: name.clone(),
                        privileges: *privileges,
                    }
                }
            }
            AdminKind::Plans => {
                let mut plans: Vec<&PlanRecord> = state.plans.values().collect();
                plans.sort_by_key(|record| record.requested_at);
                let _ = call.reply.send(answer(Ok(AdminOutcome::Read(
                    serde_json::to_value(plans).unwrap_or_default(),
                ))));
                return;
            }
        };
        // a mutation needs a principal the committed policy names, unless the process itself asks
        if !call.trusted && !self.is_admin(&call.principal, &state) {
            // the reply names who asked, never the admins (item 422)
            let refused = not_an_admin(call.principal.as_deref(), "change the cluster");
            let _ = call.reply.send(answer(Err(refused)));
            return;
        }
        // an operation seen before is answered as it was the first time, before the version
        // is judged: the version moved when it applied, so an identical retry would otherwise
        // be refused as stale, and proposing it again would cost a log entry to learn what the
        // applied state already knows
        if let Some(seen) = state.operations.get(&call.request.op) {
            let outcome = match &seen.outcome {
                ControlResponse::Applied { topology_version } => Ok(AdminOutcome::Repeated {
                    version: *topology_version,
                }),
                other => Err(AdminError::new(
                    ErrorCode::Internal,
                    format!("repeated: {other:?}"),
                )),
            };
            let _ = call.reply.send(answer(outcome));
            return;
        }
        // a stale version is refused before anything is proposed
        if call.request.expected_version != version {
            let _ = call.reply.send(answer(Err(AdminError::new(
                ErrorCode::StaleVersion,
                format!(
                    "the request was written against topology version {} and the cluster is at {version}",
                    call.request.expected_version
                ),
            ))));
            return;
        }
        event!(
            Level::INFO,
            msg = "admin operation",
            principal = call.principal.as_deref().unwrap_or("process"),
            op = %call.request.op,
            kind = call.request.kind.name(),
            expected_version = call.request.expected_version,
        );
        let raft = self.raft.clone();
        let network = self.network.clone();
        let machine = self.machine.clone();
        let node = self.node;
        // what a refusal for want of a leader says: which voters there are, which this node
        // reaches, and the way out when the rest are gone for good
        // ([F49](../../../../docs/src/features/backup-and-recovery.md))
        let voters = state.voters();
        let reachable: Vec<NodeId> = self
            .reachability
            .iter()
            .filter(|(_, reach)| reach.misses == 0)
            .map(|(peer, _)| *peer)
            .chain(std::iter::once(node))
            .collect();
        // and how the proposal's search ended, which tells a group that named no leader from a
        // leader that committed nothing (item 432)
        let quorum_hint = move |end: NoLeaderEnd| {
            format!(
                "no control leader could be reached ({end}); the cluster may lack a quorum. the voters are {voters:?} \
                 and this node reaches {reachable:?}; if a majority of the voters is gone for good, stop a survivor \
                 and run force_recover on its directory, which keeps it alone and tombstones the rest"
            )
        };
        glommio::spawn_local(async move {
            let outcome = match propose(&raft, &network, &machine, mutation).await {
                Ok(ControlResponse::Applied { topology_version }) => Ok(AdminOutcome::Applied {
                    version: topology_version,
                }),
                Ok(ControlResponse::Repeated { first }) => match *first {
                    ControlResponse::Applied { topology_version } => Ok(AdminOutcome::Repeated {
                        version: topology_version,
                    }),
                    ControlResponse::Refused { reason, kind } => Err(AdminError::new(
                        refusal_code(kind),
                        format!("repeated: {reason}"),
                    )),
                    other => Err(AdminError::new(
                        ErrorCode::Internal,
                        format!("repeated: {other:?}"),
                    )),
                },
                Ok(ControlResponse::Refused { reason, kind }) => {
                    Err(AdminError::new(refusal_code(kind), reason))
                }
                Ok(ControlResponse::Fenced { .. }) => {
                    Err(AdminError::new(ErrorCode::Internal, "fenced".to_string()))
                }
                Ok(ControlResponse::Removed { node }) => Err(AdminError::new(
                    ErrorCode::Internal,
                    format!("{node} is a removed identity"),
                )),
                // only a restore's drive is answered so, and no client proposes one
                Ok(ControlResponse::RestoreAhead { .. }) => Err(AdminError::new(
                    ErrorCode::Internal,
                    "an administrative operation was answered as a restore's drive".to_string(),
                )),
                Err(ProposeError::NoLeader(end)) => {
                    Err(AdminError::new(ErrorCode::NotLeader, quorum_hint(end)))
                }
                Err(ProposeError::Failed(msg)) => Err(AdminError::new(ErrorCode::Internal, msg)),
            };
            let version = machine.state().topology_version;
            let _ = call.reply.send(AdminResponse {
                node,
                topology_version: version,
                outcome,
            });
        })
        .detach();
    }

    /// Act on the state machine having applied something
    fn handle_applied(&mut self) -> Result<(), ServerError> {
        let state = self.machine.state();
        // a run of this node the cluster has replaced stops here, and so does a removed one
        if let Some(mine) = state.members.get(&self.node) {
            if mine.phase == MemberPhase::Removed {
                return Err(ServerError::Shoal(ShoalError::Removed { node: self.node }));
            }
            if mine.record.incarnation > self.member.incarnation {
                return Err(ServerError::Shoal(ShoalError::Fenced {
                    node: self.node,
                    committed: mine.record.incarnation,
                    ours: self.member.incarnation,
                }));
            }
        }
        if state.tombstones.contains_key(&self.node) {
            return Err(ServerError::Shoal(ShoalError::Removed { node: self.node }));
        }
        // a node that cannot speak the wire version its own log says the cluster activated
        // stops too: every peer would refuse it at the door, and a pin or a build below the
        // activation is the operator's to lift ([F48](../../../../docs/src/features/rolling-compatibility.md))
        let activated = state.activated_wire();
        if self.member.wire_max < activated {
            return Err(ServerError::Shoal(ShoalError::WireBelowActivated {
                node: self.node,
                activated,
                ours: self.member.wire_max,
            }));
        }
        // and one whose build does not hold the schema the cluster committed, as an extension
        // it applied says (F93)
        if let Some(committed) = &state.schema {
            if !crate::shared::lineage::holds(&self.member.schema_lineage, committed.id) {
                return Err(ServerError::Shoal(ShoalError::SchemaBelowCommitted {
                    node: self.node,
                    committed: committed.id,
                    ours: self.member.schema_id,
                }));
            }
        }
        // and one whose file requires no authentication where the cluster requires it, which a
        // leader of a build before the rule admitted at its door (Resolved #478)
        state
            .judge_authentication(self.node, &self.member)
            .map_err(ServerError::Shoal)?;
        // a joiner that now sees itself in the state has been replicated to; it observes itself
        if self.status == JoinStatus::Joining && state.members.contains_key(&self.node) {
            self.status = JoinStatus::Recovering;
            self.joining = false;
        }
        // the marker's high water mark, and the map
        if state.topology_version > 0 {
            let root = self.root.clone();
            let version = state.topology_version;
            glommio::spawn_local(async move {
                if let Err(error) = observe(&root, version).await {
                    event!(
                        Level::WARN,
                        msg = "could not record the topology version",
                        ?error
                    );
                }
            })
            .detach();
        }
        // where every member is dialled now, so a member that moved is reached at its new
        // address from the next RPC on ([F50](../../../../docs/src/features/cluster-operations.md))
        self.network
            .note_addresses(state.members.values().map(|member| &member.record));
        self.publish();
        self.record_backups();
        self.maybe_observe();
        self.maybe_promote();
        self.maybe_readdress();
        self.drive_plans(true);
        Ok(())
    }

    /// Act on the group's metrics having changed
    ///
    /// # Arguments
    ///
    /// * `metrics` - The metrics
    fn handle_metrics(&mut self, metrics: Box<RaftMetrics<ControlConfig>>) {
        // a change of standing is kept, so a start that found no leader can say why (item 432)
        self.record.observe(&metrics);
        let leader = metrics.current_leader;
        let was_leader = self.is_leader;
        self.is_leader = leader == Some(self.node);
        if leader != self.leader {
            event!(Level::INFO, msg = "control leader", leader = ?leader, me = self.is_leader);
            self.leader = leader;
            self.publish();
        }
        if self.is_leader && !was_leader {
            // a new leader starts with no evidence about anybody: its detector is seeded with
            // every up member and a grace period, so the election itself calls nobody down
            self.reachability.clear();
            self.link_rtts.clear();
            self.detector.reset();
            self.health_in_flight.clear();
            // and no count of anybody's grace, no plan in hand: both resume from what is
            // committed ([F46](../../../../docs/src/features/capacity-rebalancing.md))
            self.grace_seen.clear();
            self.grace_in_flight.clear();
            self.plan_in_flight.clear();
            self.finishing.clear();
            self.capacity.clear();
            self.stats.clear();
            self.last_plan = None;
            // every up member it inherits, seeded with a grace
            seed_unheard(
                &mut self.detector,
                &self.machine.state(),
                self.node,
                Instant::now(),
            );
        } else if was_leader && !self.is_leader {
            // a leader stepping down hears nobody's capacity or figures from now on, so it keeps
            // none of what it heard ([Resolved #232](../../../../docs/src/appendix/resolved/former-leader-capacity.md))
            self.capacity.clear();
            self.stats.clear();
        }
        self.metrics = Some(metrics);
        self.maybe_observe();
        self.maybe_promote();
    }

    /// Observe this node through the leader, once it has not been done
    ///
    /// The leader need not be known here: `propose` follows the local group's hint when it has
    /// one and asks the committed members otherwise, since a recovering member that started
    /// electing before it observed names no leader of its own and would otherwise never ask
    /// ([Resolved #100](../../../../docs/src/appendix/resolved/clone-fencing-under-load.md)).
    fn maybe_observe(&mut self) {
        if self.status != JoinStatus::Recovering || self.observing {
            return;
        }
        // a test may hold the first observation back, to make the member stand first
        if self.observe_after.is_none() && !self.observe_held {
            self.observe_held = true;
            let hold = OBSERVE_HOLD_MS.load(Ordering::SeqCst);
            if hold > 0 {
                self.observe_after = Some(Instant::now() + Duration::from_millis(hold));
                return;
            }
        }
        // a failed observation is not retried on every metrics change, only after the backoff
        if self.observe_after.is_some_and(|at| Instant::now() < at) {
            return;
        }
        self.observing = true;
        let raft = self.raft.clone();
        let network = self.network.clone();
        let machine = self.machine.clone();
        let tx = self.tx.clone();
        let command = ControlCommand::ObserveMember(self.member.clone());
        glommio::spawn_local(async move {
            let outcome = propose(&raft, &network, &machine, command).await;
            let _ = tx.send(Event::Observed(outcome)).await;
        })
        .detach();
    }

    /// Act on this node's own observation having finished
    ///
    /// # Arguments
    ///
    /// * `outcome` - What it produced
    fn handle_observed(
        &mut self,
        outcome: Result<ControlResponse, ProposeError>,
    ) -> Result<(), ServerError> {
        self.observing = false;
        match outcome {
            Ok(ControlResponse::Applied { .. } | ControlResponse::Repeated { .. }) => {
                self.status = JoinStatus::Joined;
                self.observe_after = None;
                event!(Level::INFO, msg = "joined", node = %self.node, incarnation = self.member.incarnation);
                self.publish();
                Ok(())
            }
            Ok(ControlResponse::Fenced {
                committed, offered, ..
            }) => Err(ServerError::Shoal(ShoalError::Fenced {
                node: self.node,
                committed,
                ours: offered,
            })),
            Ok(ControlResponse::Removed { node }) => {
                Err(ServerError::Shoal(ShoalError::Removed { node }))
            }
            Ok(ControlResponse::Refused { reason, .. }) => {
                event!(Level::WARN, msg = "the observation was refused", reason);
                self.observe_after = Some(Instant::now() + OBSERVE_BACKOFF);
                Ok(())
            }
            // only a restore's drive is answered so; an observation never is, and is tried again
            Ok(ControlResponse::RestoreAhead { .. }) => {
                event!(Level::WARN, msg = "the observation was answered as a restore's drive");
                self.observe_after = Some(Instant::now() + OBSERVE_BACKOFF);
                Ok(())
            }
            Err(error) => {
                // no leader yet; the tick, or a metrics change after the backoff, tries again
                event!(Level::DEBUG, msg = "the observation did not commit", %error);
                self.observe_after = Some(Instant::now() + OBSERVE_BACKOFF);
                Ok(())
            }
        }
    }

    /// Start dialling the seeds
    fn start_join(&mut self) {
        if self.joining {
            return;
        }
        self.joining = true;
        let network = self.network.clone();
        let seeds = self.seeds.clone();
        let member = self.member.clone();
        let schema_id = self.local.borrow().schema_id;
        let transport = self.transport.clone();
        let tx = self.tx.clone();
        glommio::spawn_local(async move {
            let outcome = join(&network, &seeds, member, schema_id, &transport).await;
            let _ = tx.send(Event::Joined(outcome)).await;
        })
        .detach();
    }

    /// Act on the join having finished
    ///
    /// # Arguments
    ///
    /// * `outcome` - The cluster and the leader that admitted this node, or why not
    async fn handle_joined(
        &mut self,
        outcome: Result<(ClusterId, NodeId), String>,
    ) -> Result<(), ServerError> {
        match outcome {
            Ok((cluster, leader)) => {
                // the cluster is known now, before the leader's first append arrives
                self.local.borrow_mut().cluster = Some(cluster);
                self.leader = Some(leader);
                // and durably, so a restart resumes as a member of it
                let root = self.root.clone();
                glommio::executor()
                    .spawn_blocking(move || StorageMeta::adopt_cluster(&root, cluster))
                    .await?;
                event!(Level::INFO, msg = "admitted", node = %self.node, cluster = %cluster, leader = %leader);
                // the state may already hold this node, if replication beat the answer
                self.handle_applied()
            }
            Err(reason) => Err(ServerError::Shoal(ShoalError::JoinRefused { reason })),
        }
    }

    /// Promote a learner to voter while the policy asks for more voters, if this node leads
    fn maybe_promote(&mut self) {
        if !self.is_leader || self.promoting {
            return;
        }
        let Some(metrics) = &self.metrics else {
            return;
        };
        // no promotion while a joint configuration is uncommitted
        if metrics.membership_config.membership()
            != metrics.committed_membership_config.membership()
        {
            return;
        }
        let state = self.machine.state();
        let want = state
            .policy
            .as_ref()
            .map_or(self.policy.control_voters, |policy| policy.control_voters);
        let voters: BTreeSet<NodeId> = metrics.membership_config.membership().voter_ids().collect();
        if voters.len() >= want as usize {
            return;
        }
        // the first learner that is up and staying, in node order, in a zone, then a rack, then a
        // host no voter stands in when one is
        // ([F81](../../../../docs/src/features/failure-domains.md),
        // [F83](../../../../docs/src/features/rack-and-zone-domains.md))
        let candidate = state.promotion_candidate(&voters, |node| {
            metrics
                .membership_config
                .membership()
                .nodes()
                .any(|(id, _)| *id == node)
        });
        let Some((learner, record)) = candidate else {
            return;
        };
        self.promoting = true;
        let raft = self.raft.clone();
        let tx = self.tx.clone();
        glommio::spawn_local(async move {
            let outcome = promote(&raft, learner, record).await;
            let _ = tx.send(Event::Promoted(learner, outcome)).await;
        })
        .detach();
    }

    /// Write a member's committed addresses into the group's membership when they moved
    ///
    /// A member restarted at another address is observed at a higher incarnation and its
    /// committed record names the new one, but the library dials what the *membership's*
    /// node data names, which is the record it was admitted or promoted with; the leader
    /// rewrites that data, without changing the voters, the first time the two differ, so
    /// replication reaches the member where it is now
    /// ([F50](../../../../docs/src/features/cluster-operations.md)). One at a time, and never
    /// while a configuration change is uncommitted.
    fn maybe_readdress(&mut self) {
        if !self.is_leader || self.readdressing || self.promoting {
            return;
        }
        let Some(metrics) = &self.metrics else {
            return;
        };
        if metrics.membership_config.membership()
            != metrics.committed_membership_config.membership()
        {
            return;
        }
        let state = self.machine.state();
        // the first member whose committed addresses are not what the membership dials
        let moved = metrics
            .membership_config
            .membership()
            .nodes()
            .find_map(|(node, named)| {
                let member = state.members.get(node)?;
                let record = &member.record;
                let differs = record.control != named.control
                    || record.data != named.data
                    || record.client != named.client;
                (differs
                    && member.phase != MemberPhase::Removed
                    && record.incarnation >= named.incarnation)
                    .then(|| (*node, record.clone()))
            });
        let Some((node, record)) = moved else {
            return;
        };
        self.readdressing = true;
        let raft = self.raft.clone();
        let tx = self.tx.clone();
        glommio::spawn_local(async move {
            let outcome = raft
                .change_membership(
                    ChangeMembers::SetNodes(BTreeMap::from([(node, record)])),
                    false,
                )
                .await
                .map(|_| ())
                .map_err(|error| format!("{error}"));
            let _ = tx.send(Event::Readdressed(node, outcome)).await;
        })
        .detach();
    }

    /// Every quarantined copy across this node's shards, as they last reported
    fn quarantined_copies(&self) -> Vec<QuarantinedCopy> {
        let mut copies: Vec<QuarantinedCopy> = self
            .replication
            .values()
            .flat_map(|shard| shard.groups.iter())
            .filter_map(|group| {
                group.quarantined.map(|reason| QuarantinedCopy {
                    table: group.table,
                    group: group.group,
                    tablets: group.tablet_ids.clone(),
                    reason,
                })
            })
            .collect();
        copies.sort_by_key(|copy| copy.group);
        copies
    }

    /// Send the leader this node's status report
    fn report(&mut self) {
        if self.status != JoinStatus::Joined {
            return;
        }
        // this node's devices, committed into the pool map once it has observed itself (F85)
        self.observe_devices();
        // and a light scrub of every pool a device that lost its journal serves (F91)
        self.scrub_lost_journals();
        // and any of them an operator ordered failed, failed here as an I/O error would (F88), and
        // any the map removed or retired, refused by name: a disk claimed whole again at a restart
        // is not served once its chunks were placed elsewhere (F92, item 250)
        let orders: BTreeMap<crate::shared::devices::DeviceId, String> = self
            .machine
            .state()
            .pool_map
            .devices_of(self.node)
            .filter_map(|device| {
                device
                    .refusal()
                    .or_else(|| device.fail_order.clone())
                    .map(|reason| (device.id, reason))
            })
            .collect();
        if !orders.is_empty() {
            self.devices.carry_out(&orders);
        }
        // the leader keeps its own health; a change in its shards is committed directly, and
        // its capacity is noted where a report would have put it
        if self.is_leader {
            let (roots, group_bytes) = self.own_capacity();
            let devices = self.devices.reports();
            self.device_seq += 1;
            self.check_devices(self.node, self.member.incarnation, self.device_seq, &devices);
            self.note_capacity(self.node, self.member.incarnation, roots, devices, &group_bytes);
            // the pools' weights and exceptions, while they hold nothing (F85)
            self.fit_pools();
            // and each pool's placement pinned, the first time it is fitted and ready (F86)
            self.pin_pools();
            // and a failed device on a node that is up retired, and each pinned pool's target
            // moved to the generation it is fitted and ready at, so its groups move (F88)
            self.retire_failed_devices();
            self.target_pools();
            // and its own figures where a report would have put them
            if let Some(stats) = self.last_stats.clone() {
                self.note_stats(self.node, stats);
            }
            if self.reported_quarantine != self.quarantined {
                self.reported_quarantine = self.quarantined.clone();
                let raft = self.raft.clone();
                let network = self.network.clone();
                let machine = self.machine.clone();
                let command = ControlCommand::ReportQuarantine {
                    node: self.node,
                    incarnation: self.member.incarnation,
                    copies: self.quarantined.clone(),
                };
                glommio::spawn_local(async move {
                    let _ = propose(&raft, &network, &machine, command).await;
                })
                .detach();
            }
            if self.reported_shards != self.shards_failed {
                self.reported_shards = self.shards_failed.clone();
                let raft = self.raft.clone();
                let network = self.network.clone();
                let machine = self.machine.clone();
                let command = ControlCommand::ReportShards {
                    node: self.node,
                    incarnation: self.member.incarnation,
                    failed: self.shards_failed.clone(),
                };
                glommio::spawn_local(async move {
                    let _ = propose(&raft, &network, &machine, command).await;
                })
                .detach();
            }
            return;
        }
        // a test's member that withholds its reports is never heard from, as one killed before its
        // first is (item 459)
        if crate::server::faults::reports_withheld() {
            return;
        }
        let _ = self.send_report(self.member.incarnation, None);
    }

    /// Call down every member the detector suspects, if this node leads
    ///
    /// One verdict per member is in flight at a time, the leader never judges itself, and a
    /// member the cluster already holds down is not called down again. A leader the record holds
    /// down commits itself up, since it is running, and a detector whose own loop stood still
    /// judges nobody by the silence that was its own
    /// ([Resolved #147](../../../../docs/src/appendix/resolved/paused-detector-verdicts.md)).
    fn judge_members(&mut self) {
        let now = Instant::now();
        // how long since this node last judged, whether or not it led then
        let gap = self
            .last_judged
            .map(|last| now.saturating_duration_since(last));
        self.last_judged = Some(now);
        if !self.is_leader {
            return;
        }
        let state = self.machine.state();
        // a leader the record holds down: it is evidently up, and nobody else reports it
        if let Some(mine) = state.members.get(&self.node) {
            if mine.health == MemberHealth::Down && mine.phase != MemberPhase::Removed {
                event!(Level::WARN, msg = "the control leader is held down; committing it up", node = %self.node);
                self.propose_health(self.node, MemberHealth::Up, mine.record.incarnation, None);
            }
        }
        // a loop that stood still - a paused process, a starved executor - heard nothing from
        // anybody for as long, and that silence is this node's, not theirs: start the evidence
        // over as a new leader does, rather than judge by it
        let paused = Duration::from_millis(
            self.policy
                .failure_detector
                .interval_ms
                .max(10)
                .saturating_mul(PAUSED_TICKS),
        );
        if let Some(gap) = gap.filter(|gap| *gap > paused) {
            event!(
                Level::WARN,
                msg = "this node's control loop stood still; its failure evidence starts over",
                gap_ms = u64::try_from(gap.as_millis()).unwrap_or(u64::MAX)
            );
            self.detector.reset();
            seed_unheard(&mut self.detector, &state, self.node, now);
            return;
        }
        // a member this leader has never heard from - one that joined after its election and has not
        // reported yet, or never will since it died first - is given the grace a new leader gives
        // the members it inherits, and is judged at the expected pace once that has passed: the
        // detector held a member only once it reported, so one killed before its first report
        // was up for as long as this node led (item 459)
        seed_unheard(&mut self.detector, &state, self.node, now);
        for node in self.detector.suspects(now) {
            if node == self.node {
                continue;
            }
            let Some(member) = state.members.get(&node) else {
                self.detector.forget(node);
                continue;
            };
            if member.health != MemberHealth::Up {
                continue;
            }
            let phi = self.detector.phi(node, now).unwrap_or(0.0);
            event!(Level::WARN, msg = "a member fell silent", %node, phi);
            self.propose_health(
                node,
                MemberHealth::Down,
                member.record.incarnation,
                Some(Uuid::new_v4()),
            );
        }
    }

    /// Propose a member's health through the group, once at a time per member
    ///
    /// # Arguments
    ///
    /// * `node` - The member
    /// * `health` - What to set it to
    /// * `incarnation` - The run the evidence is about
    /// * `episode` - The down episode this opens, if it opens one
    fn propose_health(
        &mut self,
        node: NodeId,
        health: MemberHealth,
        incarnation: u64,
        episode: Option<Uuid>,
    ) {
        if !self.health_in_flight.insert(node) {
            return;
        }
        let raft = self.raft.clone();
        let network = self.network.clone();
        let machine = self.machine.clone();
        let tx = self.tx.clone();
        let command = ControlCommand::SetHealth {
            node,
            health,
            incarnation,
            episode,
        };
        glommio::spawn_local(async move {
            let outcome = propose(&raft, &network, &machine, command).await;
            let _ = tx.send(Event::HealthProposed(node, outcome)).await;
        })
        .detach();
    }

    /// Act on a health verdict having finished
    ///
    /// # Arguments
    ///
    /// * `node` - The member
    /// * `outcome` - What the group answered
    fn handle_health_proposed(
        &mut self,
        node: NodeId,
        outcome: Result<ControlResponse, ProposeError>,
    ) {
        self.health_in_flight.remove(&node);
        match outcome {
            Ok(ControlResponse::Applied { topology_version }) => {
                event!(Level::INFO, msg = "a member's health was committed", %node, topology_version);
            }
            Ok(other) => {
                event!(Level::DEBUG, msg = "a health verdict changed nothing", %node, ?other)
            }
            Err(error) => {
                event!(Level::DEBUG, msg = "a health verdict did not commit", %node, %error)
            }
        }
    }

    /// Send one report at an incarnation
    ///
    /// # Arguments
    ///
    /// * `incarnation` - The incarnation to report as
    /// * `seq` - A sequence to send instead of the next one, which a test uses to replay
    fn send_report(&mut self, incarnation: u64, seq: Option<u64>) -> Result<(), String> {
        let Some(leader) = self.leader_record() else {
            return Err("no leader to report to".to_string());
        };
        let seq = match seq {
            Some(seq) => seq,
            None => {
                self.report_seq += 1;
                self.report_seq
            }
        };
        let (roots, group_bytes) = self.own_capacity();
        let report = StatusReport {
            node: self.node,
            incarnation,
            seq,
            topology_version: self.machine.state().topology_version,
            applied_index: self.machine.applied_index(),
            shards_failed: self.shards_failed.clone(),
            reachability: self
                .reachability
                .iter()
                .filter(|(_, reach)| reach.misses == 0)
                .map(|(node, reach)| (*node, reach.rtt_us))
                .collect(),
            quarantined: self
                .quarantined
                .iter()
                .map(QuarantinedCopy::to_member)
                .collect(),
            // the tightest root's figure, for a leader from before every root was reported
            free_bytes: tightest(&roots).map_or(0, |root| root.free_bytes),
            roots,
            devices: self.devices.reports(),
            group_bytes,
            wire_max: self.member.wire_max,
            // the node's figures ride one report in every few, which is often enough for a
            // ten second window and a fraction of the bytes
            stats: if seq % u64::from(STATS_EVERY_REPORTS) == 0 {
                self.last_stats.clone()
            } else {
                None
            },
        };
        let payload = serde_json::to_vec(&report).map_err(|error| error.to_string())?;
        let network = self.network.clone();
        let tx = self.tx.clone();
        let deadline = Duration::from_millis(self.policy.failure_detector.interval_ms.max(50));
        glommio::spawn_local(async move {
            let peer = network.peer(&network.addr_of(&leader));
            let outcome = peer.rpc(ControlKind::StatusReport, payload, deadline).await;
            let _ = tx.send(Event::Reported(outcome)).await;
        })
        .detach();
        Ok(())
    }

    /// Act on the leader's answer to a report
    ///
    /// # Arguments
    ///
    /// * `outcome` - What it answered
    fn handle_reported(&mut self, outcome: Result<Vec<u8>, RpcFailure>) -> Result<(), ServerError> {
        match outcome {
            Ok(_) => Ok(()),
            // a removal is the leader telling this identity it is gone for good
            Err(RpcFailure::Remote(msg)) if msg.starts_with("removed") => {
                Err(ServerError::Shoal(ShoalError::Removed { node: self.node }))
            }
            // a fence is the leader telling this run it has been replaced
            Err(RpcFailure::Remote(msg)) if msg.starts_with("fenced") => {
                let committed = self
                    .machine
                    .state()
                    .members
                    .get(&self.node)
                    .map_or(0, |member| member.record.incarnation);
                Err(ServerError::Shoal(ShoalError::Fenced {
                    node: self.node,
                    committed,
                    ours: self.member.incarnation,
                }))
            }
            Err(error) => {
                event!(Level::DEBUG, msg = "a report was not answered", %error);
                Ok(())
            }
        }
    }

    /// Ping every member this node knows, and note who answered
    ///
    /// A local observation and nothing more: it feeds the detector view and the report's
    /// reachability, and never a membership decision.
    fn ping_members(&mut self) {
        let state = self.machine.state();
        for (node, member) in &state.members {
            // a removed member is gone, and so is a tombstoned one still draining: an identity
            // refused at every door is never going to answer
            if *node == self.node {
                continue;
            }
            if member.phase == MemberPhase::Removed || state.tombstones.contains_key(node) {
                // and its links are let go, so nothing is kept for an identity nothing dials
                self.network.forget_node(*node);
                continue;
            }
            let record = member.record.clone();
            let network = self.network.clone();
            let tx = self.tx.clone();
            let node = *node;
            glommio::spawn_local(async move {
                let mut peer = network.peer(&network.addr_of(&record));
                let started = Instant::now();
                let answered = peer.ping().await.map(|_| started.elapsed()).map_err(|_| ());
                let _ = tx.send(Event::Pinged(node, answered)).await;
            })
            .detach();
        }
    }

    /// Stop standing for election while this member can reach nobody, and stand again after
    ///
    /// Judged from the control links rather than the pings: a link goes down the moment its
    /// connection does, and a ping takes an interval to miss. A member alone cannot win an
    /// election; what this removes is the term it would have spent asking
    /// ([Resolved #106](../../../../docs/src/appendix/resolved/isolated-member-term-inflation.md)).
    fn judge_isolation(&mut self) {
        let isolated = self.network.is_isolated();
        // only a change is acted on, so the runtime switch is flipped once per transition
        if isolated == self.isolated {
            return;
        }
        self.isolated = isolated;
        self.raft.runtime_config().elect(!isolated);
        if isolated {
            event!(Level::WARN, msg = "every control link is down; this member stops standing for election until one comes back", node = %self.node);
        } else {
            event!(Level::INFO, msg = "a control link is up again; this member may stand for election", node = %self.node);
        }
    }

    /// Note what a ping learned
    ///
    /// # Arguments
    ///
    /// * `node` - The member pinged
    /// * `answered` - The round trip, or that it did not answer
    fn handle_pinged(&mut self, node: NodeId, answered: Result<Duration, ()>) {
        let entry = self.reachability.entry(node).or_insert(Reachability {
            rtt_us: 0,
            misses: 0,
        });
        match answered {
            Ok(rtt) => {
                // truncation cannot happen for a round trip anybody waits for
                #[allow(clippy::cast_possible_truncation)]
                let rtt_us = rtt.as_micros().min(u128::from(u32::MAX)) as u32;
                entry.rtt_us = rtt_us;
                entry.misses = 0;
                // and the smoothed figure that judges this node's own links
                match self.link_rtts.get_mut(&node) {
                    Some(link) => link.observe(rtt),
                    None => {
                        self.link_rtts
                            .insert(node, super::links::LinkRtt::new(rtt));
                    }
                }
            }
            Err(()) => {
                entry.misses = entry.misses.saturating_add(1);
                // the answers a partition held are not counted when it heals
                if let Some(link) = self.link_rtts.get_mut(&node) {
                    link.missed();
                }
            }
        }
        // every peer slow at once, for a while, is this node's links: its leads are handed on
        // while it lasts
        if let Some(now) = self.link_judge.update(self.link_rtts.values()) {
            super::links::set_impaired(now);
            let rtts: Vec<u64> = self
                .link_rtts
                .values()
                .map(|link| link.ewma_us() as u64)
                .collect();
            if now {
                event!(Level::WARN, msg = "every peer's round trip is far above what it was; this node's links are slow, and it hands its leads on", ?rtts);
            } else {
                event!(Level::INFO, msg = "this node's links are well again; it may lead", ?rtts);
            }
        }
    }

    /// This node's own capacity: every storage root as the last tick measured it, and the bytes
    /// its groups hold
    ///
    /// The groups are folded from what every shard last reported, so a group hosted on two
    /// shards is summed ([F46](../../../../docs/src/features/capacity-rebalancing.md)); the
    /// roots are measured here only before the first tick has
    /// ([F82](../../../../docs/src/features/root-capacity.md)).
    fn own_capacity(&self) -> (Vec<RootCapacity>, Vec<(u64, u64)>) {
        let roots = if self.measured.is_empty() {
            super::capacity::measure(&self.roots)
        } else {
            self.measured.clone()
        };
        let mut groups: BTreeMap<u64, u64> = BTreeMap::new();
        for shard in self.replication.values() {
            for group in &shard.groups {
                *groups.entry(group.group.0).or_default() += group.bytes;
            }
        }
        (roots, groups.into_iter().collect())
    }

    /// The newest wire version every member's running build speaks, as this node has heard it
    ///
    /// From the hellos this node's control links completed and the reports it heard while
    /// leading, this node's own included; never from the committed records, which a build
    /// from before the field persisted without it
    /// ([F48](../../../../docs/src/features/rolling-compatibility.md)).
    fn wires_heard(&self) -> BTreeMap<NodeId, u8> {
        let mut members = self.network.wires();
        for (node, wire) in &self.wires {
            let known = members.entry(*node).or_insert(*wire);
            *known = (*known).max(*wire);
        }
        members.insert(self.node, self.member.wire_max);
        members
    }

    /// What every member speaks, or the refusal to give when one has not been heard from
    ///
    /// # Arguments
    ///
    /// * `wire` - The version being activated, for the refusal's text
    fn wires_known(&self, wire: u8) -> Result<BTreeMap<NodeId, u8>, String> {
        let members = self.wires_heard();
        let unheard: Vec<String> = self
            .machine
            .state()
            .members
            .values()
            .filter(|member| {
                member.phase != MemberPhase::Removed && !members.contains_key(&member.record.node)
            })
            .map(|member| member.record.node.to_string())
            .collect();
        if unheard.is_empty() {
            Ok(members)
        } else {
            Err(format!(
                "wire version {wire} cannot be activated: {} {} not been heard from by this leader, so what {} speak{} is not known",
                unheard.join(", "),
                if unheard.len() == 1 { "has" } else { "have" },
                if unheard.len() == 1 { "it" } else { "they" },
                if unheard.len() == 1 { "s" } else { "" },
            ))
        }
    }

    /// What this node holds of every device's figures: the leader's table on the leader, and its
    /// own devices anywhere else, by the rule `Members` follows
    fn device_statuses(
        &self,
    ) -> BTreeMap<crate::shared::devices::DeviceId, crate::shared::pool_placement::DeviceStatus> {
        let reports: Vec<crate::shared::devices::DeviceReport> = if self.is_leader {
            self.capacity
                .values()
                .flat_map(|capacity| capacity.devices.clone())
                .collect()
        } else {
            self.devices.reports()
        };
        reports
            .into_iter()
            .map(|report| {
                (
                    report.id,
                    crate::shared::pool_placement::DeviceStatus {
                        reported: true,
                        failed: report.health.is_failed(),
                        free_bytes: report.free_bytes,
                        reserve_bytes: report.reserve_bytes,
                    },
                )
            })
            .collect()
    }

    /// Whether each committed pool can take writes, and what it is short of
    fn pool_readiness(&self) -> Vec<crate::shared::pool_placement::PoolReadiness> {
        let state = self.machine.state();
        let Some(policy) = state.policy.as_ref() else {
            return Vec::new();
        };
        let statuses = self.device_statuses();
        let up = |node: NodeId| {
            state
                .members
                .get(&node)
                .is_some_and(MemberState::is_placeable)
        };
        // how old a member's figures may be before where its groups' scrubs stand is not read
        let (now, stale_after) = (Instant::now(), self.stats_stale_after());
        // the control group's leader, which a node holding only its own figures names (item 491)
        let leader_client = self
            .leader
            .and_then(|leader| state.members.get(&leader))
            .map(|member| member.record.client.clone());
        // a pinned pool is judged where its stripes are placed, every other one at the map's now
        policy
            .objects
            .pools
            .iter()
            .map(|(name, pool)| {
                let pinned = state.pool_map.pinned_at(name);
                let generation = pinned.unwrap_or(state.pool_map.generation);
                let mut readiness = crate::shared::pool_placement::readiness_at(
                    &state.pool_map,
                    name,
                    pool,
                    &statuses,
                    up,
                    generation,
                );
                readiness.pinned = pinned;
                // where its groups move to, what is moving, what was retired, and what recovery
                // found and did, over every member this node has figures of (F88)
                readiness.target = state.pool_map.target_of(name);
                // and what an operator asked of its scrubs (F89)
                readiness.scrub_requests = state.pool_map.scrub_requests_of(name);
                readiness.moves = state.pool_map.moves.iter().filter(|slot| &slot.pool == name).count();
                readiness.retired = state
                    .pool_map
                    .devices
                    .values()
                    .filter(|device| {
                        (device.failed.is_some() || device.retired.is_some())
                            && device.tombstone.is_none()
                            && device.current().is_none()
                            && device.eras.last().is_some_and(|era| era.class == pool.class)
                    })
                    .map(|device| device.id)
                    .collect();
                // and what is draining, until it is removed (F92)
                readiness.draining = state
                    .pool_map
                    .devices
                    .values()
                    .filter(|device| {
                        device.drain.is_some()
                            && device.tombstone.is_none()
                            && device.eras.last().is_some_and(|era| era.class == pool.class)
                    })
                    .map(|device| device.id)
                    .collect();
                // and where its scrubs stand, read from the members heard from lately alone: a
                // member gone quiet still counts the groups it led, which another leads now, and
                // would count them twice (item 491)
                let mut cursors = crate::shared::scrub::ScrubFigures::default();
                for (stats, at) in self.stats.values() {
                    if let Some(figures) = stats.recovery.get(name) {
                        readiness.recovery.absorb(figures);
                        if now.saturating_duration_since(*at) <= stale_after {
                            cursors.absorb(&figures.scrub);
                        }
                    }
                }
                if self.stats.is_empty() {
                    if let Some(figures) = self.last_stats.as_ref().and_then(|stats| stats.recovery.get(name)) {
                        readiness.recovery.absorb(figures);
                        cursors.absorb(&figures.scrub);
                    }
                }
                readiness.recovery.scrub.take_cursors(&cursors);
                // the stripe groups the map places for it, each of which the figures must count
                // once before a scrub of it is served (item 491)
                readiness.scrub_groups = self.placed_stripe_groups(&state, name);
                // and whose figures these are: every member's on the leader, this node's own
                // anywhere else, which names the leader to ask instead
                readiness.source = if self.is_leader { "leader" } else { "local" }.to_string();
                readiness.leader_client = leader_client.clone();
                readiness
            })
            .collect()
    }

    /// The stripe groups the map places for a pool's buckets, as a tally
    ///
    /// Every bucket bound to the pool has a stripe table, and the map gives that table the groups
    /// every node builds its own from, each led by one member, whose report notes its scrub
    /// cursors: a pool's scrub is served only once its figures count each of these once
    /// ([item 491](../../../../docs/src/appendix/resolved/scrub-served-by-every-group.md)).
    ///
    /// # Arguments
    ///
    /// * `state` - The applied state
    /// * `pool` - The pool's name
    fn placed_stripe_groups(&self, state: &ControlState, pool: &str) -> crate::shared::scrub::GroupTally {
        // nothing is placed before a policy binds a bucket to the pool
        let mut placed = crate::shared::scrub::GroupTally::default();
        let Some(policy) = state.policy.as_ref() else {
            return placed;
        };
        // every bucket bound to the pool
        for (bucket, _) in policy.objects.bindings.iter().filter(|(_, binding)| binding.pool == pool) {
            // its stripe table, as the cluster committed it
            let Some(stripes) = state
                .buckets
                .iter()
                .find(|record| record.name == *bucket)
                .and_then(BucketRecord::stripe_table)
            else {
                continue;
            };
            let Some((_, table)) = state.tables.iter().find(|(name, _)| name == stripes) else {
                continue;
            };
            // and each group the map gives it
            for (group, _, _) in self.map.groups_of(*table) {
                placed.add(group);
            }
        }
        placed
    }

    /// Pin every pool that is fitted and ready at the map's generation and not pinned yet
    ///
    /// Only the leader proposes it, once its fit at this generation has finished, so a pool is
    /// pinned at the weights and exceptions its stripes will be placed by; a proposal is not
    /// repeated for a few seconds, so one in flight is not raced
    /// ([F86](../../../../docs/src/features/replicated-pools.md)).
    fn pin_pools(&mut self) {
        if !self.is_leader {
            return;
        }
        let state = self.machine.state();
        if state.activated_wire() < crate::shared::protocol::OBJECT_WIRE_VERSION {
            return;
        }
        // the fit at this generation has to be done, or the pin would freeze a placement it moves
        let generation = state.pool_map.generation;
        if self.fitted.get() != (generation, false) {
            return;
        }
        if self
            .pins_proposed
            .is_some_and(|at| at.elapsed() < Duration::from_secs(5))
        {
            return;
        }
        // every pool not pinned whose readiness says ready now
        let ready: Vec<String> = self
            .pool_readiness()
            .into_iter()
            .filter(|readiness| readiness.ready())
            .map(|readiness| readiness.pool)
            .filter(|pool| state.pool_map.pinned_at(pool).is_none())
            .collect();
        if ready.is_empty() {
            return;
        }
        self.pins_proposed = Some(Instant::now());
        for pool in ready {
            self.propose_detached(ControlCommand::PinPool { pool, generation });
        }
    }

    /// Retire every device its node reports failed while the node is up and placeable
    ///
    /// A down node's devices are held through its grace and retired with it when it expires; one
    /// whose node is up never comes back by itself, so its placement groups are moved off it now
    /// ([F88](../../../../docs/src/features/recovery-and-moves.md)).
    fn retire_failed_devices(&mut self) {
        if !self.is_leader {
            return;
        }
        let state = self.machine.state();
        if state.activated_wire() < crate::shared::protocol::RECOVERY_WIRE_VERSION {
            return;
        }
        if self
            .targets_proposed
            .is_some_and(|at| at.elapsed() < Duration::from_secs(2))
        {
            return;
        }
        let retiring: Vec<crate::shared::devices::DeviceId> = state
            .pool_map
            .devices
            .values()
            .filter(|device| device.failed.is_some() && device.current().is_some())
            .filter(|device| {
                state
                    .members
                    .get(&device.node)
                    .is_some_and(|member| member.is_placeable() && member.health == super::types::MemberHealth::Up)
            })
            .map(|device| device.id)
            .collect();
        if retiring.is_empty() {
            return;
        }
        self.targets_proposed = Some(Instant::now());
        for device in retiring {
            event!(Level::INFO, msg = "retiring a failed device on a node that is up", device = %device);
            self.propose_detached(ControlCommand::RetireDevice { device });
        }
    }

    /// Move every pinned pool's target to the map's generation once it is fitted and ready there
    ///
    /// Only the leader proposes it, once the fit at this generation has finished, as a pin is; a
    /// placement group whose holders there are its holders now stays where it is with nothing
    /// committed ([F88](../../../../docs/src/features/recovery-and-moves.md)).
    fn target_pools(&mut self) {
        if !self.is_leader {
            return;
        }
        let state = self.machine.state();
        if state.activated_wire() < crate::shared::protocol::RECOVERY_WIRE_VERSION {
            return;
        }
        let generation = state.pool_map.generation;
        if self.fitted.get() != (generation, false) {
            return;
        }
        if self
            .targets_proposed
            .is_some_and(|at| at.elapsed() < Duration::from_secs(2))
        {
            return;
        }
        // every pinned pool short of the map's generation and ready there
        let moving: Vec<String> = self
            .pool_readiness_at(generation)
            .into_iter()
            .filter(|readiness| readiness.ready())
            .map(|readiness| readiness.pool)
            .filter(|pool| {
                state.pool_map.pinned_at(pool).is_some()
                    && state.pool_map.belongs_at(pool).is_some_and(|at| at < generation)
            })
            .collect();
        if moving.is_empty() {
            return;
        }
        self.targets_proposed = Some(Instant::now());
        for pool in moving {
            event!(Level::INFO, msg = "moving a pool's target", pool = %pool, generation);
            self.propose_detached(ControlCommand::TargetPool { pool, generation });
        }
    }

    /// Whether each committed pool can take writes at a generation, and what it is short of
    ///
    /// # Arguments
    ///
    /// * `generation` - The generation
    fn pool_readiness_at(&self, generation: u64) -> Vec<crate::shared::pool_placement::PoolReadiness> {
        let state = self.machine.state();
        let Some(policy) = state.policy.as_ref() else {
            return Vec::new();
        };
        let statuses = self.device_statuses();
        let up = |node: NodeId| {
            state
                .members
                .get(&node)
                .is_some_and(MemberState::is_placeable)
        };
        policy
            .objects
            .pools
            .iter()
            .map(|(name, pool)| {
                crate::shared::pool_placement::readiness_at(
                    &state.pool_map,
                    name,
                    pool,
                    &statuses,
                    up,
                    generation,
                )
            })
            .collect()
    }

    /// Propose a command from this node, its answer read by nobody
    ///
    /// # Arguments
    ///
    /// * `command` - The command
    fn propose_detached(&self, command: ControlCommand) {
        let raft = self.raft.clone();
        let network = self.network.clone();
        let machine = self.machine.clone();
        glommio::spawn_local(async move {
            let _ = propose(&raft, &network, &machine, command).await;
        })
        .detach();
    }

    /// Commit this node's devices into the pool map, once it has observed itself, if the map does
    /// not hold them as they were claimed
    ///
    /// A proposal is not repeated for a few seconds, so a commit in flight is not raced.
    fn observe_devices(&mut self) {
        if self.devices.devices.is_empty() {
            return;
        }
        let state = self.machine.state();
        if state.activated_wire() < POOL_MAP_WIRE_VERSION {
            return;
        }
        // its devices are its own observation's, at the incarnation it observed itself at
        let Some(me) = state.members.get(&self.node) else {
            return;
        };
        if me.record.incarnation != self.member.incarnation {
            return;
        }
        let mut facts = self.devices.facts();
        // a journal on another device is committed only once every member places by it: a member
        // that ignored it would draw a `device` pool's chunks otherwise (F91)
        if state.activated_wire() < ROTATIONAL_WIRE_VERSION {
            for fact in &mut facts {
                fact.journal = None;
            }
        }
        // a device retired for a failure the map still holds is held as it is: the map skips it
        // until the failure clears, so proposing it again would commit nothing every few seconds;
        // and one drained, retired or removed is never placed again (F92)
        let held = facts.iter().all(|fact| {
            state.pool_map.devices.get(&fact.id).is_some_and(|device| {
                device.node == self.node
                    && ((device.failed.is_some() && device.current().is_none())
                        || (device.is_ended() && device.current().is_none())
                        || device.current().is_some_and(|era| {
                            era.class == fact.class
                                && era.slices == fact.slices
                                && era.weight == device.weight.unwrap_or_else(|| fact.capacity_weight())
                                && era.domains == me.record.failure_domains
                                && era.journal == fact.journal
                                && era.rotational == fact.rotational
                                && era.write_back == fact.write_back
                        }))
            })
        });
        if held
            || self
                .devices_proposed
                .is_some_and(|at| at.elapsed() < Duration::from_secs(5))
        {
            return;
        }
        self.devices_proposed = Some(Instant::now());
        self.propose_detached(ControlCommand::ObserveDevices {
            node: self.node,
            incarnation: self.member.incarnation,
            devices: facts,
        });
    }

    /// Ask a light scrub of every committed pool a device whose journal was lost serves, once the
    /// cluster scrubs, so what the lost journal had staged and not applied is found stale and
    /// rebuilt rather than waited for until the next scheduled pass (decided with the user on
    /// 2026-10-16, F91)
    fn scrub_lost_journals(&mut self) {
        if self.journal_scrubs.is_empty() {
            return;
        }
        let state = self.machine.state();
        if state.activated_wire() < SCRUB_WIRE_VERSION {
            return;
        }
        let Some(policy) = state.policy.as_ref() else {
            return;
        };
        // every pool of a class whose device lost its journal
        let pools: Vec<String> = policy
            .objects
            .pools
            .iter()
            .filter(|(_, pool)| self.journal_scrubs.contains(&pool.class))
            .map(|(name, _)| name.clone())
            .collect();
        self.journal_scrubs.clear();
        for pool in pools {
            event!(
                Level::WARN,
                pool = %pool,
                msg = "a device of this pool lost its journal; a light scrub of the pool is asked now",
            );
            let (raft, network, machine) = (self.raft.clone(), self.network.clone(), self.machine.clone());
            glommio::spawn_local(async move {
                // asked again until it is committed, since a start may find no leader yet
                for _ in 0..30 {
                    let command = ControlCommand::ScrubNow {
                        op: Uuid::nil(),
                        principal: String::new(),
                        expected_version: 0,
                        pool: pool.clone(),
                        kind: crate::shared::scrub::ScrubKind::Light,
                        target: None,
                    };
                    if let Ok(ControlResponse::Applied { .. }) = propose(&raft, &network, &machine, command).await {
                        return;
                    }
                    glommio::timer::sleep(Duration::from_secs(1)).await;
                }
                event!(Level::WARN, pool = %pool, msg = "a lost journal's light scrub was not committed; the scheduled pass will find what it missed");
            })
            .detach();
        }
    }

    /// Commit which of a member's devices failed, when its report says otherwise than the map
    ///
    /// Only the leader proposes it, once a change, at the report's sequence, so two reports
    /// committed out of order leave the newer one standing.
    ///
    /// # Arguments
    ///
    /// * `node` - The member
    /// * `incarnation` - The incarnation it reported at
    /// * `seq` - The report's sequence
    /// * `devices` - What it reported of its devices
    fn check_devices(
        &mut self,
        node: NodeId,
        incarnation: u64,
        seq: u64,
        devices: &[crate::shared::devices::DeviceReport],
    ) {
        if !self.is_leader || devices.is_empty() {
            return;
        }
        let state = self.machine.state();
        if state.activated_wire() < POOL_MAP_WIRE_VERSION {
            return;
        }
        // a device past its checksum drain threshold is drained once, while it still serves (F92)
        if state.activated_wire() >= crate::shared::protocol::RECLAIM_WIRE_VERSION {
            for device in devices {
                let Some(reason) = &device.drain_wanted else {
                    continue;
                };
                let placed = state
                    .pool_map
                    .devices
                    .get(&device.id)
                    .is_some_and(|record| record.current().is_some() && !record.is_ended());
                if !placed || !self.drains_proposed.insert(device.id) {
                    continue;
                }
                event!(Level::WARN, msg = "draining a device its node asks to be drained", device = %device.id, node = %node, reason = %reason);
                self.propose_detached(ControlCommand::DrainDevice {
                    // one drain a device and incarnation, so a proposal repeated is the same operation
                    op: drain_op(device.id, incarnation),
                    principal: format!("node {node}"),
                    expected_version: state.topology_version,
                    device: device.id,
                    reason: format!("drained for node {node}: {reason}"),
                });
            }
        }
        // the failed set as reported, and the ended devices holding nothing, against the committed
        // ones and the last proposed
        let reported = ReportedDevices {
            failed: devices
                .iter()
                .filter_map(|device| match &device.health {
                    crate::shared::devices::DeviceHealth::Failed { reason } => {
                        Some((device.id, reason.clone()))
                    }
                    crate::shared::devices::DeviceHealth::Serving => None,
                })
                .collect(),
            empty: devices
                .iter()
                .filter(|device| device.holds_nothing())
                .filter(|device| {
                    state
                        .pool_map
                        .devices
                        .get(&device.id)
                        .is_some_and(|record| record.current().is_none() && record.tombstone.is_none())
                })
                .map(|device| device.id)
                .collect(),
        };
        let committed = ReportedDevices {
            failed: state
                .pool_map
                .devices_of(node)
                .filter(|device| device.tombstone.is_none())
                .filter_map(|device| device.failed.clone().map(|reason| (device.id, reason)))
                .collect(),
            empty: state
                .pool_map
                .devices_of(node)
                .filter(|device| device.empty)
                .map(|device| device.id)
                .collect(),
        };
        // a removed device's failure is nothing to commit
        let mut reported = reported;
        reported.failed.retain(|id, _| {
            state
                .pool_map
                .devices
                .get(id)
                .is_none_or(|record| record.tombstone.is_none())
        });
        if reported == committed || self.devices_reported.get(&node) == Some(&reported) {
            return;
        }
        self.devices_reported.insert(node, reported.clone());
        self.propose_detached(ControlCommand::ReportDevices {
            node,
            incarnation,
            seq,
            failed: reported.failed,
            empty: reported.empty,
        });
    }

    /// The tables and buckets the cluster serves, which an admin kind names one by
    ///
    /// The committed schema's once a placement is initialized, and this node's build's before:
    /// a node whose build appends to the committed schema serves none of what it appends until
    /// `ExtendSchema` commits it, so a name is never resolved against a table nobody serves yet
    /// ([F93](../../../../docs/src/features/operations-and-the-real-cluster.md)).
    fn served_schema(&self) -> (Vec<(String, TableId)>, Vec<BucketRecord>) {
        let state = self.machine.state();
        if state.tables.is_empty() {
            (self.tables.clone(), self.buckets.clone())
        } else {
            (state.tables.clone(), state.buckets.clone())
        }
    }

    /// Fit every pool's placement weights and exceptions at the map's generation, on the leader,
    /// while the pool holds nothing
    ///
    /// The fit runs on the control executor's blocking thread, and what it found is proposed at the
    /// generation it was fitted at, which the state machine refuses once the map has moved. A pool
    /// whose devices hold a chunk is left alone, and a pinned pool is never fitted again: its
    /// placement groups move to its target placing by the weights fitted before its pin
    /// ([F85](../../../../docs/src/features/devices-and-pools.md),
    /// [F88](../../../../docs/src/features/recovery-and-moves.md#limitations)).
    fn fit_pools(&mut self) {
        if !self.is_leader {
            return;
        }
        let state = self.machine.state();
        if state.activated_wire() < POOL_MAP_WIRE_VERSION || state.pool_map.is_empty() {
            return;
        }
        let generation = state.pool_map.generation;
        let Some(policy) = state.policy.clone() else {
            return;
        };
        // a policy an extension changed - a pool or a bucket bound since the last fit - is fitted
        // again at the generation it is at, before anything pins or targets by the old fit (F93)
        if policy.objects != self.fitted_objects && !self.fitted.get().1 {
            self.fitted_objects = policy.objects.clone();
            self.fitted.set((0, false));
        }
        let (fitted, running) = self.fitted.get();
        if running || fitted == generation {
            return;
        }
        // a pool holds nothing when every device of its class reports every slice empty
        let reports: BTreeMap<crate::shared::devices::DeviceId, crate::shared::devices::DeviceReport> =
            self.capacity
                .values()
                .flat_map(|capacity| capacity.devices.clone())
                .map(|report| (report.id, report))
                .collect();
        let holds_nothing = |class: &str| {
            state
                .pool_map
                .devices
                .values()
                .filter(|device| device.current().is_some_and(|era| era.class == class))
                .all(|device| {
                    reports.get(&device.id).is_some_and(|report| {
                        report
                            .slices
                            .iter()
                            .all(|slice| slice.chunks == 0 && slice.staged_bytes == 0)
                    })
                })
        };
        // a pinned pool's placement is where its stripes are, and was never fitted again (F86);
        // since its groups follow a target by moves (F88) and what a move leaves is released
        // (F92), a pinned pool is fitted again at every generation the map moves to once the
        // cluster reclaims, so a reweight or a new device places by a fit, and an exception
        // naming a device that left ends: the fit in force before stays with the generations it
        // held for, which is where the pin's stripes are read
        let refit = state.activated_wire() >= crate::shared::protocol::RECLAIM_WIRE_VERSION;
        let pools: Vec<(String, crate::shared::pools::PoolSpec, Vec<u64>)> = policy
            .objects
            .pools
            .iter()
            .filter(|(name, pool)| match state.pool_map.pinned_at(name) {
                None => holds_nothing(&pool.class),
                Some(_) => refit,
            })
            .map(|(name, pool)| {
                let consumers = policy
                    .objects
                    .bindings
                    .values()
                    .filter(|binding| &binding.pool == name)
                    .map(|binding| binding.consumer)
                    .collect();
                (name.clone(), pool.clone(), consumers)
            })
            .collect();
        if pools.is_empty() {
            self.fitted.set((generation, false));
            return;
        }
        self.fitted.set((fitted, true));
        let map = state.pool_map.clone();
        let fitted_cell = self.fitted.clone();
        let raft = self.raft.clone();
        let network = self.network.clone();
        let machine = self.machine.clone();
        glommio::spawn_local(async move {
            let commands = glommio::executor()
                .spawn_blocking(move || pool_fits(&map, &pools))
                .await;
            for command in commands {
                let _ = propose(&raft, &network, &machine, command).await;
            }
            fitted_cell.set((generation, false));
        })
        .detach();
    }

    /// Note what a member reported about its capacity, for the planner
    ///
    /// # Arguments
    ///
    /// * `node` - The member
    /// * `incarnation` - The incarnation it reported at
    /// * `roots` - Every storage root it writes to, as it measured them
    /// * `devices` - Every device it claimed, as it measured them
    /// * `group_bytes` - The bytes each of its groups holds
    fn note_capacity(
        &mut self,
        node: NodeId,
        incarnation: u64,
        roots: Vec<RootCapacity>,
        devices: Vec<crate::shared::devices::DeviceReport>,
        group_bytes: &[(u64, u64)],
    ) {
        let capacity = NodeCapacity {
            roots,
            devices,
            group_bytes: group_bytes.iter().copied().collect(),
            at: Instant::now(),
            incarnation,
        };
        let moved = self.capacity.get(&node).is_none_or(|known| {
            known.roots != capacity.roots || known.group_bytes != capacity.group_bytes
        });
        if moved {
            self.capacity_moved = true;
        }
        self.capacity.insert(node, capacity);
    }

    /// Keep a member's newest figures, as this leader heard them
    ///
    /// # Arguments
    ///
    /// * `node` - The member
    /// * `stats` - Its figures
    fn note_stats(&mut self, node: NodeId, mut stats: NodeStats) {
        // the figures are filed under the member that reported them, whatever they say
        stats.node = node;
        self.stats.insert(node, (stats, Instant::now()));
    }

    /// Derive this node's figures from its shards' newest reports
    fn tick_stats(&mut self) {
        // every root is measured once a tick, for this tick's report and these figures both,
        // whose free bytes are the tightest root's (F82)
        self.measured = super::capacity::measure(&self.roots);
        let free_bytes = tightest(&self.measured).map_or(0, |root| root.free_bytes);
        let stats = self.stats_tracker.tick(
            self.node,
            Instant::now(),
            super::stats::now_ms(),
            &self.replication,
            free_bytes,
        );
        // and the process's resident memory, which no shard's budget counts
        let mut stats = stats;
        stats.resident_bytes = crate::server::shard::process_resident_bytes()
            .and_then(|bytes| u64::try_from(bytes).ok())
            .unwrap_or(0);
        // and the machine's name, which the admin tools name the member by (F64)
        stats.hostname = super::stats::hostname().unwrap_or_default();
        self.last_stats = Some(stats);
    }

    /// How old a member's figures may be before their rates are not read as current
    fn stats_stale_after(&self) -> Duration {
        // a few of the intervals the figures are sent at
        let interval = self.policy.failure_detector.interval_ms.max(50);
        Duration::from_millis(interval * u64::from(STATS_EVERY_REPORTS) * STALE_AFTER_INTERVALS)
    }

    /// Every member's standing and figures, and how far every plan has got
    ///
    /// The standing and the plans are the applied state, which every node holds; the figures
    /// are what this node holds - every member's on the leader, its own anywhere else - so a
    /// view from a follower says so and names the leader to ask instead
    /// ([F52](../../../../docs/src/features/cluster-stats.md)).
    ///
    /// # Arguments
    ///
    /// * `table` - The table to narrow the figures to, if one
    fn cluster_stats(&self, table: Option<&str>) -> Result<ClusterStatsView, AdminError> {
        // a table is resolved by name against what the cluster serves
        if let Some(table) = table {
            let (served, _) = self.served_schema();
            if !served.iter().any(|(name, _)| name == table) {
                return Err(AdminError::new(
                    ErrorCode::Internal,
                    format!(
                        "no table is named {table}; the cluster serves {:?}",
                        served.iter().map(|(name, _)| name).collect::<Vec<_>>()
                    ),
                ));
            }
        }
        let state = self.machine.state();
        let now = Instant::now();
        let now_ms = super::stats::now_ms();
        let stale_after = self.stats_stale_after();
        let grace_ms = state
            .policy
            .as_ref()
            .and_then(|policy| policy.auto_remove_after)
            .map(|grace| u64::try_from(grace.duration().as_millis()).unwrap_or(u64::MAX));
        // what this node holds of a member's figures: the leader's table, or its own
        let held = |node: NodeId| -> Option<(NodeStats, Duration)> {
            if self.is_leader {
                self.stats
                    .get(&node)
                    .map(|(stats, at)| (stats.clone(), now.saturating_duration_since(*at)))
            } else if node == self.node {
                self.last_stats.clone().map(|stats| (stats, Duration::ZERO))
            } else {
                None
            }
        };
        // every member not removed, with its standing and whatever figures are held
        let members = state
            .members
            .values()
            .filter(|member| member.phase != MemberPhase::Removed)
            .map(|member| {
                let node = member.record.node;
                let figures = held(node);
                let stale = figures.as_ref().is_some_and(|(_, age)| *age > stale_after);
                MemberStats {
                    node,
                    client: member.record.client.clone(),
                    role: member.role.name().to_string(),
                    health: member.health.name().to_string(),
                    phase: member.phase.name().to_string(),
                    state: member.state_name().to_string(),
                    maintenance: member.grace.as_ref().is_some_and(|grace| grace.suspended),
                    grace_remaining_ms: match (&member.grace, grace_ms) {
                        (Some(grace), Some(total)) if !grace.expired => {
                            Some(total.saturating_sub(grace.elapsed_ms))
                        }
                        _ => None,
                    },
                    shards_failed: member.shards_failed.clone(),
                    report_age_ms: figures
                        .as_ref()
                        .map(|(_, age)| u64::try_from(age.as_millis()).unwrap_or(u64::MAX)),
                    stale,
                    stats: figures.map(|(stats, _)| match table {
                        Some(table) => stats.narrowed(table),
                        None => stats,
                    }),
                }
            })
            .collect();
        // a member's one minute stream rate, when its figures are held and current
        let stream_rate = |node: NodeId| -> Option<f64> {
            held(node)
                .filter(|(_, age)| *age <= stale_after)
                .map(|(stats, _)| stats.stream_sent.r1m)
        };
        // every plan, open ones first and each kind of order by when it was asked for
        let mut records: Vec<&PlanRecord> = state.plans.values().collect();
        records.sort_by_key(|record| (record.is_done(), record.requested_at));
        let plans = records
            .into_iter()
            .map(|record| super::stats::plan_progress(record, &state.moves, now_ms, stream_rate))
            .collect();
        let leader_client = self
            .leader
            .and_then(|leader| state.members.get(&leader))
            .map(|member| member.record.client.clone());
        Ok(ClusterStatsView {
            source: if self.is_leader { "leader" } else { "local" }.to_string(),
            answered_by: self.node,
            leader: self.leader,
            leader_client,
            version: state.topology_version,
            table: table.map(str::to_string),
            at_ms: now_ms,
            members,
            plans,
        })
    }

    /// Count every down member's grace and commit what has elapsed, if this node leads
    ///
    /// The count starts from the committed value at the last commit, or at the first sight
    /// of the episode after an election, and is committed every eighth of the grace; when it
    /// reaches the grace the member is removing under a plan minted here. A suspended grace
    /// is neither counted nor committed, and starts again from its committed value on
    /// resumption. Nothing is guessed early: a new leader loses at most one increment
    /// ([F46](../../../../docs/src/features/capacity-rebalancing.md), Q7).
    fn accrue_graces(&mut self) {
        if !self.is_leader {
            return;
        }
        let state = self.machine.state();
        let Some(grace) = state
            .policy
            .as_ref()
            .and_then(|policy| policy.auto_remove_after)
        else {
            return;
        };
        let grace = grace.duration();
        let grace_ms = u64::try_from(grace.as_millis()).unwrap_or(u64::MAX);
        let every = (grace / 8)
            .min(GRACE_COMMIT_CAP)
            .max(Duration::from_millis(10));
        let now = Instant::now();
        // forget counts of members no longer under a grace this leader should count
        self.grace_seen.retain(|node, local| {
            state
                .members
                .get(node)
                .and_then(|member| member.grace.as_ref())
                .is_some_and(|grace| {
                    grace.episode == local.episode && !grace.suspended && !grace.expired
                })
        });
        for (node, member) in &state.members {
            if *node == self.node
                || member.health != MemberHealth::Down
                || member.phase == MemberPhase::Removed
            {
                continue;
            }
            let Some(committed) = member.grace.as_ref() else {
                continue;
            };
            if committed.suspended || committed.expired || self.grace_in_flight.contains(node) {
                continue;
            }
            // the count this leader keeps, started at the committed value when first seen
            let local = self.grace_seen.entry(*node).or_insert(GraceLocal {
                episode: committed.episode,
                since: now,
                committed_ms: committed.elapsed_ms,
            });
            // a commit that moved under us - another leader's - restarts the local count from it
            if local.committed_ms < committed.elapsed_ms {
                local.committed_ms = committed.elapsed_ms;
                local.since = now;
            }
            let elapsed = now.saturating_duration_since(local.since);
            let total_ms = local
                .committed_ms
                .saturating_add(u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX));
            let expire = total_ms >= grace_ms;
            if !expire && elapsed < every {
                continue;
            }
            let command = ControlCommand::GraceElapsed {
                node: *node,
                episode: committed.episode,
                elapsed_ms: total_ms.min(grace_ms),
                expire: expire.then(Uuid::new_v4),
            };
            if expire {
                event!(Level::WARN, msg = "a down member's grace has elapsed; removing it", %node, elapsed_ms = total_ms, grace_ms);
            }
            self.grace_in_flight.insert(*node);
            let raft = self.raft.clone();
            let network = self.network.clone();
            let machine = self.machine.clone();
            let tx = self.tx.clone();
            let node = *node;
            glommio::spawn_local(async move {
                let outcome = propose(&raft, &network, &machine, command).await;
                let _ = tx.send(Event::GraceProposed(node, outcome)).await;
            })
            .detach();
        }
    }

    /// Act on a grace count having finished
    ///
    /// # Arguments
    ///
    /// * `node` - The member
    /// * `outcome` - What the group answered
    fn handle_grace_proposed(
        &mut self,
        node: NodeId,
        outcome: Result<ControlResponse, ProposeError>,
    ) {
        self.grace_in_flight.remove(&node);
        match outcome {
            Ok(ControlResponse::Applied { .. }) => {
                // the count starts again from what is now committed
                let committed = self
                    .machine
                    .state()
                    .members
                    .get(&node)
                    .and_then(|member| member.grace.as_ref().map(|grace| grace.elapsed_ms));
                if let (Some(local), Some(committed)) = (self.grace_seen.get_mut(&node), committed)
                {
                    local.committed_ms = committed;
                    local.since = Instant::now();
                }
            }
            Ok(other) => {
                event!(Level::DEBUG, msg = "a grace count changed nothing", %node, ?other);
                self.grace_seen.remove(&node);
            }
            Err(error) => event!(Level::DEBUG, msg = "a grace count did not commit", %node, %error),
        }
    }

    /// Look at every open plan and move it on, if this node leads
    ///
    /// Every `plan_interval`, and sooner when the state or the capacity moved: a planned
    /// plan gets its steps, a running one has its moving steps judged by their moves and its
    /// pending steps issued under the caps, a blocked one is planned again, and one whose
    /// every step moved is finished. One proposal per plan is in flight at a time, and a
    /// leader change resumes from the record ([F46](../../../../docs/src/features/capacity-rebalancing.md)).
    ///
    /// # Arguments
    ///
    /// * `on_change` - Whether this is a state change rather than the interval
    fn drive_plans(&mut self, on_change: bool) {
        if !self.is_leader || self.status != JoinStatus::Joined {
            return;
        }
        let state = self.machine.state();
        if state.open_plans().is_empty() {
            return;
        }
        let now = Instant::now();
        let interval = self.rebalance.plan_interval.duration();
        let since = self.last_plan.map(|at| now.saturating_duration_since(at));
        // the interval, or a change since the last look after the floor between looks
        let due = match since {
            None => true,
            Some(since) if since >= interval => true,
            Some(since) if since >= PLAN_MIN_INTERVAL => {
                on_change && (state.topology_version != self.planned_at || self.capacity_moved)
            }
            Some(_) => false,
        };
        if !due {
            return;
        }
        self.last_plan = Some(now);
        self.planned_at = state.topology_version;
        self.capacity_moved = false;
        let map = TabletMap::from_state(&state, self.leader, &self.tables);
        for record in state.open_plans() {
            if self.plan_in_flight.contains(&record.op) {
                continue;
            }
            if let Some(update) = self.next_plan_update(&state, &map, record) {
                // one plan is planned per pass: a second planned against the same sets would
                // pick the same destination for the same tablet, since the first's steps are
                // not committed yet. it plans on the next pass, with those steps in view
                let planned = matches!(update, PlanUpdate::Steps { .. });
                self.propose_plan(record.op, update);
                if planned {
                    break;
                }
            }
        }
    }

    /// What a plan needs next, or nothing while its moves run
    ///
    /// # Arguments
    ///
    /// * `state` - The applied state
    /// * `map` - The map it derives
    /// * `record` - The plan
    fn next_plan_update(
        &mut self,
        state: &ControlState,
        map: &TabletMap,
        record: &PlanRecord,
    ) -> Option<PlanUpdate> {
        // a step whose move is done is moved or failed, whichever the move says
        for step in record.live_steps() {
            if step.state != StepState::Moving {
                continue;
            }
            let Some(op) = step.op else {
                continue;
            };
            match state.moves.get(&op) {
                Some(moved) if moved.is_done() => {
                    let outcome = match &moved.outcome {
                        Some(super::migrate::MoveOutcome::Failed { reason }) => StepState::Failed {
                            reason: reason.clone(),
                        },
                        _ => StepState::Moved,
                    };
                    return Some(PlanUpdate::Step {
                        tablet: step.tablet,
                        op: Some(op),
                        state: outcome,
                    });
                }
                Some(_) => {}
                // a move the state forgot is a move that will never report
                None => {
                    return Some(PlanUpdate::Step {
                        tablet: step.tablet,
                        op: Some(op),
                        state: StepState::Failed {
                            reason: format!("move {op} is no longer recorded"),
                        },
                    });
                }
            }
        }
        // a pending step under the caps becomes a move, unless its set is already moving
        // under another plan: two plans draining two members of one set each take a turn
        let in_flight = self.moves_in_flight(state);
        let busy: BTreeSet<u16> = state
            .moves
            .values()
            .filter(|moved| !moved.is_done())
            .map(|moved| moved.tablets[0])
            .collect();
        let cap = self.rebalance.moves_per_node;
        for step in record.live_steps() {
            if step.state != StepState::Pending {
                continue;
            }
            if busy.contains(&step.tablet) {
                continue;
            }
            let as_source = in_flight
                .iter()
                .filter(|(from, _)| *from == step.from)
                .count();
            let as_destination = in_flight.iter().filter(|(_, to)| *to == step.to).count();
            if as_source >= cap as usize || as_destination >= cap as usize {
                continue;
            }
            return Some(PlanUpdate::Step {
                tablet: step.tablet,
                op: Some(Uuid::new_v4()),
                state: StepState::Moving,
            });
        }
        // a plan finishing: the member is taken out of the control group, then tombstoned
        if record.phase == PlanPhase::Finishing {
            if let Some(node) = record.kind.drains() {
                self.finish_removal(record.op, node);
            }
            return None;
        }
        // nothing is moving: plan what is left, from the sets as they are served now
        if record
            .live_steps()
            .any(|step| step.state == StepState::Moving)
        {
            return None;
        }
        let input = self.plan_input(state, map, record, &in_flight);
        let output = planner::plan(&record.kind, &input);
        if !output.steps.is_empty() {
            return Some(PlanUpdate::Steps {
                steps: output.steps,
                blocked: output.blocked,
            });
        }
        if let Some(reason) = output.blocked {
            // blocked, and pending steps that cannot be issued are nothing to wait for
            let same = record
                .blocked
                .as_ref()
                .is_some_and(|blocked| blocked.reason == reason);
            return if same {
                None
            } else {
                Some(PlanUpdate::Blocked(Some(reason)))
            };
        }
        // nothing to plan: a drain that moved everything finishes, a rebalance is done
        match record.kind.drains() {
            Some(_) => Some(PlanUpdate::Finishing),
            None => Some(PlanUpdate::Done(if record.steps.is_empty() {
                PlanOutcome::Nothing {
                    reason: output
                        .nothing
                        .unwrap_or_else(|| "nothing to move".to_string()),
                }
            } else {
                record.completed()
            })),
        }
    }

    /// Every move not done, as source and destination nodes
    ///
    /// # Arguments
    ///
    /// * `state` - The applied state
    fn moves_in_flight(&self, state: &ControlState) -> Vec<(NodeId, NodeId)> {
        state
            .moves
            .values()
            .filter(|record| !record.is_done())
            .map(|record| (record.from.node, record.to.node))
            .collect()
    }

    /// What the planner is given for a plan: the sets as served, the members, the capacity
    ///
    /// # Arguments
    ///
    /// * `state` - The applied state
    /// * `map` - The map it derives
    /// * `record` - The plan
    /// * `in_flight` - The moves not done
    fn plan_input(
        &self,
        state: &ControlState,
        map: &TabletMap,
        record: &PlanRecord,
        in_flight: &[(NodeId, NodeId)],
    ) -> PlanInput {
        let draining = record.kind.drains();
        let nodes: BTreeMap<NodeId, NodeInput> = state
            .members
            .iter()
            .map(|(node, member)| {
                (
                    *node,
                    NodeInput {
                        eligible: member.is_placeable() && Some(*node) != draining,
                        weight: member.record.effective_weight(),
                        roots: self
                            .capacity
                            .get(node)
                            .map(|capacity| capacity.roots.clone())
                            .unwrap_or_default(),
                        domains: member.record.failure_domains.clone(),
                    },
                )
            })
            .collect();
        // the groups of every set, so a member's reported bytes fold onto the set
        let groups_by_set: BTreeMap<u16, Vec<u64>> = state
            .tables
            .iter()
            .flat_map(|(_, table)| map.groups_of(*table))
            .fold(BTreeMap::new(), |mut acc, (group, _, tablets)| {
                acc.entry(tablets[0]).or_default().push(group.0);
                acc
            });
        // a set is busy under this plan's own steps, under any move not done, and under
        // another open plan's steps: two plans never place the same set at once
        let busy_tablets: BTreeSet<u16> = record
            .live_steps()
            .map(|step| step.tablet)
            .chain(
                state
                    .moves
                    .values()
                    .filter(|moved| !moved.is_done())
                    .map(|moved| moved.tablets[0]),
            )
            .chain(
                state
                    .open_plans()
                    .into_iter()
                    .filter(|other| other.op != record.op)
                    .flat_map(|other| other.live_steps().map(|step| step.tablet)),
            )
            .collect();
        let sets = map
            .rule_sets_served()
            .into_iter()
            .map(|(members, tablets)| {
                let first = tablets[0];
                let groups = groups_by_set.get(&first).cloned().unwrap_or_default();
                let bytes = members
                    .iter()
                    .map(|member| {
                        let held = self.capacity.get(&member.node).map_or(0, |capacity| {
                            groups
                                .iter()
                                .map(|group| capacity.group_bytes.get(group).copied().unwrap_or(0))
                                .sum()
                        });
                        (member.node, held)
                    })
                    .collect();
                SetInput {
                    tablet: first,
                    members: members.iter().map(|member| member.node).collect(),
                    bytes,
                    busy: busy_tablets.contains(&first),
                    failures: record.failures_of(first),
                }
            })
            .collect();
        PlanInput {
            nodes,
            sets,
            disk_reserve: self.migration.disk_reserve,
            moves_per_node: self.rebalance.moves_per_node,
            hysteresis: self.rebalance.hysteresis,
            in_flight: in_flight.to_vec(),
        }
    }

    /// Commit a plan's progress, issuing the move a step names first
    ///
    /// # Arguments
    ///
    /// * `op` - The plan
    /// * `update` - What changed
    fn propose_plan(&mut self, op: Uuid, update: PlanUpdate) {
        if !self.plan_in_flight.insert(op) {
            return;
        }
        let state = self.machine.state();
        // the move a step becomes: issued under the plan's name against the current version
        let moving = match &update {
            PlanUpdate::Step {
                tablet,
                op: Some(moved),
                state: StepState::Moving,
            } => state.plans.get(&op).and_then(|record| {
                record
                    .live_steps()
                    .find(|step| step.tablet == *tablet && step.state == StepState::Pending)
                    .map(|step| ControlCommand::Move {
                        op: *moved,
                        principal: format!("plan {op}"),
                        expected_version: state.topology_version,
                        tablet: step.tablet,
                        from: step.from,
                        to: step.to,
                    })
            }),
            _ => None,
        };
        event!(Level::INFO, msg = "plan progress", plan = %op, ?update);
        let raft = self.raft.clone();
        let network = self.network.clone();
        let machine = self.machine.clone();
        let tx = self.tx.clone();
        let me = self.node;
        let incarnation = self.member.incarnation;
        glommio::spawn_local(async move {
            // the move first; a refusal is the step failing, not a step moving. A version that
            // moved under the proposal - another commit landing between the read and the
            // write - is what an operator's tool retries, so this does, against the current one,
            // and a move that lost every try leaves its step pending (item 331)
            let update = match moving {
                Some(mut command) => {
                    let mut answer = None;
                    for _ in 0..PLAN_MOVE_RETRIES {
                        if let ControlCommand::Move {
                            expected_version, ..
                        } = &mut command
                        {
                            *expected_version = machine.state().topology_version;
                            // a test can make the try lose, as a busy log does (item 331)
                            if crate::server::faults::stale_this_plan_move() {
                                *expected_version = expected_version.saturating_sub(1);
                            }
                        }
                        match propose(&raft, &network, &machine, command.clone()).await {
                            Ok(ControlResponse::Refused { reason, kind })
                                if kind == RefusalKind::StaleVersion =>
                            {
                                glommio::timer::sleep(LEASE_POLL).await;
                                answer = Some(Ok(ControlResponse::Refused { reason, kind }));
                            }
                            other => {
                                answer = Some(other);
                                break;
                            }
                        }
                    }
                    match answer {
                        Some(Ok(
                            ControlResponse::Applied { .. } | ControlResponse::Repeated { .. },
                        )) => update,
                        // every try lost to the version moving under it, as the moves in flight
                        // and the plans' own progress move it on a busy log: the move was never
                        // recorded, so the step stays pending and the next pass issues it again.
                        // A failed step counts against its set, and two block it by name, when
                        // nothing was wrong with the move (item 331)
                        Some(Ok(ControlResponse::Refused {
                            kind: RefusalKind::StaleVersion,
                            reason,
                        })) => {
                            event!(Level::INFO, msg = "a plan's move lost every try to the version moving under it; the next pass issues it again", plan = %op, %reason);
                            let _ = tx
                                .send(Event::PlanProposed(op, Err(ProposeError::Failed(reason))))
                                .await;
                            return;
                        }
                        Some(Ok(other)) => match update {
                            PlanUpdate::Step {
                                tablet, op: moved, ..
                            } => PlanUpdate::Step {
                                tablet,
                                op: moved,
                                state: StepState::Failed {
                                    reason: format!("the move was refused: {other:?}"),
                                },
                            },
                            other => other,
                        },
                        Some(Err(error)) => {
                            let _ = tx.send(Event::PlanProposed(op, Err(error))).await;
                            return;
                        }
                        None => {
                            let _ = tx
                                .send(Event::PlanProposed(
                                    op,
                                    Err(ProposeError::Failed("no move was proposed".to_string())),
                                ))
                                .await;
                            return;
                        }
                    }
                }
                None => update,
            };
            let command = ControlCommand::PlanProgress {
                op,
                node: me,
                incarnation,
                progress: update,
            };
            let outcome = propose(&raft, &network, &machine, command).await;
            let _ = tx.send(Event::PlanProposed(op, outcome)).await;
        })
        .detach();
    }

    /// Act on a plan's progress having been committed, or not
    ///
    /// # Arguments
    ///
    /// * `op` - The plan
    /// * `outcome` - What the group answered
    fn handle_plan_proposed(&mut self, op: Uuid, outcome: Result<ControlResponse, ProposeError>) {
        self.plan_in_flight.remove(&op);
        match outcome {
            Ok(ControlResponse::Applied { .. }) => {
                // look again at once: the next step may be issuable now
                self.last_plan = None;
                self.drive_plans(true);
            }
            Ok(other) => {
                event!(Level::DEBUG, msg = "a plan's progress changed nothing", plan = %op, ?other)
            }
            Err(error) => {
                event!(Level::DEBUG, msg = "a plan's progress did not commit", plan = %op, %error)
            }
        }
    }

    /// Take a drained member out of the control group and tombstone it, once per plan at a time
    ///
    /// The tombstone is committed first, while the member still receives the log, so a live
    /// member learns it is removed and stops; then the member leaves the group's
    /// configuration - a voter through the joint transition, which openraft refuses while
    /// the old configuration has no quorum, a learner outright - and the plan is done. A
    /// leader that is the member itself hands the lead over rather than removing itself
    /// ([F46](../../../../docs/src/features/capacity-rebalancing.md)).
    ///
    /// # Arguments
    ///
    /// * `op` - The plan
    /// * `node` - The member
    fn finish_removal(&mut self, op: Uuid, node: NodeId) {
        if !self.finishing.insert(op) {
            return;
        }
        let Some(metrics) = self.metrics.as_ref() else {
            self.finishing.remove(&op);
            return;
        };
        // no membership change while one is half way through
        if metrics.membership_config.membership()
            != metrics.committed_membership_config.membership()
        {
            self.finishing.remove(&op);
            return;
        }
        let membership = metrics.membership_config.membership().clone();
        let raft = self.raft.clone();
        let network = self.network.clone();
        let machine = self.machine.clone();
        let tx = self.tx.clone();
        let me = self.node;
        glommio::spawn_local(async move {
            let outcome = async {
                // the leader itself hands the lead to another voter and lets it finish
                if node == me {
                    let successor = membership.voter_ids().find(|voter| *voter != me);
                    let Some(successor) = successor else {
                        return Err(
                            "this node is the member being removed and the only voter".to_string()
                        );
                    };
                    raft.trigger()
                        .transfer_leader(successor)
                        .await
                        .map_err(|error| format!("handing the lead to {successor}: {error}"))?;
                    return Err(format!(
                        "this node is the member being removed; the lead was handed to {successor}"
                    ));
                }
                // the tombstone first, while the member still hears the log
                match propose(
                    &raft,
                    &network,
                    &machine,
                    ControlCommand::Tombstone { node, op: Some(op) },
                )
                .await
                {
                    Ok(ControlResponse::Applied { .. }) => {}
                    Ok(other) => return Err(format!("the tombstone was refused: {other:?}")),
                    Err(error) => return Err(format!("the tombstone did not commit: {error}")),
                }
                // then out of the configuration: a voter through the joint transition, a learner outright
                let voters: BTreeSet<NodeId> = membership.voter_ids().collect();
                let present = membership.nodes().any(|(id, _)| *id == node);
                if voters.contains(&node) {
                    let mut ids = BTreeSet::new();
                    ids.insert(node);
                    raft.change_membership(ChangeMembers::RemoveVoters(ids), false)
                        .await
                        .map_err(|error| format!("removing the voter: {error}"))?;
                } else if present {
                    let mut ids = BTreeSet::new();
                    ids.insert(node);
                    raft.change_membership(ChangeMembers::RemoveNodes(ids), false)
                        .await
                        .map_err(|error| format!("removing the learner: {error}"))?;
                }
                Ok(())
            }
            .await;
            let _ = tx.send(Event::Finished(op, node, outcome)).await;
        })
        .detach();
    }

    /// Act on a member's removal from the control group having finished, or not
    ///
    /// # Arguments
    ///
    /// * `op` - The plan
    /// * `node` - The member
    /// * `outcome` - Whether it is out, or why not
    fn handle_finished(&mut self, op: Uuid, node: NodeId, outcome: Result<(), String>) {
        self.finishing.remove(&op);
        match outcome {
            Ok(()) => {
                event!(Level::INFO, msg = "a member was removed from the cluster", %node, plan = %op);
                let done = self
                    .machine
                    .state()
                    .plans
                    .get(&op)
                    .map(PlanRecord::completed);
                if let Some(done) = done {
                    self.propose_plan(op, PlanUpdate::Done(done));
                }
            }
            Err(reason) => {
                event!(Level::WARN, msg = "a member could not be removed from the control group yet", %node, plan = %op, reason);
                // the reason is visible on the record until the next look succeeds
                let same = self
                    .machine
                    .state()
                    .plans
                    .get(&op)
                    .and_then(|record| {
                        record
                            .blocked
                            .as_ref()
                            .map(|blocked| blocked.reason == reason)
                    })
                    .unwrap_or(false);
                if !same {
                    self.propose_plan(op, PlanUpdate::Blocked(Some(reason)));
                }
            }
        }
    }
}

/// What a write through this node's own group produced when it did not commit here
enum LocalWrite {
    /// The group said where the leader is, if it knows
    Forward(Option<MemberRecord>),
    /// The write failed for a reason asking again cannot mend
    Failed(String),
}

/// Write a command through this node's own group, waiting out a lease that is not established
///
/// A leader answers a write with an empty forward hint until a quorum has acknowledged it,
/// which is when its lease starts; the metrics name it as the leader all the while, and a node
/// that was leading when it stopped comes back that way too. Taking the empty hint as "no
/// leader" and asking again at once is a busy loop on the control core that starves the links
/// the acknowledgements ride, so this polls at [`LEASE_POLL`] and leaves the deadline to the
/// caller.
///
/// # Arguments
///
/// * `raft` - This node's group
/// * `me` - This node
/// * `command` - The command
///
/// # Errors
///
/// Says where to forward the write, or why it cannot be written at all.
async fn write_here(
    raft: &Raft<ControlConfig, ControlStateMachine>,
    me: NodeId,
    command: ControlCommand,
) -> Result<ControlResponse, LocalWrite> {
    loop {
        match raft.client_write(command.clone()).await {
            Ok(response) => return Ok(response.data),
            Err(RaftError::APIError(ClientWriteError::ForwardToLeader(forward))) => {
                // a hint naming this node, or none while the metrics name it, is a lease that
                // has not started: wait for it rather than spin
                let names_me = forward.leader_id == Some(me)
                    || (forward.leader_id.is_none()
                        && raft.metrics().borrow_watched().current_leader == Some(me));
                if names_me {
                    glommio::timer::sleep(LEASE_POLL).await;
                    continue;
                }
                return Err(LocalWrite::Forward(forward.leader_node));
            }
            Err(error) => {
                return Err(LocalWrite::Failed(format!(
                    "writing to the control log: {error}"
                )))
            }
        }
    }
}

/// Seed every up member a leader's detector holds no evidence about
///
/// A member is held once it reports, and seeded with the expected pace and a grace of five
/// intervals otherwise: when this node becomes leader, when its own loop stood still, and on every
/// judging tick for a member it first sees in the state, so a member that joined after the
/// election and never reported is suspected after the same grace as any other
/// ([Resolved #459](../../../../docs/src/appendix/resolved/unreported-member-never-judged.md)). A
/// member the detector holds keeps its evidence, since a seed does nothing to one.
///
/// # Arguments
///
/// * `detector` - The leader's detector
/// * `state` - The applied state, whose members are judged
/// * `me` - This node, which never judges itself
/// * `now` - The moment the grace starts from
fn seed_unheard(detector: &mut Detector, state: &ControlState, me: NodeId, now: Instant) {
    for (node, member) in &state.members {
        // never the leader itself, which judges nobody by its own silence; never a member held
        // down, whose next fresh report is what brings it up; and never a removed one
        if *node != me
            && member.health == MemberHealth::Up
            && member.phase != MemberPhase::Removed
        {
            detector.seed(*node, member.record.incarnation, now);
        }
    }
}

/// An admission the leader's applied state says a device cannot take, refused before anything is
/// written (F88)
///
/// The check at apply still decides: admissions in flight together can each pass here. But once a
/// device takes sixteen moves, every shard with a group to move asks for its next slot, and each
/// refusal written was a commit of the control group before it was refused
/// ([Resolved #243](../../../../docs/src/appendix/resolved/move-slots-on-the-map.md)).
///
/// # Arguments
///
/// * `state` - The leader's applied state
/// * `command` - The proposal
fn refused_before_writing(state: &ControlState, command: &ControlCommand) -> Option<ControlResponse> {
    let ControlCommand::AdmitMove { slot } = command else {
        return None;
    };
    // the same group's move again is answered at apply, as the move admitted
    if state.pool_map.move_of(&slot.pool, slot.consumer, slot.pg).is_some() {
        return None;
    }
    let full = slot.devices.iter().find(|device| {
        state
            .pool_map
            .moves
            .iter()
            .filter(|admitted| admitted.devices.contains(device))
            .count()
            >= crate::shared::poolmap::MOVES_A_DEVICE
    })?;
    Some(ControlResponse::refused(
        RefusalKind::Queued,
        format!("device {full} has another move arriving on it"),
    ))
}

/// The error code a refusal of this kind is answered with
///
/// The kind is what the state machine decided; the code is what the client reads. `Other` is
/// the one kind that reaches `Internal`, and a `Queued` refusal is `Unavailable` because the
/// same request succeeds once the transition ahead of it is done
/// ([Resolved #98](../../../../docs/src/appendix/resolved/admin-refusal-kinds.md)).
///
/// # Arguments
///
/// * `kind` - Why the command was refused
#[must_use]
pub fn refusal_code(kind: RefusalKind) -> ErrorCode {
    // every kind has one code, and the wording of the reason decides none of them
    match kind {
        RefusalKind::NotMember => ErrorCode::NotMember,
        RefusalKind::NotUp => ErrorCode::NotUp,
        RefusalKind::WrongPhase => ErrorCode::WrongPhase,
        RefusalKind::Duplicate => ErrorCode::Duplicate,
        RefusalKind::AlreadyInitialized => ErrorCode::AlreadyInitialized,
        RefusalKind::NotInitialized => ErrorCode::NotInitialized,
        RefusalKind::StaleVersion => ErrorCode::StaleVersion,
        RefusalKind::BadVoterCount => ErrorCode::BadVoterCount,
        RefusalKind::UnknownOperation => ErrorCode::UnknownOperation,
        RefusalKind::Queued => ErrorCode::Unavailable,
        RefusalKind::WireVersion => ErrorCode::WireVersion,
        RefusalKind::Invalid => ErrorCode::InvalidRequest,
        // a drive taken over never reaches a client; the nearest is a request the cluster moved past
        RefusalKind::Superseded => ErrorCode::StaleVersion,
        RefusalKind::Other => ErrorCode::Internal,
    }
}

/// Write a command through the leader, wherever it is
///
/// This node's own group takes it if this node leads; otherwise it is forwarded to the leader
/// the write named, or to the one the metrics name after a bounded wait, and the answer comes
/// back as what the state machine produced. Everything is under one deadline.
///
/// # Arguments
///
/// * `raft` - This node's group
/// * `network` - The control network
/// * `machine` - The state machine, for the leader's record
/// * `command` - The command
///
/// # Errors
///
/// Says whether no leader could be reached or the write failed some other way.
pub async fn propose(
    raft: &Raft<ControlConfig, ControlStateMachine>,
    network: &PeerNetwork,
    machine: &ControlStateMachine,
    command: ControlCommand,
) -> Result<ControlResponse, ProposeError> {
    let me = network.local_node();
    // what the attempt waits on, read if the deadline passes it (item 432)
    let waiting = std::cell::Cell::new(Waiting::Starting);
    let attempt = async {
        // the local group first, which waits out its own lease if this node leads
        waiting.set(Waiting::OwnGroup);
        let mut hint = match write_here(raft, me, command.clone()).await {
            Ok(response) => return Ok(response),
            Err(LocalWrite::Forward(hint)) => hint,
            Err(LocalWrite::Failed(msg)) => return Err(ProposeError::Failed(msg)),
        };
        let payload = serde_json::to_vec(&command)
            .map_err(|error| ProposeError::Failed(format!("encoding a proposal: {error}")))?;
        // the committed members this node may ask where the leader is, when its own group
        // names none: a member that stood for election before it heard from the leader has a
        // vote nobody committed and would otherwise wait on metrics that never name one
        // ([Resolved #100](../../../../docs/src/appendix/resolved/clone-fencing-under-load.md))
        let mut to_ask = members_to_ask(machine, me);
        // a hint may name a leader that has just changed, so this follows a few of them, and
        // each member asked is a hop of its own
        for _ in 0..PROPOSE_HOPS + to_ask.len() {
            // no hint: the leader the metrics name, else a member to ask, else the leader the
            // metrics name once the group elects one
            let Some(record) = hint
                .take()
                .or_else(|| leader_record(raft, machine))
                .or_else(|| to_ask.pop())
            else {
                waiting.set(Waiting::Election);
                let elected = raft
                    .wait(Some(ELECTION_WAIT))
                    .metrics(|metrics| metrics.current_leader.is_some(), "a leader")
                    .await;
                match elected {
                    Ok(metrics) => {
                        hint = leader_record(raft, machine);
                        if hint.is_none() {
                            // a leader named that neither the membership nor the state holds
                            let named = metrics.current_leader.unwrap_or_default();
                            return Err(ProposeError::NoLeader(NoLeaderEnd::LeaderUnknown(named)));
                        }
                        continue;
                    }
                    Err(_) => return Err(ProposeError::NoLeader(NoLeaderEnd::NoneElected)),
                }
            };
            // the leader may be this node by now, in which case its own group takes the write
            // or says where to go next
            if record.node == me {
                waiting.set(Waiting::OwnGroup);
                match write_here(raft, me, command.clone()).await {
                    Ok(response) => return Ok(response),
                    Err(LocalWrite::Forward(next)) => {
                        hint = next.filter(|next| next.node != me);
                        continue;
                    }
                    Err(LocalWrite::Failed(msg)) => return Err(ProposeError::Failed(msg)),
                }
            }
            let peer = network.peer(&network.addr_of(&record));
            waiting.set(Waiting::Forwarded(record.node));
            match peer
                .rpc(ControlKind::Propose, payload.clone(), PROPOSE_TIMEOUT)
                .await
            {
                Ok(answer) => match serde_json::from_slice::<ProposeResponse>(&answer) {
                    Ok(ProposeResponse::Applied(response)) => return Ok(response),
                    Ok(ProposeResponse::NotLeader { leader: next }) => {
                        // an answer naming nobody is a leader in flux: a moment before asking
                        // the metrics again, so a change of leader is not chased at full speed
                        if next.is_none() {
                            glommio::timer::sleep(LEASE_POLL).await;
                        }
                        hint = next.filter(|next| next.node != me).or_else(|| {
                            leader_record(raft, machine).filter(|record| record.node != me)
                        });
                        // a hint naming this node goes through its own group, above
                        if hint.is_none()
                            && raft.metrics().borrow_watched().current_leader == Some(me)
                        {
                            hint = machine
                                .state()
                                .members
                                .get(&me)
                                .map(|member| member.record.clone());
                        }
                    }
                    Err(error) => {
                        return Err(ProposeError::Failed(format!(
                            "decoding a proposal's answer: {error}"
                        )))
                    }
                },
                Err(RpcFailure::Remote(msg)) => return Err(ProposeError::Failed(msg)),
                // a member that cannot be reached is not asked again by anyone this proposal
                // consults, and is not the end of the road while there is another to ask
                Err(RpcFailure::Unreachable(_)) => {
                    to_ask.retain(|member| member.node != record.node);
                    match to_ask.pop() {
                        Some(next) => hint = Some(next),
                        None => return Err(ProposeError::NoLeader(NoLeaderEnd::Unreachable)),
                    }
                }
            }
        }
        Err(ProposeError::NoLeader(NoLeaderEnd::Hops))
    };
    match glommio::timer::timeout(PROPOSE_TIMEOUT, async { Ok(attempt.await) }).await {
        Ok(outcome) => outcome,
        Err(_) => Err(ProposeError::NoLeader(NoLeaderEnd::Deadline(waiting.get()))),
    }
}

/// The committed members a node may ask where the leader is, nearest the end first
///
/// Every member but this node that the state holds up and placeable, in an order `pop` walks
/// from the first committed. A member that is not the leader answers a proposal with the
/// leader it knows, which is the hint the proposal follows next.
///
/// # Arguments
///
/// * `machine` - The state machine
/// * `me` - This node
fn members_to_ask(machine: &ControlStateMachine, me: NodeId) -> Vec<MemberRecord> {
    let state = machine.state();
    let mut records: Vec<MemberRecord> = state
        .members
        .iter()
        .filter(|(node, member)| {
            **node != me && member.health == MemberHealth::Up && member.is_placeable()
        })
        .map(|(_, member)| member.record.clone())
        .collect();
    // popped from the end, so the first committed is asked first
    records.reverse();
    records
}

/// The record of the leader the metrics name, if they name one this node knows
///
/// The membership the group holds is asked first, then the committed state, since a member's
/// record can be in either before it is in both.
///
/// # Arguments
///
/// * `raft` - This node's group
/// * `machine` - The state machine
fn leader_record(
    raft: &Raft<ControlConfig, ControlStateMachine>,
    machine: &ControlStateMachine,
) -> Option<MemberRecord> {
    let metrics = raft.metrics();
    let metrics = metrics.borrow_watched();
    let id = metrics.current_leader?;
    metrics
        .membership_config
        .membership()
        .get_node(&id)
        .cloned()
        .or_else(|| {
            machine
                .state()
                .members
                .get(&id)
                .map(|member| member.record.clone())
        })
}

/// Catch a learner up and make it a voter
///
/// # Arguments
///
/// * `raft` - This node's group, which has to lead
/// * `learner` - The learner
/// * `record` - Its committed record
async fn promote(
    raft: &Raft<ControlConfig, ControlStateMachine>,
    learner: NodeId,
    record: MemberRecord,
) -> Result<(), String> {
    // re-adding a learner with `blocking` waits until it has the leader's log, which is the
    // catch-up before promotion C3 requires
    let caught_up = glommio::timer::timeout(CATCHUP_TIMEOUT, async {
        Ok(raft.add_learner(learner, record, true).await)
    })
    .await;
    match caught_up {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => return Err(format!("catching the learner up: {error}")),
        Err(_) => return Err("the learner did not catch up within the deadline".to_string()),
    }
    // then the configuration change, through joint consensus, keeping the others as they are
    let mut ids = BTreeSet::new();
    ids.insert(learner);
    raft.change_membership(ChangeMembers::AddVoterIds(ids), true)
        .await
        .map(|_| ())
        .map_err(|error| format!("changing the membership: {error}"))
}

/// Dial the seeds until one of them, or the leader it names, admits this node
///
/// # Arguments
///
/// * `network` - The control network
/// * `seeds` - The control addresses to try, in order
/// * `member` - What this node advertises
/// * `schema_id` - The structural fingerprint of the schema it serves
/// * `transport` - The bounds and timers, for the backoff
async fn join(
    network: &PeerNetwork,
    seeds: &[String],
    member: MemberRecord,
    schema_id: u64,
    transport: &Transport,
) -> Result<(ClusterId, NodeId), String> {
    let deadline = Instant::now() + JOIN_TIMEOUT;
    let request = serde_json::to_vec(&JoinRequest {
        member: member.clone(),
        schema_id,
    })
    .map_err(|error| format!("encoding a join: {error}"))?;
    let mut backoff = transport.reconnect_min.duration();
    let mut last = String::from("no seed answered");
    while Instant::now() < deadline {
        // every seed in order, then whoever a seed redirected to
        let mut targets: Vec<PeerAddr> = seeds.iter().map(|seed| PeerAddr::seed(seed)).collect();
        while let Some(target) = targets.first().cloned() {
            targets.remove(0);
            let peer = network.peer(&target);
            match peer
                .rpc(ControlKind::Join, request.clone(), JOIN_RPC_TIMEOUT)
                .await
            {
                Ok(answer) => match serde_json::from_slice::<JoinResponse>(&answer) {
                    Ok(JoinResponse::Admitted {
                        cluster, leader, ..
                    }) => return Ok((cluster, leader)),
                    Ok(JoinResponse::Redirect {
                        leader: Some(record),
                    }) => {
                        // a seed that is not the leader names it; dial it next, expecting it
                        let mut addr = network.addr_of(&record);
                        addr.node = None;
                        addr.shards = 0;
                        targets.insert(0, addr);
                    }
                    Ok(JoinResponse::Redirect { leader: None }) => {
                        last = format!("{} knows no leader yet", target.control);
                    }
                    Ok(JoinResponse::Refused {
                        reason,
                        retry: true,
                    }) => {
                        last = format!("{} refused for now: {reason}", target.control);
                    }
                    Ok(JoinResponse::Refused {
                        reason,
                        retry: false,
                    }) => return Err(reason),
                    Err(error) => last = format!("decoding {}'s answer: {error}", target.control),
                },
                Err(error) => last = format!("{}: {error}", target.control),
            }
        }
        // nobody admitted us this round; back off and try again
        glommio::timer::sleep(backoff).await;
        backoff = (backoff * 2).min(transport.reconnect_max.duration());
    }
    Err(format!(
        "no seed admitted this node within {JOIN_TIMEOUT:?}: {last}"
    ))
}

/// Record a topology version in the marker, off the executor thread
///
/// The marker write is blocking IO with an fsync in it, and the executor's timers are what the
/// group's heartbeats run on, so it goes to a blocking thread.
///
/// # Arguments
///
/// * `root` - The storage root the marker is in
/// * `version` - The version observed
async fn observe(root: &Path, version: u64) -> Result<(), ServerError> {
    let root = root.to_path_buf();
    glommio::executor()
        .spawn_blocking(move || StorageMeta::observe_topology(&root, version))
        .await
}

/// The weights and exceptions a set of pools needs at a map's generation, as commands
///
/// A pure function of the map, run on the control executor's blocking thread. Weights are fitted
/// to a sample of eight consumers and exceptions computed for each bound consumer; a command is
/// made only where the result differs from what the map holds
/// ([X2](../../../../docs/src/object-storage/placement-simulation.md#exceptions-and-fitted-weights)).
///
/// # Arguments
///
/// * `map` - The pool map
/// * `pools` - Each pool, by name, with the consumers bound to it
fn pool_fits(
    map: &crate::shared::poolmap::PoolMap,
    pools: &[(String, crate::shared::pools::PoolSpec, Vec<u64>)],
) -> Vec<ControlCommand> {
    use crate::shared::pool_placement::{exceptions_for, fit_weights, View};
    // the sample the planner fits weights to, as X2 fitted them
    let sample: Vec<u64> = (1..=8).collect();
    let generation = map.generation;
    let mut commands = Vec::new();
    for (name, pool, consumers) in pools {
        // the fitted weights, or the capacities where the devices are of one weight
        let weights = fit_weights(map, name, pool, &sample);
        if let Some(weights) = &weights {
            if map.fitted_at(name, generation) != Some(weights) {
                commands.push(ControlCommand::SetPoolWeights {
                    pool: name.clone(),
                    generation,
                    weights: weights.clone(),
                });
            }
        }
        // each consumer's exceptions over the view those weights draw
        let drawn = weights
            .or_else(|| map.fitted_at(name, generation).cloned())
            .unwrap_or_default();
        let view = View::with_weights(map, name, pool, generation, &drawn);
        for consumer in consumers {
            let mut wanted = exceptions_for(&view, *consumer, pool.groups_per_tablet(), 0.05, 100_000);
            let mut held: Vec<_> = map
                .exceptions
                .iter()
                .filter(|exception| {
                    &exception.pool == name
                        && exception.consumer == *consumer
                        && exception.until.is_none()
                })
                .map(|exception| (exception.pg, exception.rule, exception.instead))
                .collect();
            wanted.sort();
            held.sort();
            if wanted != held {
                commands.push(ControlCommand::SetPoolExceptions {
                    pool: name.clone(),
                    consumer: *consumer,
                    generation,
                    exceptions: wanted,
                });
            }
        }
    }
    commands
}

/// The applied state, for a caller that holds only the machine
///
/// # Arguments
///
/// * `machine` - The state machine
#[must_use]
pub fn state_of(machine: &ControlStateMachine) -> ControlState {
    machine.state()
}

#[cfg(test)]
mod offer_tests {
    use std::path::{Path, PathBuf};

    use uuid::Uuid;

    use super::{offer, offer_proposal, ControlRequest, NotTaken};
    use crate::server::control::types::{ControlCommand, ControlResponse};
    use crate::shared::identity::NodeId;

    /// A proposal as a shard would send one, the smallest the command set has
    fn command() -> ControlCommand {
        ControlCommand::ReportShards {
            node: NodeId(Uuid::nil()),
            incarnation: 1,
            failed: Vec::new(),
        }
    }

    /// kanal answers a send to a full bounded channel `Ok(false)`, not an error, and drops it
    ///
    /// The library's fact a send to the control thread is judged by
    /// ([Resolved #489](../../../../docs/src/appendix/resolved/full-control-channel-read-as-sent.md)).
    #[test]
    fn kanal_drops_a_send_to_a_full_channel() {
        let (tx, rx) = kanal::bounded::<u32>(1);
        // the first fills the channel
        assert_eq!(tx.try_send(1), Ok(true));
        // the second is answered `Ok(false)`, which `is_ok` reads as sent
        assert_eq!(tx.try_send(2), Ok(false));
        // and only the first is there to receive
        assert_eq!(rx.try_recv(), Ok(Some(1)));
        assert_eq!(rx.try_recv(), Ok(None));
    }

    /// A proposal the control thread's full channel refused is answered busy, and not gone
    ///
    /// Asking again may be taken, which a control thread gone never will; a proposal the full
    /// channel dropped used to be taken as asked, and its waiter heard the dropped reply as the
    /// control thread dropping it
    /// ([Resolved #489](../../../../docs/src/appendix/resolved/full-control-channel-read-as-sent.md)).
    #[test]
    fn a_proposal_the_full_control_channel_refused_is_answered_busy() {
        let (tx, rx) = kanal::bounded::<ControlRequest>(1);
        // the channel full, as requests the control thread has not drained yet leave it
        offer(&tx, ControlRequest::Shutdown).expect("an empty channel takes a request");
        let refused = offer_proposal(&tx, command()).expect_err("a full channel takes no proposal");
        assert_eq!(refused, NotTaken::Busy);
        assert!(refused.is_retriable(), "a busy control thread may take it later");
        assert!(
            refused.to_string().contains("busy"),
            "a busy refusal says so: {refused}"
        );
        // drained, the same proposal is taken, and its answer comes back on what was handed back
        assert!(matches!(rx.try_recv(), Ok(Some(ControlRequest::Shutdown))));
        let answer = offer_proposal(&tx, command()).expect("a drained channel takes the proposal");
        let Ok(Some(ControlRequest::Propose { reply, .. })) = rx.try_recv() else {
            panic!("the proposal was taken and is not in the channel");
        };
        reply
            .send(Ok(ControlResponse::Applied { topology_version: 7 }))
            .expect("its answer is waited for");
        // sent before it is read, so taken without waiting (a bare receive is never kept, Resolved #152)
        assert!(matches!(
            answer.try_recv(),
            Ok(Some(Ok(ControlResponse::Applied { topology_version: 7 })))
        ));
        // gone: no receiver will ever take one, which asking again does not change
        drop(rx);
        let gone = offer_proposal(&tx, command()).expect_err("a closed channel takes nothing");
        assert_eq!(gone, NotTaken::Gone);
        assert!(!gone.is_retriable(), "a control thread gone takes nothing later");
    }

    /// Every Rust source file under a directory
    ///
    /// # Arguments
    ///
    /// * `dir` - The directory to walk
    /// * `found` - Where to put the files
    fn sources(dir: &Path, found: &mut Vec<PathBuf>) {
        // an unreadable directory has nothing this test can judge
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                sources(&path, found);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                found.push(path);
            }
        }
    }

    /// No request goes to the control thread by a bare `try_send`, only through `offer`
    ///
    /// `offer` judges the send by `Ok(true)`; a bare `try_send` judged by `Ok` against `Err`
    /// reads a full channel's refusal as sent
    /// ([Resolved #489](../../../../docs/src/appendix/resolved/full-control-channel-read-as-sent.md)).
    /// This reads every source file of the engine and fails on a `try_send` whose argument names
    /// a control request.
    #[test]
    fn every_control_request_is_offered() {
        let mut files = Vec::new();
        sources(&Path::new(env!("CARGO_MANIFEST_DIR")).join("src"), &mut files);
        // spelled in two halves, so this file's own text is not a call
        let send = concat!(".try", "_send(");
        let request = concat!("ControlRequest", "::");
        let mut offences = Vec::new();
        for path in files {
            let text = std::fs::read_to_string(&path).expect("a source file reads");
            // every line comment blanked, keeping the line, so prose is not judged as a call
            let source = text
                .lines()
                .map(|line| line.find("//").map_or(line, |at| &line[..at]))
                .collect::<Vec<_>>()
                .join("\n");
            let mut from = 0;
            while let Some(offset) = source[from..].find(send) {
                // the call's own bracket, and the one that closes it
                let open = from + offset + send.len() - 1;
                from = open + 1;
                let mut depth = 0usize;
                let mut close = source.len();
                for (at, byte) in source.bytes().enumerate().skip(open) {
                    if byte == b'(' {
                        depth += 1;
                    } else if byte == b')' {
                        depth -= 1;
                        if depth == 0 {
                            close = at;
                            break;
                        }
                    }
                }
                // an argument that names a control request is a bare send of one
                if source[open..close].contains(request) {
                    let line = source[..open].matches('\n').count() + 1;
                    offences.push(format!("{}:{line}", path.display()));
                }
            }
        }
        assert!(
            offences.is_empty(),
            "a control request sent by a bare try_send rather than control::offer: {offences:#?}"
        );
    }
}
